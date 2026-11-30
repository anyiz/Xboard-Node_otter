package xray

import (
	"context"
	"net/netip"
	"reflect"
	"sync"
	"sync/atomic"
	_ "unsafe"

	xrayDispatcher "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"

	"github.com/cedar2025/xboard-node/internal/kernel"
)

// The core dispatcher factory is replaced after xray-core's init functions.
//
//go:linkname typeCreatorRegistry github.com/xtls/xray-core/common.typeCreatorRegistry
var typeCreatorRegistry map[reflect.Type]common.ConfigCreator

var origDispatcherFactory common.ConfigCreator
var globalConnectionDispatcher atomic.Pointer[connectionDispatcher]

func init() {
	configType := reflect.TypeOf((*xrayDispatcher.Config)(nil))
	origDispatcherFactory = typeCreatorRegistry[configType]
	typeCreatorRegistry[configType] = connectionDispatcherFactory
}

func connectionDispatcherFactory(ctx context.Context, config interface{}) (interface{}, error) {
	orig, err := origDispatcherFactory(ctx, config)
	if err != nil {
		return nil, err
	}
	inner, ok := orig.(routing.Dispatcher)
	if !ok {
		return orig, nil
	}
	dispatcher := &connectionDispatcher{inner: inner}
	globalConnectionDispatcher.Store(dispatcher)
	return dispatcher, nil
}

// connectionDispatcher tracks authenticated sessions without changing route or source metadata.
// Its writer wrapper preserves the concrete pipe reader required by Mux and XUDP.
type connectionDispatcher struct {
	inner        routing.Dispatcher
	proxySources kernel.ProxySourceReports
	socketIPs    kernel.ProxySourceReports
	connCount    atomic.Int64

	mu         sync.RWMutex
	emailToUID map[string]int
}

func (d *connectionDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	link, err := d.inner.Dispatch(ctx, dest)
	if err != nil {
		return nil, err
	}
	d.trackLink(ctx, link, dest)
	return link, nil
}

func (d *connectionDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	finish := d.trackLink(ctx, link, dest)
	err := d.inner.DispatchLink(ctx, dest, link)
	if err != nil && finish != nil {
		finish()
	}
	return err
}

// TrackMuxSource observes the authenticated TCP carrier even when XUDP
// reattaches an existing stream without dispatching a new link.
func (d *connectionDispatcher) TrackMuxSource(ctx context.Context) {
	uid := d.userID(session.InboundFromContext(ctx))
	if release := d.proxySources.Track(uid, internet.OptionalProxySource(ctx)); release != nil {
		context.AfterFunc(ctx, release)
	}
}

func (d *connectionDispatcher) trackLink(ctx context.Context, link *transport.Link, dest net.Destination) func() {
	inbound := session.InboundFromContext(ctx)
	if inbound == nil || inbound.User == nil || inbound.User.Email == "" {
		return nil
	}

	uid := d.userID(inbound)
	var releaseSocket func()
	if dest.Network == net.Network_TCP && inbound.Source.Address != nil {
		if address, ok := netip.AddrFromSlice(inbound.Source.Address.IP()); ok {
			releaseSocket = d.socketIPs.Track(uid, address.Unmap())
		}
	}
	releaseProxy := d.proxySources.Track(uid, internet.OptionalProxySource(ctx))
	d.connCount.Add(1)

	release := sync.OnceFunc(func() {
		if releaseSocket != nil {
			releaseSocket()
		}
		if releaseProxy != nil {
			releaseProxy()
		}
		d.connCount.Add(-1)
	})
	stop := context.AfterFunc(ctx, release)
	finish := func() {
		stop()
		release()
	}
	link.Writer = &closeTrackingWriter{Writer: link.Writer, onClose: finish}
	return finish
}

func (d *connectionDispatcher) userID(inbound *session.Inbound) int {
	if inbound == nil || inbound.User == nil {
		return 0
	}
	d.mu.RLock()
	uid := d.emailToUID[inbound.User.Email]
	d.mu.RUnlock()
	return uid
}

func (d *connectionDispatcher) setUserIDs(emailToUID map[string]int) {
	d.mu.Lock()
	d.emailToUID = emailToUID
	d.mu.Unlock()
}

func (d *connectionDispatcher) GetConnectionState() (map[int]map[string]bool, int) {
	snapshot := d.socketIPs.Snapshot()
	ips := make(map[int]map[string]bool, len(snapshot))
	for uid, addresses := range snapshot {
		ips[uid] = make(map[string]bool, len(addresses))
		for _, address := range addresses {
			ips[uid][address] = true
		}
	}
	return ips, int(d.connCount.Load())
}

func (d *connectionDispatcher) Type() interface{} { return d.inner.Type() }
func (d *connectionDispatcher) Start() error      { return d.inner.Start() }
func (d *connectionDispatcher) Close() error      { return d.inner.Close() }

type closeTrackingWriter struct {
	buf.Writer
	onClose func()
	closed  atomic.Bool
}

func (w *closeTrackingWriter) Close() error {
	if w.closed.CompareAndSwap(false, true) {
		w.onClose()
	}
	return common.Close(w.Writer)
}

func (w *closeTrackingWriter) Interrupt() {
	if w.closed.CompareAndSwap(false, true) {
		w.onClose()
	}
	common.Interrupt(w.Writer)
}
