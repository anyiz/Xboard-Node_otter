package internet

import (
	"context"
	"fmt"
	pp "github.com/pires/go-proxyproto"
	"net"
	"net/netip"
	"reflect"
	"sync"
	"time"
)

type optionalProxyKey struct{}
type optionalProxySourceKey struct{}
type proxyDeviceAdmissionKey struct{}

type OptionalProxyReader func(net.Conn) (net.Conn, netip.Addr, error)
type OptionalProxyHandler func(net.Conn, netip.Addr, ProxyDeviceAdmission)

type ProxyDeviceAdmission interface {
	AuthorizeProxyDevice(context.Context, int, string) error
}

func ContextWithProxyDeviceAdmission(ctx context.Context, admission ProxyDeviceAdmission) context.Context {
	if admission == nil {
		return ctx
	}
	return context.WithValue(ctx, proxyDeviceAdmissionKey{}, admission)
}

func ProxyDeviceAdmissionFromContext(ctx context.Context) ProxyDeviceAdmission {
	admission, _ := ctx.Value(proxyDeviceAdmissionKey{}).(ProxyDeviceAdmission)
	return admission
}

type optionalProxy struct {
	port   int
	read   OptionalProxyReader
	handle OptionalProxyHandler
}

// ContextWithOptionalProxy configures source claim decoding on one TCP port.
func ContextWithOptionalProxy(ctx context.Context, port int, read OptionalProxyReader, handle OptionalProxyHandler) context.Context {
	return context.WithValue(ctx, optionalProxyKey{}, optionalProxy{port: port, read: read, handle: handle})
}

func OptionalProxyForPort(ctx context.Context, port int) (OptionalProxyReader, OptionalProxyHandler) {
	proxy, _ := ctx.Value(optionalProxyKey{}).(optionalProxy)
	if proxy.port != port {
		return nil, nil
	}
	return proxy.read, proxy.handle
}

func ContextWithOptionalProxySource(ctx context.Context, source netip.Addr) context.Context {
	if !source.IsValid() {
		return ctx
	}
	return context.WithValue(ctx, optionalProxySourceKey{}, source)
}

func OptionalProxySource(ctx context.Context) netip.Addr {
	source, _ := ctx.Value(optionalProxySourceKey{}).(netip.Addr)
	return source
}

type proxyPolicy struct {
	mode     string
	prefixes []netip.Prefix
}

var strictProxyPorts sync.Map // port -> proxyPolicy; configured before instance start

func SetStrictProxy(port int, cidrs []string) error {
	return setProxyPolicy(port, "strict", cidrs)
}

// SetCompatibleProxy trusts PROXY headers from configured relays while still
// accepting ordinary direct clients. A trusted relay must always send a valid
// header, otherwise its own address could be mistaken for the client address.
func SetCompatibleProxy(port int, cidrs []string) error {
	return setProxyPolicy(port, "compatible", cidrs)
}

func ClearProxyPolicy(port int) { strictProxyPorts.Delete(port) }

func setProxyPolicy(port int, mode string, cidrs []string) error {
	prefixes := make([]netip.Prefix, 0, len(cidrs))
	for _, s := range cidrs {
		p, e := netip.ParsePrefix(s)
		if e != nil {
			return e
		}
		prefixes = append(prefixes, p)
	}
	if len(prefixes) == 0 {
		return fmt.Errorf("strict PROXY requires trusted sources")
	}
	policy := proxyPolicy{mode: mode, prefixes: prefixes}
	if old, loaded := strictProxyPorts.Load(port); loaded && reflect.DeepEqual(old, policy) {
		return nil
	}
	strictProxyPorts.Store(port, policy)
	return nil
}

func wrapStrictProxy(l net.Listener) (net.Listener, bool) {
	addr, ok := l.Addr().(*net.TCPAddr)
	if !ok {
		return l, false
	}
	v, ok := strictProxyPorts.Load(addr.Port)
	if !ok {
		return l, false
	}
	policy := v.(proxyPolicy)
	return &pp.Listener{Listener: l, ReadHeaderTimeout: 5 * time.Second,
		Policy: func(peer net.Addr) (pp.Policy, error) {
			a, e := netip.ParseAddrPort(peer.String())
			if e != nil {
				return pp.REJECT, e
			}
			for _, p := range policy.prefixes {
				if p.Contains(a.Addr().Unmap()) {
					return pp.REQUIRE, nil
				}
			}
			if policy.mode == "compatible" {
				return pp.SKIP, nil
			}
			return pp.REJECT, pp.ErrInvalidUpstream
		},
		ValidateHeader: func(h *pp.Header) error {
			src, _, ok := h.TCPAddrs()
			if h.Command != pp.PROXY || !ok || src.IP.IsUnspecified() {
				return fmt.Errorf("TCP PROXY source required")
			}
			return nil
		},
	}, true
}
