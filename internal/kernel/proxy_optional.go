package kernel

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sort"
	"sync"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/devicelease"
	"github.com/cedar2025/xboard-node/internal/model"
	pp "github.com/pires/go-proxyproto"
)

// UsesOptionalProxy selects client-first TCP inbounds that can report optional source claims.
func UsesOptionalProxy(cfg config.KernelConfig, node *model.NodeSpec) bool {
	return supportsProxySource(cfg, node) && (cfg.DevicePolicyMode == "optional" ||
		(!cfg.IgnoreNodeOptionalProxySource && node.OptionalProxySource) || UsesProxyDeviceLimit(cfg, node))
}

func UsesProxyDeviceLimit(cfg config.KernelConfig, node *model.NodeSpec) bool {
	return supportsProxySource(cfg, node) && (cfg.DevicePolicyMode == "proxy_limit" ||
		(!cfg.IgnoreNodeOptionalProxySource && node.ProxyDeviceLimit))
}

func supportsProxySource(cfg config.KernelConfig, node *model.NodeSpec) bool {
	if node == nil || cfg.StrictDeviceLeases || node.StrictDeviceLeases || cfg.DevicePolicyMode == "strict" || cfg.DevicePolicyMode == "compatible" {
		return false
	}
	if node.Network != "" && node.Network != "tcp" {
		return false
	}
	switch node.Protocol {
	case "vless", "vmess", "trojan", "shadowsocks":
		return true
	case "anytls", "socks", "http":
		return cfg.Type == "singbox"
	default:
		return false
	}
}

type ProxySourceReader func(net.Conn) (net.Conn, netip.Addr, error)

func ProxySourceReaderFor(cfg config.KernelConfig, node *model.NodeSpec, devices *ProxySourceReports) ProxySourceReader {
	if UsesProxyDeviceLimit(cfg, node) {
		return func(conn net.Conn) (net.Conn, netip.Addr, error) {
			wrapped, source, err := readOptionalProxy(conn)
			if err != nil {
				return nil, netip.Addr{}, err
			}
			return &proxyDeviceConn{optionalProxyConn: wrapped, source: source, manager: cfg.ProxyDeviceLeaseManager, devices: devices}, source, nil
		}
	}
	if UsesOptionalProxy(cfg, node) {
		return ReadOptionalProxy
	}
	return nil
}

// ReadOptionalProxy preserves the socket addresses and returns the claimed source separately.
func ReadOptionalProxy(conn net.Conn) (net.Conn, netip.Addr, error) {
	wrapped, source, err := readOptionalProxy(conn)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	return wrapped, source, nil
}

func readOptionalProxy(conn net.Conn) (*optionalProxyConn, netip.Addr, error) {
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, netip.Addr{}, err
	}
	reader := bufio.NewReader(conn)
	source, err := optionalProxySource(reader)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return nil, netip.Addr{}, err
	}
	var claimed netip.Addr
	if source != nil {
		claimed, _ = netip.AddrFromSlice(source.IP)
	}
	return &optionalProxyConn{Conn: conn, reader: reader}, claimed.Unmap(), nil
}

// proxyDeviceConn holds one lease per authenticated TCP carrier, including all multiplexed streams.
type proxyDeviceConn struct {
	*optionalProxyConn
	source  netip.Addr
	manager *devicelease.Manager
	devices *ProxySourceReports

	admit      sync.Once
	id         int
	credential string
	admitErr   error

	mu            sync.Mutex
	closed        bool
	lease         *devicelease.Handle
	releaseSource func()
}

func (c *proxyDeviceConn) AuthorizeProxyDevice(ctx context.Context, id int, credential string) error {
	if !c.source.IsValid() {
		return nil
	}
	if c.manager == nil || id <= 0 || credential == "" {
		return devicelease.ErrDenied
	}
	c.admit.Do(func() {
		c.id, c.credential = id, credential
		lease, err := c.manager.Acquire(ctx, id, credential, c.source.String(), func() { c.Close() })
		if err != nil {
			c.admitErr = err
			return
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			lease.Close()
			c.admitErr = devicelease.ErrDenied
			return
		}
		c.lease = lease
		c.releaseSource = c.devices.Track(id, c.source)
		c.mu.Unlock()
	})
	if c.admitErr != nil {
		return c.admitErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.id != id || c.credential != credential || !c.lease.Valid() {
		return devicelease.ErrDenied
	}
	return nil
}

func (c *proxyDeviceConn) Close() error {
	err := c.optionalProxyConn.Close()
	c.mu.Lock()
	c.closed = true
	lease := c.lease
	releaseSource := c.releaseSource
	c.releaseSource = nil
	c.mu.Unlock()
	if releaseSource != nil {
		releaseSource()
	}
	if lease != nil {
		lease.Close()
	}
	return err
}

func optionalProxySource(reader *bufio.Reader) (*net.TCPAddr, error) {
	// Stop probing at the first mismatched byte, including short client handshakes.
	for i, want := range pp.SIGV2 {
		prefix, err := reader.Peek(i + 1)
		if err != nil {
			return nil, err
		}
		if prefix[i] != want {
			return nil, nil
		}
	}
	prefix, err := reader.Peek(16)
	if err != nil {
		return nil, err
	}
	switch prefix[12] {
	case byte(pp.LOCAL):
		return nil, discardProxyV2(reader, prefix)
	case byte(pp.PROXY):
		if prefix[13] == byte(pp.UNSPEC) {
			return nil, discardProxyV2(reader, prefix)
		}
	default:
		return nil, fmt.Errorf("invalid PROXY v2 version or command")
	}

	header, err := pp.Read(reader)
	if err != nil {
		return nil, err
	}
	source, _, ok := header.TCPAddrs()
	if !ok {
		return nil, fmt.Errorf("invalid PROXY v2 TCP source")
	}
	if source.IP.IsUnspecified() {
		return nil, nil
	}
	return source, nil
}

func discardProxyV2(reader *bufio.Reader, prefix []byte) error {
	size := 16 + int(binary.BigEndian.Uint16(prefix[14:16]))
	_, err := io.CopyN(io.Discard, reader, int64(size))
	return err
}

type optionalProxyConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *optionalProxyConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

// CloseWrite preserves the TCP half-close required by REALITY and stream forwarding.
func (c *optionalProxyConn) CloseWrite() error {
	if tcp, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return tcp.CloseWrite()
	}
	return c.Conn.Close()
}

// OptionalProxyReporter exposes client-asserted addresses for display-only telemetry.
type OptionalProxyReporter interface {
	OptionalProxySources() map[int][]string
}

// ProxyDeviceReporter exposes only admitted v5 addresses, with no socket-peer fallback.
type ProxyDeviceReporter interface {
	ProxyDeviceIPs() map[int][]string
}

// ProxySourceReports keeps a live snapshot separate from socket-based device state.
type ProxySourceReports struct {
	mu    sync.Mutex
	users map[int]map[netip.Addr]int
}

// Track is called after authentication and admission. Its release belongs to the tracked stream.
func (r *ProxySourceReports) Track(user int, claimed netip.Addr) func() {
	if user <= 0 || !claimed.IsValid() {
		return nil
	}
	r.mu.Lock()
	if r.users == nil {
		r.users = make(map[int]map[netip.Addr]int)
	}
	sources := r.users[user]
	if sources == nil {
		sources = make(map[netip.Addr]int)
		r.users[user] = sources
	}
	sources[claimed]++
	r.mu.Unlock()

	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		sources[claimed]--
		if sources[claimed] == 0 {
			delete(sources, claimed)
		}
		if len(sources) == 0 {
			delete(r.users, user)
		}
	}
}

func (r *ProxySourceReports) Snapshot() map[int][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	snapshot := make(map[int][]string, len(r.users))
	for user, sources := range r.users {
		ips := make([]string, 0, len(sources))
		for source := range sources {
			ips = append(ips, source.String())
		}
		sort.Strings(ips)
		snapshot[user] = ips
	}
	return snapshot
}
