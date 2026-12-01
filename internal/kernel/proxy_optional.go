package kernel

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
	pp "github.com/pires/go-proxyproto"
)

// UsesOptionalProxy selects client-first TCP inbounds that can report optional source claims.
func UsesOptionalProxy(cfg config.KernelConfig, node *model.NodeSpec) bool {
	return supportsProxySource(cfg, node) && (cfg.DevicePolicyMode == "optional" ||
		(!cfg.IgnoreNodeOptionalProxySource && node.OptionalProxySource))
}

func supportsProxySource(cfg config.KernelConfig, node *model.NodeSpec) bool {
	if node == nil || cfg.DevicePolicyMode == "compatible" {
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

func ProxySourceReaderFor(cfg config.KernelConfig, node *model.NodeSpec) ProxySourceReader {
	if UsesOptionalProxy(cfg, node) {
		return ReadOptionalProxy
	}
	return nil
}

// ReadOptionalProxy preserves the socket addresses and returns the claimed source separately.
func ReadOptionalProxy(conn net.Conn) (net.Conn, netip.Addr, error) {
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
		claimed = claimed.Unmap()
	}
	if reader.Buffered() == 0 {
		return conn, claimed, nil
	}
	// Replay only the bytes already read by the parser. Later reads go
	// directly to conn, so forwarding can safely recover the original socket.
	prefetched, _ := reader.Peek(reader.Buffered())
	return &optionalProxyConn{Conn: conn, prefetched: prefetched}, claimed, nil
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
	readMu     sync.Mutex
	prefetched []byte
	drained    atomic.Bool
}

func (c *optionalProxyConn) Read(p []byte) (int, error) {
	if !c.drained.Load() {
		c.readMu.Lock()
		if len(c.prefetched) > 0 {
			n := copy(p, c.prefetched)
			c.prefetched = c.prefetched[n:]
			if len(c.prefetched) == 0 {
				c.prefetched = nil
				c.drained.Store(true)
			}
			c.readMu.Unlock()
			return n, nil
		}
		c.readMu.Unlock()
	}
	return c.Conn.Read(p)
}

// OptionalProxyRawConn lets Xray recover the socket after all prefetched bytes
// have been delivered. A nil result means reads must still use this wrapper.
func (c *optionalProxyConn) OptionalProxyRawConn() net.Conn {
	if c.drained.Load() {
		return c.Conn
	}
	return nil
}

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

// ProxySourceReports keeps a live snapshot separate from socket-based device state.
type ProxySourceReports struct {
	mu    sync.Mutex
	users map[int]map[netip.Addr]int
}

// Track is called after protocol authentication. Its release belongs to the tracked stream.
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
