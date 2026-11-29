package listener

import (
	"bufio"
	"context"
	"fmt"
	pp "github.com/pires/go-proxyproto"
	"net"
	"net/netip"
	"time"
)

type optionalProxyKey struct{}
type optionalProxySourceKey struct{}
type proxyDeviceAdmissionKey struct{}

type ProxyDeviceAdmission interface {
	AuthorizeProxyDevice(context.Context, int, string) error
}

func ProxyDeviceAdmissionFromContext(ctx context.Context) ProxyDeviceAdmission {
	admission, _ := ctx.Value(proxyDeviceAdmissionKey{}).(ProxyDeviceAdmission)
	return admission
}

func OptionalProxySource(ctx context.Context) netip.Addr {
	source, _ := ctx.Value(optionalProxySourceKey{}).(netip.Addr)
	return source
}

type optionalProxy struct {
	port int
	read func(net.Conn) (net.Conn, netip.Addr, error)
}

// ContextWithOptionalProxy configures source claim decoding on one TCP port.
func ContextWithOptionalProxy(ctx context.Context, port int, read func(net.Conn) (net.Conn, netip.Addr, error)) context.Context {
	return context.WithValue(ctx, optionalProxyKey{}, optionalProxy{port: port, read: read})
}

func optionalProxyForPort(ctx context.Context, port int) func(net.Conn) (net.Conn, netip.Addr, error) {
	proxy, _ := ctx.Value(optionalProxyKey{}).(optionalProxy)
	if proxy.port != port {
		return nil
	}
	return proxy.read
}

// Parse in each accepted connection's goroutine, never block the accept loop.
func acceptProxy(conn net.Conn, trusted []string, acceptDirect bool) (net.Conn, error) {
	peer, err := netip.ParseAddrPort(conn.RemoteAddr().String())
	if err != nil {
		return nil, err
	}
	allowed := false
	for _, cidr := range trusted {
		p, e := netip.ParsePrefix(cidr)
		if e != nil {
			return nil, e
		}
		if p.Contains(peer.Addr().Unmap()) {
			allowed = true
		}
	}
	if !allowed {
		if acceptDirect {
			return conn, nil
		}
		return nil, fmt.Errorf("untrusted PROXY peer")
	}
	if err = conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(conn)
	header, err := pp.Read(reader)
	if err != nil {
		return nil, err
	}
	if header == nil || header.Command != pp.PROXY {
		return nil, fmt.Errorf("PROXY source required")
	}
	source, dest, ok := header.TCPAddrs()
	if !ok || source.IP.IsUnspecified() {
		return nil, fmt.Errorf("TCP source required")
	}
	if err = conn.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return &proxySourceConn{Conn: conn, reader: reader, source: source, dest: dest}, nil
}

type proxySourceConn struct {
	net.Conn
	reader       *bufio.Reader
	source, dest net.Addr
}

func (c *proxySourceConn) Read(p []byte) (int, error) { return c.reader.Read(p) }
func (c *proxySourceConn) RemoteAddr() net.Addr       { return c.source }
func (c *proxySourceConn) LocalAddr() net.Addr        { return c.dest }
