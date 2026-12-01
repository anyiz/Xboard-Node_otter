package kernel_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/kernel/singbox"
	"github.com/cedar2025/xboard-node/internal/kernel/xray"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/google/uuid"
	pp "github.com/pires/go-proxyproto"
	shadowsocks "github.com/sagernet/sing-shadowsocks2"
	xbuf "github.com/xtls/xray-core/common/buf"
	xmux "github.com/xtls/xray-core/common/mux"
	xnet "github.com/xtls/xray-core/common/net"
	xprotocol "github.com/xtls/xray-core/common/protocol"
	xproxy "github.com/xtls/xray-core/proxy"
)

func openVLESSMux(t *testing.T, port int, ticket uuid.UUID, source string, target int) (net.Conn, error) {
	t.Helper()
	sourceIP, destinationIP := net.ParseIP(source), net.IPv4(127, 0, 0, 1)
	if sourceIP.To4() == nil {
		destinationIP = net.IPv6loopback
	}
	header := pp.HeaderProxyFromAddrs(2, &net.TCPAddr{IP: sourceIP, Port: 12345}, &net.TCPAddr{IP: destinationIP, Port: port})
	prefix, err := header.Format()
	if err != nil {
		return nil, err
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), time.Second)
	if err != nil {
		return nil, err
	}
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	request := append(prefix, 0)
	request = append(request, ticket[:]...)
	request = append(request, 0, byte(xprotocol.RequestCommandMux))
	if _, err = conn.Write(request); err != nil {
		conn.Close()
		return nil, err
	}
	for id := uint16(1); id <= 2; id++ {
		destination := xnet.TCPDestination(xnet.LocalHostIP, xnet.Port(target))
		writer := xmux.NewWriter(id, destination, xbuf.NewWriter(conn), xprotocol.TransferTypeStream, [8]byte{}, nil)
		data := xbuf.New()
		data.WriteString("ping")
		if err = writer.WriteMultiBuffer(xbuf.MultiBuffer{data}); err != nil {
			conn.Close()
			return nil, err
		}
	}
	var response [2]byte
	if _, err = io.ReadFull(conn, response[:]); err != nil {
		conn.Close()
		return nil, err
	}
	streams := map[uint16]string{}
	for streams[1] != "ping" || streams[2] != "ping" {
		var frame xmux.FrameMetadata
		if err := frame.Unmarshal(conn, false); err != nil {
			conn.Close()
			return nil, err
		}
		if !frame.Option.Has(xmux.OptionData) {
			continue
		}
		var n uint16
		if err := binary.Read(conn, binary.BigEndian, &n); err != nil {
			conn.Close()
			return nil, err
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(conn, data); err != nil {
			conn.Close()
			return nil, err
		}
		streams[frame.SessionID] += string(data)
	}
	return conn, nil
}

func TestOptionalProxyPreservesPrefetchBeforeRawForwarding(t *testing.T) {
	claimed := netip.MustParseAddr("198.51.100.10")
	header, err := pp.HeaderProxyFromAddrs(2,
		&net.TCPAddr{IP: claimed.AsSlice(), Port: 12345},
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443},
	).Format()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		header []byte
		source netip.Addr
	}{
		{name: "headerless"},
		{name: "PROXY v2", header: header, source: claimed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, socket := net.Pipe()
			defer client.Close()
			defer socket.Close()
			client.SetWriteDeadline(time.Now().Add(2 * time.Second))
			const prefetched = "first payload"
			const deferred = "next payload"
			go func() {
				if _, err := client.Write(append(slices.Clone(tc.header), prefetched...)); err == nil {
					_, _ = io.WriteString(client, deferred)
				}
			}()

			conn, source, err := kernel.ReadOptionalProxy(socket)
			if err != nil || source != tc.source {
				t.Fatalf("unexpected PROXY result: source=%v err=%v", source, err)
			}
			conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			for _, part := range []string{prefetched[:1], prefetched[1:]} {
				if raw, _, _ := xproxy.UnwrapRawConn(conn); raw != conn {
					t.Fatal("Xray bypassed unread prefetched data")
				}
				got := make([]byte, len(part))
				if _, err := io.ReadFull(conn, got); err != nil || string(got) != part {
					t.Fatalf("wrong prefetched data: %q err=%v", got, err)
				}
			}
			raw, _, _ := xproxy.UnwrapRawConn(conn)
			if raw != socket {
				t.Fatal("Xray did not recover the socket after draining prefetched data")
			}
			got := make([]byte, len(deferred))
			if _, err := io.ReadFull(raw, got); err != nil || string(got) != deferred {
				t.Fatalf("wrong data after switching to the raw socket: %q err=%v", got, err)
			}
		})
	}
}

func TestOptionalProxyRealKernels(t *testing.T) {
	target := testTCPEcho(t)

	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			id, publicID := uuid.New(), uuid.New()
			users := []model.UserSpec{{ID: 1, UUID: id.String(), DeviceLimit: 1}, {ID: 2, UUID: publicID.String(), DeviceLimit: 1}}
			cfg := config.KernelConfig{Type: kind, LogLevel: "error", ConfigDir: t.TempDir()}
			var k kernel.Kernel
			if kind == "singbox" {
				cfg.DevicePolicyMode = "optional"
				cfg.IgnoreNodeOptionalProxySource = true
				cfg.CustomRoute = []map[string]any{
					{"source_ip_cidr": []string{"198.51.100.0/24", "2001:db8::/32"}, "outbound": "block"},
					{"ip_cidr": []string{"127.0.0.1/32"}, "outbound": "direct"},
				}
				k = singbox.New(cfg)
			} else {
				cfg.CustomRoute = []map[string]any{
					{"type": "field", "sourceIP": []string{"198.51.100.0/24", "2001:db8::/32"}, "outboundTag": "block"},
					{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"},
				}
				k = xray.New(cfg)
			}
			port := freePort(t)
			spec := &model.NodeSpec{
				Protocol: "vless", ListenIP: "0.0.0.0", ServerPort: port, Network: "tcp",
				OptionalProxySource: kind == "xray",
			}
			if err := k.Start(spec, users, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(k.Stop)
			reporter := k.(kernel.OptionalProxyReporter)

			// The same public socket works with authenticated headerless traffic.
			if addrs := nonLoopbackIPv4(t); len(addrs) > 0 {
				conn, err := openVLESSAt(t, net.JoinHostPort(addrs[0], strconv.Itoa(port)), publicID, target, nil)
				if err != nil {
					t.Fatalf("ordinary public listener: %v", err)
				}
				t.Cleanup(func() { conn.Close() })
				second, err := openVLESSWithPrefix(t, port, publicID, target, nil)
				if err != nil {
					t.Fatalf("legacy device limit rejected the same credential on another socket IP: %v", err)
				}
				second.Close()
				conn.Close()
			}
			for _, test := range []struct {
				name   string
				prefix []byte
			}{
				{name: "no header"},
				{name: "LOCAL ignores family and body", prefix: proxyV2NoSource(0x20, 0xff)},
				{name: "PROXY with UNSPEC", prefix: proxyV2NoSource(0x21, 0x00)},
			} {
				t.Run(test.name, func(t *testing.T) {
					before, _, _, err := k.GetUserTraffic(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					conn, err := openVLESSWithPrefix(t, port, id, target, test.prefix)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { conn.Close() })
					_, alive, _, err := k.GetUserTraffic(context.Background())
					if err != nil || !alive[1]["127.0.0.1"] || len(reporter.OptionalProxySources()) != 0 {
						t.Fatalf("wrong socket peer or a false claim: alive=%v claims=%v error=%v", alive, reporter.OptionalProxySources(), err)
					}
					conn.Close()
					// Echo delivery can precede the copy loop's final counter callback.
					for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
						traffic, _, _, err := k.GetUserTraffic(context.Background())
						if err != nil {
							t.Fatal(err)
						}
						if traffic[1][0]+traffic[1][1] > before[1][0]+before[1][1] {
							return
						}
					}
					t.Fatalf("authenticated traffic was not counted after connection close: before=%v", before[1])
				})
			}

			for _, ip := range []string{"0.0.0.0", "::"} {
				conn, err := openVLESS(t, port, id, ip, target, 2)
				if err != nil {
					t.Fatalf("valid PROXY v2 frame with unspecified source %s: %v", ip, err)
				}
				if len(reporter.OptionalProxySources()) != 0 {
					t.Fatalf("unspecified source %s was reported: %v", ip, reporter.OptionalProxySources())
				}
				conn.Close()
			}

			brokenHeader := append(append([]byte(nil), pp.SIGV2...), 0x21, 0x11, 0, 0)
			if conn, err := openVLESSWithPrefix(t, port, id, target, brokenHeader); err == nil {
				conn.Close()
				t.Fatal("accepted a PROXY v2 TCP frame with no address bytes")
			}
			truncatedHeader := append(append([]byte(nil), pp.SIGV2...), 0x21, 0x11, 0, 12, 198, 51)
			conn, err := net.DialTCP("tcp4", nil, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := conn.Write(truncatedHeader); err != nil {
				t.Fatal(err)
			}
			if err := conn.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			conn.SetReadDeadline(time.Now().Add(time.Second))
			if n, err := conn.Read(make([]byte, 1)); n != 0 || err == nil {
				t.Fatalf("truncated header got %d bytes, %v", n, err)
			} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				t.Fatal("receiver waited after a truncated header and EOF")
			}

			var claimedConnections []net.Conn
			for _, ip := range []string{"198.51.100.43", "2001:db8::43"} {
				conn, err := openVLESS(t, port, id, ip, target, 2)
				if err != nil {
					t.Fatalf("routing or device admission used the claimed address %s: %v", ip, err)
				}
				t.Cleanup(func() { conn.Close() })
				claimedConnections = append(claimedConnections, conn)
			}
			if kind == "xray" {
				muxConn, err := openVLESSMux(t, port, id, "198.51.100.43", target)
				if err != nil {
					t.Fatalf("optional PROXY with Xray mux: %v", err)
				}
				t.Cleanup(func() { muxConn.Close() })
				claimedConnections = append(claimedConnections, muxConn)
			}
			if conn, err := openVLESS(t, port, uuid.New(), "203.0.113.99", target, 2); err == nil {
				conn.Close()
				t.Fatal("PROXY v2 accepted invalid VLESS credentials")
			}
			if got := reporter.OptionalProxySources()[1]; !slices.Equal(got, []string{"198.51.100.43", "2001:db8::43"}) {
				t.Fatalf("unexpected authenticated source claims: %v", got)
			}
			_, alive, _, err := k.GetUserTraffic(context.Background())
			if err != nil || len(alive[1]) != 1 || !alive[1]["127.0.0.1"] {
				t.Fatalf("claimed addresses leaked into actual device IPs: %v, %v", alive, err)
			}
			for _, conn := range claimedConnections {
				conn.Close()
			}
			deadline := time.Now().Add(2 * time.Second)
			for len(reporter.OptionalProxySources()) != 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if got := reporter.OptionalProxySources(); len(got) != 0 {
				t.Fatalf("closed connections left stale source claims: %v", got)
			}

		})
	}
}

func testTCPEcho(t *testing.T) int {
	t.Helper()
	echo, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { echo.Close() })
	target := echo.Addr().(*net.TCPAddr).Port
	go func() {
		for {
			conn, err := echo.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				io.Copy(conn, conn)
			}(conn)
		}
	}()
	return target
}

func proxyV2NoSource(command, family byte) []byte {
	header := append([]byte(nil), pp.SIGV2...)
	return append(header, command, family, 0, 3, 1, 2, 3)
}

func nonLoopbackIPv4(t *testing.T) []string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	var addresses []string
	for _, addr := range addrs {
		ip, _, err := net.ParseCIDR(addr.String())
		if err == nil && ip.To4() != nil && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
			addresses = append(addresses, ip.String())
		}
	}
	return addresses
}

func TestOptionalProxyPreservesShadowsocksUDPBinding(t *testing.T) {
	addresses := nonLoopbackIPv4(t)
	if len(addresses) == 0 {
		t.Skip("need a non-loopback IPv4 address to check the UDP binding")
	}
	echo, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { echo.Close() })
	go func() {
		data := make([]byte, 512)
		for {
			n, addr, err := echo.ReadFromUDP(data)
			if err != nil {
				return
			}
			echo.WriteToUDP(data[:n], addr)
		}
	}()

	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			cfg := config.KernelConfig{Type: kind, DevicePolicyMode: "optional", ConfigDir: t.TempDir(), LogLevel: "error"}
			var k kernel.Kernel
			if kind == "singbox" {
				cfg.CustomRoute = []map[string]any{{"ip_cidr": []string{"127.0.0.1/32"}, "outbound": "direct"}}
				k = singbox.New(cfg)
			} else {
				cfg.CustomRoute = []map[string]any{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}
				k = xray.New(cfg)
			}
			port := freeTCPUDPPort(t)
			spec := &model.NodeSpec{Protocol: "shadowsocks", ListenIP: "0.0.0.0", ServerPort: port, Cipher: "aes-128-gcm"}
			password := uuid.NewString()
			if err := k.Start(spec, []model.UserSpec{{ID: 1, UUID: password}}, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(k.Stop)

			// Native UDP still accepts authenticated packets on the non-loopback interface.
			conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP(addresses[0]), Port: port})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })
			conn.SetDeadline(time.Now().Add(2 * time.Second))
			method, err := shadowsocks.CreateMethod(context.Background(), spec.Cipher, shadowsocks.MethodOptions{Password: password})
			if err != nil {
				t.Fatal(err)
			}
			packets := method.DialPacketConn(conn)
			if _, err := packets.WriteTo([]byte("ping"), echo.LocalAddr()); err != nil {
				t.Fatal(err)
			}
			data := make([]byte, 512)
			n, _, err := packets.ReadFrom(data)
			if err != nil || string(data[:n]) != "ping" {
				t.Fatalf("native UDP echo returned %q, %v", data[:n], err)
			}
		})
	}
}

func freeTCPUDPPort(t *testing.T) int {
	t.Helper()
	for range 40 {
		port := 20000 + rand.IntN(20000)
		udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: port})
		if err != nil {
			continue
		}
		tcp, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
		udp.Close()
		if err == nil {
			tcp.Close()
			return port
		}
	}
	t.Fatal("could not reserve a test port for both TCP and UDP")
	return 0
}

func TestOptionalProxyPreservesTCPHalfClose(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.SetDeadline(time.Now().Add(2 * time.Second))

	raw, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := client.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	conn, _, err := kernel.ReadOptionalProxy(raw)
	if err != nil {
		t.Fatal(err)
	}
	halfClose, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("buffered PROXY connection lacks CloseWrite required by REALITY")
	}
	if err := halfClose.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1)
	if _, err := client.Read(data); err != io.EOF {
		t.Fatalf("peer did not see write-side EOF: %v", err)
	}
	if _, err := io.ReadFull(conn, data); err != nil || data[0] != 1 {
		t.Fatalf("half-close lost buffered data or closed the read side: %v, %v", data, err)
	}
}

func TestOptionalSourcePolicyPrecedence(t *testing.T) {
	spec := &model.NodeSpec{Protocol: "vless", Network: "tcp", OptionalProxySource: true}
	for _, test := range []struct {
		name string
		cfg  config.KernelConfig
		want bool
	}{
		{name: "single node flag", want: true},
		{name: "compatible mode wins", cfg: config.KernelConfig{DevicePolicyMode: "compatible"}},
		{name: "machine discovery off wins", cfg: config.KernelConfig{DevicePolicyMode: "off", IgnoreNodeOptionalProxySource: true}},
		{name: "machine discovery optional", cfg: config.KernelConfig{DevicePolicyMode: "optional", IgnoreNodeOptionalProxySource: true}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := kernel.UsesOptionalProxy(test.cfg, spec); got != test.want {
				t.Fatalf("optional source = %t, want %t", got, test.want)
			}
		})
	}
}

func TestOptionalSingleNodeToggleKeepsListener(t *testing.T) {
	target := testTCPEcho(t)
	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			cfg := config.KernelConfig{Type: kind, LogLevel: "error", ConfigDir: t.TempDir()}
			var k kernel.Kernel
			if kind == "singbox" {
				cfg.CustomRoute = []map[string]any{{"ip_cidr": []string{"127.0.0.1/32"}, "outbound": "direct"}}
				k = singbox.New(cfg)
			} else {
				cfg.CustomRoute = []map[string]any{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}
				k = xray.New(cfg)
			}
			port := freePort(t)
			initial := model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", Network: "tcp", ServerPort: port}
			updated := initial
			updated.OptionalProxySource = true
			id := uuid.New()
			users := []model.UserSpec{{ID: 1, UUID: id.String()}}
			if err := k.Start(&initial, users, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(k.Stop)
			if err := k.Reload(&updated, users, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			claimed, err := openVLESS(t, port, id, "203.0.113.78", target, 2)
			if err != nil {
				t.Fatalf("active single-node flag did not accept a source claim: %v", err)
			}
			if got := k.(kernel.OptionalProxyReporter).OptionalProxySources()[1]; !slices.Equal(got, []string{"203.0.113.78"}) {
				t.Fatalf("active single-node flag did not report the claim: %v", got)
			}
			claimed.Close()
			if err := k.Reload(&initial, users, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			if conn, err := openVLESS(t, port, id, "203.0.113.78", target, 2); err == nil {
				conn.Close()
				t.Fatal("disabled single-node flag still recognized a source claim")
			}
			conn, err := openVLESS(t, port, id, "", target, 0)
			if err != nil {
				t.Fatal(err)
			}
			conn.Close()
		})
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	p := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return p
}
func openVLESS(t *testing.T, port int, uid uuid.UUID, source string, target int, proxy int) (net.Conn, error) {
	t.Helper()
	var prefix []byte
	if proxy > 0 {
		src := net.ParseIP(source)
		dst := net.ParseIP("127.0.0.1")
		if src.To4() == nil {
			dst = net.IPv6loopback
		}
		h := pp.HeaderProxyFromAddrs(byte(proxy), &net.TCPAddr{IP: src, Port: 12345}, &net.TCPAddr{IP: dst, Port: port})
		var err error
		prefix, err = h.Format()
		if err != nil {
			return nil, err
		}
	}
	return openVLESSWithPrefix(t, port, uid, target, prefix)
}

func openVLESSWithPrefix(t *testing.T, port int, uid uuid.UUID, target int, prefix []byte) (net.Conn, error) {
	t.Helper()
	return openVLESSAt(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), uid, target, prefix)
}

func openVLESSAt(t *testing.T, addr string, uid uuid.UUID, target int, prefix []byte) (net.Conn, error) {
	t.Helper()
	c, e := net.DialTimeout("tcp", addr, time.Second)
	if e != nil {
		return nil, e
	}
	c.SetDeadline(time.Now().Add(2 * time.Second))
	request := append(append([]byte(nil), prefix...), 0)
	request = append(request, uid[:]...)
	request = append(request, 0, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(target))
	request = append(request, 1, 127, 0, 0, 1)
	request = append(request, []byte("ping")...)
	if _, e = c.Write(request); e != nil {
		c.Close()
		return nil, e
	}
	response := make([]byte, 6)
	_, e = io.ReadFull(c, response)
	if e != nil {
		c.Close()
		return nil, e
	}
	if string(response[2:]) != "ping" {
		c.Close()
		return nil, fmt.Errorf("unexpected response %x", response)
	}
	return c, nil
}
