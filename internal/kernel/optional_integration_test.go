package kernel_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/devicelease"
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
)

func TestProxyDeviceLimitAcrossKernels(t *testing.T) {
	target := testTCPEcho(t)
	ticket := uuid.New()
	type leaseKey struct {
		credential string
		ip         string
	}
	var mu sync.Mutex
	active := map[string]leaseKey{}
	var acquires int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch struct{ Items []devicelease.Item }
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil || len(batch.Items) != 1 {
			t.Errorf("bad lease request: %v, %+v", err, batch.Items)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		item := batch.Items[0]
		query := r.URL.Query()
		nodeID, machineID := query.Get("node_id"), query.Get("machine_id")
		if r.Header.Get("X-Device-Policy") != "v5" || r.Header.Get("X-Device-Leases") != "v1" ||
			r.Method != http.MethodPost || query.Get("token") != "lease-token" ||
			!((nodeID == "41" && machineID == "7") || (nodeID == "42" && machineID == "")) ||
			item.UUID != ticket.String() || item.CredentialID != 14 || item.InstanceID == "" || item.LeaseID == "" {
			t.Errorf("wrong v5 API request: path=%s query=%v headers=%v item=%+v", r.URL.Path, query, r.Header, item)
			http.Error(w, "unexpected lease identity", http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		result := devicelease.Result{Allowed: true, TTL: 60}
		switch strings.TrimPrefix(r.URL.Path, "/api/v2/server/device-leases/") {
		case "acquire":
			acquires++
			key := leaseKey{item.UUID, item.IP}
			for _, occupied := range active {
				if occupied.credential == key.credential && occupied.ip != key.ip {
					result = devicelease.Result{Reason: "limit_reached"}
					break
				}
			}
			if result.Allowed {
				active[item.LeaseID] = key
			}
		case "renew":
			_, result.Allowed = active[item.LeaseID]
		case "release":
			delete(active, item.LeaseID)
		default:
			t.Errorf("unexpected lease operation: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"results": []devicelease.Result{result}})
	}))
	t.Cleanup(server.Close)

	ports := make([]int, 2)
	kernels := make([]kernel.Kernel, 2)
	for i, kind := range []string{"singbox", "xray"} {
		port := freePort(t)
		spec := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "0.0.0.0", ServerPort: port}
		client := &devicelease.Client{URL: server.URL, Token: "lease-token", NodeID: 41 + i, ProxyDeviceLimit: true}
		cfg := config.KernelConfig{Type: kind, LogLevel: "error", ConfigDir: t.TempDir()}
		if kind == "singbox" {
			client.MachineID = 7
			cfg.DevicePolicyMode = "proxy_limit"
			cfg.IgnoreNodeOptionalProxySource = true
			cfg.CustomRoute = []map[string]any{
				{"source_ip_cidr": []string{"198.51.100.0/24", "2001:db8::/32"}, "outbound": "block"},
				{"ip_cidr": []string{"127.0.0.1/32"}, "outbound": "direct"},
			}
		} else {
			spec.ProxyDeviceLimit = true
			cfg.CustomRoute = []map[string]any{
				{"type": "field", "sourceIP": []string{"198.51.100.0/24", "2001:db8::/32"}, "outboundTag": "block"},
				{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"},
			}
		}
		cfg.ProxyDeviceLeaseManager = devicelease.New(client)
		t.Cleanup(cfg.ProxyDeviceLeaseManager.Close)
		if kind == "singbox" {
			kernels[i] = singbox.New(cfg)
		} else {
			kernels[i] = xray.New(cfg)
		}
		ports[i] = port
		// The panel sends zero here. The simulated authority still enforces N=1.
		if err := kernels[i].Start(spec, []model.UserSpec{{ID: 14, UUID: ticket.String()}}, kernel.TLSCert{}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(kernels[i].Stop)
	}
	open := func(node int, ip string) net.Conn {
		t.Helper()
		conn, err := openVLESS(t, ports[node], ticket, ip, target, 2)
		if err != nil {
			t.Fatalf("node %d, source %s: %v", node+1, ip, err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	checkCalls := func(wantAcquires, wantActive int) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if acquires != wantAcquires || len(active) != wantActive {
			t.Fatalf("acquired %d, active leases %v, want %d and %d", acquires, active, wantAcquires, wantActive)
		}
	}
	waitActive := func(wantActive int) {
		t.Helper()
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			mu.Lock()
			count := len(active)
			mu.Unlock()
			if count == wantActive {
				return
			}
		}
		t.Fatalf("did not reach %d active leases", wantActive)
	}

	first := open(0, "198.51.100.14")
	repeated := open(0, "198.51.100.14")
	sameAtOtherNode := open(1, "198.51.100.14")
	muxConn, err := openVLESSMux(t, ports[1], ticket, "198.51.100.14", target)
	if err != nil {
		t.Fatalf("already admitted source could not open two Xray mux streams: %v", err)
	}
	t.Cleanup(func() { muxConn.Close() })
	checkCalls(2, 2)
	if conn, err := openVLESSMux(t, ports[1], ticket, "2001:db8::14", target); err == nil {
		conn.Close()
		t.Fatal("a different IP was admitted at N=1")
	}
	checkCalls(3, 2)
	var noSource []net.Conn
	for i := range ports {
		for _, prefix := range [][]byte{nil, proxyV2NoSource(0x20, 0xff), proxyV2NoSource(0x21, 0x00)} {
			conn, err := openVLESSWithPrefix(t, ports[i], ticket, target, prefix)
			if err != nil {
				t.Fatalf("node %d rejected a valid credential without a source: %v", i+1, err)
			}
			t.Cleanup(func() { conn.Close() })
			noSource = append(noSource, conn)
		}
		for _, ip := range []string{"0.0.0.0", "::"} {
			noSource = append(noSource, open(i, ip))
		}
		if conn, err := openVLESS(t, ports[i], uuid.New(), "198.51.100.99", target, 2); err == nil {
			conn.Close()
			t.Fatal("invalid credentials reached admission")
		}
		if got := kernels[i].(kernel.ProxyDeviceReporter).ProxyDeviceIPs()[14]; !slices.Equal(got, []string{"198.51.100.14"}) {
			t.Fatalf("node %d device IPs: %v", i+1, got)
		}
		traffic, _, count, err := kernels[i].GetUserTraffic(context.Background())
		if err != nil || traffic[14][0]+traffic[14][1] == 0 || count < 6 {
			t.Fatalf("node %d lost connection or traffic accounting: %v, count=%d, %v", i+1, traffic, count, err)
		}
	}
	checkCalls(3, 2)
	first.Close()
	checkCalls(3, 2)
	repeated.Close()
	waitActive(1)
	sameAtOtherNode.Close()
	muxConn.Close()
	waitActive(0)
	for i, k := range kernels {
		if got := k.(kernel.ProxyDeviceReporter).ProxyDeviceIPs(); len(got) != 0 {
			t.Fatalf("node %d retained devices with only no-source connections: %v", i+1, got)
		}
	}
	open(1, "2001:db8::14")
	checkCalls(4, 1)
	for _, conn := range noSource {
		conn.Close()
	}
}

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

func TestOptionalProxyRealKernels(t *testing.T) {
	target := testTCPEcho(t)

	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			id, publicID := uuid.New(), uuid.New()
			users := []model.UserSpec{{ID: 1, UUID: id.String(), DeviceLimit: 1}, {ID: 2, UUID: publicID.String()}}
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
			k.SetDeviceLimitFunc(func(string) (int, bool) { return 1, true })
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
					conn, err := openVLESSWithPrefix(t, port, id, target, test.prefix)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { conn.Close() })
					traffic, alive, _, err := k.GetUserTraffic(context.Background())
					if err != nil || !alive[1]["127.0.0.1"] || len(reporter.OptionalProxySources()) != 0 {
						t.Fatalf("wrong socket peer or a false claim: alive=%v claims=%v error=%v", alive, reporter.OptionalProxySources(), err)
					}
					if traffic[1][0]+traffic[1][1] == 0 {
						t.Fatalf("authenticated traffic was not counted: %v", traffic)
					}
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
		{name: "strict mode wins", cfg: config.KernelConfig{DevicePolicyMode: "strict"}},
		{name: "compatible mode wins", cfg: config.KernelConfig{DevicePolicyMode: "compatible"}},
		{name: "legacy strict flag wins", cfg: config.KernelConfig{StrictDeviceLeases: true}},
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
			cfg.ProxyDeviceLeaseManager = devicelease.New(&authority{ttl: 60})
			t.Cleanup(cfg.ProxyDeviceLeaseManager.Close)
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
			limited := updated
			limited.ProxyDeviceLimit = true
			if err := k.Reload(&limited, users, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			admitted, err := openVLESS(t, port, id, "203.0.113.78", target, 2)
			if err != nil {
				t.Fatalf("switch to proxy_device_limit: %v", err)
			}
			t.Cleanup(func() { admitted.Close() })
			if got := k.(kernel.ProxyDeviceReporter).ProxyDeviceIPs()[1]; !slices.Equal(got, []string{"203.0.113.78"}) {
				t.Fatalf("v5 single-node flag was not applied on the same port: %v", got)
			}
			admitted.Close()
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
