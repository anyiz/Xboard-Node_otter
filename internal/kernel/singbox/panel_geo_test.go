package singbox

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/route/rule"
	"github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
	"golang.org/x/net/proxy"
)

func TestPanelCNReload(t *testing.T) {
	// Both independent nodes share this directory and use only local DNS.
	dir := t.TempDir()
	file := filepath.Join(dir, "custom.json")
	if err := os.WriteFile(file, []byte(`{
		"dns":{"servers":[{"type":"hosts","predefined":{
			"mixed.test":["8.8.8.8","223.5.5.5"],"foreign.test":"8.8.8.8"
		}}]},
		"route":{"rule_set":[{"type":"inline","tag":"exempt","rules":[{"domain":"allow.baidu.com"}]}],
			"rules":[{"rule_set":"exempt","outbound":"direct"}]}
	}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := config.KernelConfig{LogLevel: "error", ConfigDir: dir, CustomConfig: file}
	plain := model.NodeSpec{Protocol: "socks"}
	block := plain
	block.Routes = []model.RouteRule{{Action: "block", Match: []string{"geoip:cn", " Geosite:CN ", "geoip:cn", "*.legacy.test", "192.0.2.0/24"}}}
	start := func(spec *model.NodeSpec) *SingBox {
		s := New(cfg)
		if err := s.Start(spec, nil, kernel.TLSCert{}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Stop)
		return s
	}
	cold, hot := start(&block), start(&plain)
	im := service.FromContext[adapter.InboundManager](hot.ctx)
	first, ok := im.Get("socks-in")
	if !ok {
		t.Fatal("missing listener")
	}
	reload := func(spec *model.NodeSpec) {
		if err := hot.Reload(spec, nil, kernel.TLSCert{}); err != nil {
			t.Fatal(err)
		}
		if next, _ := im.Get("socks-in"); next != first {
			t.Fatal("listener replaced")
		}
	}
	check := func(s *SingBox, dest string, rejected bool) {
		t.Helper()
		r := service.FromContext[adapter.Router](s.ctx)
		for _, network := range []string{"tcp", "udp"} {
			_, err := r.PreMatch(adapter.InboundContext{Network: network, Source: metadata.ParseSocksaddrHostPort("223.5.5.5", 1234), Destination: metadata.ParseSocksaddrHostPort(dest, 443)}, nil, time.Second, false)
			if (rejected && !rule.IsRejected(err)) || (!rejected && err != nil) {
				t.Fatalf("%s %s wanted reject=%v, got %v", network, dest, rejected, err)
			}
		}
	}
	check(hot, "223.5.5.5", false)
	single := plain
	single.Routes = []model.RouteRule{{Action: "block", Match: []string{"geosite:cn"}}}
	reload(&single)
	check(hot, "www.baidu.com", true)
	check(hot, "223.5.5.5", false)
	onlyIP := plain
	onlyIP.Routes = []model.RouteRule{{Action: "block", Match: []string{"geoip:cn"}}}
	reload(&onlyIP)
	check(hot, "mixed.test", true)
	reload(&block)
	for _, s := range []*SingBox{cold, hot} {
		for _, dest := range []string{"www.baidu.com", "223.5.5.5", "2400:3200::1", "mixed.test"} {
			check(s, dest, true)
		}
		for _, dest := range []string{"allow.baidu.com", "foreign.test", "8.8.8.8", "2001:4860:4860::8888"} {
			check(s, dest, false)
		}
	}
	invalid := plain
	invalid.CustomRoutes = []map[string]any{{"rule_set": "missing", "action": "reject"}}
	if err := hot.Reload(&invalid, nil, kernel.TLSCert{}); err == nil {
		t.Fatal("invalid set accepted")
	}
	check(hot, "223.5.5.5", true)

	r := service.FromContext[adapter.Router](hot.ctx)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = r.PreMatch(adapter.InboundContext{Network: "tcp", Destination: metadata.ParseSocksaddrHostPort("8.8.8.8", 443)}, nil, time.Second, false)
		}
	}()
	defer func() { close(stop); <-done }()
	for i := 0; i < 4; i++ {
		reload(&plain)
		check(hot, "223.5.5.5", false)
		check(cold, "223.5.5.5", true)
		reload(&block)
		check(hot, "223.5.5.5", true)
	}
}

func TestPanelCNLiveTCP(t *testing.T) {
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	echo := listen()
	go func() {
		for {
			c, err := echo.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	// The same destination resolves to the local echo server throughout.
	dir := t.TempDir()
	file := filepath.Join(dir, "dns.json")
	if err := os.WriteFile(file, []byte(`{"dns":{"servers":[{"type":"hosts","predefined":{"www.baidu.com":"127.0.0.1"}}]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	port := listen()
	addr := port.Addr().String()
	n := model.NodeSpec{Protocol: "socks", ServerPort: port.Addr().(*net.TCPAddr).Port}
	port.Close()
	s := New(config.KernelConfig{LogLevel: "error", ConfigDir: dir, CustomConfig: file})
	users := []model.UserSpec{{ID: 1, UUID: "test-user"}}
	if err := s.Start(&n, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	d, err := proxy.SOCKS5("tcp", addr, &proxy.Auth{User: "test-user", Password: "test-user"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dst := net.JoinHostPort("www.baidu.com", strconv.Itoa(echo.Addr().(*net.TCPAddr).Port))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dial := func() (net.Conn, error) { return d.(proxy.ContextDialer).DialContext(ctx, "tcp", dst) }
	c, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ping := func(c net.Conn) bool {
		c.SetDeadline(time.Now().Add(time.Second))
		if _, err := c.Write([]byte{42}); err != nil {
			return false
		}
		var b [1]byte
		_, err := io.ReadFull(c, b[:])
		return err == nil && b[0] == 42
	}
	if !ping(c) {
		t.Fatal("baseline failed")
	}
	block := n
	block.Routes = []model.RouteRule{{Action: "block", Match: []string{"geoip:cn", "geosite:cn"}}}
	if err := s.Reload(&block, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	if !ping(c) {
		t.Fatal("existing stream interrupted")
	}
	if fresh, err := dial(); err == nil {
		defer fresh.Close()
		if ping(fresh) {
			t.Fatal("new blocked stream reached target")
		}
	}
	if err := s.Reload(&n, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	fresh, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if !ping(fresh) {
		t.Fatal("rule removal failed")
	}
}
