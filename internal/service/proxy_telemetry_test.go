package service

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/google/uuid"
	pp "github.com/pires/go-proxyproto"
)

func TestProxyTelemetrySurvivesPanelOutage(t *testing.T) {
	for _, core := range []string{"singbox", "xray"} {
		t.Run(core, func(t *testing.T) {
			ticket := uuid.New()
			echo := testListener(t)
			go func() {
				for {
					conn, err := echo.Accept()
					if err != nil {
						return
					}
					go func() {
						defer conn.Close()
						io.Copy(conn, conn)
					}()
				}
			}()
			target := echo.Addr().(*net.TCPAddr).Port
			listener := testListener(t)
			port := listener.Addr().(*net.TCPAddr).Port
			listener.Close()

			var outage atomic.Bool
			var leaseRequests atomic.Int32
			reportStarted := make(chan struct{}, 1)
			unblock := make(chan struct{})
			releaseReport := sync.OnceFunc(func() { close(unblock) })
			type report struct {
				Traffic map[string][2]int64 `json:"traffic"`
				Metrics struct {
					Sources map[string][]string `json:"optional_proxy_sources"`
					Active  bool                `json:"optional_proxy_source_active"`
					Limit   bool                `json:"proxy_device_limit_active"`
				} `json:"metrics"`
			}
			reports := make(chan report, 4)
			panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.Contains(r.URL.Path, "/device-leases/") {
					leaseRequests.Add(1)
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				switch r.URL.Path {
				case "/api/v2/server/handshake":
					io.WriteString(w, `{"websocket":{"enabled":false}}`)
				case "/api/v1/server/UniProxy/config":
					json.NewEncoder(w).Encode(map[string]any{
						"protocol": "vless", "network": "tcp", "server_port": port,
						"strict_device_leases": true, "proxy_device_limit": true,
						"custom_route_rules": []map[string]any{{
							"match":  map[string]any{"ip_cidrs": []string{"127.0.0.1/32"}},
							"action": map[string]string{"type": "direct"},
						}},
					})
				case "/api/v1/server/UniProxy/user":
					if !outage.Load() {
						json.NewEncoder(w).Encode(map[string]any{"users": []map[string]any{{
							"id": 14, "uuid": ticket.String(), "device_limit": 1,
						}}})
					}
				case "/api/v2/server/report":
					if outage.Load() {
						reportStarted <- struct{}{}
						<-unblock
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						conn.Close()
						return
					}
					var snapshot report
					if err := json.NewDecoder(r.Body).Decode(&snapshot); err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					reports <- snapshot
					// An empty 200 is a valid acknowledgement for reports.
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(panel.Close)
			t.Cleanup(releaseReport)

			s := New(&config.Config{
				Panel:  config.PanelConfig{URL: panel.URL, Token: "test-only", NodeID: 1},
				Kernel: config.KernelConfig{Type: core, ConfigDir: t.TempDir(), LogLevel: "error"},
			})
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			if err := s.initialSetup(ctx); err != nil || !s.kernel.IsRunning() {
				t.Fatalf("failed to start with the local credential snapshot: %v", err)
			}
			t.Cleanup(s.kernel.Stop)

			first := connectProxyTelemetry(t, ticket, port, target, "198.51.100.1")
			outage.Store(true)
			s.trackAndEnforce(ctx)
			s.pushReportAsync()
			select {
			case <-reportStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("the asynchronous report did not reach the slow panel")
			}
			s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncDevices, DeviceUsers: map[int][]string{14: {"192.0.2.9"}}})
			second := connectProxyTelemetry(t, ticket, port, target, "198.51.100.2")
			direct := connectProxyTelemetry(t, ticket, port, target, "")
			s.pullViaAPIAsync(ctx)
			waitForProxyTelemetry(t, func() bool { return !s.pullActive.Load() })
			select {
			case result := <-s.pullResults:
				t.Fatalf("an empty HTTP user response was applied: %+v", result)
			default:
			}
			checkProxyEcho(t, first, "still connected")
			checkProxyEcho(t, direct, "direct still connected")

			releaseReport()
			waitForProxyTelemetry(t, func() bool { return !s.pushActive.Load() })
			outage.Store(false)
			checkProxyEcho(t, second, "survived report failure")
			s.trackAndEnforce(ctx)

			s.pushReportAsync() // consume the retry backoff tick
			nextReport := func() report {
				t.Helper()
				s.pushReportAsync()
				var snapshot report
				select {
				case snapshot = <-reports:
				case <-time.After(2 * time.Second):
					t.Fatal("report did not recover")
				}
				waitForProxyTelemetry(t, func() bool { return !s.pushActive.Load() })
				return snapshot
			}
			for index := range 2 {
				snapshot := nextReport()
				if !snapshot.Metrics.Active || snapshot.Metrics.Limit ||
					!slices.Equal(snapshot.Metrics.Sources["14"], []string{"198.51.100.1", "198.51.100.2"}) {
					t.Fatalf("expected a full source snapshot after recovery: %+v", snapshot)
				}
				if traffic := snapshot.Traffic["14"]; index == 0 && (traffic[0] == 0 || traffic[1] == 0) {
					t.Fatalf("buffered traffic was lost during report failure: %+v", snapshot)
				}
			}

			first.Close()
			second.Close()
			reportsSources := s.kernel.(kernel.OptionalProxyReporter)
			waitForProxyTelemetry(t, func() bool { return len(reportsSources.OptionalProxySources()) == 0 })
			if snapshot := nextReport(); snapshot.Metrics.Sources == nil || len(snapshot.Metrics.Sources) != 0 {
				t.Fatalf("the last relayed disconnect must produce an empty source object: %+v", snapshot)
			}
			checkProxyEcho(t, direct, "survived empty HTTP acknowledgements")
			if count := leaseRequests.Load(); count != 0 {
				t.Fatalf("sent %d device lease requests", count)
			}
		})
	}
}

func testListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

func connectProxyTelemetry(t *testing.T, ticket uuid.UUID, port, target int, ip string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	var request []byte
	if ip != "" {
		header := pp.HeaderProxyFromAddrs(2,
			net.TCPAddrFromAddrPort(netip.AddrPortFrom(netip.MustParseAddr(ip), 50331)),
			&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
		request, err = header.Format()
		if err != nil {
			t.Fatal(err)
		}
	}
	request = append(request, 0)
	request = append(request, ticket[:]...)
	request = append(request, 0, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(target))
	request = append(request, 1, 127, 0, 0, 1)
	if _, err := conn.Write(append(request, "ping"...)); err != nil {
		t.Fatal(err)
	}
	var response [6]byte
	if _, err := io.ReadFull(conn, response[:]); err != nil || string(response[2:]) != "ping" {
		t.Fatalf("authenticated connection failed with source %q: %x, %v", ip, response, err)
	}
	return conn
}

func checkProxyEcho(t *testing.T, conn net.Conn, message string) {
	t.Helper()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(conn, message); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, len(message))
	if _, err := io.ReadFull(conn, data); err != nil || string(data) != message {
		t.Fatalf("active TCP session stopped passing payload: %q, %v", data, err)
	}
}

func waitForProxyTelemetry(t *testing.T, ready func() bool) {
	t.Helper()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ready() {
			return
		}
	}
	t.Fatal("timed out waiting for proxy telemetry")
}
