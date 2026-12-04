package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/monitor"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/cedar2025/xboard-node/internal/routelib"
	"github.com/google/uuid"
	r "github.com/xtls/xray-core/app/router"
	"google.golang.org/protobuf/proto"
)

func testLibrary(t *testing.T) (string, []byte) {
	t.Helper()
	dir := os.Getenv("OTTER_ROUTE_LIBRARY_DIR")
	if dir == "" {
		dir = t.TempDir()
		files := map[string]proto.Message{
			"geoip": &r.GeoIPList{Entry: []*r.GeoIP{{CountryCode: "CN", Cidr: []*r.CIDR{{Ip: []byte{223, 5, 5, 5}, Prefix: 32}}}}},
			"geosite": &r.GeoSiteList{Entry: []*r.GeoSite{{CountryCode: "APPLE", Domain: []*r.Domain{
				{Type: r.Domain_Domain, Value: "apple.com.cn", Attribute: []*r.Domain_Attribute{{Key: "cn"}}},
				{Type: r.Domain_Domain, Value: "apple.com"},
			}}}},
		}
		m := routelib.Manifest{Version: "fixture", Files: map[string]routelib.File{}, Tags: map[string][]string{"geoip": {"cn"}, "geosite": {"apple", "apple@cn"}}}
		for k, msg := range files {
			b, err := proto.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			m.Files[k] = routelib.File{Path: k + ".dat", SHA256: fmt.Sprintf("%x", sha256.Sum256(b))}
			if err = os.WriteFile(filepath.Join(dir, k+".dat"), b, 0600); err != nil {
				t.Fatal(err)
			}
		}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "manifest.json"), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	return dir, b
}

func TestRouteLibraryRealKernels(t *testing.T) {
	dir, manifest := testLibrary(t)
	for _, name := range []string{"singbox", "xray"} {
		t.Run(name, func(t *testing.T) {
			dl := httptest.NewServer(http.FileServer(http.Dir(dir)))
			defer dl.Close()
			var m routelib.Manifest
			if err := json.Unmarshal(manifest, &m); err != nil {
				t.Fatal(err)
			}
			ref := panel.RouteLibrary{Version: m.Version, ManifestURL: dl.URL + "/manifest.json", ManifestSHA256: fmt.Sprintf("%x", sha256.Sum256(manifest)), Revision: "revision-1"}
			// A successful direct route terminates at an offline CONNECT echo server.
			var outboundHost atomic.Value
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "CONNECT" {
					http.Error(w, "expected CONNECT", 400)
					return
				}
				outboundHost.Store(r.Host)
				conn, rw, err := w.(http.Hijacker).Hijack()
				if err != nil {
					return
				}
				defer conn.Close()
				fmt.Fprint(rw, "HTTP/1.1 200 Connection Established\r\n\r\n")
				rw.Flush()
				io.Copy(conn, rw.Reader)
			}))
			defer up.Close()
			port := up.Listener.Addr().(*net.TCPAddr).Port
			cache := t.TempDir()
			cfg := config.KernelConfig{Type: name, ConfigDir: cache, LogLevel: "error", CustomConfig: filepath.Join(cache, "dns.json")}
			hosts := map[string]any{"mixed.test": []string{"8.8.8.8", "223.5.5.5"}, "foreign.test": "8.8.8.8", "apple.com": "8.8.8.8"}
			dns := map[string]any{"servers": []any{map[string]any{"type": "hosts", "predefined": hosts}}}
			out := map[string]any{"tag": "direct", "type": "http", "server": "127.0.0.1", "server_port": port}
			if name == "xray" {
				dns = map[string]any{"hosts": hosts}
				out = map[string]any{"tag": "direct", "protocol": "http", "settings": map[string]any{"servers": []any{map[string]any{"address": "127.0.0.1", "port": port}}}}
			}
			cfg.CustomOutbound = []map[string]any{out}
			b, err := json.Marshal(map[string]any{"dns": dns})
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(cfg.CustomConfig, b, 0600); err != nil {
				t.Fatal(err)
			}
			s := New(&config.Config{Kernel: cfg})
			l := testListener(t)
			addr := l.Addr().String()
			l.Close()
			_, strPort, _ := net.SplitHostPort(addr)
			listenPort, _ := strconv.Atoi(strPort)
			raw := panel.NodeConfig{Protocol: "vless", Network: "tcp", ServerPort: listenPort, RouteLibrary: &ref, Routes: []panel.RouteRule{
				{ID: 1, Action: "direct", Match: []string{"geosite:apple@cn", "allowed.blocked.test"}},
				{ID: 2, Action: "block", Match: []string{"geosite:apple", "geoip:cn", "*.blocked.test", "192.0.2.77", "203.0.113.0/24", "2001:db8::123"}},
			}}
			n := model.NodeSpecFromPanel(&raw)
			ticket := uuid.New()
			users := []model.UserSpec{{ID: 1, UUID: ticket.String()}}
			s.lastConfig = n
			s.updateUserState(users)
			if !s.startKernel(n, users) {
				t.Fatal("start")
			}
			defer s.kernel.Stop()
			check := func(host string, allow bool) {
				t.Helper()
				conn, err := net.DialTimeout("tcp", addr, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(2 * time.Second))
				request := append([]byte{0}, ticket[:]...)
				request = append(request, 0, 1, 1, 187)
				if ip := net.ParseIP(host); ip == nil {
					request = append(request, 2, byte(len(host)))
					request = append(request, host...)
				} else if ip.To4() != nil {
					request = append(request, 1)
					request = append(request, ip.To4()...)
				} else {
					request = append(request, 3)
					request = append(request, ip.To16()...)
				}
				if _, err = conn.Write(append(request, 'x')); err != nil {
					t.Fatal(err)
				}
				var reply [3]byte
				_, err = io.ReadFull(conn, reply[:])
				echoed := err == nil && reply == [3]byte{0, 0, 'x'}
				if echoed != allow {
					t.Fatalf("%s: echoed=%v want %v, err=%v", host, echoed, allow, err)
				}
			}
			metrics := func(status, revision string) {
				t.Helper()
				v := s.buildMetrics(monitor.Status{})
				if v["route_library_status"] != status || v["route_library_revision"] != revision || v["route_library_kernel"] != name {
					t.Fatalf("status=%v rev=%v kernel=%v error=%v", v["route_library_status"], v["route_library_revision"], v["route_library_kernel"], v["route_library_error"])
				}
			}
			metrics("applied", "revision-1")
			for _, host := range []string{"allowed.blocked.test", "apple.com.cn", "8.8.8.8", "foreign.test"} {
				check(host, true)
			}
			if name == "xray" && outboundHost.Load() != "8.8.8.8:443" {
				t.Fatalf("unverified outbound target %v", outboundHost.Load())
			}
			for _, host := range []string{"apple.com", "x.blocked.test", "223.5.5.5", "192.0.2.77", "203.0.113.9", "2001:db8::123", "mixed.test"} {
				check(host, false)
			}
			updated := raw
			ref2 := ref
			ref2.Revision = "revision-2"
			updated.RouteLibrary = &ref2
			updated.Routes = []panel.RouteRule{{ID: 3, Action: "block", Match: []string{"geosite:apple@cn", "192.0.2.88"}}}
			sync := func(raw panel.NodeConfig) {
				s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, Config: model.NodeSpecFromPanel(&raw)})
			}
			dl.Close() // recompile from digest-verified disk cache
			sync(updated)
			metrics("applied", "revision-2")
			check("apple.com.cn", false)
			check("192.0.2.88", false)
			check("apple.com", true)
			check("192.0.2.77", true)
			bad := updated
			bad.Routes = []panel.RouteRule{{ID: 4, Action: "direct", Match: []string{"geoip:not-in-this-release"}}}
			sync(bad)
			metrics("error", "revision-2")
			check("192.0.2.88", false)
			check("192.0.2.77", true)
			corrupt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/manifest.json" {
					other := routelib.Manifest{Version: m.Version, Files: map[string]routelib.File{"geoip": {Path: "geoip.dat", SHA256: strings.Repeat("a", 64)}, "geosite": m.Files["geosite"]}, Tags: m.Tags}
					json.NewEncoder(w).Encode(other)
				} else {
					io.WriteString(w, "wrong DAT")
				}
			}))
			defer corrupt.Close()
			resp, err := http.Get(corrupt.URL + "/manifest.json")
			if err != nil {
				t.Fatal(err)
			}
			corruptManifest, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			badChecksum := ref2
			badChecksum.ManifestURL = corrupt.URL + "/manifest.json"
			badChecksum.ManifestSHA256 = fmt.Sprintf("%x", sha256.Sum256(corruptManifest))
			bad.RouteLibrary = &badChecksum
			sync(bad)
			metrics("error", "revision-2")
			if !strings.Contains(s.routeError, "SHA-256 mismatch") {
				t.Fatalf("expected digest rejection: %s", s.routeError)
			}
			check("192.0.2.88", false)
			broken := ref2
			broken.ManifestSHA256 = strings.Repeat("0", 64)
			bad.RouteLibrary = &broken
			sync(bad)
			metrics("error", "revision-2")
			check("192.0.2.88", false)
			s.kernel.Stop()
			restart := New(&config.Config{Kernel: cfg})
			badSpec := model.NodeSpecFromPanel(&bad)
			restart.updateUserState(users)
			if restart.startKernel(badSpec, users) || !restart.restoreRoutes(badSpec, users) {
				t.Fatal("cold last-good recovery")
			}
			defer restart.kernel.Stop()
			check("192.0.2.88", false)
			check("192.0.2.77", true)

			sourceDat, err := os.ReadFile(filepath.Join(dir, m.Files["geosite"].Path))
			if err != nil {
				t.Fatal(err)
			}
			additional, err := proto.Marshal(&r.GeoSiteList{Entry: []*r.GeoSite{{
				CountryCode: "OTTER-PREFETCH-TEST",
				Domain:      []*r.Domain{{Type: r.Domain_Domain, Value: "new-route.test"}},
			}}})
			if err != nil {
				t.Fatal(err)
			}
			nextDat := append(sourceDat, additional...)
			nextManifest := m
			nextManifest.Version = "prefetch"
			nextManifest.Files = map[string]routelib.File{
				"geoip":   m.Files["geoip"],
				"geosite": {Path: "geosite.dat", SHA256: fmt.Sprintf("%x", sha256.Sum256(nextDat))},
			}
			nextManifest.Tags = map[string][]string{
				"geoip":   m.Tags["geoip"],
				"geosite": append(append([]string(nil), m.Tags["geosite"]...), "otter-prefetch-test"),
			}
			manifestBytes, err := json.Marshal(nextManifest)
			if err != nil {
				t.Fatal(err)
			}
			started, unblock := make(chan struct{}, 1), make(chan struct{})
			fileHandler := http.FileServer(http.Dir(dir))
			slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/manifest.json":
					w.Write(manifestBytes)
				case "/geosite.dat":
					w.Write(nextDat[:1])
					w.(http.Flusher).Flush()
					started <- struct{}{}
					select {
					case <-unblock:
						w.Write(nextDat[1:])
					case <-req.Context().Done():
					}
				default:
					fileHandler.ServeHTTP(w, req)
				}
			}))
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer func() {
				cancel()
				slowServer.Close()
			}()
			restart.routeDownloads = make(chan routeDownloadResult)
			next := updated
			next.RouteLibrary = &panel.RouteLibrary{
				Version: nextManifest.Version, ManifestURL: slowServer.URL + "/manifest.json",
				ManifestSHA256: fmt.Sprintf("%x", sha256.Sum256(manifestBytes)), Revision: "revision-3",
			}
			next.Routes = []panel.RouteRule{{ID: 5, Action: "block", Match: []string{"geosite:otter-prefetch-test", "192.0.2.77"}}}
			restart.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: model.NodeSpecFromPanel(&next)})
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("async route download did not start")
			}
			// Read the previous applied revision and pass requests through the old router
			// while the new DAT response body is still blocked.
			if actual := restart.buildMetrics(monitor.Status{})["route_library_revision"]; actual != "revision-2" {
				t.Fatalf("premature applied revision: %v", actual)
			}
			check("192.0.2.88", false)
			check("192.0.2.77", true)
			close(unblock)
			select {
			case result := <-restart.routeDownloads:
				if result.err != nil {
					t.Fatal(result.err)
				}
				restart.finishRouteDownload(ctx, result)
			case <-ctx.Done():
				t.Fatal("download did not complete")
			}
			if actual := restart.buildMetrics(monitor.Status{})["route_library_revision"]; actual != "revision-3" {
				t.Fatalf("verified route revision not applied: %v", actual)
			}
			check("192.0.2.88", true)
			check("192.0.2.77", false)
			// Switch the same running sockets to a cached manual revision.
			manual := *next.RouteLibrary
			manual.Manual, manual.ManualUpdateID, manual.Revision = true, uuid.NewString(), "revision-4"
			next.RouteLibrary = &manual
			next.Routes = []panel.RouteRule{{ID: 6, Action: "block", Match: []string{"geosite:otter-prefetch-test", "192.0.2.99"}}}
			restart.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: model.NodeSpecFromPanel(&next)})
			select {
			case result := <-restart.routeDownloads:
				restart.finishRouteDownload(ctx, result)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			check("192.0.2.77", true)
			check("192.0.2.99", false)
			invalid := manual
			invalid.Revision = "revision-5"
			invalid.ManualUpdateID = uuid.NewString()
			next.RouteLibrary = &invalid
			next.Routes = []panel.RouteRule{{ID: 7, Action: "block", Match: []string{"geoip:not-in-this-release"}}}
			restart.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: model.NodeSpecFromPanel(&next)})
			select {
			case result := <-restart.routeDownloads:
				restart.finishRouteDownload(ctx, result)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			report := restart.buildMetrics(monitor.Status{})
			if report["route_library_status"] != "error" || report["route_library_revision"] != "revision-4" || report["route_library_update_id"] != invalid.ManualUpdateID {
				t.Fatalf("invalid rule acknowledgement: %v", report)
			}
			check("192.0.2.77", true)
			check("192.0.2.99", false)
		})
	}
}
