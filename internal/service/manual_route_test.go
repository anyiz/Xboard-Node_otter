package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/monitor"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/cedar2025/xboard-node/internal/routelib"
	"github.com/google/uuid"
)

type manualBootstrap struct {
	controlplane.ControlPlane
	initial controlplane.Bootstrap
}

func (p manualBootstrap) Initial(context.Context, func() map[string]interface{}, chan<- controlplane.Event, chan<- controlplane.StatusChange) (controlplane.Bootstrap, error) {
	return p.initial, nil
}
func (p manualBootstrap) Metrics() controlplane.APIMetrics { return controlplane.APIMetrics{} }

func TestManualRouteRollout(t *testing.T) {
	dir, data := testLibrary(t)
	var manifest routelib.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var mu sync.Mutex
	counts := map[string]int{}
	corrupt := true
	fs := http.FileServer(http.Dir(dir))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		counts[r.URL.Path]++
		bad := corrupt && r.URL.Path == "/geoip.dat"
		mu.Unlock()
		if bad {
			fmt.Fprint(w, "damaged")
			return
		}
		fs.ServeHTTP(w, r)
	}))
	defer srv.Close()
	requests := func(m, s, i int) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if counts["/manifest.json"] != m || counts["/geosite.dat"] != s || counts["/geoip.dat"] != i {
			t.Fatalf("requests=%v want %d/%d/%d", counts, m, s, i)
		}
	}
	root := t.TempDir()
	users := []model.UserSpec{{ID: 1, UUID: uuid.NewString()}}
	var nodes []*Service
	var desired []*model.NodeSpec
	ref := panel.RouteLibrary{Manual: true, Version: manifest.Version, ManifestURL: srv.URL + "/manifest.json", ManifestSHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Revision: "r1"}
	for i, name := range []string{"xray", "singbox"} {
		cfg := &config.Config{InstanceID: name, Panel: config.PanelConfig{NodeID: i + 1}, Kernel: config.KernelConfig{Type: name, ConfigDir: filepath.Join(root, name), RouteCacheDir: root, LogLevel: "error"}}
		s := New(cfg)
		s.routeDownloads = make(chan routeDownloadResult)
		l := testListener(t)
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		n := &model.NodeSpec{Network: "tcp", Protocol: "vless", ServerPort: port}
		s.lastConfig = n
		s.updateUserState(users)
		if !s.startKernel(n, users) {
			t.Fatal("baseline")
		}
		t.Cleanup(s.kernel.Stop)
		next := *n
		next.Routes = []model.RouteRule{{ID: 1, Match: []string{"geoip:cn"}, Action: "block"}}
		desired = append(desired, &next)
		nodes = append(nodes, s)
	}
	if nodes[0].routeStatePath() == nodes[1].routeStatePath() {
		t.Fatal("last-good paths collide")
	}
	push := func(s *Service, n *model.NodeSpec, r panel.RouteLibrary) {
		copy := *n
		copy.RouteLibrary = &r
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: &copy})
	}
	finish := func(s *Service) {
		t.Helper()
		select {
		case result := <-s.routeDownloads:
			s.finishRouteDownload(ctx, result)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	metrics := func(s *Service, status, id, revision string) {
		t.Helper()
		v := s.buildMetrics(monitor.Status{})
		if v["route_library_capability"] != 2 || v["route_library_status"] != status || v["route_library_revision"] != revision || (id != "" && v["route_library_update_id"] != id) || (id == "" && v["route_library_update_id"] != nil) {
			t.Fatalf("metrics=%v", v)
		}
		if status == "error" && v["route_library_error"] == nil {
			t.Fatal("missing error")
		}
	}
	for i, s := range nodes {
		push(s, desired[i], ref)
		finish(s)
		metrics(s, "error", "", "")
		if !s.kernel.IsRunning() {
			t.Fatal("offline gate stopped baseline")
		}
	}
	guarded := *desired[0]
	explicit := ref
	explicit.ManualUpdateID = uuid.NewString()
	guarded.RouteLibrary = &explicit
	if _, err := routelib.Prepare(nodes[0].cfg.Kernel, &guarded); err == nil {
		t.Fatal("kernel prepare unexpectedly succeeded without verified assets")
	}
	requests(0, 0, 0)
	ref.ManualUpdateID = uuid.NewString()
	for i, s := range nodes {
		push(s, desired[i], ref)
		metrics(s, "downloading", ref.ManualUpdateID, "")
	}
	for _, s := range nodes {
		finish(s)
		metrics(s, "error", ref.ManualUpdateID, "")
	}
	requests(1, 1, 1)
	// A newer config for the same failed task can change compatible settings and users.
	for i, s := range nodes {
		next := *desired[i]
		next.OptionalProxySource = true
		desired[i] = &next
		push(s, &next, ref)
		if s.routeFetching != nil || !s.appliedState.Config.OptionalProxySource {
			t.Fatal("failed task restarted or compatible config lost")
		}
		s.applyUserUpdate(ctx, append(users, model.UserSpec{ID: 2, UUID: uuid.NewString()}), "")
		if len(s.appliedState.Users) != 2 {
			t.Fatal("user update lost")
		}
		metrics(s, "error", ref.ManualUpdateID, "")
	}
	mu.Lock()
	corrupt = false
	mu.Unlock()
	// Reopening the same on-disk job after a restart cannot redownload a failed asset.
	if err := routelib.Prefetch(ctx, nodes[0].cfg.Kernel, &ref); err == nil {
		t.Fatal("failed ID was retried")
	}
	requests(1, 1, 1)
	ref.ManualUpdateID = uuid.NewString()
	for i, s := range nodes {
		push(s, desired[i], ref)
	}
	for _, s := range nodes {
		finish(s)
		metrics(s, "applied", ref.ManualUpdateID, "r1")
	}
	requests(1, 1, 2)
	for _, s := range nodes {
		if _, err := os.Stat(s.routeStatePath()); err != nil {
			t.Fatal(err)
		}
	}
	ref.ManualUpdateID = uuid.NewString()
	for i, s := range nodes {
		push(s, desired[i], ref)
		finish(s)
		metrics(s, "applied", ref.ManualUpdateID, "r1")
	}
	requests(1, 1, 2)
	bad := ref
	bad.Revision = "r2"
	bad.Version = "next"
	bad.ManifestSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("other")))
	bad.ManualUpdateID = ""
	for i, s := range nodes {
		push(s, desired[i], bad)
		finish(s)
		metrics(s, "error", "", "r1")
		s.kernel.Stop()
		want := *desired[i]
		want.RouteLibrary = &bad
		restart := NewWithControlPlane(s.cfg, manualBootstrap{initial: controlplane.Bootstrap{Config: &want, Users: users}})
		if err := restart.initialSetup(ctx); err != nil {
			t.Fatal(err)
		}
		finish(restart)
		metrics(restart, "error", "", "r1")
		if !restart.kernel.IsRunning() {
			t.Fatal("cold last-good not running")
		}
		restart.kernel.Stop()
		// On a fresh WS session the config can arrive before the users.
		cold := New(s.cfg)
		push(cold, desired[i], bad)
		finish(cold)
		if cold.kernel.IsRunning() {
			t.Fatal("listener started before receiving credentials")
		}
		cold.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncUsers, Users: users})
		finish(cold)
		metrics(cold, "error", "", "r1")
		if !cold.kernel.IsRunning() {
			t.Fatal("separate WS user snapshot did not restore last-good")
		}
		cold.kernel.Stop()
	}
	requests(1, 1, 2)
}

func TestManualRouteMigratesLegacyCache(t *testing.T) {
	dir, data := testLibrary(t)
	var m routelib.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.FileServer(http.Dir(dir)))
	cfg := config.KernelConfig{ConfigDir: t.TempDir(), RouteCacheDir: t.TempDir()}
	ref := panel.RouteLibrary{Version: m.Version, ManifestURL: srv.URL + "/manifest.json", ManifestSHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Revision: "old"}
	err := routelib.Prefetch(context.Background(), cfg, &ref)
	srv.Close()
	if err != nil {
		t.Fatal(err)
	}
	ref.Manual = true
	if err = routelib.CheckCached(cfg, &ref); err != nil {
		t.Fatal(err)
	}
	cfg.ConfigDir = t.TempDir()
	if _, err = routelib.Prepare(cfg, &model.NodeSpec{RouteLibrary: &ref, Routes: []model.RouteRule{{Action: "block", Match: []string{"geoip:cn"}}}}); err != nil {
		t.Fatal(err)
	}
}

// Independent daemons do not share the Go singleflight group.
func TestManualRouteProcessSharing(t *testing.T) {
	if child := os.Getenv("OTTER_TEST_MANUAL_JOB"); child != "" {
		var ref panel.RouteLibrary
		if err := json.Unmarshal([]byte(child), &ref); err != nil {
			t.Fatal(err)
		}
		cfg := config.KernelConfig{ConfigDir: t.TempDir(), RouteCacheDir: os.Getenv("OTTER_TEST_SHARED_ROOT")}
		if err := routelib.Prefetch(context.Background(), cfg, &ref); err != nil {
			t.Fatal(err)
		}
		return
	}
	dir, data := testLibrary(t)
	var manifest routelib.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	var mu sync.Mutex
	hits := map[string]int{}
	files := http.FileServer(http.Dir(dir))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits[r.URL.Path]++
		mu.Unlock()
		files.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ref := panel.RouteLibrary{Manual: true, ManualUpdateID: uuid.NewString(), Version: manifest.Version, Revision: "logical-node-A", ManifestURL: srv.URL + "/manifest.json", ManifestSHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	done := make(chan error, 2)
	for _, revision := range []string{"logical-node-A", "logical-node-B"} {
		ref.Revision = revision
		encoded, err := json.Marshal(ref)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManualRouteProcessSharing$")
		cmd.Env = append(os.Environ(), "OTTER_TEST_MANUAL_JOB="+string(encoded), "OTTER_TEST_SHARED_ROOT="+root)
		go func() {
			output, err := cmd.CombinedOutput()
			if err != nil {
				err = fmt.Errorf("%w: %s", err, output)
			}
			done <- err
		}()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["/manifest.json"] != 1 || hits["/geoip.dat"] != 1 || hits["/geosite.dat"] != 1 {
		t.Fatalf("cross-process GETs: %v", hits)
	}
}
