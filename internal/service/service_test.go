package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/devicelease"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/limiter"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/monitor"
	"github.com/cedar2025/xboard-node/internal/tracker"
	"golang.org/x/time/rate"
)

type fakeKernel struct {
	running bool

	startErr  error
	updateErr error
	addErr    error

	startCalls  int
	updateCalls int
	addCalls    int
	removeCalls int

	onUpdateUsers func([]model.UserSpec)
	onAddUsers    func([]model.UserSpec)
	onRemoveUsers func([]model.UserSpec)

	speedLimitFunc  func(string) *rate.Limiter
	deviceLimitFunc func(string) (int, bool)
}

func (f *fakeKernel) Name() string                      { return "fake" }
func (f *fakeKernel) Protocols() []string               { return []string{"vless"} }
func (f *fakeKernel) Capabilities() kernel.Capabilities { return kernel.Capabilities{} }
func (f *fakeKernel) Start(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, _, _ = nodeConfig, users, tls
	f.startCalls++
	if f.startErr != nil {
		return f.startErr
	}
	f.running = true
	return nil
}
func (f *fakeKernel) Stop()           { f.running = false }
func (f *fakeKernel) IsRunning() bool { return f.running }
func (f *fakeKernel) Reload(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, _, _ = nodeConfig, users, tls
	return nil
}
func (f *fakeKernel) AddUsers(users []model.UserSpec) (int, error) {
	f.addCalls++
	if f.onAddUsers != nil {
		f.onAddUsers(users)
	}
	if f.addErr != nil {
		return 0, f.addErr
	}
	return len(users), nil
}
func (f *fakeKernel) RemoveUsers(users []model.UserSpec) (int, error) {
	f.removeCalls++
	if f.onRemoveUsers != nil {
		f.onRemoveUsers(users)
	}
	return len(users), nil
}
func (f *fakeKernel) UpdateUsers(users []model.UserSpec) (int, int, error) {
	f.updateCalls++
	if f.onUpdateUsers != nil {
		f.onUpdateUsers(users)
	}
	if f.updateErr != nil {
		return 0, 0, f.updateErr
	}
	return len(users), 0, nil
}
func (f *fakeKernel) GetUserTraffic(ctx context.Context) (map[int][2]int64, map[int]map[string]bool, int, error) {
	_ = ctx
	return nil, nil, 0, nil
}
func (f *fakeKernel) CloseConnection(ctx context.Context, connID string) error {
	_, _ = ctx, connID
	return nil
}
func (f *fakeKernel) CloseUserConnections(ctx context.Context, uuid string) error {
	_, _ = ctx, uuid
	return nil
}
func (f *fakeKernel) SetSpeedLimitFunc(fn func(uuid string) *rate.Limiter) { f.speedLimitFunc = fn }
func (f *fakeKernel) SetDeviceLimitFunc(fn func(uuid string) (int, bool))  { f.deviceLimitFunc = fn }
func (f *fakeKernel) UpdateGlobalDevices(users map[int][]string)           { _ = users }
func (f *fakeKernel) ClearGlobalDevices()                                  {}

func newTestService(k *fakeKernel) *Service {
	sharedLimiter := limiter.New()
	s := &Service{
		kernel:       k,
		limiter:      sharedLimiter,
		speedTracker: limiter.NewSpeedTracker(sharedLimiter),
		cert:         cert.NewManager(config.CertConfig{}),
	}
	k.SetSpeedLimitFunc(s.speedTracker.GetLimiter)
	k.SetDeviceLimitFunc(s.limiter.GetDeviceLimitByUUID)
	return s
}

func TestApplyUserUpdatePreparesLimiterBeforeKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)

	newUsers := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	k.onUpdateUsers = func(users []model.UserSpec) {
		if len(users) != 1 || users[0].UUID != "uuid-new" {
			t.Fatalf("unexpected users passed to UpdateUsers: %#v", users)
		}
		if got := k.speedLimitFunc("uuid-new"); got == nil {
			t.Fatal("expected new user's limiter to be visible before kernel UpdateUsers")
		}
	}

	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if got := k.updateCalls; got != 1 {
		t.Fatalf("UpdateUsers call count = %d, want 1", got)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-new" {
		t.Fatalf("lastUsers = %#v, want new users", s.lastUsers)
	}
	if s.speedTracker.GetLimiter("uuid-new") == nil {
		t.Fatal("expected limiter for new user after successful update")
	}
}

func TestApplyUserUpdateRestoresStateWhenKernelAndRestartFail(t *testing.T) {
	k := &fakeKernel{
		running:   true,
		updateErr: errors.New("update failed"),
		startErr:  errors.New("restart failed"),
	}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)
	oldHash := s.lastUserHash

	newUsers := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if got := k.startCalls; got != 1 {
		t.Fatalf("Start call count = %d, want 1", got)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-old" {
		t.Fatalf("lastUsers = %#v, want restored old users", s.lastUsers)
	}
	if s.lastUserHash != oldHash {
		t.Fatalf("lastUserHash = %q, want %q", s.lastUserHash, oldHash)
	}
	if s.speedTracker.GetLimiter("uuid-old") == nil {
		t.Fatal("expected old limiter to be restored after rollback")
	}
	if s.speedTracker.GetLimiter("uuid-new") != nil {
		t.Fatal("expected new limiter to be removed after rollback")
	}
}

func TestApplyUserDeltaAddPreparesLimiterBeforeKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)

	delta := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	k.onAddUsers = func(users []model.UserSpec) {
		if len(users) != 1 || users[0].UUID != "uuid-new" {
			t.Fatalf("unexpected users passed to AddUsers: %#v", users)
		}
		if got := k.speedLimitFunc("uuid-new"); got == nil {
			t.Fatal("expected delta user's limiter to be visible before kernel AddUsers")
		}
	}

	s.applyUserDelta(context.Background(), "add", delta)

	if got := k.addCalls; got != 1 {
		t.Fatalf("AddUsers call count = %d, want 1", got)
	}
	if s.speedTracker.GetLimiter("uuid-new") == nil {
		t.Fatal("expected limiter for delta-added user after successful update")
	}
}

func TestValidateNodeRuntimeRejectsUnsupportedDNSProvider(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"http"}, &model.NodeSpec{
		Protocol: "http",
		CertConfig: &config.CertConfig{
			CertMode:    "dns",
			DNSProvider: "3123123",
			Domain:      "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() == "" {
		t.Fatal("expected non-empty error")
	}
	if got := err.Error(); !strings.HasPrefix(got, `unsupported cert_config.dns_provider "3123123" (supported: `) {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeAllowsSelfManagedTLSBeforeFilesExist(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"anytls", "hysteria"}, &model.NodeSpec{
		Protocol: "anytls",
		CertConfig: &config.CertConfig{
			CertMode: "self",
			Domain:   "example.com",
		},
	}, kernel.TLSCert{})
	if err != nil {
		t.Fatalf("expected self-managed TLS config to pass validation, got %v", err)
	}
}

func TestValidateNodeRuntimeAllowsSingboxRealityWithRequiredFields(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"private_key": "test-key",
			"server_name": "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err != nil {
		t.Fatalf("expected sing-box reality validation to pass, got %v", err)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutTLSSettings(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutPrivateKey(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"server_name": "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings.private_key" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutServerNameOrDest(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"private_key": "test-key",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings.server_name or tls_settings.dest" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestEmptyUserRecovery(t *testing.T) {
	for _, delta := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			k := &fakeKernel{}
			if fail {
				k.startErr = errors.New("start failed")
			}
			s := newTestService(k)
			s.lastConfig = &model.NodeSpec{Protocol: "vless"}
			s.updateUserState(nil)
			oldHash := s.lastUserHash
			users := []model.UserSpec{{ID: 8, UUID: "new-user", SpeedLimit: 10, DeviceLimit: 1}}
			if delta {
				s.applyUserDelta(context.Background(), "add", users)
			} else {
				s.applyUserUpdate(context.Background(), users, computeUserHash(users))
			}
			if k.startCalls != 1 {
				t.Fatalf("start calls=%d", k.startCalls)
			}
			if fail {
				if k.running || len(s.lastUsers) != 0 || s.lastUserHash != oldHash || s.speedTracker.GetLimiter("new-user") != nil {
					t.Fatal("failed startup did not roll back")
				}
			} else if !k.running || len(s.lastUsers) != 1 || s.lastUserHash != computeUserHash(users) || s.speedTracker.GetLimiter("new-user") == nil {
				t.Fatal("new users did not restore kernel and limiter")
			}
		}
	}
}
func TestEmptyUserConfigKeepsKernelAvailable(t *testing.T) {
	for _, running := range []bool{false, true} {
		k := &fakeKernel{running: running}
		s := newTestService(k)
		s.lastConfig = &model.NodeSpec{Protocol: "vless"}
		s.applyChanges(context.Background(), true, false)
		if !k.running {
			t.Fatal("empty-user config must keep policy health available")
		}
		if len(s.lastUsers) != 0 {
			t.Fatal("must not invent credentials")
		}
	}
}

func TestOptionalRevisionRequiresRunningSupportedTCP(t *testing.T) {
	k := &fakeKernel{}
	s := newTestService(k)
	s.tracker = tracker.New()
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox", DevicePolicyMode: "optional", DevicePolicyRevision: "optional-1"}}
	s.source = controlplane.NewLocalControlPlane(s.cfg)
	spec := &model.NodeSpec{Protocol: "vless", Network: "tcp"}

	assertRevision := func(want bool) {
		t.Helper()
		got, ok := s.buildMetrics(monitor.Status{})["device_policy_revision"]
		if ok != want || (want && got != "optional-1") {
			t.Fatalf("policy acknowledgement got %v (present %t), want present %t", got, ok, want)
		}
	}

	assertRevision(false)
	if !s.startKernel(&model.NodeSpec{Protocol: "hysteria", Network: "udp"}, nil) {
		t.Fatal("failed to start native UDP fallback")
	}
	assertRevision(false)
	if !s.startKernel(spec, nil) {
		t.Fatal("failed to start optional TCP on the existing listener")
	}
	assertRevision(true)
	k.Stop()
	assertRevision(false)
}

type optionalReportingKernel struct {
	*fakeKernel
	sources map[int][]string
}

func (k *optionalReportingKernel) OptionalProxySources() map[int][]string { return k.sources }

type nodeStatusPush struct {
	metrics map[string]interface{}
}

func (*nodeStatusPush) Run(context.Context)                             {}
func (*nodeStatusPush) IsConnected() bool                               { return true }
func (*nodeStatusPush) SendDeviceReport(map[int][]string)               {}
func (p *nodeStatusPush) SendNodeStatus(metrics map[string]interface{}) { p.metrics = metrics }

func TestMachineWSSendsOptionalSourcesSeparatelyFromDevices(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.kernel = &optionalReportingKernel{fakeKernel: k, sources: map[int][]string{14: {"198.51.100.5"}}}
	s.tracker = tracker.New()
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "singbox", DevicePolicyMode: "optional", DevicePolicyRevision: "v4-revision"}}
	plane := controlplane.NewLocalControlPlane(s.cfg)
	s.source, s.sink = plane, plane
	s.appliedState.Config = &model.NodeSpec{Protocol: "vless", Network: "tcp"}
	push := &nodeStatusPush{}
	s.wsClient = push

	s.sendDeviceBatch()
	sources, ok := push.metrics["optional_proxy_sources"].(map[int][]string)
	if !ok || len(sources[14]) != 1 || sources[14][0] != "198.51.100.5" {
		t.Fatalf("optional source missing from machine WS status: %+v", push.metrics)
	}
	if push.metrics["optional_proxy_source_active"] != true || push.metrics["device_policy_revision"] != "v4-revision" {
		t.Fatalf("optional status or revision is missing: %+v", push.metrics)
	}
	if len(s.tracker.FlushAliveIPs()) != 0 {
		t.Fatal("optional claim was added to the device snapshot")
	}
}

type proxyDeviceReportingKernel struct {
	*fakeKernel
	devices map[int][]string
}

func (k *proxyDeviceReportingKernel) ProxyDeviceIPs() map[int][]string { return k.devices }

type deviceSnapshotSink struct {
	*controlplane.LocalControlPlane
	lastReport controlplane.ReportPayload
	wsDevices  map[int][]string
}

func (s *deviceSnapshotSink) SupportsReporting() bool { return true }
func (s *deviceSnapshotSink) Report(report controlplane.ReportPayload) error {
	s.lastReport = report
	return nil
}
func (s *deviceSnapshotSink) ReportDevices(_ controlplane.PushClient, devices map[int][]string) {
	s.wsDevices = devices
}

func TestProxyDeviceLimitReportsAdmittedIPsAndEmptySnapshots(t *testing.T) {
	k := &proxyDeviceReportingKernel{fakeKernel: &fakeKernel{running: true}, devices: map[int][]string{14: {"198.51.100.5"}}}
	s := newTestService(k.fakeKernel)
	s.kernel = k
	s.tracker = tracker.New()
	s.cfg = &config.Config{Kernel: config.KernelConfig{Type: "xray", DevicePolicyMode: "proxy_limit",
		DevicePolicyRevision: "v5-revision", ProxyDeviceLeaseManager: devicelease.New(nil)}}
	plane := controlplane.NewLocalControlPlane(s.cfg)
	sink := &deviceSnapshotSink{LocalControlPlane: plane}
	s.source, s.sink = plane, sink
	push := &nodeStatusPush{}
	s.wsClient = push
	s.appliedState.Config = &model.NodeSpec{Protocol: "vless", Network: "tcp"}
	s.tracker.Process(map[int][2]int64{14: {10, 20}}, map[int]map[string]bool{14: {"192.0.2.1": true}}, 2)

	s.pushReportSync()
	s.sendDeviceBatch()
	report := sink.lastReport
	if len(report.Alive[14]) != 1 || report.Alive[14][0] != "198.51.100.5" || report.Online[14] != 1 || report.Traffic[14] != [2]int64{10, 20} {
		t.Fatalf("wrong REST device and traffic snapshot: %+v", report)
	}
	if len(sink.wsDevices[14]) != 1 || sink.wsDevices[14][0] != "198.51.100.5" ||
		push.metrics["proxy_device_limit_active"] != true || push.metrics["device_policy_revision"] != "v5-revision" {
		t.Fatalf("wrong WS device and policy status: %v, %+v", sink.wsDevices, push.metrics)
	}
	k.devices = nil
	s.pushReportSync()
	s.sendDeviceBatch()
	report = sink.lastReport
	if report.Alive == nil || len(report.Alive) != 0 || report.Online == nil || len(report.Online) != 0 ||
		sink.wsDevices == nil || len(sink.wsDevices) != 0 {
		t.Fatalf("empty v5 snapshot did not clear devices: %+v, %v", report, sink.wsDevices)
	}
	s.appliedState.Config = &model.NodeSpec{Protocol: "hysteria", Network: "udp"}
	metrics := s.buildMetrics(monitor.Status{})
	if _, ok := metrics["device_policy_revision"]; ok || metrics["proxy_device_limit_active"] != false {
		t.Fatalf("unsupported UDP listener acknowledged proxy_limit: %+v", metrics)
	}
	if alive, _ := s.deviceSnapshot(); len(alive[14]) != 1 || alive[14][0] != "192.0.2.1" {
		t.Fatalf("unsupported transport lost its existing device snapshot: %v", alive)
	}
}
