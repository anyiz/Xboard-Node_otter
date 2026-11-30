package machine

import (
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/panel"
)

func TestLegacyLeasePoliciesBecomeTelemetryWithoutAcknowledgingEnforcement(t *testing.T) {
	for _, policy := range []panel.DevicePolicy{
		{Enabled: true},
		{Mode: "strict", Revision: "old-strict", TrustedProxies: []string{"unavailable"}},
		{Mode: "proxy_limit", Revision: "old-proxy-limit"},
	} {
		cfg := config.KernelConfig{DevicePolicyMode: "off", IgnoreNodeOptionalProxySource: true}
		if err := applyDevicePolicy(&cfg, &policy); err != nil {
			t.Fatal(err)
		}
		if cfg.DevicePolicyMode != "optional" || cfg.StrictDeviceLeases || len(cfg.TrustedProxies) != 0 || cfg.DevicePolicyRevision != "" {
			t.Fatalf("legacy request %+v enabled more than telemetry: %+v", policy, cfg)
		}
		key := policyKey(cfg)
		if err := applyDevicePolicy(&cfg, &panel.DevicePolicy{Mode: "optional", Revision: "new"}); err != nil {
			t.Fatal(err)
		}
		if policyKey(cfg) != key || cfg.DevicePolicyRevision != "new" {
			t.Fatalf("moving to optional changed the listener policy or lost its revision: %+v", cfg)
		}
	}
}

func TestCompatibleProxyPolicyStillValidatesTrustedAddresses(t *testing.T) {
	cfg := config.KernelConfig{DevicePolicyMode: "optional", DevicePolicyRevision: "original"}
	for _, proxies := range [][]string{nil, {"0.0.0.0/0"}, {"::/0"}, {"not-an-ip"}} {
		if err := applyDevicePolicy(&cfg, &panel.DevicePolicy{Mode: "compatible", TrustedProxies: proxies}); err == nil {
			t.Fatalf("accepted invalid compatible proxy sources: %v", proxies)
		}
		if cfg.DevicePolicyMode != "optional" || cfg.DevicePolicyRevision != "original" {
			t.Fatalf("invalid discovery changed the last policy: %+v", cfg)
		}
	}
	policy := &panel.DevicePolicy{Mode: "compatible", TrustedProxies: []string{"192.0.2.1/32"}}
	if err := applyDevicePolicy(&cfg, policy); err != nil {
		t.Fatal(err)
	}
	key := policyKey(cfg)
	policy.TrustedProxies[0] = "192.0.2.2/32"
	if policyKey(cfg) != key {
		t.Fatal("runtime policy must not alias the panel's slice")
	}
	if err := applyDevicePolicy(&cfg, policy); err != nil || policyKey(cfg) == key {
		t.Fatal("changing trusted sources should change the effective listener policy", err)
	}
	if err := applyDevicePolicy(&cfg, nil); err != nil || cfg.DevicePolicyMode != "compatible" {
		t.Fatal("missing discovery policy did not preserve the local setting", err)
	}
	done := make(chan struct{})
	if nodeExited(done) {
		t.Fatal("running service considered exited")
	}
	close(done)
	if !nodeExited(done) {
		t.Fatal("closed service not detected")
	}
}
