package main

import (
	"path/filepath"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
)

func TestWriteRootConfigPreservesDevicePolicies(t *testing.T) {
	root := &config.RootConfig{
		Config: config.Config{Kernel: config.KernelConfig{DevicePolicyMode: "off"}},
		Instances: []config.Config{
			{Kernel: config.KernelConfig{DevicePolicyMode: "optional"}},
			{Kernel: config.KernelConfig{DevicePolicyMode: "strict", StrictDeviceLeases: true, TrustedProxies: []string{"192.0.2.1/32"}}},
		},
	}
	path := filepath.Join(t.TempDir(), "config.yml")
	if err := writeRootConfig(path, root); err != nil {
		t.Fatal(err)
	}
	got, err := loadWritableRootConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.Kernel.DevicePolicyMode != "off" || len(got.Instances) != 2 {
		t.Fatalf("shared configuration did not round-trip: %+v", got)
	}
	optional, strict := got.Instances[0].Kernel, got.Instances[1].Kernel
	if optional.DevicePolicyMode != "optional" {
		t.Fatalf("optional configuration did not round-trip: %+v", optional)
	}
	if strict.DevicePolicyMode != "strict" || !strict.StrictDeviceLeases || len(strict.TrustedProxies) != 1 || strict.TrustedProxies[0] != "192.0.2.1/32" {
		t.Fatalf("strict configuration did not round-trip: %+v", strict)
	}
}
