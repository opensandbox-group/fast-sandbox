//go:build linux

package dragonball

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func TestColdBootResolver(t *testing.T) {
	dir := t.TempDir()
	kernel := []byte("\x7fELF\x02\x01fixture")
	disk := make([]byte, 4096)
	copy(disk[1024+56:], "\x53\xef")
	cfg := Config{
		PrivateCIDR: "198.18.77.0/29",
		KernelPath:  filepath.Join(dir, "vmlinux"), KernelSHA256: fmt.Sprintf("%x", sha256.Sum256(kernel)),
		RootfsPath: filepath.Join(dir, "rootfs.ext4"), RootfsSHA256: fmt.Sprintf("%x", sha256.Sum256(disk)),
	}
	require.NoError(t, os.WriteFile(cfg.KernelPath, kernel, 0600))
	require.NoError(t, os.WriteFile(cfg.RootfsPath, disk, 0600))
	assets, err := newBootStore(cfg)
	require.NoError(t, err)

	store := newTestStore(t)
	coordinator, err := directvm.New(directvm.Config{
		PodUID: store.podUID, Namespace: store.namespace, StateRoot: store.root,
		Artifacts: assets, Store: store, VMM: &vmm{},
	})
	require.NoError(t, err)
	backend := coordinator.Backend()
	require.Nil(t, backend.Capabilities.Snapshots)
	require.Empty(t, backend.Capabilities.Node.HeartbeatTokens())

	config := testRecord(store).Config
	config.Desired.Image = LocalImage
	config.Limits = fastletapi.SandboxRuntimeLimits{CPU: "1500m", Memory: "256Mi", PIDs: 64}
	source, err := assets.ResolveBoot(t.Context(), config)
	require.NoError(t, err)
	require.Equal(t, "sha256:"+cfg.RootfsSHA256, source.Digest)
	prepared, err := assets.PrepareBoot(t.Context(), directvm.VMRef{}, source, config)
	require.NoError(t, err)
	require.Equal(t, directvm.BootKindCold, prepared.Boot.Kind)
	require.Equal(t, 2, prepared.Boot.VCPUCount)
	require.Equal(t, int64(256), prepared.Boot.MemoryMiB)
	require.Equal(t, "198.18.77.3", prepared.Boot.GuestNetwork.IP)
	require.Nil(t, prepared.StateFiles)

	for _, memory := range []string{"1Mi", "257Mi", "256.5Mi", "1048578Mi", "100Ei"} {
		t.Run(memory, func(t *testing.T) {
			request := config
			request.Limits.Memory = memory
			_, err := backend.Runtime.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: request})
			require.ErrorIs(t, err, runtimecontract.ErrInvalidConfig)
			records, err := store.List(t.Context())
			require.NoError(t, err)
			require.Empty(t, records, "invalid memory must fail before reserving runtime resources")
		})
	}
	upper := config
	upper.Limits.Memory = "1Ti"
	sourceAtLimit, err := assets.ResolveBoot(t.Context(), upper)
	require.NoError(t, err)
	prepared, err = assets.PrepareBoot(t.Context(), directvm.VMRef{}, sourceAtLimit, upper)
	require.NoError(t, err)
	require.EqualValues(t, 1048576, prepared.Boot.MemoryMiB)

	for _, tc := range []struct {
		name    string
		desired fastletapi.SandboxDesiredSpec
		want    error
	}{
		{"Full or arbitrary image", fastletapi.SandboxDesiredSpec{Image: "registry.example/template:full"}, runtimecontract.ErrInvalidConfig},
		{"RootfsOnly", fastletapi.SandboxDesiredSpec{Image: LocalImage, RootfsBootDigest: source.Digest}, runtimecontract.ErrRuntimeCapabilityUnavailable},
		{"checkpoint", fastletapi.SandboxDesiredSpec{Image: LocalImage, Restore: &fastletapi.RestoreSpec{}}, runtimecontract.ErrRuntimeCapabilityUnavailable},
		{"command", fastletapi.SandboxDesiredSpec{Image: LocalImage, Command: []string{"sh"}}, runtimecontract.ErrInvalidConfig},
		{"args", fastletapi.SandboxDesiredSpec{Image: LocalImage, Args: []string{"--flag"}}, runtimecontract.ErrInvalidConfig},
		{"env", fastletapi.SandboxDesiredSpec{Image: LocalImage, Env: map[string]string{"A": "B"}}, runtimecontract.ErrInvalidConfig},
		{"working directory", fastletapi.SandboxDesiredSpec{Image: LocalImage, WorkingDir: "/tmp"}, runtimecontract.ErrInvalidConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := config
			request.Desired = tc.desired
			_, err := backend.Runtime.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: request})
			require.ErrorIs(t, err, tc.want)
			records, err := store.List(t.Context())
			require.NoError(t, err)
			require.Empty(t, records)
		})
	}
	disk[0] = 1
	require.NoError(t, os.WriteFile(cfg.RootfsPath, disk, 0600))
	_, err = backend.Runtime.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: config})
	require.ErrorContains(t, err, "SHA-256 mismatch")
	records, err := store.List(t.Context())
	require.NoError(t, err)
	require.Empty(t, records)
}
