package firecracker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func vmmTestBundle(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "catalog.json"), firecrackervmm.Releases, 0o644))
	for _, version := range []string{"1.16.1", "1.17.0"} {
		dir := filepath.Join(root, "versions", version)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		for name, label := range map[string]string{"firecracker": "Firecracker", "jailer": "Jailer"} {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(fmt.Sprintf("#!/bin/sh\necho '%s v%s'\n", label, version)), 0o755))
		}
	}
	return root
}

func TestManagedVMMSelectionsRemainPerInstance(t *testing.T) {
	root := vmmTestBundle(t)
	store := NewArtifactStore(ArtifactStoreConfig{
		Config:                  runtimecatalog.FirecrackerConfig{VMMDir: root, BinaryPath: "/legacy/firecracker", JailerPath: "/legacy/jailer"},
		FixedFirecrackerVersion: func() string { return "1.16.1" },
	})
	for _, version := range []string{"1.16.1", "1.17.0"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			selected, err := store.selectVMM(t.Context(), version)
			require.NoError(t, err)
			require.Equal(t, version, store.selectionVersion(selected))
			require.Equal(t, filepath.Join(root, "versions", version, "jailer"), selected.JailerPath)
			directory := t.TempDir()
			require.NoError(t, saveState(directory, &SandboxState{VMM: selected, Phase: PhaseRunning, Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: version}}}))
			state, err := loadState(directory)
			require.NoError(t, err)
			require.Equal(t, selected, state.VMM, "restart must retain the original selection")
			require.Equal(t, "/legacy/firecracker", store.cfg.Config.BinaryPath)
		})
	}
}

func TestPreparedVMMRequiresMatchingCLISelection(t *testing.T) {
	root := vmmTestBundle(t)
	stateRoot := t.TempDir()
	ociRoot := ociRootForPod(stateRoot, "")
	store := NewArtifactStore(ArtifactStoreConfig{
		Config:  runtimecatalog.FirecrackerConfig{VMMDir: root, StateRoot: stateRoot},
		OCIRoot: ociRoot,
	})
	selected, err := store.selectVMM(t.Context(), "1.17.0")
	require.NoError(t, err)
	dir := filepath.Join(ociRoot, "sandboxes", "vm")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, version := range []string{"1.16.1", "1.17.0"} {
		candidate := *selected
		candidate.Version = version
		raw, err := json.Marshal(map[string]any{"vmm": &candidate})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "state.json"), raw, 0o600))
		err = verifyPreparedOCIVMM(ociRoot, "vm", selected)
		if version == "1.17.0" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "disagrees")
		}
	}
	_, err = store.selectVMM(t.Context(), "")
	require.ErrorContains(t, err, "no Firecracker version")
	_, err = store.selectVMM(t.Context(), "1.16.2")
	require.ErrorContains(t, err, "unavailable")
	args := buildFSBArgs(stateRoot, ociRoot, root, "", false)
	require.Contains(t, args, "--vmm-dir")
	require.NotContains(t, args, "--firecracker")
}

func TestManagedRootfsCaptureVersionGate(t *testing.T) {
	for _, version := range []string{"1.16.1", "1.16.2", "1.17.0"} {
		err := checkRootfsCaptureVersion(&firecrackervmm.Selection{Version: version}, version)
		if version == "1.17.0" {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
	require.Error(t, checkRootfsCaptureVersion(&firecrackervmm.Selection{Version: "1.17.0"}, "1.16.1"))
	require.Error(t, checkRootfsCaptureVersion(nil, "1.16.1"), "an explicit digest cannot bypass the lifecycle gate")
	require.NoError(t, checkRootfsCaptureVersion(nil, "1.17.0"))
	require.ErrorContains(t, qualifyVMMExecutable(&SandboxState{}), "managed VMM release layout")
}

func TestManagedVMMUnavailableIsArtifactMismatch(t *testing.T) {
	root := vmmTestBundle(t)
	store := NewArtifactStore(ArtifactStoreConfig{
		Config: runtimecatalog.FirecrackerConfig{VMMDir: root, StateRoot: t.TempDir()},
	})
	_, err := store.selectVMM(t.Context(), "1.15.0")
	require.ErrorIs(t, err, ErrIncompatibleArtifact)
	require.ErrorIs(t, err, firecrackervmm.ErrVersionUnavailable)
	// A broken installation is a runtime fault, not an artifact mismatch.
	require.NoError(t, os.Remove(filepath.Join(root, "versions", "1.17.0", "firecracker")))
	_, err = store.selectVMM(t.Context(), "1.17.0")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIncompatibleArtifact)
}

// TestSelectCachedVMMUncommittedManifestIsNotReady: in managed-VMM mode the
// restore path reads the cached manifest to pick the Firecracker version. A
// restore set whose manifest.json is not committed yet (the agent writes it
// last) is a pull in flight: it must report ErrImageNotReady so the boot
// worker retries, never a raw ENOENT that fails the Sandbox for good.
func TestSelectCachedVMMUncommittedManifestIsNotReady(t *testing.T) {
	stateRoot := t.TempDir()
	doc := newTestVMManifest()
	store := NewArtifactStore(ArtifactStoreConfig{
		Config: runtimecatalog.FirecrackerConfig{VMMDir: vmmTestBundle(t), StateRoot: stateRoot},
		HostCPUIdentity: func() artifacts.CPUIdentity {
			return artifacts.CPUIdentity{
				Vendor:   doc.Compatibility.Vendor,
				Family:   doc.Compatibility.CPUFamily,
				Model:    doc.Compatibility.CPUModel,
				Stepping: doc.Compatibility.CPUStepping,
			}
		},
	})
	image := "example.com/app:v1"
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, writeRestoreArtifacts(dir))

	loaded, err := loadAndValidateNativeManifest(stateRoot, image, fastletapi.RuntimeSandboxConfig{}, false)
	require.NoError(t, err)
	_, err = store.native.validateNativeVMMAndCompat(t.Context(), image, loaded.manifest, loaded.present)
	require.ErrorIs(t, err, ErrImageNotReady)

	payload, err := json.Marshal(doc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, artifacts.VMManifestName), payload, 0o640))
	loaded, err = loadAndValidateNativeManifest(stateRoot, image, fastletapi.RuntimeSandboxConfig{}, false)
	require.NoError(t, err)
	selected, err := store.native.validateNativeVMMAndCompat(t.Context(), image, loaded.manifest, loaded.present)
	require.NoError(t, err)
	require.Equal(t, "1.16.1", store.selectionVersion(selected))
}

func TestManagedNativeRootfsUsesManifestVMM(t *testing.T) {
	root := vmmTestBundle(t)
	stateRoot := t.TempDir()
	store := NewArtifactStore(ArtifactStoreConfig{
		Config:                  runtimecatalog.FirecrackerConfig{VMMDir: root, BinaryPath: "/legacy/firecracker", StateRoot: stateRoot},
		FixedFirecrackerVersion: func() string { return "1.16.1" },
	})
	m := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"}, "vmlinux.bin", "", artifacts.CPUTemplateNone)
	m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
	m.Kernel.Cmdline = "root=/dev/vda rw"
	m.Kernel.SHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	m.Compatibility.FirecrackerVersion = "1.17.0"
	raw, err := artifacts.MarshalVMManifest(m)
	require.NoError(t, err)
	path := cachedManifestPath(stateRoot, "native")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	loaded, err := loadAndValidateNativeManifest(stateRoot, "native", fastletapi.RuntimeSandboxConfig{}, false)
	require.NoError(t, err)
	_, err = store.native.validateNativeVMMAndCompat(t.Context(), "native", loaded.manifest, loaded.present)
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(filepath.Join(root, "versions", "1.17.0")))
	_, err = store.native.validateNativeVMMAndCompat(t.Context(), "native", loaded.manifest, loaded.present)
	require.Error(t, err)
}
