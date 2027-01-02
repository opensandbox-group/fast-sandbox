package firecracker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/janitor"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
)

func TestNativeRootfsQualificationSelfDerives(t *testing.T) {
	// #224: there is no authored profile — the backend follows the source
	// encoding and the exclusive-writer contract follows the standard
	// managed VMM directory and StateRoot.
	sum := strings.Repeat("b", 64)
	standard := rootfsQualificationSources{
		Native: true, KernelSHA256: sum, ManagedVMM: true, StandardTopology: true,
	}
	q, err := readRootfsQualification(standard)
	require.NoError(t, err)
	require.Equal(t, captureBackendNative, q.Backend)
	require.True(t, q.ExclusiveExt4)

	// Regression (#225 review): a managed VMM with a relocated StateRoot is
	// NOT qualified — the same disk file can carry host-side writers that a
	// guest freeze cannot quiesce.
	relocated := rootfsQualificationSources{
		Native: true, KernelSHA256: sum, ManagedVMM: true, StandardTopology: false,
	}
	_, err = readRootfsQualification(relocated)
	require.ErrorContains(t, err, "standard managed VMM directory and StateRoot")

	// A VMM outside the managed release layout stays fail-closed.
	_, err = readRootfsQualification(rootfsQualificationSources{
		Native: true, KernelSHA256: sum, ManagedVMM: false, StandardTopology: false,
	})
	require.ErrorContains(t, err, "standard managed VMM directory and StateRoot")
}

func TestRootfsCoordinatorRejectsBeforeSideEffects(t *testing.T) {
	cfg := firecrackerConfigForTest(t, t.TempDir())
	assembled, err := OpenBackend(t.Context(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{
			Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
			Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
		},
		CheckStorage: func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	defer func() { _ = assembled.Close() }()
	for _, input := range []*runtimecontract.SnapshotInput{
		{Mode: fastletapi.SnapshotModeRootfsOnly, Kind: fastletapi.SnapshotKindCheckpoint},
		{Mode: fastletapi.SnapshotModeRootfsOnly, Kind: fastletapi.SnapshotKindTemplate},
		{Mode: "unknown"},
	} {
		input.SandboxID = "source"
		input.SnapshotID = "snapshot"
		_, err := assembled.Backend.Capabilities.Snapshots.CreateSnapshot(t.Context(), input)
		require.Error(t, err)
	}
}

func TestRootfsBootCompatibilityAndKernelTraversal(t *testing.T) {
	m := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.dev"}, "6.1.177", "", artifacts.CPUTemplateNone)
	m.Compatibility.CPUArch = artifacts.HostCPUArch()
	m.Compatibility.FirecrackerVersion = "1.16.1"
	m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
	m.Kernel.SHA256 = strings.Repeat("c", 64)
	m.Kernel.Cmdline = "root=/dev/vda rw"
	require.NoError(t, checkRootfsBootCompatibility(m, "1.16.1"))
	require.Error(t, checkRootfsBootCompatibility(m, "1.17.0"))
	m.Compatibility.FirecrackerVersion = "1.17.0"
	require.NoError(t, checkRootfsBootCompatibility(m, "1.17.0"))
	m.Compatibility.CPUArch = "unsupported"
	require.Error(t, checkRootfsBootCompatibility(m, "1.16.1"))
	m.Kernel.Version = "../../kernel"
	_, _, err := NewArtifactStore(ArtifactStoreConfig{}).resolveRootfsKernel(m)
	require.Error(t, err)
}

func TestRootfsSnapshotPreservesExtensionsAndDropsMemory(t *testing.T) {
	m := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.dev"}, "6.1.177", "", artifacts.CPUTemplateNone)
	m.Compatibility.CPUArch = artifacts.HostCPUArch()
	m.Compatibility.FirecrackerVersion = "1.16.1"
	m.Kernel.SHA256 = strings.Repeat("c", 64)
	m.Kernel.Cmdline = "root=/dev/vda rw"
	m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
	raw, err := json.Marshal(m)
	require.NoError(t, err)
	var source map[string]any
	require.NoError(t, json.Unmarshal(raw, &source))
	source["extension"] = map[string]any{"keep": true}
	source["files"] = map[string]any{"memory.snap": map[string]any{}}
	source["platform"].(map[string]any)["extension"] = "keep"
	source["platform"].(map[string]any)["checkpoint"] = map[string]any{"sandboxUID": "old"}
	source["platform"].(map[string]any)["resourceLimits"] = map[string]string{"cpu": "4", "memory": "8Gi"}
	raw, err = json.Marshal(source)
	require.NoError(t, err)
	m.Kernel.SHA256 = strings.Repeat("d", 64)
	result, err := marshalRootfsSnapshotManifest(raw, m, fastletapi.SandboxRuntimeLimits{CPU: "500m", Memory: "256Mi"})
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(result, &got))
	require.Equal(t, source["extension"], got["extension"])
	require.Equal(t, m.Kernel.SHA256, got["kernel"].(map[string]any)["sha256"])
	require.NotContains(t, got, "files")
	platform := got["platform"].(map[string]any)
	require.Equal(t, "keep", platform["extension"])
	require.NotContains(t, platform, "checkpoint")
	decoded, err := artifacts.DecodeVMManifest(result)
	require.NoError(t, err)
	require.True(t, decoded.IsRootfsOnly())
	require.Equal(t, &artifacts.VMResourceLimits{CPU: "500m", Memory: "256Mi"}, decoded.Platform.ResourceLimits)
	require.Equal(t, 1, decoded.Machine.VCPUCount)
	legacy, err := marshalRootfsSnapshotManifest(raw, m, fastletapi.SandboxRuntimeLimits{})
	require.NoError(t, err)
	decoded, err = artifacts.DecodeVMManifest(legacy)
	require.NoError(t, err)
	require.Nil(t, decoded.Platform.ResourceLimits)
}

func TestNativeRootfsSnapshotUsesBootPCIEnabled(t *testing.T) {
	const (
		mmioArgs = "console=ttyS0 pci=off root=/dev/vda rw"
		pciArgs  = "console=ttyS0 root=/dev/vda rw"
	)
	for _, tc := range []struct {
		name      string
		sourcePCI bool
		bootPCI   bool
		bootArgs  string
		wantErr   bool
	}{
		{name: "MMIO boot after tag moves to PCI", sourcePCI: true, bootArgs: mmioArgs},
		{name: "PCI boot after tag moves to MMIO", bootPCI: true, bootArgs: pciArgs},
		{name: "PCI boot with different source arguments", sourcePCI: true, bootPCI: true, bootArgs: pciArgs + " init=/init"},
		{name: "legacy MMIO boot after tag moves to PCI", sourcePCI: true, wantErr: true},
		{name: "legacy PCI boot after tag moves to MMIO", bootPCI: true, wantErr: true},
		{name: "legacy MMIO boot with unchanged transport"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMetadataTestVMManifest()
			m.Machine.PCIEnabled = tc.sourcePCI
			m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
			m.Kernel.Cmdline = mmioArgs
			if tc.sourcePCI {
				m.Kernel.Cmdline = pciArgs
			}
			m.Kernel.SHA256 = strings.Repeat("c", 64)
			m.GuestControl = &artifacts.VMGuestControl{Protocol: guestcontrol.Protocol, Transport: "vsock", Port: 1234, HelperVersion: "v1"}
			delete(m.Files, vmstateSnapshotName)
			delete(m.Files, memorySnapshotName)
			source, err := artifacts.MarshalVMManifest(m)
			require.NoError(t, err)

			state := &SandboxState{BootPCIEnabled: tc.bootPCI, BootKernelSHA256: m.Kernel.SHA256}
			wantArgs := m.Kernel.Cmdline
			if tc.bootArgs != "" {
				wantArgs = tc.bootArgs
				state.Direct = &directInstanceEnvelope{Prepared: &directvm.PreparedBoot{
					Boot: directvm.BootParameters{KernelCmdline: tc.bootArgs},
				}}
			}
			err = recordRootfsBootMetadata(&m, state, m.GuestControl.HelperVersion)
			if tc.wantErr {
				require.ErrorContains(t, err, "kernel command line")
				return
			}
			require.NoError(t, err)
			raw, err := marshalRootfsSnapshotManifest(source, m, state.Config.Limits)
			require.NoError(t, err)
			snapshot, err := artifacts.DecodeVMManifest(raw)
			require.NoError(t, err)
			require.Equal(t, tc.bootPCI, snapshot.Machine.PCIEnabled)
			require.Equal(t, wantArgs, snapshot.Kernel.Cmdline)
		})
	}
}

func TestRootfsPublicationRetainsOwnerAfterSourceDeletion(t *testing.T) {
	t.Setenv(ociSnapshotRepositoryEnv, "registry.example/snapshots")
	root := t.TempDir()
	sandboxDir := filepath.Join(root, "source")
	staging := filepath.Join(root, "staging")
	require.NoError(t, os.MkdirAll(sandboxDir, 0o700))
	require.NoError(t, os.MkdirAll(staging, 0o700))
	identity := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", Namespace: "test"}
	sourceRef := "oci://registry.example/templates@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	destination, err := checkpointDestinationForSource(sourceRef, "snapshot")
	require.NoError(t, err)
	require.NoError(t, persistSnapshotOwner(staging, identity))
	require.NoError(t, os.RemoveAll(sandboxDir))
	require.Equal(t, "registry.example/snapshots:snapshot", destination)
	owner, err := os.ReadFile(filepath.Join(staging, ".pack-owner.json"))
	require.NoError(t, err)
	require.Contains(t, string(owner), "source")
	require.Contains(t, string(owner), "pod")
}

func TestRootfsUpperBudgetUsesAllocatedBlocks(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"writable_data", "writable_index"} {
		f, err := os.Create(filepath.Join(root, name))
		require.NoError(t, err)
		require.NoError(t, f.Truncate(1<<30))
		_, err = f.WriteAt([]byte("extent"), 1<<29)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}
	size, err := allocatedUpperBytes(root)
	require.NoError(t, err)
	require.Positive(t, size)
	require.Less(t, size, int64(1<<20))
}

func TestRootfsFailedCaptureStagingRecovery(t *testing.T) {
	for _, scenario := range []string{"partial-upper", "published", "quarantined", "wrong-path", "cleanup-failed"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			engine := NewVMMEngine(VMMEngineConfig{
				Config:       firecrackerConfigForTest(t, root),
				PodUID:       "pod",
				NewClient:    NewClient,
				ProbeProcess: func(int) error { return nil },
			})
			state := &SandboxState{Phase: PhaseRunning, PID: os.Getpid()}
			state.Config.Identity = fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", Namespace: "test"}
			directory := filepath.Join(root, sandboxStateDir, "source")
			require.NoError(t, os.MkdirAll(directory, 0o700))
			require.NoError(t, saveState(directory, state))
			staging := snapshotStagingPath(root, "pod", "failed", true)
			require.NoError(t, os.MkdirAll(staging, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(staging, "writable_data"), []byte("partial"), 0o600))
			fixture := &captureFixture{}
			tx := fixture.transaction()
			tx.Request.OperationID = "failed"
			journal, err := newCaptureJournal(filepath.Join(directory, "rootfs-capture"), captureRecord{
				Owner: &state.Config.Identity, Incarnation: "boot", Device: "/dev/ublkb0", Staging: staging, Request: tx.Request,
			})
			require.NoError(t, err)
			tx.Progress = journal
			if scenario == "partial-upper" {
				tx.Cut = func(context.Context) error { return errors.New("index copy failed") }
				require.ErrorContains(t, tx.run(t.Context()), "index copy failed")
			} else {
				require.NoError(t, tx.run(t.Context()))
			}
			switch scenario {
			case "published":
				journal.record.PublicationOwned = true
			case "quarantined":
				journal.record.Phase = captureQuarantined
			case "wrong-path":
				journal.record.Staging = filepath.Join(root, "unowned")
			case "cleanup-failed":
				// Use ENOTDIR to simulate cleanup failure; retain the old journal so the next capture cannot overwrite it.
				require.NoError(t, os.RemoveAll(staging))
				require.NoError(t, os.WriteFile(staging, []byte("not a directory"), 0o600))
			}
			require.NoError(t, journal.persist())
			vm := directvm.VMRef{Identity: state.Config.Identity, Dir: directory}
			err = engine.RecoverCapture(t.Context(), vm)
			switch scenario {
			case "quarantined", "wrong-path", "cleanup-failed":
				require.Error(t, err)
				require.FileExists(t, filepath.Join(directory, "rootfs-capture", "capture.json"))
				if scenario == "cleanup-failed" {
					_, err = prepareRootfsJournal(directory, journal.record)
					require.ErrorContains(t, err, "must be cleaned")
				}
			case "published":
				require.NoError(t, err)
				require.FileExists(t, filepath.Join(staging, "writable_data"))
			default:
				require.NoError(t, err)
				require.NoDirExists(t, staging)
				// Cleanup is idempotent; a subsequent capture with a new ID leaves no old data behind.
				require.NoError(t, engine.RecoverCapture(t.Context(), vm))
				record := journal.record
				record.Request.OperationID = "next"
				record.Staging = snapshotStagingPath(root, "pod", "next", true)
				_, err = prepareRootfsJournal(directory, record)
				require.NoError(t, err)
			}
		})
	}
}

func TestRootfsCaptureOwnerVisibleBeforePublicationAfterPodReplacement(t *testing.T) {
	root := t.TempDir()
	old := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "old-pod"}
	staging := snapshotStagingPath(root, old.FastletPodUID, "capture", true)
	require.NoError(t, os.MkdirAll(staging, 0o700))
	require.NoError(t, prepareCaptureStaging(staging, old))
	require.NoError(t, os.WriteFile(filepath.Join(staging, "writable_data"), []byte("partial upper"), 0o600))
	// Publication has not started; a replacement Pod backend must not adopt the old Pod.
	cfg := firecrackerConfigForTest(t, root)
	assembled, err := OpenBackend(t.Context(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{
			Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
			Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
		},
		FastletPodUID: "replacement-pod",
		CheckStorage:  func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	defer func() { _ = assembled.Close() }()
	directory := filepath.Join(root, sandboxStateDir, old.SandboxUID)
	require.NoError(t, os.MkdirAll(directory, 0o700))
	state := &SandboxState{Phase: PhaseRunning}
	state.Config.Identity = old
	require.NoError(t, saveState(directory, state))
	fixture := &captureFixture{}
	request := fixture.transaction().Request
	request.OperationID = "capture"
	_, err = newCaptureJournal(filepath.Join(directory, "rootfs-capture"), captureRecord{Owner: &old, Incarnation: "old-vmm", Device: "/dev/ublkb0", Staging: staging, Request: request})
	require.NoError(t, err)
	recovered, err := assembled.Backend.Runtime.Recover(t.Context())
	require.NoError(t, err)
	require.Empty(t, recovered)
	require.FileExists(t, filepath.Join(staging, "writable_data"), "replacement must leave old Pod ownership to Janitor")
	resources, err := janitor.NewOCIBackend(root).Scan(t.Context())
	require.NoError(t, err)
	require.Len(t, resources, 1)
	require.Equal(t, "old-pod", resources[0].FastletPodUID)
	require.Equal(t, "pack/old-pod/capture", resources[0].ResourceID)
	require.NoFileExists(t, filepath.Join(staging, "manifest.json"))
	entries, err := os.ReadDir(staging)
	require.NoError(t, err)
	require.Len(t, entries, 2, "atomic ownership publication must not leave temporary markers")
}

func TestRootfsQualificationUsesRunningKernelProvenance(t *testing.T) {
	qualified := strings.Repeat("a", 64)
	require.NoError(t, qualifyBootKernel(qualified, qualified))
	require.ErrorContains(t, qualifyBootKernel("", qualified), "provenance is missing")
	// Full RAM may hold B while this host has a qualified A installation.
	// No current host path is consulted to promote B to a qualified kernel.
	require.ErrorContains(t, qualifyBootKernel(strings.Repeat("b", 64), qualified), "running guest kernel")
	state := &SandboxState{BootKernelSHA256: qualified, Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: "kernel-source"}}, Phase: PhaseRunning}
	directory := t.TempDir()
	require.NoError(t, saveState(directory, state))
	restored, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, qualified, restored.BootKernelSHA256)
}

func TestRootfsCaptureChecksActualHelperImplementation(t *testing.T) {
	for _, version := range []string{"sha256:" + strings.Repeat("a", 64), "sha256:" + strings.Repeat("b", 64)} {
		manifest := &artifacts.VMGuestControl{Protocol: guestcontrol.Protocol, HelperVersion: version}
		require.NoError(t, validateCaptureHelper(manifest, guestcontrol.Response{Protocol: guestcontrol.Protocol, HelperVersion: version}))
		require.Error(t, validateCaptureHelper(manifest, guestcontrol.Response{Protocol: guestcontrol.Protocol, HelperVersion: "1"}))
		require.Error(t, validateCaptureHelper(manifest, guestcontrol.Response{Protocol: guestcontrol.Protocol}))
	}
}

func TestRootfsKernelProvenancePreservesExtensions(t *testing.T) {
	document := map[string]json.RawMessage{"kernel": json.RawMessage(`{"version":"6.1","sha256":"old","future":{"keep":true}}`)}
	require.NoError(t, setSnapshotKernelProvenance(document, strings.Repeat("b", 64), "pci=off root=/dev/vda rw"))
	require.Contains(t, string(document["kernel"]), `"future":{"keep":true}`)
	require.Contains(t, string(document["kernel"]), strings.Repeat("b", 64))
	require.NoError(t, setSnapshotKernelProvenance(document, "", ""))
	require.NotContains(t, string(document["kernel"]), `"sha256"`)
	require.Contains(t, string(document["kernel"]), `"cmdline":"pci=off root=/dev/vda rw"`)
}

func qualificationSourcesFixture(t *testing.T) rootfsQualificationSources {
	t.Helper()
	dir := t.TempDir()
	bundle := filepath.Join(dir, "oci")
	require.NoError(t, os.Mkdir(bundle, 0o700))
	raw := []byte(strings.Repeat("b", 64) + "  libexec/overlaybd-ublkd\n" + strings.Repeat("d", 64) + "  bin/overlaybd-ublkd\n")
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "SHA256SUMS"), raw, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "REVISION"), []byte(fmt.Sprintf("%x\n", sha256.Sum256(raw))), 0o600))
	return rootfsQualificationSources{KernelSHA256: strings.Repeat("c", 64), ManagedVMM: true, OverlayBDBundle: bundle, StandardTopology: true}
}

func TestRootfsQualificationDefaultsAndOverrides(t *testing.T) {
	source := qualificationSourcesFixture(t)
	q, err := readRootfsQualification(source)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("b", 64), q.OverlayBDSHA256, "use executable, not wrapper digest")
	require.Equal(t, source.KernelSHA256, q.KernelSHA256)
	require.True(t, q.ExclusiveExt4)
	// A VMM outside the managed release layout, or a non-standard StateRoot,
	// stays fail-closed.
	source.ManagedVMM = false
	source.StandardTopology = false
	_, err = readRootfsQualification(source)
	require.ErrorContains(t, err, "standard managed VMM directory and StateRoot")
}

func TestRootfsQualificationBrokenBundlesFailClosed(t *testing.T) {
	for _, test := range []string{"missing-manifest", "missing-entry", "wrong-revision"} {
		t.Run(test, func(t *testing.T) {
			source := qualificationSourcesFixture(t)
			switch test {
			case "missing-manifest":
				require.NoError(t, os.Remove(filepath.Join(source.OverlayBDBundle, "SHA256SUMS")))
			case "missing-entry":
				raw := []byte(strings.Repeat("a", 64) + "  bin/overlaybd-ublkd\n")
				require.NoError(t, os.WriteFile(filepath.Join(source.OverlayBDBundle, "SHA256SUMS"), raw, 0o600))
				require.NoError(t, os.WriteFile(filepath.Join(source.OverlayBDBundle, "REVISION"), []byte(fmt.Sprintf("%x", sha256.Sum256(raw))), 0o600))
			case "wrong-revision":
				require.NoError(t, os.WriteFile(filepath.Join(source.OverlayBDBundle, "REVISION"), []byte("stale"), 0o600))
			}
			_, err := readRootfsQualification(source)
			require.Error(t, err)
			if test == "missing-entry" {
				require.ErrorContains(t, err, "bundle does not list libexec/overlaybd-ublkd")
			}
		})
	}
}

func TestRootfsQualificationTopologyDefaults(t *testing.T) {
	for _, test := range []struct {
		dir, state        string
		managed, standard bool
	}{
		{firecrackervmm.DefaultDir, "/var/lib/fast-sandbox/firecracker", true, true},
		{firecrackervmm.DefaultDir, "/custom/state", true, false},
		{"/custom/vmm", "/var/lib/fast-sandbox/firecracker", true, false},
		{"", "/var/lib/fast-sandbox/firecracker", false, false},
	} {
		state := &SandboxState{}
		if test.managed {
			state.VMM = &firecrackervmm.Selection{Version: "1.17.0", BinaryPath: filepath.Join(test.dir, "versions", "1.17.0", "firecracker")}
		}
		managed := state.VMM.IsManaged(test.dir)
		standard := managed && supportsNativeRootfsOnlyTopology(test.dir, test.state)
		require.Equal(t, test.managed, managed)
		require.Equal(t, test.standard, standard)
	}
}

func TestNativeCapabilityImpliedByStandardTopology(t *testing.T) {
	// The heartbeat carries the node-level eligibility predicate: a
	// fixed-binary or relocated-path fastlet omits the capability and
	// rejects at admission instead of failing later at capture.
	require.True(t, supportsNativeRootfsOnlyTopology(firecrackervmm.DefaultDir, runtimecatalog.FirecrackerStateRootDir))
	require.False(t, supportsNativeRootfsOnlyTopology(firecrackervmm.DefaultDir, "/custom/state"))
	require.False(t, supportsNativeRootfsOnlyTopology("", runtimecatalog.FirecrackerStateRootDir))
}

func TestRootfsQualificationRejectsUnmanagedVMM(t *testing.T) {
	source := qualificationSourcesFixture(t)
	source.ManagedVMM = false
	source.StandardTopology = false
	_, err := readRootfsQualification(source)
	require.ErrorContains(t, err, "standard managed VMM directory and StateRoot")
}

func TestRootfsQualificationKernelDiagnostics(t *testing.T) {
	engine := NewVMMEngine(VMMEngineConfig{})
	state := &SandboxState{BootKernelSHA256: strings.Repeat("a", 64)}
	state.Config.Desired.Image = "oci://example.com/template:latest"
	_, err := engine.qualifyRootfsCaptureSource(t.Context(), state, "", artifacts.VMManifest{}, nil)
	require.ErrorContains(t, err, "rebuild the template and recreate the sandbox")
}

func TestNativeRootfsCapturedManifestAndReadiness(t *testing.T) {
	root := t.TempDir()
	image := "native-captured"
	staging := filepath.Join(root, "staging")
	require.NoError(t, os.MkdirAll(staging, 0o700))
	m := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"}, "vmlinux.bin", "", artifacts.CPUTemplateNone)
	m.Compatibility.FirecrackerVersion = "1.16.1"
	m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
	m.Kernel.Cmdline = "root=/dev/vda rw"
	m.Kernel.SHA256 = strings.Repeat("a", 64)
	raw, err := artifacts.MarshalVMManifest(m)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), []byte("disk"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, policyBundleName), []byte(`{"version":1}`), 0o600))
	_, err = writeRootfsCapturedManifest(staging, raw, m, fastletapi.SandboxRuntimeLimits{})
	require.NoError(t, err)
	payload, err := os.ReadFile(filepath.Join(staging, snapshotManifestName))
	require.NoError(t, err)
	got, err := artifacts.DecodeVMManifest(payload)
	require.NoError(t, err)
	require.True(t, got.IsRootfsOnly())
	require.Len(t, got.Files, 1)
	require.Equal(t, artifacts.SHA256Of([]byte("disk")), got.Files[publishedRootfsName].SHA256)
	require.Equal(t, artifacts.SHA256Of([]byte(`{"version":1}`)), got.Platform.StateFiles[policyBundleName].SHA256)
	sumsRaw, err := os.ReadFile(filepath.Join(staging, artifacts.SHA256SUMSName))
	require.NoError(t, err)
	require.Contains(t, string(sumsRaw), got.Files[publishedRootfsName].SHA256+"  "+publishedRootfsName)
	require.Contains(t, string(sumsRaw), got.Platform.StateFiles[policyBundleName].SHA256+"  "+policyBundleName)
	cache := filepath.Dir(cachedManifestPath(root, image))
	require.NoError(t, os.MkdirAll(cache, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(cache, rootfsImageName), []byte("disk"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(cache, policyBundleName), []byte(`{"version":1}`), 0o600))
	require.NoError(t, os.WriteFile(cachedManifestPath(root, image), payload, 0o600))
	require.NoError(t, verifyRestorableImage(root, image))
	require.NoError(t, os.WriteFile(filepath.Join(cache, rootfsImageName), []byte("oops"), 0o600))
	require.ErrorIs(t, verifyRestorableImage(root, image), ErrImageNotReady)
}

func TestWriteRootfsCapturedManifestClearsParentMemorySnapshot(t *testing.T) {
	staging := t.TempDir()
	m := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 512, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"}, "vmlinux.bin", "", artifacts.CPUTemplateNone)
	m.Compatibility.FirecrackerVersion = "1.17.0"
	m.Compatibility.Vendor = "GenuineIntel"
	m.Compatibility.CPUFamily = 6
	m.Compatibility.CPUModel = 85
	m.Compatibility.CPUStepping = 4
	m.Kernel.Cmdline = "root=/dev/vda rw"
	m.Kernel.SHA256 = strings.Repeat("b", 64)
	m.Platform = &artifacts.VMPlatform{
		Checkpoint: &artifacts.CheckpointOwner{SandboxUID: "sb-1", Namespace: "tenant-a"},
	}
	m.MemorySnapshot = &artifacts.VMMemorySnapshot{
		Type:           artifacts.MemorySnapshotTypeFull,
		LogicalBytes:   512 << 20,
		AllocatedBytes: 128 << 20,
	}
	raw, err := artifacts.MarshalVMManifest(m)
	require.NoError(t, err)

	_, err = writeRootfsCapturedManifest(staging, raw, m, fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"})
	require.NoError(t, err)

	payload, err := os.ReadFile(filepath.Join(staging, snapshotManifestName))
	require.NoError(t, err)
	require.NotContains(t, string(payload), `"memorySnapshot"`)
	got, err := artifacts.DecodeVMManifest(payload)
	require.NoError(t, err)
	require.True(t, got.IsRootfsOnly())
	require.Nil(t, got.MemorySnapshot)
	require.Nil(t, got.Platform.Checkpoint)
	require.Equal(t, &artifacts.VMResourceLimits{CPU: "2", Memory: "1Gi"}, got.Platform.ResourceLimits)
	// Caller's parent manifest platform struct must not be mutated in place.
	require.NotNil(t, m.Platform.Checkpoint)
}

func TestPublishNativeRootfsCommitsLocalCache(t *testing.T) {
	root := t.TempDir()
	templateName := "native-rootfs-template-v1"
	staging := filepath.Join(root, "staging-snap-1")
	require.NoError(t, os.MkdirAll(staging, 0o700))

	disk := []byte("native-rootfs-disk-bytes")
	policy := []byte(`{"version":1}`)
	m := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"}, "vmlinux.bin", "", artifacts.CPUTemplateNone)
	m.Compatibility.FirecrackerVersion = "1.16.1"
	m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
	m.Kernel.Cmdline = "root=/dev/vda rw"
	m.Kernel.SHA256 = strings.Repeat("a", 64)
	raw, err := artifacts.MarshalVMManifest(m)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), disk, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, policyBundleName), policy, 0o600))
	verified, err := writeRootfsCapturedManifest(staging, raw, m, fastletapi.SandboxRuntimeLimits{})
	require.NoError(t, err)
	manifestBytes, err := os.ReadFile(filepath.Join(staging, snapshotManifestName))
	require.NoError(t, err)
	artifactDigest := artifacts.SHA256Of(manifestBytes)

	agent := &fakeAgentClient{
		publishOut: PublishOutcome{
			ManifestRef:    "s3://bucket/publish/0123456789abcdef/manifest.json",
			ArtifactDigest: artifactDigest,
		},
	}
	touched := make(map[string]int64)
	store := NewArtifactStore(ArtifactStoreConfig{
		Config:          firecrackerConfigForTest(t, root),
		AgentClientFunc: func() (AgentClient, error) { return agent, nil },
		OnTouchImage:    func(image string) { touched[imageKey(image)]++ },
	})
	_ = verified

	result, err := store.PublishTemplate(t.Context(), templateName, directvm.BootArtifact{
		SnapshotID:   "snap-1",
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: templateName,
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		StagingDir:   staging,
		Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderNative, Mode: fastletapi.SnapshotModeRootfsOnly},
		SizeBytes:    int64(len(disk)),
	})
	require.NoError(t, err)
	require.Equal(t, artifactDigest, result.Digest)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, result.Mode)
	require.NoDirExists(t, staging)

	// The published set is immediately usable on the same node without S3 pull.
	require.NoError(t, verifyDeliveredImage(root, templateName, true))
	require.Equal(t, int64(1), touched[imageKey(templateName)])

	// Same-size in-place corruption on the locally committed cache is still caught.
	cachedDisk := filepath.Join(filepath.Dir(cachedManifestPath(root, templateName)), rootfsImageName)
	f, err := os.OpenFile(cachedDisk, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{disk[0] ^ 0xff}, 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.ErrorIs(t, verifyDeliveredImage(root, templateName, true), ErrImageNotReady)

	// Restore valid disk and verify replay/conflict handling does not break publish.
	require.NoError(t, os.WriteFile(cachedDisk, disk, 0o600))
	require.NoError(t, verifyDeliveredImage(root, templateName, true))

	// A conflicting publish under the same templateName must still succeed
	// (S3 is authoritative) and leave the existing cache intact.
	staging2 := filepath.Join(root, "staging-snap-2")
	require.NoError(t, os.MkdirAll(staging2, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(staging2, publishedRootfsName), []byte("updated-disk-bytes"), 0o600))
	_, err = writeRootfsCapturedManifest(staging2, raw, m, fastletapi.SandboxRuntimeLimits{})
	require.NoError(t, err)
	manifestBytes2, err := os.ReadFile(filepath.Join(staging2, snapshotManifestName))
	require.NoError(t, err)
	agent.publishOut.ArtifactDigest = artifacts.SHA256Of(manifestBytes2)

	res2, err := store.PublishTemplate(t.Context(), templateName, directvm.BootArtifact{
		SnapshotID:   "snap-2",
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: templateName,
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		StagingDir:   staging2,
		Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderNative, Mode: fastletapi.SnapshotModeRootfsOnly},
		SizeBytes:    18,
	})
	require.NoError(t, err)
	require.Equal(t, artifacts.SHA256Of(manifestBytes2), res2.Digest)
	require.NoDirExists(t, staging2)
	existingBytes, err := os.ReadFile(cachedDisk)
	require.NoError(t, err)
	require.Equal(t, disk, existingBytes)

	// If staged bytes are replaced between manifest hashing and local cache commit,
	// commitSnapshotCacheFiles rejects the tampered file and readiness rejects it.
	templateBroken := "native-rootfs-broken-continuity"
	staging3 := filepath.Join(root, "staging-snap-3")
	require.NoError(t, os.MkdirAll(staging3, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(staging3, publishedRootfsName), disk, 0o600))
	verified3, err := writeRootfsCapturedManifest(staging3, raw, m, fastletapi.SandboxRuntimeLimits{})
	require.NoError(t, err)
	tampered := append([]byte(nil), disk...)
	tampered[0] ^= 0xff
	require.NoError(t, os.WriteFile(filepath.Join(staging3, publishedRootfsName+".tmp"), tampered, 0o600))
	require.NoError(t, os.Rename(filepath.Join(staging3, publishedRootfsName+".tmp"), filepath.Join(staging3, publishedRootfsName)))
	manifestBytes3, err := os.ReadFile(filepath.Join(staging3, snapshotManifestName))
	require.NoError(t, err)
	pinned3, err := commitSnapshotCacheFiles(root, templateBroken, artifacts.SHA256Of(manifestBytes3), staging3, false, verified3, nil)
	require.NoError(t, err)
	require.True(t, pinned3)
	require.ErrorIs(t, verifyDeliveredImage(root, templateBroken, true), ErrImageNotReady)
}

func TestNativeQualificationUsesSelectedVMMWithoutOverlayBDBundle(t *testing.T) {
	// #224: native capture never touches the OverlayBD bundle — backend,
	// exclusive-writer contract and kernel provenance all derive from the
	// managed selection and the source template.
	source := rootfsQualificationSources{Native: true, ManagedVMM: true, KernelSHA256: strings.Repeat("a", 64), OverlayBDBundle: "/missing-oci-bundle", StandardTopology: true}
	q, err := readRootfsQualification(source)
	require.NoError(t, err)
	require.Equal(t, source.KernelSHA256, q.KernelSHA256)
	require.Equal(t, captureBackendNative, q.Backend)
	require.Empty(t, q.OverlayBDSHA256)
	require.True(t, q.ExclusiveExt4)
}

func TestProductionCaptureLeaseVerifyIdentityWithAttachedVolumes(t *testing.T) {
	stateRoot := t.TempDir()
	uid := "sb-rootfs-vol-id"
	sandboxDir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(sandboxDir, 0o750))

	rootfsPath := filepath.Join(sandboxDir, "rootfs.img")
	require.NoError(t, os.WriteFile(rootfsPath, []byte("rootfs"), 0o600))
	otherDiskPath := filepath.Join(sandboxDir, "other.img")
	require.NoError(t, os.WriteFile(otherDiskPath, []byte("other"), 0o600))

	volHostPath := filepath.Join(t.TempDir(), "disk.ext4")
	require.NoError(t, os.WriteFile(volHostPath, []byte("volume"), 0o600))

	var drives []vmConfigDrive
	sock := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/vm/config" {
			_ = json.NewEncoder(w).Encode(map[string]any{"drives": drives})
			return
		}
		http.NotFound(w, r)
	})

	id := fastletapi.SandboxIdentity{
		SandboxUID:         uid,
		Namespace:          "default",
		Name:               uid,
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-1",
	}
	state := &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "tpl:pci"},
		},
		Phase:      PhaseRunning,
		PID:        4242,
		APIAddress: sock,
		Volumes: []volumecontract.PersistedVolumeAttachment{
			{ClaimName: "ws-0", HostSource: volHostPath, Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", VolumeEpoch: 1},
		},
	}
	require.NoError(t, saveState(sandboxDir, state))

	devFile, err := os.Open(rootfsPath)
	require.NoError(t, err)
	defer devFile.Close()

	origProcID := verifyCaptureProcessIdentity
	origNativeID := verifyCaptureNativeIdentity
	origResolvePath := resolveCaptureDrivePath
	t.Cleanup(func() {
		verifyCaptureProcessIdentity = origProcID
		verifyCaptureNativeIdentity = origNativeID
		resolveCaptureDrivePath = origResolvePath
	})
	verifyCaptureProcessIdentity = func(context.Context, string, int) (string, error) {
		return "incarnation-1", nil
	}
	verifyCaptureNativeIdentity = func(*os.File) (uint64, uint64, error) {
		return 77, 88, nil
	}
	resolveCaptureDrivePath = func(_ int, drivePath string) string {
		if drivePath == "/rootfs.img" {
			return rootfsPath
		}
		if drivePath == "/other.img" {
			return otherDiskPath
		}
		return drivePath
	}

	record := captureRecord{
		Owner:       &id,
		Incarnation: "incarnation-1",
		Backend:     captureBackendNative,
		Device:      rootfsPath,
		FileDevice:  77,
		FileInode:   88,
	}
	client := NewClient(sock)
	defer client.Close()
	lease := &productionCaptureLease{
		stateRoot:  stateRoot,
		apiAddress: sock,
		state:      state,
		client:     client,
		device:     devFile,
		record:     record,
	}

	t.Run("allows_jailed_volume_drives_alongside_writable_rootfs", func(t *testing.T) {
		drives = []vmConfigDrive{
			{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
			{DriveID: "vol_0", Path: "/volumes/vol-0.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			{DriveID: "vol_1", Path: "/volumes/vol-1.img", Engine: "Sync", IsRoot: false, ReadOnly: true},
		}
		require.NoError(t, lease.VerifyIdentity(context.Background(), record))
	})

	t.Run("allows_persisted_host_source_volume_drive", func(t *testing.T) {
		drives = []vmConfigDrive{
			{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
			{DriveID: "vol_0", Path: volHostPath, Engine: "Sync", IsRoot: false, ReadOnly: false},
		}
		require.NoError(t, lease.VerifyIdentity(context.Background(), record))
	})

	for _, tc := range []struct {
		name   string
		drives []vmConfigDrive
	}{
		{
			name: "rejects_extra_writable_non_volume_drive",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
				{DriveID: "extra", Path: "/other.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
		{
			name: "rejects_volume_path_marked_as_root_device",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
				{DriveID: "vol_0", Path: "/volumes/vol-0.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
			},
		},
		{
			name: "rejects_non_numeric_volume_path",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
				{DriveID: "vol_x", Path: "/volumes/vol-abc.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
		{
			name: "rejects_mismatched_volume_drive_id",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
				{DriveID: "vol_9", Path: "/volumes/vol-0.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
		{
			name: "rejects_path_traversal_under_volumes",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
				{DriveID: "vol_0", Path: "/volumes/../other.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
		{
			name: "rejects_only_volume_drives_without_rootfs",
			drives: []vmConfigDrive{
				{DriveID: "vol_0", Path: "/volumes/vol-0.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
		{
			name: "rejects_readonly_rootfs_drive",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/rootfs.img", Engine: "Sync", IsRoot: true, ReadOnly: true},
				{DriveID: "vol_0", Path: "/volumes/vol-0.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
		{
			name: "rejects_rootfs_drive_not_matching_held_device",
			drives: []vmConfigDrive{
				{DriveID: "rootfs", Path: "/other.img", Engine: "Sync", IsRoot: true, ReadOnly: false},
				{DriveID: "vol_0", Path: "/volumes/vol-0.img", Engine: "Sync", IsRoot: false, ReadOnly: false},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drives = tc.drives
			err := lease.VerifyIdentity(context.Background(), record)
			require.ErrorIs(t, err, errCaptureIdentityMismatch)
		})
	}
}

func TestWriteRootfsCapturedManifestStripsPausedVolumes(t *testing.T) {
	staging := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), []byte("rootfs"), 0o600))

	source := artifacts.NewVMManifest(
		artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 512, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: artifacts.VMRootfsDrivePath, PCIEnabled: true},
		"6.1",
		"",
		artifacts.CPUTemplateT2,
	)
	source.Compatibility.FirecrackerVersion = managedRootfsCaptureVersion
	source.Kernel.Cmdline = "console=ttyS0 root=/dev/vda rw init=/init"
	source.Platform = &artifacts.VMPlatform{
		Checkpoint: &artifacts.CheckpointOwner{SandboxUID: "sb-1", Namespace: "default"},
		PausedVolumes: []artifacts.PausedVolumeHandle{
			{ClaimName: "ws-rw", FSUUID: "1111-2222", VolumeEpoch: 1},
		},
	}
	rawSource, err := artifacts.MarshalVMManifest(source)
	require.NoError(t, err)

	_, err = writeRootfsCapturedManifest(staging, rawSource, source, fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi"})
	require.NoError(t, err)

	capturedRaw, err := os.ReadFile(filepath.Join(staging, snapshotManifestName))
	require.NoError(t, err)
	captured, err := artifacts.DecodeVMManifest(capturedRaw)
	require.NoError(t, err)
	assert.True(t, captured.IsRootfsOnly())
	assert.Nil(t, captured.Platform.Checkpoint)
	assert.Empty(t, captured.Platform.PausedVolumes)
}
