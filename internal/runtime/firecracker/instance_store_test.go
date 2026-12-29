package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/firecrackervmm"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func testIdentity(uid string) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID:         uid,
		Namespace:          "tenant-a",
		Name:               "sb-" + uid,
		InstanceGeneration: 2,
		RuntimeInstanceID:  "rt-" + uid,
		AssignmentAttempt:  3,
		RouteGeneration:    4,
		FastletPodUID:      "pod-1",
	}
}

func testFullRecord(stateRoot, uid string) directvm.InstanceRecord {
	id := testIdentity(uid)
	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	source := directvm.ArtifactRef{
		Ref:             "registry.example.com/templates/app:v1",
		Digest:          "sha256:abcdef0123456789",
		Provider:        "native",
		Mode:            fastletapi.SnapshotModeRootfsOnly,
		SizeBytes:       64 * 1024 * 1024,
		ResourceLimits:  &fastletapi.SandboxResourceVector{CPU: "2", Memory: "1Gi"},
		LocalConsumable: true,
	}
	diskRef := directvm.DiskRef{
		Identity: id,
		Path:     filepath.Join(dir, "rootfs.img"),
		Provider: "native",
	}
	return directvm.InstanceRecord{
		Attempt: directvm.VMRef{
			Identity:        id,
			Dir:             dir,
			ContainerID:     id.RuntimeInstanceID,
			ControlEndpoint: filepath.Join(dir, "vmm.sock"),
		},
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired: fastletapi.SandboxDesiredSpec{
				Image:               "registry.example.com/templates/app:v1",
				RootfsBootDigest:    "sha256:abcdef0123456789",
				RuntimeProfileHash:  "rph-1",
				ResourceProfileHash: "res-1",
				InfraRevision:       "infra-1",
			},
			Limits: fastletapi.SandboxRuntimeLimits{
				CPU:    "2",
				Memory: "1Gi",
				PIDs:   256,
			},
			CPURequest: "1",
		},
		Phase:  directvm.InstancePhaseRunning,
		Source: source,
		Prepared: &directvm.PreparedBoot{
			Source:       source,
			RootfsSource: source,
			Boot: directvm.BootParameters{
				Kind:            directvm.BootKindRootfsOnly,
				VCPUCount:       2,
				MemoryMiB:       1024,
				RootfsSizeMiB:   4096,
				RootfsDriveID:   "rootfs",
				RootfsDrivePath: filepath.Join(dir, "rootfs.img"),
				KernelPath:      "/var/lib/fsb/vmlinux",
				KernelSHA256:    "sha256:kernel123",
				KernelCmdline:   "console=ttyS0",
				KernelVersion:   "6.1",
				GuestNetwork: &directvm.GuestNetworkSpec{
					Iface:   "eth0",
					MAC:     "02:00:00:00:00:01",
					IP:      "10.0.0.2",
					Gateway: "10.0.0.1",
					Netmask: "255.255.255.0",
					MTU:     1500,
				},
				ResourceLimits: &fastletapi.SandboxResourceVector{CPU: "2", Memory: "1Gi"},
				EngineMetadata: map[string]string{"custom.key": "val"},
			},
			StateFiles: &directvm.VMStateFiles{
				StatePath:     "/cache/vmstate",
				MemoryPath:    "/cache/memory",
				PlatformState: map[runtimecontract.StateKind]string{"actions": "/cache/actions.tar"},
			},
			PlatformState: map[runtimecontract.StateKind]string{"actions": "/cache/actions.tar"},
		},
		SeparateDisk: &directvm.DiskAttachment{
			Ref:      diskRef,
			Path:     diskRef.Path,
			ReadOnly: false,
		},
		Allocation: fastletapi.RuntimeAllocation{
			Network: fastletapi.NetworkAllocation{
				SlotID:        "slot-1",
				NamespacePath: "/var/run/netns/slot-1",
				IP:            "10.244.0.10",
				Gateway:       "10.244.0.1",
				DNSPath:       "/var/run/slot-1/resolv.conf",
				PrivateCIDR:   "10.244.0.0/24",
				HostVeth:      "veth-slot-1",
			},
		},
		CgroupPath:             "/sys/fs/cgroup/fastlet/sb-1",
		PID:                    4242,
		CreatedAt:              1720000000,
		UserProcessStartedAt:   time.Date(2026, 4, 10, 12, 30, 0, 0, time.UTC),
		UserProcessStartSource: fastletapi.UserProcessStartRuntimeDirect,
		InfraServices: []infracontract.ServiceEndpoint{
			{Component: "execd", Protocol: "http", Port: 44772},
		},
		InfraDiagnostics: []infracontract.ComponentDiagnostic{
			{Component: "execd", State: "ready", Message: "ready"},
		},
		PendingPlatformStateImport: true,
		RecoveryRequired:           true,
		BootRecoveryPending:        true,
		CaptureFenced:              true,
		RWORecoveryAll:             true,
		RWORecoveryClaims:          []string{"ws-dirty"},
		FailureMessage:             "transient fence",
		ResourcesReleased:          false,
	}
}

func writeLegacyMeta(t *testing.T, stateRoot, uid string, state SandboxState) string {
	t.Helper()
	dir, err := ensureSandboxDir(stateRoot, uid)
	require.NoError(t, err)
	state.Direct = nil
	raw, err := json.MarshalIndent(&state, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath(dir), raw, 0o600))
	return dir
}

func TestFileInstanceStoreValidationAndSyncPolicy(t *testing.T) {
	_, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: "   "})
	require.ErrorIs(t, err, ErrInvalidConfig)

	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: t.TempDir(),
		PodUID:    "pod-1",
		Namespace: "tenant-a",
	})
	require.NoError(t, err)
	ctx := context.Background()

	for _, badUID := range []string{"", ".", "..", "a/b", "bad id"} {
		_, err = store.Current(ctx, badUID)
		require.ErrorIs(t, err, ErrInvalidConfig)
		_, err = store.FindExact(ctx, fastletapi.SandboxIdentity{SandboxUID: badUID})
		require.ErrorIs(t, err, ErrInvalidConfig)
		err = store.Forget(ctx, fastletapi.SandboxIdentity{SandboxUID: badUID})
		require.ErrorIs(t, err, ErrInvalidConfig)
		rec := directvm.InstanceRecord{
			Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: badUID}},
			Phase:  directvm.InstancePhasePreparing,
		}
		err = store.Commit(ctx, rec)
		require.ErrorIs(t, err, ErrInvalidConfig)
	}

	// Reject invalid phase.
	badPhase := testFullRecord(store.stateRoot, "sb-phase")
	badPhase.Phase = "UnknownPhase"
	require.ErrorIs(t, store.Commit(ctx, badPhase), ErrInvalidConfig)

	// Reject Attempt.Identity != Config.Identity.
	mismatchedAttempt := testFullRecord(store.stateRoot, "sb-mismatch")
	mismatchedAttempt.Attempt.Identity.AssignmentAttempt = 999
	require.ErrorIs(t, store.Commit(ctx, mismatchedAttempt), ErrInvalidConfig)

	// Reject out-of-scope Commit.
	foreign := testFullRecord(store.stateRoot, "sb-foreign")
	foreign.Config.Identity.FastletPodUID = "pod-other"
	foreign.Attempt.Identity = foreign.Config.Identity
	require.ErrorIs(t, store.Commit(ctx, foreign), directvm.ErrIdentityMismatch)

	// Verify fsync policy across phases and ResourcesReleased.
	require.False(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhasePreparing}))
	require.False(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseStarting}))
	require.True(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseRunning}))
	require.True(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseReaping}))
	require.True(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseTerminalFailed}))
	require.True(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseStarting, ResourcesReleased: true}))
	require.True(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseStarting, RWORecoveryAll: true}))
	require.True(t, shouldSyncRecord(directvm.InstanceRecord{Phase: directvm.InstancePhaseStarting, RWORecoveryClaims: []string{"ws-dirty"}}))
}

func TestFileInstanceStoreCRUDAndLosslessRoundTrip(t *testing.T) {
	root := t.TempDir()
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: root,
		PodUID:    "pod-1",
		Namespace: "tenant-a",
	})
	require.NoError(t, err)
	ctx := context.Background()

	// Missing sandboxes directory returns nil, nil.
	empty, err := store.List(ctx)
	require.NoError(t, err)
	require.Nil(t, empty)

	// Commit full record and verify 100% lossless round-trip across Current/FindExact/List.
	rec := testFullRecord(root, "sb-b")
	rec.PendingCheckpointExport = &runtimecontract.CheckpointExport{
		UID: "checkpoint-a", Epoch: 7, Handler: "egress", HandlerInstanceID: "handler-a",
		Vault: true, Policy: true,
	}
	require.NoError(t, store.Commit(ctx, rec))

	gotCurrent, err := store.Current(ctx, "sb-b")
	require.NoError(t, err)
	require.NotNil(t, gotCurrent)
	require.Equal(t, rec, *gotCurrent)

	gotExact, err := store.FindExact(ctx, rec.Config.Identity)
	require.NoError(t, err)
	require.NotNil(t, gotExact)
	require.Equal(t, rec, *gotExact)

	// Legacy loadState still reads the top-level compatibility fields cleanly.
	dir := filepath.Join(root, sandboxStateDir, "sb-b")
	legacyLoaded, err := loadState(dir)
	require.NoError(t, err)
	require.Equal(t, rec.Config, legacyLoaded.Config)
	require.Equal(t, rec.Allocation, legacyLoaded.Allocation)
	require.Equal(t, PhaseRunning, legacyLoaded.Phase)
	require.Equal(t, rec.PID, legacyLoaded.PID)
	require.Equal(t, rec.Attempt.ControlEndpoint, legacyLoaded.APIAddress)
	require.Equal(t, rec.CreatedAt, legacyLoaded.CreatedAt)
	require.Equal(t, rec.FailureMessage, legacyLoaded.FailureMessage)
	require.Equal(t, rec.InfraServices, legacyLoaded.InfraServices)
	require.Equal(t, rec.InfraDiagnostics, legacyLoaded.InfraDiagnostics)
	require.Equal(t, "sha256:kernel123", legacyLoaded.BootKernelSHA256)
	require.NotNil(t, legacyLoaded.BootMachine)
	require.Equal(t, 2, legacyLoaded.BootMachine.VCPUCount)
	require.Equal(t, rec.FailureMessage, legacyLoaded.BootRecoveryError)

	// No temp files left behind.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, sandboxMetaName, entries[0].Name())

	// Commit two more out-of-order UIDs and confirm deterministic sorted List.
	recC := testFullRecord(root, "sb-c")
	recA := testFullRecord(root, "sb-a")
	recA.Phase = directvm.InstancePhasePreparing
	recA.BootRecoveryPending = false
	recA.RecoveryRequired = false
	recA.CaptureFenced = false
	recA.Prepared = nil
	recA.SeparateDisk = nil
	require.NoError(t, store.Commit(ctx, recC))
	require.NoError(t, store.Commit(ctx, recA))

	listed, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 3)
	require.Equal(t, []string{"sb-a", "sb-b", "sb-c"}, []string{
		listed[0].Config.Identity.SandboxUID,
		listed[1].Config.Identity.SandboxUID,
		listed[2].Config.Identity.SandboxUID,
	})
	require.Equal(t, rec, listed[1])

	// Verify direct envelope with omitted Attempt fields auto-backfills from top-level state.
	partial := testFullRecord(root, "sb-partial")
	partial.Attempt = directvm.VMRef{}
	require.NoError(t, store.Commit(ctx, partial))
	gotPartial, err := store.Current(ctx, "sb-partial")
	require.NoError(t, err)
	require.NotNil(t, gotPartial)
	require.Equal(t, partial.Config.Identity, gotPartial.Attempt.Identity)
	require.Equal(t, filepath.Join(root, sandboxStateDir, "sb-partial"), gotPartial.Attempt.Dir)
	require.Equal(t, partial.Config.Identity.RuntimeInstanceID, gotPartial.Attempt.ContainerID)
}

func TestFileInstanceStoreReapingPhaseRoundTrip(t *testing.T) {
	root := t.TempDir()
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: root,
		PodUID:    "pod-1",
		Namespace: "tenant-a",
	})
	require.NoError(t, err)
	ctx := context.Background()

	rec := testFullRecord(root, "sb-reaping")
	rec.Phase = directvm.InstancePhaseReaping
	rec.PID = 0
	rec.CaptureFenced = false
	require.NoError(t, store.Commit(ctx, rec))

	got, err := store.Current(ctx, "sb-reaping")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, directvm.InstancePhaseReaping, got.Phase)
	require.Equal(t, rec, *got)

	dir := filepath.Join(root, sandboxStateDir, "sb-reaping")
	legacyLoaded, err := loadState(dir)
	require.NoError(t, err)
	require.Equal(t, PhaseStopped, legacyLoaded.Phase)
	require.NotNil(t, legacyLoaded.Direct)
	require.Equal(t, directvm.InstancePhaseReaping, legacyLoaded.Direct.Phase)
}

func TestFileInstanceStoreLegacyUpgrade(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		uid   string
		state func(dir string) SandboxState
		check func(t *testing.T, dir string, rec directvm.InstanceRecord)
	}{
		{
			name: "starting-with-boot-metadata",
			uid:  "leg-starting",
			state: func(dir string) SandboxState {
				return SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: testIdentity("leg-starting"),
						Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
					},
					Allocation: fastletapi.RuntimeAllocation{
						Network: fastletapi.NetworkAllocation{SlotID: "slot-s", IP: "10.0.0.5"},
					},
					Phase:            PhaseStarting,
					APIAddress:       filepath.Join(dir, "api.sock"),
					CreatedAt:        1710000001,
					BootKernelSHA256: "sha256:k1",
					BootMachine: &artifacts.VMMachine{
						VCPUCount:       4,
						MemoryMiB:       2048,
						RootfsSizeMiB:   8192,
						RootfsDriveID:   "rootfs",
						RootfsDrivePath: "/var/lib/rootfs.ext4",
					},
					VMM: &firecrackervmm.Selection{
						Version:    "1.12.0",
						BinaryPath: "/usr/bin/firecracker",
						JailerPath: "/usr/bin/jailer",
					},
					BootCompatibility: &artifacts.SnapshotCompatibility{
						CPUArch:            "x86_64",
						Vendor:             "GenuineIntel",
						FirecrackerVersion: "1.12.0",
					},
					DirtyPagesTracked: true,
				}
			},
			check: func(t *testing.T, dir string, rec directvm.InstanceRecord) {
				require.Equal(t, directvm.InstancePhaseStarting, rec.Phase)
				require.False(t, rec.ResourcesReleased)
				require.Equal(t, filepath.Join(dir, "api.sock"), rec.Attempt.ControlEndpoint)
				require.Equal(t, "rt-leg-starting", rec.Attempt.ContainerID)
				require.Equal(t, dir, rec.Attempt.Dir)
				require.Equal(t, "example.com/tpl:v1", rec.Source.Ref)
				require.Equal(t, "slot-s", rec.Allocation.Network.SlotID)
				require.NotNil(t, rec.Prepared)
				require.Equal(t, 4, rec.Prepared.Boot.VCPUCount)
				require.Equal(t, int64(2048), rec.Prepared.Boot.MemoryMiB)
				require.Equal(t, "sha256:k1", rec.Prepared.Boot.KernelSHA256)
				require.Equal(t, "1.12.0", rec.Prepared.Boot.EngineMetadata[engineMetaVMMVersion])
				require.Equal(t, "true", rec.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])
				require.Contains(t, rec.Prepared.Boot.EngineMetadata[engineMetaBootCompatibility], "GenuineIntel")
			},
		},
		{
			name: "running-with-empty-runtime-id-and-infra",
			uid:  "leg-running",
			state: func(dir string) SandboxState {
				id := testIdentity("leg-running")
				id.RuntimeInstanceID = ""
				return SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: id,
						Desired: fastletapi.SandboxDesiredSpec{
							Image:            "example.com/rootfs:v1",
							RootfsBootDigest: "sha256:rootfsdigest",
						},
					},
					Phase:      PhaseRunning,
					PID:        9001,
					APIAddress: filepath.Join(dir, "api.sock"),
					CreatedAt:  1710000002,
					InfraServices: []infracontract.ServiceEndpoint{
						{Component: "execd", Protocol: "http", Port: 44772},
					},
					InfraDiagnostics: []infracontract.ComponentDiagnostic{
						{Component: "execd", State: "ready"},
					},
				}
			},
			check: func(t *testing.T, _ string, rec directvm.InstanceRecord) {
				require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
				require.Equal(t, "leg-running", rec.Attempt.ContainerID)
				require.Equal(t, 9001, rec.PID)
				require.Equal(t, "sha256:rootfsdigest", rec.Source.Digest)
				require.Equal(t, fastletapi.SnapshotModeRootfsOnly, rec.Source.Mode)
				require.Len(t, rec.InfraServices, 1)
				require.Len(t, rec.InfraDiagnostics, 1)
			},
		},
		{
			name: "stopped-maps-to-non-terminal-for-verified-cleanup",
			uid:  "leg-stopped",
			state: func(dir string) SandboxState {
				return SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: testIdentity("leg-stopped"),
						Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
					},
					Allocation: fastletapi.RuntimeAllocation{
						Network: fastletapi.NetworkAllocation{SlotID: "slot-stop"},
					},
					Phase:      PhaseStopped,
					PID:        777,
					APIAddress: filepath.Join(dir, "api.sock"),
					CreatedAt:  1710000003,
				}
			},
			check: func(t *testing.T, _ string, rec directvm.InstanceRecord) {
				require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
				require.False(t, rec.ResourcesReleased)
				require.Equal(t, "slot-stop", rec.Allocation.Network.SlotID)
				require.Equal(t, 777, rec.PID)
			},
		},
		{
			name: "failed-with-unreleased-resources",
			uid:  "leg-failed-active",
			state: func(dir string) SandboxState {
				return SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: testIdentity("leg-failed-active"),
						Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
					},
					Allocation: fastletapi.RuntimeAllocation{
						Network: fastletapi.NetworkAllocation{SlotID: "slot-fail"},
					},
					Phase:          PhaseFailed,
					PID:            888,
					APIAddress:     filepath.Join(dir, "api.sock"),
					FailureMessage: "unexpected exit",
					CreatedAt:      1710000004,
				}
			},
			check: func(t *testing.T, _ string, rec directvm.InstanceRecord) {
				require.Equal(t, directvm.InstancePhaseTerminalFailed, rec.Phase)
				require.False(t, rec.ResourcesReleased)
				require.Equal(t, "unexpected exit", rec.FailureMessage)
			},
		},
		{
			name: "failed-with-reclaimed-resources",
			uid:  "leg-failed-released",
			state: func(_ string) SandboxState {
				return SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: testIdentity("leg-failed-released"),
						Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
					},
					Phase:          PhaseFailed,
					FailureMessage: "runtime exited unexpectedly",
					CreatedAt:      1710000005,
				}
			},
			check: func(t *testing.T, _ string, rec directvm.InstanceRecord) {
				require.Equal(t, directvm.InstancePhaseTerminalFailed, rec.Phase)
				require.True(t, rec.ResourcesReleased)
				require.Zero(t, rec.PID)
				require.Equal(t, "runtime exited unexpectedly", rec.FailureMessage)
			},
		},
		{
			name: "boot-recovery-error-and-checkpoint-restore",
			uid:  "leg-restore",
			state: func(dir string) SandboxState {
				return SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: testIdentity("leg-restore"),
						Desired: fastletapi.SandboxDesiredSpec{
							Image: "example.com/base:v1",
							Restore: &fastletapi.RestoreSpec{
								ManifestRef:    "s3://bucket/ckpt/manifest.json",
								ArtifactDigest: "sha256:ckpt999",
							},
						},
					},
					Phase:             PhaseStarting,
					BootRecoveryError: "guest agent handshake timed out",
					APIAddress:        filepath.Join(dir, "api.sock"),
					CreatedAt:         1710000006,
				}
			},
			check: func(t *testing.T, _ string, rec directvm.InstanceRecord) {
				require.Equal(t, directvm.InstancePhaseStarting, rec.Phase)
				require.True(t, rec.BootRecoveryPending)
				require.Equal(t, "s3://bucket/ckpt/manifest.json", rec.Source.Ref)
				require.Equal(t, "sha256:ckpt999", rec.Source.Digest)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, sandboxStateDir, tc.uid)
			writeLegacyMeta(t, root, tc.uid, tc.state(dir))

			store, err := NewFileInstanceStore(FileInstanceStoreConfig{
				StateRoot: root,
				PodUID:    "pod-1",
				Namespace: "tenant-a",
			})
			require.NoError(t, err)

			rec, err := store.Current(ctx, tc.uid)
			require.NoError(t, err)
			require.NotNil(t, rec)
			tc.check(t, dir, *rec)
		})
	}

	// Re-committing an upgraded same-identity record preserves Firecracker-private
	// fields while clearing BootRecoveryError once BootRecoveryPending becomes false.
	root := t.TempDir()
	uid := "leg-preserve"
	dir := writeLegacyMeta(t, root, uid, SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: testIdentity(uid),
			Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
		},
		Phase:             PhaseStarting,
		BootRecoveryError: "pending guest check",
		BootKernelSHA256:  "sha256:kern",
		VMM:               &firecrackervmm.Selection{Version: "1.12.0", BinaryPath: "/usr/bin/firecracker"},
		BootCompatibility: &artifacts.SnapshotCompatibility{Vendor: "AuthenticAMD"},
		DirtyPagesTracked: true,
		StageDurations:    map[string]time.Duration{"launch": 15 * time.Millisecond},
	})
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
	require.NoError(t, err)

	upgraded, err := store.Current(ctx, uid)
	require.NoError(t, err)
	require.True(t, upgraded.BootRecoveryPending)

	upgraded.Phase = directvm.InstancePhaseRunning
	upgraded.BootRecoveryPending = false
	upgraded.PID = 1234
	require.NoError(t, store.Commit(ctx, *upgraded))

	persisted, err := loadState(dir)
	require.NoError(t, err)
	require.Equal(t, PhaseRunning, persisted.Phase)
	require.Empty(t, persisted.BootRecoveryError)
	require.Equal(t, "sha256:kern", persisted.BootKernelSHA256)
	require.Equal(t, &firecrackervmm.Selection{Version: "1.12.0", BinaryPath: "/usr/bin/firecracker"}, persisted.VMM)
	require.Equal(t, &artifacts.SnapshotCompatibility{Vendor: "AuthenticAMD"}, persisted.BootCompatibility)
	require.True(t, persisted.DirtyPagesTracked)
	require.Equal(t, 15*time.Millisecond, persisted.StageDurations["launch"])
}

func TestFileInstanceStoreLegacyWritableDiskReconstruction(t *testing.T) {
	ctx := context.Background()

	t.Run("native-unjailed-rootfs-img", func(t *testing.T) {
		root := t.TempDir()
		uid := "leg-native"
		dir := filepath.Join(root, sandboxStateDir, uid)
		writeLegacyMeta(t, root, uid, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity(uid),
				Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
			},
			Phase:      PhaseRunning,
			PID:        101,
			APIAddress: filepath.Join(dir, "api.sock"),
		})
		diskPath := filepath.Join(dir, instanceRootfsName)
		require.NoError(t, os.WriteFile(diskPath, []byte("ext4-disk"), 0o600))

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
		require.NoError(t, err)
		rec, err := store.Current(ctx, uid)
		require.NoError(t, err)
		require.NotNil(t, rec)
		require.NotNil(t, rec.SeparateDisk)
		require.Equal(t, diskPath, rec.SeparateDisk.Path)
		require.Equal(t, diskPath, rec.SeparateDisk.Ref.Path)
		require.Equal(t, testIdentity(uid), rec.SeparateDisk.Ref.Identity)
		require.Equal(t, captureBackendNative, rec.SeparateDisk.Ref.Provider)
		require.Nil(t, rec.Prepared)
	})

	t.Run("native-jailed-rootfs-img-alongside-api-socket", func(t *testing.T) {
		root := t.TempDir()
		uid := "leg-jailed"
		jailRoot := filepath.Join(root, "jailer", "firecracker", uid, "root")
		require.NoError(t, os.MkdirAll(jailRoot, 0o750))
		jailDisk := filepath.Join(jailRoot, instanceRootfsName)
		require.NoError(t, os.WriteFile(jailDisk, []byte("jailed-disk"), 0o600))

		writeLegacyMeta(t, root, uid, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity(uid),
				Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
			},
			Phase:      PhaseRunning,
			PID:        102,
			APIAddress: filepath.Join(jailRoot, "api.sock"),
		})

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
		require.NoError(t, err)
		rec, err := store.Current(ctx, uid)
		require.NoError(t, err)
		require.NotNil(t, rec)
		require.NotNil(t, rec.SeparateDisk)
		require.Equal(t, jailDisk, rec.SeparateDisk.Path)
		require.Equal(t, jailDisk, rec.SeparateDisk.Ref.Path)
	})

	t.Run("oci-joint-rootfs-dev-attaches-to-prepared-not-separate-disk", func(t *testing.T) {
		root := t.TempDir()
		uid := "leg-oci"
		dir := filepath.Join(root, sandboxStateDir, uid)
		writeLegacyMeta(t, root, uid, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity(uid),
				Desired:  fastletapi.SandboxDesiredSpec{Image: "oci://registry.example.com/tpl:v1"},
			},
			Phase:      PhaseRunning,
			PID:        103,
			APIAddress: filepath.Join(dir, "api.sock"),
		})
		devLink := filepath.Join(dir, rootfsDeviceName)
		require.NoError(t, os.Symlink("/dev/ublkb0", devLink))

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
		require.NoError(t, err)
		rec, err := store.Current(ctx, uid)
		require.NoError(t, err)
		require.NotNil(t, rec)
		require.Nil(t, rec.SeparateDisk)
		require.NotNil(t, rec.Prepared)
		require.NotNil(t, rec.Prepared.AttachedRootDisk)
		require.Equal(t, devLink, rec.Prepared.AttachedRootDisk.Path)
		require.Equal(t, "/dev/ublkb0", rec.Prepared.AttachedRootDisk.Ref.Device)
		require.Equal(t, legacyOCIDiskProvider, rec.Prepared.AttachedRootDisk.Ref.Provider)
	})

	t.Run("released-terminal-failed-carries-no-active-disk", func(t *testing.T) {
		root := t.TempDir()
		uid := "leg-released"
		dir := writeLegacyMeta(t, root, uid, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity(uid),
				Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/tpl:v1"},
			},
			Phase:          PhaseFailed,
			FailureMessage: "exited",
		})
		require.NoError(t, os.WriteFile(filepath.Join(dir, instanceRootfsName), []byte("stray"), 0o600))

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
		require.NoError(t, err)
		rec, err := store.Current(ctx, uid)
		require.NoError(t, err)
		require.True(t, rec.ResourcesReleased)
		require.Nil(t, rec.SeparateDisk)
		require.Nil(t, rec.Prepared)
	})
}

func TestFileInstanceStoreScopeAndFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("scope-filtering", func(t *testing.T) {
		root := t.TempDir()
		unscoped, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root})
		require.NoError(t, err)

		mine := testFullRecord(root, "sb-mine")
		otherPod := testFullRecord(root, "sb-other-pod")
		otherPod.Config.Identity.FastletPodUID = "pod-2"
		otherPod.Attempt.Identity = otherPod.Config.Identity
		otherNS := testFullRecord(root, "sb-other-ns")
		otherNS.Config.Identity.Namespace = "tenant-b"
		otherNS.Attempt.Identity = otherNS.Config.Identity

		require.NoError(t, unscoped.Commit(ctx, mine))
		require.NoError(t, unscoped.Commit(ctx, otherPod))
		require.NoError(t, unscoped.Commit(ctx, otherNS))

		scoped, err := NewFileInstanceStore(FileInstanceStoreConfig{
			StateRoot: root,
			PodUID:    "pod-1",
			Namespace: "tenant-a",
		})
		require.NoError(t, err)

		listed, err := scoped.List(ctx)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		require.Equal(t, "sb-mine", listed[0].Config.Identity.SandboxUID)

		got, err := scoped.Current(ctx, "sb-other-pod")
		require.NoError(t, err)
		require.Nil(t, got)
		got, err = scoped.Current(ctx, "sb-other-ns")
		require.NoError(t, err)
		require.Nil(t, got)
		got, err = scoped.FindExact(ctx, otherPod.Config.Identity)
		require.NoError(t, err)
		require.Nil(t, got)

		// Forget refuses to delete an out-of-scope directory.
		err = scoped.Forget(ctx, otherPod.Config.Identity)
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
		stillThere, err := unscoped.Current(ctx, "sb-other-pod")
		require.NoError(t, err)
		require.NotNil(t, stillThere)

		// Commit refuses to overwrite an out-of-scope record sharing the same UID.
		collide := testFullRecord(root, "sb-other-pod")
		err = scoped.Commit(ctx, collide)
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
		preserved, err := unscoped.Current(ctx, "sb-other-pod")
		require.NoError(t, err)
		require.Equal(t, "pod-2", preserved.Config.Identity.FastletPodUID)
		require.Equal(t, otherPod.PID, preserved.PID)
	})

	failCases := []struct {
		name  string
		setup func(t *testing.T, root, uid string)
	}{
		{
			name: "corrupt-json",
			setup: func(t *testing.T, root, uid string) {
				dir, err := ensureSandboxDir(root, uid)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(metaPath(dir), []byte("{corrupt"), 0o600))
			},
		},
		{
			name: "missing-sandbox-uid",
			setup: func(t *testing.T, root, uid string) {
				dir, err := ensureSandboxDir(root, uid)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(metaPath(dir), []byte(`{"phase":"Running"}`), 0o600))
			},
		},
		{
			name: "missing-phase",
			setup: func(t *testing.T, root, uid string) {
				dir, err := ensureSandboxDir(root, uid)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(metaPath(dir), []byte(`{"config":{"identity":{"sandboxUid":"sb-bad"}}}`), 0o600))
			},
		},
		{
			name: "unknown-legacy-phase",
			setup: func(t *testing.T, root, uid string) {
				writeLegacyMeta(t, root, uid, SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{Identity: testIdentity(uid)},
					Phase:  VMPhase("Bogus"),
				})
			},
		},
		{
			name: "invalid-direct-phase",
			setup: func(t *testing.T, root, uid string) {
				dir, err := ensureSandboxDir(root, uid)
				require.NoError(t, err)
				state := SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{Identity: testIdentity(uid)},
					Phase:  PhaseRunning,
					Direct: &directInstanceEnvelope{
						Attempt: directvm.VMRef{Identity: testIdentity(uid)},
						Phase:   directvm.InstancePhase("BogusDirect"),
					},
				}
				raw, err := json.Marshal(&state)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(metaPath(dir), raw, 0o600))
			},
		},
		{
			name: "diverged-top-level-and-direct-phase",
			setup: func(t *testing.T, root, uid string) {
				dir, err := ensureSandboxDir(root, uid)
				require.NoError(t, err)
				state := SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{Identity: testIdentity(uid)},
					Phase:  PhaseFailed,
					Direct: &directInstanceEnvelope{
						Attempt: directvm.VMRef{Identity: testIdentity(uid)},
						Phase:   directvm.InstancePhaseRunning,
					},
				}
				raw, err := json.Marshal(&state)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(metaPath(dir), raw, 0o600))
			},
		},
		{
			name: "mismatched-directory-uid",
			setup: func(t *testing.T, root, uid string) {
				writeLegacyMeta(t, root, uid, SandboxState{
					Config: fastletapi.RuntimeSandboxConfig{Identity: testIdentity("sb-other")},
					Phase:  PhaseRunning,
				})
			},
		},
		{
			name: "orphaned-capture-journal-missing-meta",
			setup: func(t *testing.T, root, uid string) {
				dir, err := ensureSandboxDir(root, uid)
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "rootfs-capture"), 0o700))
			},
		},
	}

	for _, tc := range failCases {
		t.Run("fail-closed/"+tc.name, func(t *testing.T) {
			root := t.TempDir()
			store, err := NewFileInstanceStore(FileInstanceStoreConfig{
				StateRoot: root,
				PodUID:    "pod-1",
				Namespace: "tenant-a",
			})
			require.NoError(t, err)

			// Seed one healthy sibling to prove List does not silently skip the bad one.
			require.NoError(t, store.Commit(ctx, testFullRecord(root, "sb-good")))
			uid := "sb-bad"
			tc.setup(t, root, uid)

			_, err = store.List(ctx)
			require.Error(t, err)
			_, err = store.Current(ctx, uid)
			require.Error(t, err)
			_, err = store.FindExact(ctx, testIdentity(uid))
			require.Error(t, err)

			// Forget must also fail closed without deleting the unknown/corrupt directory.
			err = store.Forget(ctx, testIdentity(uid))
			require.Error(t, err)
			_, statErr := os.Stat(filepath.Join(root, sandboxStateDir, uid))
			require.NoError(t, statErr)
		})
	}

	t.Run("uncommitted-directory-without-meta-ignored", func(t *testing.T) {
		root := t.TempDir()
		store, err := NewFileInstanceStore(FileInstanceStoreConfig{
			StateRoot: root,
			PodUID:    "pod-1",
			Namespace: "tenant-a",
		})
		require.NoError(t, err)

		require.NoError(t, store.Commit(ctx, testFullRecord(root, "sb-good")))
		residueUID := "sb-residue"
		residueDir, err := ensureSandboxDir(root, residueUID)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(residueDir, processLogName), []byte("old log"), 0o640))

		listed, err := store.List(ctx)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		require.Equal(t, "sb-good", listed[0].Config.Identity.SandboxUID)

		cur, err := store.Current(ctx, residueUID)
		require.NoError(t, err)
		require.Nil(t, cur)

		exact, err := store.FindExact(ctx, testIdentity(residueUID))
		require.NoError(t, err)
		require.Nil(t, exact)

		// Forget must be a no-op without deleting an unowned/concurrently-committing directory.
		require.NoError(t, store.Forget(ctx, testIdentity(residueUID)))
		_, statErr := os.Stat(residueDir)
		require.NoError(t, statErr)

		// Commit succeeds atomically into an existing uncommitted directory.
		require.NoError(t, store.Commit(ctx, testFullRecord(root, residueUID)))
		committed, err := store.Current(ctx, residueUID)
		require.NoError(t, err)
		require.NotNil(t, committed)
		require.Equal(t, residueUID, committed.Config.Identity.SandboxUID)
	})
}

func TestFileInstanceStoreIdentityFenceTerminalRecordAndConcurrency(t *testing.T) {
	root := t.TempDir()
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: root,
		PodUID:    "pod-1",
		Namespace: "tenant-a",
	})
	require.NoError(t, err)
	ctx := context.Background()

	// Forget on absent sandbox is idempotent.
	id := testIdentity("sb-fence")
	require.NoError(t, store.Forget(ctx, id))

	// Commit terminal failed + released record and confirm it survives until exact Forget.
	term := testFullRecord(root, "sb-fence")
	term.Phase = directvm.InstancePhaseTerminalFailed
	term.ResourcesReleased = true
	term.PID = 0
	term.Allocation = fastletapi.RuntimeAllocation{}
	term.FailureMessage = "vmm exited"
	require.NoError(t, store.Commit(ctx, term))

	listed, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, directvm.InstancePhaseTerminalFailed, listed[0].Phase)
	require.True(t, listed[0].ResourcesReleased)

	// Stale identity cannot FindExact, Commit over, or Forget; original disk record stays intact.
	stale := id
	stale.AssignmentAttempt--
	found, err := store.FindExact(ctx, stale)
	require.NoError(t, err)
	require.Nil(t, found)

	staleRec := term
	staleRec.Config.Identity = stale
	staleRec.Attempt.Identity = stale
	err = store.Commit(ctx, staleRec)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	newer := id
	newer.InstanceGeneration++
	newerRec := term
	newerRec.Config.Identity = newer
	newerRec.Attempt.Identity = newer
	err = store.Commit(ctx, newerRec)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	err = store.Forget(ctx, stale)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
	stillPresent, err := store.FindExact(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, stillPresent)

	// Exact identity forgets and removes directory; new identity can now Commit.
	require.NoError(t, store.Forget(ctx, id))
	require.NoError(t, store.Commit(ctx, newerRec))
	require.NoError(t, store.Forget(ctx, newer))
	require.NoError(t, store.Forget(ctx, newer))
	_, statErr := os.Stat(filepath.Join(root, sandboxStateDir, id.SandboxUID))
	require.True(t, errors.Is(statErr, os.ErrNotExist))

	// Verify lock cancellation respects ctx.Done() and drains the lock table on release.
	unlock, err := store.lockSandbox(ctx, "sb-lock")
	require.NoError(t, err)
	cancelCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	err = store.Commit(cancelCtx, testFullRecord(root, "sb-lock"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	unlock()

	store.locksMu.Lock()
	require.Empty(t, store.locks)
	store.locksMu.Unlock()

	// Concurrent Commit/Current/FindExact/List/Forget on the same UID under -race.
	var wg sync.WaitGroup
	rec := testFullRecord(root, "sb-race")
	for i := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range 20 {
				local := rec
				local.PID = 1000 + worker*100 + j
				require.NoError(t, store.Commit(ctx, local))
				_, err := store.Current(ctx, rec.Config.Identity.SandboxUID)
				require.NoError(t, err)
				_, err = store.FindExact(ctx, rec.Config.Identity)
				require.NoError(t, err)
				_, err = store.List(ctx)
				require.NoError(t, err)
				if j%5 == 0 {
					require.NoError(t, store.Forget(ctx, rec.Config.Identity))
				}
			}
		}(i)
	}
	wg.Wait()

	store.locksMu.Lock()
	require.Empty(t, store.locks)
	store.locksMu.Unlock()
}

func TestFileInstanceStoreWithDirectVMCoordinator(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	artifactsFake := &miniArtifactStore{}
	storageFake := &miniStorage{}
	vmmFake := &miniVMM{running: make(map[string]int)}
	netFake := &miniNetwork{slots: make(map[string]*fastletnetwork.Slot)}

	newCoordinator := func() *directvm.Coordinator {
		store, err := NewFileInstanceStore(FileInstanceStoreConfig{
			StateRoot: root,
			PodUID:    "pod-1",
			Namespace: "tenant-a",
		})
		require.NoError(t, err)
		coord, err := directvm.New(directvm.Config{
			PodUID:    "pod-1",
			Namespace: "tenant-a",
			StateRoot: root,
			Artifacts: artifactsFake,
			Storage:   storageFake,
			Store:     store,
			VMM:       vmmFake,
			Network:   netFake,
		})
		require.NoError(t, err)
		return coord
	}

	id := testIdentity("sb-e2e")
	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: id,
		Desired: fastletapi.SandboxDesiredSpec{
			Image: "example.com/app:v1",
		},
		Limits: fastletapi.SandboxRuntimeLimits{CPU: "1", Memory: "512Mi", PIDs: 128},
	}

	// Create on first coordinator instance.
	coord1 := newCoordinator()
	created, err := coord1.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{Sandbox: cfg})
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, created.Observation.State)
	require.Equal(t, 5050, created.PID)

	// Persisted meta.json is readable by legacy loadState.
	diskState, err := loadState(filepath.Join(root, sandboxStateDir, id.SandboxUID))
	require.NoError(t, err)
	require.Equal(t, PhaseRunning, diskState.Phase)
	require.Equal(t, 5050, diskState.PID)

	// Simulate same-Pod Fastlet restart with a fresh FileInstanceStore + Coordinator.
	coord2 := newCoordinator()
	recovered, err := coord2.Recover(ctx)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.True(t, recovered[0].Recovered)
	require.Equal(t, runtimecontract.ObservationRunningVerified, recovered[0].Observation.State)
	require.Equal(t, id, recovered[0].Config.Identity)
	require.Equal(t, 1, artifactsFake.recoverCalls)
	require.Equal(t, 1, storageFake.recoverCalls)
	require.Equal(t, 1, netFake.reconcileCalls)

	inspected, err := coord2.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)

	// DeleteSandbox tears down the VM, releases resources, and removes the directory on disk.
	require.NoError(t, coord2.DeleteSandbox(ctx, id))
	_, statErr := os.Stat(filepath.Join(root, sandboxStateDir, id.SandboxUID))
	require.True(t, errors.Is(statErr, os.ErrNotExist))
	listed, err := coord2.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Empty(t, listed)
}

func TestFileInstanceStoreLegacyAdoptedNativeSupportsSnapshots(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	id := testIdentity("sb-legacy-snap")
	dir := filepath.Join(root, sandboxStateDir, id.SandboxUID)
	diskPath := filepath.Join(dir, instanceRootfsName)
	writeLegacyMeta(t, root, id.SandboxUID, SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/app:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "1", Memory: "512Mi", PIDs: 128},
		},
		Allocation: fastletapi.RuntimeAllocation{
			Network: fastletapi.NetworkAllocation{SlotID: "slot-" + id.SandboxUID, IP: "10.244.0.21"},
		},
		Phase:      PhaseRunning,
		PID:        6060,
		APIAddress: filepath.Join(dir, "api.sock"),
		CreatedAt:  1720000100,
	})
	require.NoError(t, os.WriteFile(diskPath, []byte("legacy-rootfs"), 0o600))

	artifactsFake := &miniArtifactStore{}
	storageFake := &miniStorage{}
	vmmFake := &miniVMM{running: map[string]int{id.SandboxUID: 6060}}
	netFake := &miniNetwork{slots: map[string]*fastletnetwork.Slot{
		id.SandboxUID: {
			ID: "slot-" + id.SandboxUID,
			IP: "10.244.0.21",
			Owner: fastletnetwork.Owner{
				SandboxUID:         id.SandboxUID,
				SandboxName:        id.Name,
				SandboxNamespace:   id.Namespace,
				InstanceGeneration: id.InstanceGeneration,
				RuntimeInstanceID:  id.RuntimeInstanceID,
				AssignmentAttempt:  id.AssignmentAttempt,
			},
		},
	}}

	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: root,
		PodUID:    "pod-1",
		Namespace: "tenant-a",
	})
	require.NoError(t, err)
	coord, err := directvm.New(directvm.Config{
		PodUID:    "pod-1",
		Namespace: "tenant-a",
		StateRoot: root,
		Artifacts: artifactsFake,
		Storage:   storageFake,
		Store:     store,
		VMM:       vmmFake,
		VMMState:  vmmFake,
		Network:   netFake,
		NodeCapabilities: runtimecontract.NodeCapabilities{
			RootfsOnlySnapshots: true,
		},
	})
	require.NoError(t, err)

	recovered, err := coord.Recover(ctx)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, 1, storageFake.recoverCalls)
	require.Equal(t, diskPath, storageFake.lastRecoveredPath)

	// Both Full and RootfsOnly snapshots succeed against the adopted legacy disk.
	resFull, err := coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-full",
		Kind:         fastletapi.SnapshotKindTemplate,
		Mode:         fastletapi.SnapshotModeFull,
		TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.NotEmpty(t, resFull.ManifestRef)
	require.Equal(t, diskPath, vmmFake.lastCapturedDisk)

	resRootfs, err := coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-rootfs",
		Kind:         fastletapi.SnapshotKindTemplate,
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		TemplateName: "app-v3",
	})
	require.NoError(t, err)
	require.NotEmpty(t, resRootfs.ManifestRef)
	require.Equal(t, 1, storageFake.cutCalls)
}

func TestFileInstanceStoreDirtyPagesTrackingLatch(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	uid := "sb-dirty-latch"
	dir := writeLegacyMeta(t, root, uid, SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: testIdentity(uid),
			Desired:  fastletapi.SandboxDesiredSpec{Image: "oci://registry.example.com/tpl:v1"},
		},
		Phase:             PhaseRunning,
		PID:               7070,
		APIAddress:        filepath.Join(root, sandboxStateDir, uid, "api.sock"),
		DirtyPagesTracked: true,
	})

	store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
	require.NoError(t, err)

	adopted, err := store.Current(ctx, uid)
	require.NoError(t, err)
	require.NotNil(t, adopted.Prepared)
	require.Equal(t, engineMetaBoolTrue, adopted.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Normal same-attempt commit while unconsumed keeps DirtyPagesTracked=true.
	adopted.CaptureFenced = true
	require.NoError(t, store.Commit(ctx, *adopted))
	onDisk, err := loadState(dir)
	require.NoError(t, err)
	require.True(t, onDisk.DirtyPagesTracked)

	// Simulate consumeDirtyTrackingForSnapshotWithEpoch clearing top-level DirtyPagesTracked
	// before invoking Firecracker CreateSnapshot.
	_, _, _, err = consumeDirtyTrackingForSnapshotWithEpoch(dir, onDisk, "snap-1", true)
	require.NoError(t, err)
	onDisk, err = loadState(dir)
	require.NoError(t, err)
	require.False(t, onDisk.DirtyPagesTracked)

	// Reading after consumption reflects the consumed latch immediately.
	afterConsume, err := store.Current(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, engineMetaBoolFalse, afterConsume.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// A subsequent Coordinator Commit holding the stale boot-time EngineMetadata
	// ("true") must NEVER re-enable top-level DirtyPagesTracked.
	adopted.CaptureFenced = false
	require.Equal(t, engineMetaBoolTrue, adopted.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])
	require.NoError(t, store.Commit(ctx, *adopted))

	onDisk, err = loadState(dir)
	require.NoError(t, err)
	require.False(t, onDisk.DirtyPagesTracked)
	require.Equal(t, engineMetaBoolFalse, onDisk.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Caller's in-memory map was not mutated.
	require.Equal(t, engineMetaBoolTrue, adopted.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	reloaded, err := store.Current(ctx, uid)
	require.NoError(t, err)
	require.Equal(t, engineMetaBoolFalse, reloaded.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Fresh create: Preparing commit has Prepared==nil, so the subsequent
	// Starting commit with Prepared boot metadata initializes DirtyPagesTracked=true,
	// and consumption still latches irreversibly afterward.
	freshUID := "sb-dirty-fresh"
	freshDir := filepath.Join(root, sandboxStateDir, freshUID)
	fresh := testFullRecord(root, freshUID)
	fresh.Phase = directvm.InstancePhasePreparing
	fresh.Prepared = nil
	fresh.SeparateDisk = nil
	fresh.PID = 0
	require.NoError(t, store.Commit(ctx, fresh))

	onDisk, err = loadState(freshDir)
	require.NoError(t, err)
	require.False(t, onDisk.DirtyPagesTracked)

	fresh.Phase = directvm.InstancePhaseStarting
	fresh.Prepared = &directvm.PreparedBoot{
		Source: fresh.Source,
		Boot: directvm.BootParameters{
			Kind:           directvm.BootKindFull,
			EngineMetadata: map[string]string{engineMetaDirtyPagesTracked: engineMetaBoolTrue},
		},
	}
	require.NoError(t, store.Commit(ctx, fresh))

	onDisk, err = loadState(freshDir)
	require.NoError(t, err)
	require.True(t, onDisk.DirtyPagesTracked)
	require.Equal(t, engineMetaBoolTrue, onDisk.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Once consumed after Starting/Running, a subsequent Commit stays false.
	_, _, _, err = consumeDirtyTrackingForSnapshotWithEpoch(freshDir, onDisk, "snap-fresh", true)
	require.NoError(t, err)
	fresh.Phase = directvm.InstancePhaseRunning
	fresh.PID = 7071
	require.NoError(t, store.Commit(ctx, fresh))

	onDisk, err = loadState(freshDir)
	require.NoError(t, err)
	require.False(t, onDisk.DirtyPagesTracked)
	require.Equal(t, engineMetaBoolFalse, onDisk.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])
}

func TestFileInstanceStoreLegacyStartingCarriedState(t *testing.T) {
	ctx := context.Background()

	writeCachedCarryBundle := func(t *testing.T, stateRoot, image string, stateFiles map[string][]byte) string {
		t.Helper()
		manifestPath := cachedManifestPath(stateRoot, image)
		bundleDir := filepath.Dir(manifestPath)
		require.NoError(t, os.MkdirAll(bundleDir, 0o750))

		manifest := artifacts.NewVMManifest(
			artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 512, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: instanceRootfsName},
			"6.1",
			"/usr/bin/firecracker",
			artifacts.CPUTemplateT2,
		)
		manifest.Compatibility.CPUArch = "x86_64"
		manifest.Compatibility.FirecrackerVersion = "1.16.1"
		manifest.Kernel.Cmdline = "root=/dev/vda rw"
		manifest.Kernel.SHA256 = artifacts.SHA256Of([]byte("kernel"))
		if len(stateFiles) > 0 {
			manifest.Platform = &artifacts.VMPlatform{
				SnapshotMode: "rootfsOnly",
				StateFiles:   make(map[string]artifacts.ManifestFile, len(stateFiles)),
			}
			for name, payload := range stateFiles {
				require.NoError(t, os.WriteFile(filepath.Join(bundleDir, name), payload, 0o600))
				manifest.Platform.StateFiles[name] = artifacts.ManifestFile{
					SHA256:    artifacts.SHA256Of(payload),
					SizeBytes: int64(len(payload)),
				}
			}
		}
		raw, err := artifacts.MarshalVMManifest(manifest)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(manifestPath, raw, 0o600))
		return bundleDir
	}

	t.Run("native-rootfs-starting-imports-verified-carry-on-recover", func(t *testing.T) {
		root := t.TempDir()
		image := "example.com/tpl-carry:v1"
		bundleDir := writeCachedCarryBundle(t, root, image, map[string][]byte{
			vaultBundleName:  []byte(`{"version":1,"vault":"secret"}`),
			policyBundleName: []byte(`{"version":1,"policy":"allow"}`),
		})

		id := testIdentity("sb-carry-ok")
		dir := filepath.Join(root, sandboxStateDir, id.SandboxUID)
		writeLegacyMeta(t, root, id.SandboxUID, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired: fastletapi.SandboxDesiredSpec{
					Image:            image,
					RootfsBootDigest: "sha256:rootfs-carry",
				},
				Limits: fastletapi.SandboxRuntimeLimits{CPU: "1", Memory: "512Mi", PIDs: 128},
			},
			Phase:      PhaseStarting,
			PID:        8080,
			APIAddress: filepath.Join(dir, "api.sock"),
		})
		require.NoError(t, os.WriteFile(filepath.Join(dir, instanceRootfsName), []byte("rootfs"), 0o600))

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1", Namespace: "tenant-a"})
		require.NoError(t, err)

		rec, err := store.Current(ctx, id.SandboxUID)
		require.NoError(t, err)
		require.True(t, rec.PendingPlatformStateImport)
		require.False(t, rec.RecoveryRequired)
		require.NotNil(t, rec.Prepared)
		require.Equal(t, filepath.Join(bundleDir, vaultBundleName), rec.Prepared.PlatformState[runtimecontract.StateKindVault])
		require.Equal(t, filepath.Join(bundleDir, policyBundleName), rec.Prepared.PlatformState[runtimecontract.StateKindPolicy])

		mover := &miniStateMover{}
		coord, err := directvm.New(directvm.Config{
			PodUID:     "pod-1",
			Namespace:  "tenant-a",
			StateRoot:  root,
			Artifacts:  &miniArtifactStore{},
			Storage:    &miniStorage{},
			Store:      store,
			VMM:        &miniVMM{running: map[string]int{id.SandboxUID: 8080}},
			StateMover: mover,
		})
		require.NoError(t, err)

		recovered, err := coord.Recover(ctx)
		require.NoError(t, err)
		require.Len(t, recovered, 1)
		require.Equal(t, runtimecontract.ObservationRunningVerified, recovered[0].Observation.State)
		require.Equal(t, []string{
			"template:vault:" + filepath.Join(bundleDir, vaultBundleName),
			"template:policy:" + filepath.Join(bundleDir, policyBundleName),
		}, mover.imports)

		committed, err := store.Current(ctx, id.SandboxUID)
		require.NoError(t, err)
		require.Equal(t, directvm.InstancePhaseRunning, committed.Phase)
		require.False(t, committed.PendingPlatformStateImport)
	})

	t.Run("native-rootfs-starting-without-carry-in-manifest-adopts-cleanly", func(t *testing.T) {
		root := t.TempDir()
		image := "example.com/tpl-nocarry:v1"
		writeCachedCarryBundle(t, root, image, nil)

		uid := "sb-no-carry"
		writeLegacyMeta(t, root, uid, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity(uid),
				Desired: fastletapi.SandboxDesiredSpec{
					Image:            image,
					RootfsBootDigest: "sha256:rootfs-nocarry",
				},
			},
			Phase: PhaseStarting,
		})

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1"})
		require.NoError(t, err)
		rec, err := store.Current(ctx, uid)
		require.NoError(t, err)
		require.False(t, rec.PendingPlatformStateImport)
		require.False(t, rec.RecoveryRequired)
	})

	t.Run("tampered-carry-or-missing-manifest-retains-recovery-fence", func(t *testing.T) {
		root := t.TempDir()
		image := "example.com/tpl-tampered:v1"
		bundleDir := writeCachedCarryBundle(t, root, image, map[string][]byte{
			vaultBundleName: []byte(`{"version":1,"vault":"secret"}`),
		})
		// Corrupt the vault bundle so provenance verification fails.
		require.NoError(t, os.WriteFile(filepath.Join(bundleDir, vaultBundleName), []byte(`{"version":1,"vault":"tampered"}`), 0o600))

		id := testIdentity("sb-tampered")
		writeLegacyMeta(t, root, id.SandboxUID, SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired: fastletapi.SandboxDesiredSpec{
					Image:            image,
					RootfsBootDigest: "sha256:rootfs-tampered",
				},
			},
			Phase: PhaseStarting,
			PID:   8081,
		})

		// Also seed a RootfsOnly starting VM with no cached manifest at all.
		writeLegacyMeta(t, root, "sb-no-manifest", SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity("sb-no-manifest"),
				Desired: fastletapi.SandboxDesiredSpec{
					Image:            "example.com/missing-manifest:v1",
					RootfsBootDigest: "sha256:rootfs-missing",
				},
			},
			Phase: PhaseStarting,
		})

		// And an OCI starting VM whose carry bundle cannot be verified from stateRoot alone.
		writeLegacyMeta(t, root, "sb-oci-start", SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: testIdentity("sb-oci-start"),
				Desired: fastletapi.SandboxDesiredSpec{
					Image: "oci://registry.example.com/tpl:v1",
				},
			},
			Phase: PhaseStarting,
		})

		store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-1", Namespace: "tenant-a"})
		require.NoError(t, err)

		for _, uid := range []string{"sb-tampered", "sb-no-manifest", "sb-oci-start"} {
			rec, err := store.Current(ctx, uid)
			require.NoError(t, err)
			require.True(t, rec.PendingPlatformStateImport, uid)
			require.True(t, rec.RecoveryRequired, uid)
		}

		// Verify Coordinator.Recover holds the recovery fence instead of adopting as Running.
		coord, err := directvm.New(directvm.Config{
			PodUID:    "pod-1",
			Namespace: "tenant-a",
			StateRoot: root,
			Artifacts: &miniArtifactStore{},
			Storage:   &miniStorage{},
			Store:     store,
			VMM:       &miniVMM{running: map[string]int{"sb-tampered": 8081, "sb-no-manifest": 8082, "sb-oci-start": 8083}},
		})
		require.NoError(t, err)

		recovered, err := coord.Recover(ctx)
		require.NoError(t, err)
		require.Len(t, recovered, 3)
		for _, sb := range recovered {
			require.True(t, sb.RecoveryRequired, sb.Config.Identity.SandboxUID)
		}
	})
}

type miniStateMover struct {
	imports []string
}

func (m *miniStateMover) ExportState(_ context.Context, _ string, _ runtimecontract.StateKind, _ string) error {
	return nil
}

func (m *miniStateMover) ImportState(_ context.Context, _ string, kind runtimecontract.StateKind, path string) error {
	m.imports = append(m.imports, "restore:"+string(kind)+":"+path)
	return nil
}

func (m *miniStateMover) ExportTemplateState(_ context.Context, _ string, _ runtimecontract.StateKind, _ string) error {
	return nil
}

func (m *miniStateMover) ImportTemplateState(_ context.Context, _ string, kind runtimecontract.StateKind, path string) error {
	m.imports = append(m.imports, "template:"+string(kind)+":"+path)
	return nil
}

type miniArtifactStore struct {
	recoverCalls int
	releaseCalls int
}

func (m *miniArtifactStore) ResolveBoot(_ context.Context, cfg fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	return directvm.ArtifactRef{Ref: cfg.Desired.Image, Digest: "sha256:img"}, nil
}

func (m *miniArtifactStore) PrepareBoot(_ context.Context, _ directvm.VMRef, src directvm.ArtifactRef, _ fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot, error) {
	return directvm.PreparedBoot{
		Source:       src,
		RootfsSource: src,
		Boot:         directvm.BootParameters{Kind: directvm.BootKindCold, VCPUCount: 1, MemoryMiB: 512},
	}, nil
}

func (m *miniArtifactStore) RecoverBoot(_ context.Context, _ directvm.VMRef, _ directvm.ArtifactRef, _ *directvm.PreparedBoot) error {
	m.recoverCalls++
	return nil
}

func (m *miniArtifactStore) ReleaseBoot(_ context.Context, _ directvm.VMRef) error {
	m.releaseCalls++
	return nil
}

func (m *miniArtifactStore) PublishTemplate(_ context.Context, name string, art directvm.BootArtifact) (directvm.ArtifactRef, error) {
	return directvm.ArtifactRef{
		Ref:    "s3://templates/" + name + "/manifest.json",
		Digest: "sha256:tpl-" + art.SnapshotID,
		Mode:   art.Mode,
	}, nil
}

func (m *miniArtifactStore) PublishCheckpoint(_ context.Context, _ artifacts.CheckpointOwner, _ directvm.BootArtifact) (directvm.ArtifactRef, error) {
	return directvm.ArtifactRef{}, nil
}

type miniStorage struct {
	recoverCalls      int
	releaseCalls      int
	cutCalls          int
	lastRecoveredPath string
}

func (m *miniStorage) Prepare(_ context.Context, disk directvm.DiskRef, _ directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	return directvm.DiskAttachment{Ref: disk, Path: disk.Path}, nil
}

func (m *miniStorage) Recover(_ context.Context, disk directvm.DiskRef) (directvm.DiskAttachment, error) {
	m.recoverCalls++
	m.lastRecoveredPath = disk.Path
	return directvm.DiskAttachment{Ref: disk, Path: disk.Path}, nil
}

func (m *miniStorage) Release(_ context.Context, _ directvm.DiskRef) error {
	m.releaseCalls++
	return nil
}

func (m *miniStorage) CutRootFS(_ context.Context, _ directvm.DiskRef, stagingDir string) (directvm.ArtifactRef, error) {
	m.cutCalls++
	return directvm.ArtifactRef{
		Ref:    filepath.Join(stagingDir, instanceRootfsName),
		Digest: "sha256:cut-rootfs",
		Mode:   fastletapi.SnapshotModeRootfsOnly,
	}, nil
}

type miniVMM struct {
	running          map[string]int
	lastCapturedDisk string
}

func (m *miniVMM) Start(_ context.Context, spec directvm.VMStartSpec) error {
	m.running[spec.VM.Identity.SandboxUID] = 5050
	return nil
}

func (m *miniVMM) Inspect(_ context.Context, vm directvm.VMRef, _ directvm.BootParameters) (directvm.VMObservation, error) {
	if pid, ok := m.running[vm.Identity.SandboxUID]; ok {
		return directvm.VMObservation{State: directvm.VMProcessRunning, BootVerified: true, PID: pid}, nil
	}
	return directvm.VMObservation{State: directvm.VMProcessExited}, nil
}

func (m *miniVMM) Stop(_ context.Context, vm directvm.VMRef) error {
	delete(m.running, vm.Identity.SandboxUID)
	return nil
}

func (m *miniVMM) Cleanup(_ context.Context, _ directvm.VMRef) error {
	return nil
}

func (m *miniVMM) Capture(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
	m.lastCapturedDisk = spec.Disk.Path
	art := directvm.BootArtifact{
		SnapshotID:   spec.SnapshotID,
		Mode:         spec.Mode,
		Kind:         spec.Kind,
		TemplateName: spec.TemplateName,
	}
	if spec.CutRootFS != nil {
		rootfs, err := spec.CutRootFS(ctx, spec.StagingDir)
		if err != nil {
			return directvm.BootArtifact{}, err
		}
		art.Rootfs = rootfs
	}
	return art, nil
}

func (m *miniVMM) RecoverCapture(_ context.Context, _ directvm.VMRef) error {
	return nil
}

func (m *miniVMM) Restore(_ context.Context, _ directvm.VMStartSpec, _ directvm.VMStateFiles) error {
	return nil
}

type miniNetwork struct {
	slots          map[string]*fastletnetwork.Slot
	reconcileCalls int
}

func (m *miniNetwork) Acquire(_ context.Context, owner fastletnetwork.Owner) (*fastletnetwork.Slot, error) {
	slot := &fastletnetwork.Slot{
		ID:    "slot-" + owner.SandboxUID,
		IP:    "10.244.0.20",
		Owner: owner,
	}
	m.slots[owner.SandboxUID] = slot
	return slot, nil
}

func (m *miniNetwork) Lookup(sandboxUID string) (*fastletnetwork.Slot, bool) {
	slot, ok := m.slots[sandboxUID]
	return slot, ok
}

func (m *miniNetwork) ApplyGuest(_ context.Context, _ fastletnetwork.Owner, _ string) error {
	return nil
}

func (m *miniNetwork) Release(_ context.Context, owner fastletnetwork.Owner) error {
	delete(m.slots, owner.SandboxUID)
	return nil
}

func (m *miniNetwork) Reconcile(_ context.Context, _ []fastletnetwork.Owner) error {
	m.reconcileCalls++
	return nil
}
