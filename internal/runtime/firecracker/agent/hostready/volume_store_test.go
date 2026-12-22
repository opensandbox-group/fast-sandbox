package hostready

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivers/posix"
	"fast-sandbox/internal/volume/drivertest"
	volumefactory "fast-sandbox/internal/volume/factory"
)

type fakeSeedDriver struct {
	*drivertest.FakeBlockDriver
	ensureCalls int
	gotSizes    []int64
	ensureErr   error
}

func (d *fakeSeedDriver) EnsureSeeds(_ context.Context, sizes []int64) error {
	d.ensureCalls++
	d.gotSizes = append([]int64(nil), sizes...)
	return d.ensureErr
}

func TestCheckVolumeStoreMount(t *testing.T) {
	ctx := context.Background()

	t.Run("unconfigured when mountPath empty", func(t *testing.T) {
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{}, VolumeStoreDeps{})
		assert.False(t, report.Configured)
		assert.False(t, report.Ready)
	})

	t.Run("fails closed when mount shares st_dev with parent", func(t *testing.T) {
		openCalled := false
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "auto",
		}, VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return false, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				openCalled = true
				return volumecontract.AssembledVolumeBackend{}, volumecontract.CapabilityReport{}, nil
			},
		})
		assert.True(t, report.Configured)
		assert.False(t, report.Ready)
		assert.Equal(t, "MountPointNotIsolated", report.Reason)
		assert.False(t, openCalled)
	})

	t.Run("fails closed on csi-pvc with FUSE_SUPER_MAGIC", func(t *testing.T) {
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath:    t.TempDir(),
			Driver:       "auto",
			DeliveryMode: volumecatalog.DeliveryModeCSIPVC,
		}, VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
		})
		assert.True(t, report.Configured)
		assert.False(t, report.Ready)
		assert.Equal(t, "FUSEOverCSIPVCRejected", report.Reason)
	})

	t.Run("reports degraded without failing when backend probe is degraded", func(t *testing.T) {
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "juicefs",
		}, VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				drv := drivertest.NewFakeBlockDriver(nil)
				return drv.Assembled(), volumecontract.CapabilityReport{
					Driver:  volumecatalog.DriverKindJuiceFS,
					State:   volumecontract.CapabilityDegraded,
					Reason:  "JuiceFSConfigInvalid",
					Message: "reloading",
				}, nil
			},
		})
		assert.True(t, report.Configured)
		assert.False(t, report.Ready)
		assert.Equal(t, volumecatalog.DriverKindJuiceFS, report.Driver)
		assert.Equal(t, "JuiceFSConfigInvalid", report.Reason)
	})

	t.Run("initializes seeds through SeedInitializer when probe passes", func(t *testing.T) {
		seedDrv := &fakeSeedDriver{FakeBlockDriver: drivertest.NewFakeBlockDriver(nil)}
		closed := false
		sizes := []int64{1 << 30, 10 << 30}
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "posix",
			SeedSizes: sizes,
		}, VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return 0x58465342, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				return volumecontract.AssembledVolumeBackend{
					Driver: seedDrv,
					Probe:  seedDrv.Probe,
					Close:  func() error { closed = true; return nil },
				}, volumecontract.CapabilityReport{Driver: volumecatalog.DriverKindPOSIX, State: volumecontract.CapabilityReady, Reason: "Ready"}, nil
			},
		})
		assert.True(t, report.Ready)
		assert.Equal(t, volumecatalog.DriverKindPOSIX, report.Driver)
		assert.Equal(t, 1, seedDrv.ensureCalls)
		assert.Equal(t, sizes, seedDrv.gotSizes)
		assert.True(t, closed)
	})

	t.Run("rejects unmounted host subdir bind-mount on driver auto without writing seeds", func(t *testing.T) {
		mountPath := t.TempDir()
		miPath := filepath.Join(t.TempDir(), "mountinfo")
		miLine := "100 50 259:1 /var/lib/fast-sandbox/volumes " + mountPath + " rw,relatime shared:1 - ext4 /dev/nvme0n1p1 rw\n"
		require.NoError(t, os.WriteFile(miPath, []byte(miLine), 0o600))

		openCalled := false
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: mountPath,
			Driver:    "auto",
		}, VolumeStoreDeps{
			MountInfoPath:      miPath,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return 0xEF53, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				openCalled = true
				return volumecontract.AssembledVolumeBackend{}, volumecontract.CapabilityReport{}, nil
			},
		})
		assert.False(t, report.Ready)
		assert.Equal(t, "MountPointNotIsolated", report.Reason)
		assert.False(t, openCalled)
		_, statErr := os.Stat(filepath.Join(mountPath, ".seeds"))
		assert.True(t, errors.Is(statErr, os.ErrNotExist))
	})

	t.Run("allows specialized nfs4 subpath bind-mount when driver auto", func(t *testing.T) {
		mountPath := t.TempDir()
		miPath := filepath.Join(t.TempDir(), "mountinfo")
		miLine := "100 50 0:55 /subpath " + mountPath + " rw,relatime shared:1 - nfs4 nas:/export rw,vers=4.1\n"
		require.NoError(t, os.WriteFile(miPath, []byte(miLine), 0o600))

		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: mountPath,
			Driver:    "auto",
		}, VolumeStoreDeps{
			MountInfoPath:      miPath,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				drv := drivertest.NewFakeBlockDriver(nil)
				return drv.Assembled(), volumecontract.CapabilityReport{Driver: volumecatalog.DriverKindNFS4, State: volumecontract.CapabilityReady, Reason: "Ready"}, nil
			},
		})
		assert.True(t, report.Ready)
		assert.Equal(t, volumecatalog.DriverKindNFS4, report.Driver)
	})

	t.Run("rejects driver auto posix fallback sharing st_dev with stateRoot", func(t *testing.T) {
		dir := t.TempDir()
		mountPath := filepath.Join(dir, "volumes")
		stateRoot := filepath.Join(dir, "state")
		require.NoError(t, os.MkdirAll(mountPath, 0o755))
		require.NoError(t, os.MkdirAll(stateRoot, 0o755))
		miPath := filepath.Join(t.TempDir(), "mountinfo")
		miLine := "100 50 259:1 / " + mountPath + " rw,relatime shared:1 - ext4 /dev/nvme0n1p1 rw\n"
		require.NoError(t, os.WriteFile(miPath, []byte(miLine), 0o600))

		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: mountPath,
			StateRoot: stateRoot,
			Driver:    "auto",
		}, VolumeStoreDeps{
			MountInfoPath:      miPath,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return 0xEF53, nil },
		})
		assert.False(t, report.Ready)
		assert.Equal(t, "MountPointNotIsolated", report.Reason)
	})

	t.Run("uses openFailureReason defaults when openBackend returns bare error", func(t *testing.T) {
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "posix",
		}, VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return 0x58465342, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				return volumecontract.AssembledVolumeBackend{}, volumecontract.CapabilityReport{}, errors.New("boom")
			},
		})
		assert.False(t, report.Ready)
		assert.Equal(t, "VolumeBackendOpenFailed", report.Reason)
		assert.Equal(t, "boom", report.Message)
	})

	t.Run("runs CheckVolumeStoreMount through real factory and Store.EnsureSeeds", func(t *testing.T) {
		binDir := t.TempDir()
		fakeMkfs := filepath.Join(binDir, "mkfs.ext4")
		require.NoError(t, os.WriteFile(fakeMkfs, []byte("#!/bin/sh\nexit 0\n"), 0o755))
		t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

		f := volumefactory.New(volumecatalog.Builtin())
		require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindPOSIX, func(ctx context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
			return posix.Open(ctx, posix.Config{
				MountPath:          cfg.MountPath,
				NodeName:           cfg.NodeName,
				DeliveryMode:       cfg.DeliveryMode,
				CheckMountIsolated: func(string) (bool, error) { return true, nil },
			})
		}))

		mountPath := t.TempDir()
		miPath := filepath.Join(t.TempDir(), "mountinfo")
		miLine := "100 50 259:1 / " + mountPath + " rw,relatime shared:1 - ext4 /dev/nvme0n1p1 rw\n"
		require.NoError(t, os.WriteFile(miPath, []byte(miLine), 0o600))
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: mountPath,
			Driver:    "posix",
			SeedSizes: []int64{4 << 20},
		}, VolumeStoreDeps{
			MountInfoPath:      miPath,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			OpenBackend:        f.OpenVolumeBackend,
		})
		assert.True(t, report.Ready, "expected ready: %+v", report)
		assert.Equal(t, volumecatalog.DriverKindPOSIX, report.Driver)
		_, err := os.Stat(filepath.Join(mountPath, ".seeds", "ext4-4Mi.seed"))
		require.NoError(t, err)
	})

	t.Run("fails readiness when EnsureSeeds returns error", func(t *testing.T) {
		seedDrv := &fakeSeedDriver{
			FakeBlockDriver: drivertest.NewFakeBlockDriver(nil),
			ensureErr:       errors.New("mkfs.ext4 missing"),
		}
		report := CheckVolumeStoreMount(ctx, VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "posix",
		}, VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return 0x58465342, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				return volumecontract.AssembledVolumeBackend{
					Driver: seedDrv,
					Probe:  seedDrv.Probe,
				}, volumecontract.CapabilityReport{Driver: volumecatalog.DriverKindPOSIX, State: volumecontract.CapabilityReady}, nil
			},
		})
		assert.False(t, report.Ready)
		assert.Equal(t, "SeedInitFailed", report.Reason)
	})
}

func TestManagerVolumeStoreLabelIndependentAndRetriesPromptly(t *testing.T) {
	assetsDir := filepath.Join(t.TempDir(), "fc")
	require.NoError(t, os.MkdirAll(assetsDir, 0o755))
	fake, _ := healthyProbes(t)
	client := &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}}

	var healthy atomic.Bool
	healthy.Store(true)
	var attempts atomic.Int32

	manager := NewManager(ManagerConfig{
		NodeName:             "node-1",
		Client:               client,
		Check:                CheckConfig{StateRoot: t.TempDir(), AssetsDir: assetsDir},
		Assets:               &AssetConfig{Dir: assetsDir, ReleaseBase: "http://127.0.0.1:1", VerifyBinary: func(string) error { return nil }},
		Interval:             5 * time.Minute,
		FailureRetryInterval: 20 * time.Millisecond,
		Probes:               fake.probes(assetsDir),
		VolumeStore: &VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "nfs4",
		},
		VolumeStoreDeps: VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				attempts.Add(1)
				drv := drivertest.NewFakeBlockDriver(nil)
				if !healthy.Load() {
					return drv.Assembled(), volumecontract.CapabilityReport{
						Driver: volumecatalog.DriverKindNFS4,
						State:  volumecontract.CapabilityDegraded,
						Reason: "ProbeWriteFailed",
					}, nil
				}
				return drv.Assembled(), volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindNFS4,
					State:  volumecontract.CapabilityReady,
					Reason: "Ready",
				}, nil
			},
		},
	})

	// Pass 1: both host and volume store ready.
	require.True(t, manager.pass(context.Background()))
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode])
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])

	// Pass 2: volume store degraded -> withdraw volume-store-ready only.
	healthy.Store(false)
	require.False(t, manager.pass(context.Background()), "unhealthy volume store must trigger fast retry cadence")
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode], "firecracker-node must remain intact")
	_, hasVSLabel := client.node.Labels[LabelVolumeStoreReady]
	assert.False(t, hasVSLabel, "volume-store-ready must be withdrawn")
	report, ok := manager.Snapshot()
	require.True(t, ok)
	assert.True(t, report.Ready, "main FirecrackerReady report must stay true")
	assert.False(t, manager.VolumeStoreSnapshot().Ready)

	// Run loop retries promptly and republishes label once healed.
	before := attempts.Load()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		manager.Run(ctx)
		close(done)
	}()
	require.Eventually(t, func() bool {
		if attempts.Load() <= before {
			return false
		}
		healthy.Store(true)
		return manager.VolumeStoreSnapshot().Ready
	}, 2*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop on cancel")
	}
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode])
}

func TestReconcilerLeavesVolumeStoreLabelUntouchedWhenUnconfigured(t *testing.T) {
	client := &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "node-1",
		Labels: map[string]string{LabelVolumeStoreReady: "true"},
	}}}
	reconciler := NewNodeReconciler(client, "node-1")
	require.NoError(t, reconciler.Apply(context.Background(), readyReport(), "T2", "", ""))
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])
}

func TestManagerWithdrawsVolumeStoreLabelWhenUnconfiguredByHotReload(t *testing.T) {
	assetsDir := filepath.Join(t.TempDir(), "fc")
	require.NoError(t, os.MkdirAll(assetsDir, 0o755))
	fake, _ := healthyProbes(t)
	client := &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}}

	manager := NewManager(ManagerConfig{
		NodeName: "node-1",
		Client:   client,
		Check:    CheckConfig{StateRoot: t.TempDir(), AssetsDir: assetsDir},
		Assets:   &AssetConfig{Dir: assetsDir, ReleaseBase: "http://127.0.0.1:1", VerifyBinary: func(string) error { return nil }},
		Probes:   fake.probes(assetsDir),
		VolumeStore: &VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "nfs4",
		},
		VolumeStoreDeps: VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				drv := drivertest.NewFakeBlockDriver(nil)
				return drv.Assembled(), volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindNFS4,
					State:  volumecontract.CapabilityReady,
					Reason: "Ready",
				}, nil
			},
		},
	})

	require.True(t, manager.pass(context.Background()))
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])

	// Hot-reload disables volumeStore -> withdraw label without touching firecracker-node.
	manager.current.VolumeStore = nil
	require.True(t, manager.pass(context.Background()))
	_, exists := client.node.Labels[LabelVolumeStoreReady]
	assert.False(t, exists, "volume-store-ready must be withdrawn when hot-reload clears mountPath")
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode])
	assert.False(t, manager.VolumeStoreSnapshot().Configured)
}

type flakyPatchNodeClient struct {
	*fakeNodeClient
	failPatch atomic.Bool
}

func (f *flakyPatchNodeClient) PatchNode(ctx context.Context, name string, patch []byte) error {
	if f.failPatch.Load() {
		return errors.New("apiserver unavailable")
	}
	return f.fakeNodeClient.PatchNode(ctx, name, patch)
}

func TestManagerRetriesFailedVolumeStoreLabelWithdrawal(t *testing.T) {
	assetsDir := filepath.Join(t.TempDir(), "fc")
	require.NoError(t, os.MkdirAll(assetsDir, 0o755))
	fake, _ := healthyProbes(t)
	client := &flakyPatchNodeClient{
		fakeNodeClient: &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}},
	}

	manager := NewManager(ManagerConfig{
		NodeName: "node-1",
		Client:   client,
		Check:    CheckConfig{StateRoot: t.TempDir(), AssetsDir: assetsDir},
		Assets:   &AssetConfig{Dir: assetsDir, ReleaseBase: "http://127.0.0.1:1", VerifyBinary: func(string) error { return nil }},
		Probes:   fake.probes(assetsDir),
		VolumeStore: &VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "nfs4",
		},
		VolumeStoreDeps: VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				drv := drivertest.NewFakeBlockDriver(nil)
				return drv.Assembled(), volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindNFS4,
					State:  volumecontract.CapabilityReady,
					Reason: "Ready",
				}, nil
			},
		},
	})

	require.True(t, manager.pass(context.Background()))
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])

	// Hot-reload clears volumeStore while PatchNode temporarily fails.
	manager.current.VolumeStore = nil
	client.failPatch.Store(true)
	require.False(t, manager.pass(context.Background()), "failed withdrawal must trigger fast retry cadence")
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])

	// Once PatchNode recovers, the pending withdrawal must still execute and clear the label.
	client.failPatch.Store(false)
	require.True(t, manager.pass(context.Background()))
	_, exists := client.node.Labels[LabelVolumeStoreReady]
	assert.False(t, exists, "pending withdrawal must remove volume-store-ready after API recovery")
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode])
}

func TestManagerIsolatesBlockedVolumeStoreCheckAndWithdrawsLabel(t *testing.T) {
	assetsDir := filepath.Join(t.TempDir(), "fc")
	require.NoError(t, os.MkdirAll(assetsDir, 0o755))
	fake, _ := healthyProbes(t)
	client := &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}}

	var calls atomic.Int32
	var shouldBlock atomic.Bool
	blockCh := make(chan struct{})

	manager := NewManager(ManagerConfig{
		NodeName:                "node-1",
		Client:                  client,
		Check:                   CheckConfig{StateRoot: t.TempDir(), AssetsDir: assetsDir},
		Assets:                  &AssetConfig{Dir: assetsDir, ReleaseBase: "http://127.0.0.1:1", VerifyBinary: func(string) error { return nil }},
		Probes:                  fake.probes(assetsDir),
		VolumeStoreCheckTimeout: 50 * time.Millisecond,
		VolumeStore: &VolumeStoreConfig{
			MountPath: t.TempDir(),
			Driver:    "nfs4",
		},
		VolumeStoreDeps: VolumeStoreDeps{
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
			OpenBackend: func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
				calls.Add(1)
				if shouldBlock.Load() {
					// Simulate an uninterruptible kernel NFS call ignoring ctx cancellation.
					<-blockCh
				}
				drv := drivertest.NewFakeBlockDriver(nil)
				return drv.Assembled(), volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindNFS4,
					State:  volumecontract.CapabilityReady,
					Reason: "Ready",
				}, nil
			},
		},
	})

	// Pass 1: healthy -> both labels published.
	require.True(t, manager.pass(context.Background()))
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode])
	assert.Equal(t, "true", client.node.Labels[LabelVolumeStoreReady])

	// Pass 2: blocked storage check times out promptly without blocking host readiness.
	shouldBlock.Store(true)
	start := time.Now()
	require.False(t, manager.pass(context.Background()))
	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, "true", client.node.Labels[LabelFirecrackerNode])
	_, hasVS := client.node.Labels[LabelVolumeStoreReady]
	assert.False(t, hasVS, "volume-store-ready must be withdrawn on timeout")
	report, ok := manager.Snapshot()
	require.True(t, ok)
	assert.True(t, report.Ready, "FirecrackerReady must remain true while storage is blocked")
	assert.Equal(t, "VolumeStoreCheckTimedOut", manager.VolumeStoreSnapshot().Reason)

	// Pass 3 while still blocked must not spawn a second goroutine.
	callsDuringBlock := calls.Load()
	require.False(t, manager.pass(context.Background()))
	assert.Equal(t, callsDuringBlock, calls.Load(), "single-flight must prevent goroutine pile-up")

	// Unblock storage and verify subsequent pass recovers cleanly.
	shouldBlock.Store(false)
	close(blockCh)
	require.Eventually(t, func() bool {
		return manager.pass(context.Background()) && client.node.Labels[LabelVolumeStoreReady] == "true"
	}, 2*time.Second, 10*time.Millisecond)
}
