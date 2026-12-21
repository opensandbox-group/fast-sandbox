package factory

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

func TestOpenVolumeBackendAutoDetectsPOSIX(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()

	f := New(volumecatalog.Builtin())
	assembled, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
		Driver:          volumecontract.DriverKindAuto,
		MountPath:       mountPath,
		NodeName:        "node-a",
		AllowRootDevice: true,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, assembled.Close()) }()

	assert.Equal(t, volumecatalog.DriverKindPOSIX, assembled.Driver.Name())
	assert.True(t, report.Ready())
	assert.Equal(t, volumecatalog.DriverKindPOSIX, report.Driver)
}

func TestOpenVolumeBackendAutoDispatchesSpecializedDriverByStatFS(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name     string
		fsType   int64
		setup    func(t *testing.T, dir string)
		wantKind volumecontract.DriverKind
	}{
		{name: "nfs4", fsType: volumecatalog.NFSSuperMagic, wantKind: volumecatalog.DriverKindNFS4},
		{name: "cephfs", fsType: volumecatalog.CephSuperMagic, wantKind: volumecatalog.DriverKindCephFS},
		{
			name:   "juicefs",
			fsType: volumecatalog.FUSESuperMagic,
			setup: func(t *testing.T, dir string) {
				require.NoError(t, os.WriteFile(filepath.Join(dir, ".jfs.config"), []byte(`{}`), 0o600))
			},
			wantKind: volumecatalog.DriverKindJuiceFS,
		},
		{name: "posix fallback", fsType: 0x58465342, wantKind: volumecatalog.DriverKindPOSIX},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mountPath := t.TempDir()
			if tc.setup != nil {
				tc.setup(t, mountPath)
			}
			f := New(volumecatalog.Builtin())
			f.statFS = func(string) (int64, error) { return tc.fsType, nil }
			openedDriver := drivertest.NewFakeBlockDriver(nil)
			var openedKind volumecontract.DriverKind
			require.NoError(t, f.RegisterOpener(tc.wantKind, func(_ context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
				openedKind = cfg.Driver
				b := openedDriver.Assembled()
				origProbe := b.Probe
				b.Probe = func(ctx context.Context) volumecontract.CapabilityReport {
					r := origProbe(ctx)
					r.Driver = ""
					return r
				}
				return b, nil
			}))

			assembled, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
				MountPath: mountPath,
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, assembled.Close()) }()

			assert.True(t, report.Ready())
			assert.Equal(t, tc.wantKind, openedKind)
			assert.Equal(t, tc.wantKind, report.Driver)
			assert.Equal(t, openedDriver, assembled.Driver)
		})
	}
}

func TestOpenVolumeBackendRealSpecializedOpeners(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []volumecontract.DriverKind{
		volumecatalog.DriverKindNFS4,
		volumecatalog.DriverKindJuiceFS,
		volumecatalog.DriverKindCephFS,
	} {
		t.Run("real-opener/"+string(kind), func(t *testing.T) {
			f := New(volumecatalog.Builtin())
			assembled, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
				Driver:    kind,
				MountPath: t.TempDir(),
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, assembled.Close()) }()
			assert.Equal(t, kind, assembled.Driver.Name())
			assert.Equal(t, kind, report.Driver)
			assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		})
	}
}

func TestOpenVolumeBackendRejectsAnyFUSEOverCSIPVC(t *testing.T) {
	ctx := context.Background()
	for _, driver := range []volumecontract.DriverKind{volumecontract.DriverKindAuto, volumecatalog.DriverKindPOSIX, volumecatalog.DriverKindJuiceFS} {
		t.Run("driver="+string(driver), func(t *testing.T) {
			f := New(volumecatalog.Builtin())
			f.statFS = func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil }

			_, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
				Driver:       driver,
				MountPath:    t.TempDir(), // no .config -> would fall through to posix without factory guard
				DeliveryMode: volumecatalog.DeliveryModeCSIPVC,
			})
			require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)
			assert.Equal(t, volumecontract.CapabilityUnsupported, report.State)
			assert.Equal(t, "FUSEOverCSIPVCRejected", report.Reason)
		})
	}
}

func TestOpenVolumeBackendKeepsBackendOpenWhenProbeDegraded(t *testing.T) {
	ctx := context.Background()
	closeCalls := 0

	cat := volumecatalog.Builtin()
	f := New(cat)
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindPOSIX, func(context.Context, BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		drv := drivertest.NewFakeBlockDriver(nil)
		drv.SetDegraded(true)
		return volumecontract.AssembledVolumeBackend{
			Driver: drv,
			Probe:  drv.Probe,
			Close: func() error {
				closeCalls++
				return drv.Close()
			},
		}, nil
	}))

	assembled, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
		Driver:    volumecatalog.DriverKindPOSIX,
		MountPath: t.TempDir(),
	})
	require.NoError(t, err)
	assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
	assert.Equal(t, "FakeBlockDegraded", report.Reason)
	assert.Zero(t, closeCalls, "degraded probe must not close backend or crash-loop Fastlet")

	require.NoError(t, assembled.Close())
	require.NoError(t, assembled.Close(), "wrapped Close must be idempotent")
	assert.Equal(t, 1, closeCalls)
}

func TestOpenVolumeBackendClosesResourcesOnUnsupportedOrMalformedBackend(t *testing.T) {
	ctx := context.Background()
	closeErr := errors.New("close failed")

	cases := []struct {
		name       string
		assembled  volumecontract.AssembledVolumeBackend
		wantReason string
	}{
		{
			name: "missing driver",
			assembled: volumecontract.AssembledVolumeBackend{
				Probe: func(context.Context) volumecontract.CapabilityReport {
					return volumecontract.CapabilityReport{State: volumecontract.CapabilityReady}
				},
			},
			wantReason: reasonVolumeDriverMissing,
		},
		{
			name: "missing probe",
			assembled: volumecontract.AssembledVolumeBackend{
				Driver: drivertest.NewFakeBlockDriver(nil),
			},
			wantReason: reasonVolumeProbeMissing,
		},
		{
			name: "unsupported probe state",
			assembled: volumecontract.AssembledVolumeBackend{
				Driver: drivertest.NewFakeBlockDriver(nil),
				Probe: func(context.Context) volumecontract.CapabilityReport {
					return volumecontract.CapabilityReport{
						State:   volumecontract.CapabilityUnsupported,
						Reason:  "FUSEOverCSIPVCRejected",
						Message: "FUSE cannot use csi-pvc delivery mode",
					}
				},
			},
			wantReason: "FUSEOverCSIPVCRejected",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			closeCalls := 0
			f := New(volumecatalog.Builtin())
			require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindPOSIX, func(context.Context, BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
				b := tc.assembled
				b.Close = func() error {
					closeCalls++
					return closeErr
				}
				return b, nil
			}))

			_, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
				Driver:    volumecatalog.DriverKindPOSIX,
				MountPath: t.TempDir(),
			})
			require.ErrorIs(t, err, volumecontract.ErrVolumeCapabilityUnavailable)
			require.ErrorIs(t, err, closeErr)
			assert.Equal(t, 1, closeCalls)
			assert.Equal(t, tc.wantReason, report.Reason)
		})
	}
}

func TestOpenVolumeBackendUnsupportedDriver(t *testing.T) {
	f := New(volumecatalog.Builtin())
	_, report, err := f.OpenVolumeBackend(context.Background(), BackendConfig{
		Driver:    volumecontract.DriverKind("unknown-driver"),
		MountPath: t.TempDir(),
	})
	require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)
	assert.Equal(t, volumecontract.CapabilityUnsupported, report.State)
	assert.Equal(t, reasonVolumeDriverUnsupported, report.Reason)
}

func TestCloseStackLIFOAndErrorAggregation(t *testing.T) {
	var order []string
	err1 := errors.New("first closer failed")
	err3 := errors.New("third closer failed")

	var stack CloseStack
	stack.Push(nil)
	stack.Push(func() error {
		order = append(order, "first")
		return err1
	})
	stack.Push(func() error {
		order = append(order, "second")
		return nil
	})
	stack.Push(func() error {
		order = append(order, "third")
		return err3
	})

	err := stack.Close()
	require.ErrorIs(t, err, err1)
	require.ErrorIs(t, err, err3)
	assert.Equal(t, []string{"third", "second", "first"}, order)

	// Subsequent calls are no-ops.
	require.NoError(t, stack.Close())
	assert.Equal(t, []string{"third", "second", "first"}, order)
}
