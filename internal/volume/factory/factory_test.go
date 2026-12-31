package factory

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

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivers/posix"
	"fast-sandbox/internal/volume/drivertest"
)

func TestOpenVolumeBackendAutoDetectsPOSIX(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()

	f := New(volumecatalog.Builtin())
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindPOSIX, func(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		return posix.Open(ctx, posix.Config{
			MountPath:              cfg.MountPath,
			NodeName:               cfg.NodeName,
			DeliveryMode:           cfg.DeliveryMode,
			Provision:              cfg.Provision,
			OnLeaseConflict:        cfg.OnLeaseConflict,
			ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
			CheckMountIsolated:     func(string) (bool, error) { return true, nil },
		})
	}))
	assembled, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
		Driver:    volumecontract.DriverKindAuto,
		MountPath: mountPath,
		NodeName:  "node-a",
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

func TestOpenVolumeBackendBoundsBlockingInitialProbeAndSharesSingleFlight(t *testing.T) {
	unblock := make(chan struct{})
	var calls atomic.Int32

	f := New(volumecatalog.Builtin())
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindNFS4, func(context.Context, BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		drv := drivertest.NewFakeBlockDriver(nil)
		return volumecontract.AssembledVolumeBackend{
			Driver: drv,
			Probe: func(_ context.Context) volumecontract.CapabilityReport {
				// Ignore ctx.Done() to model a hung kernel statfs/fdatasync syscall.
				if calls.Add(1) == 1 {
					<-unblock
				}
				return volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindNFS4,
					State:  volumecontract.CapabilityReady,
					Reason: "Ready",
				}
			},
			Close: drv.Close,
		}, nil
	}))

	start := time.Now()
	assembled, report, err := f.OpenVolumeBackend(context.Background(), BackendConfig{
		Driver:       volumecatalog.DriverKindNFS4,
		MountPath:    t.TempDir(),
		ProbeTimeout: 40 * time.Millisecond,
	})
	require.NoError(t, err, "blocking initial probe must return degraded without failing Fastlet startup")
	assert.Less(t, time.Since(start), 500*time.Millisecond)
	assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
	assert.Equal(t, reasonVolumeProbeTimedOut, report.Reason)
	assert.Equal(t, volumecatalog.DriverKindNFS4, report.Driver)
	assert.Equal(t, int32(1), calls.Load())

	// Subsequent probe calls while the initial syscall is still blocked must return
	// immediately and reuse the single-flight guard without spawning new goroutines.
	fastStart := time.Now()
	second := assembled.Probe(context.Background())
	assert.Less(t, time.Since(fastStart), 20*time.Millisecond)
	assert.Equal(t, volumecontract.CapabilityDegraded, second.State)
	assert.Equal(t, reasonVolumeProbeTimedOut, second.Reason)
	assert.Equal(t, int32(1), calls.Load())

	// Once the hung syscall returns, probing recovers Ready automatically.
	close(unblock)
	require.Eventually(t, func() bool {
		rep := assembled.Probe(context.Background())
		return rep.State == volumecontract.CapabilityReady
	}, time.Second, 10*time.Millisecond)
	require.NoError(t, assembled.Close())
}

func TestOpenVolumeBackendZeroProbeTimeoutRunsSynchronously(t *testing.T) {
	started := make(chan struct{})
	unblock := make(chan struct{})

	f := New(volumecatalog.Builtin())
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindNFS4, func(context.Context, BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		drv := drivertest.NewFakeBlockDriver(nil)
		return volumecontract.AssembledVolumeBackend{
			Driver: drv,
			Probe: func(ctx context.Context) volumecontract.CapabilityReport {
				close(started)
				select {
				case <-unblock:
					return volumecontract.CapabilityReport{
						Driver: volumecatalog.DriverKindNFS4,
						State:  volumecontract.CapabilityReady,
						Reason: "Ready",
					}
				case <-ctx.Done():
					return volumecontract.CapabilityReport{
						Driver:  volumecatalog.DriverKindNFS4,
						State:   volumecontract.CapabilityDegraded,
						Reason:  "Canceled",
						Message: ctx.Err().Error(),
					}
				}
			},
			Close: drv.Close,
		}, nil
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		assembled, report, err := f.OpenVolumeBackend(ctx, BackendConfig{
			Driver:    volumecatalog.DriverKindNFS4,
			MountPath: t.TempDir(),
		})
		assert.NoError(t, err)
		if assembled.Close != nil {
			_ = assembled.Close()
		}
		done <- report
	}()

	<-started
	// With ProbeTimeout == 0, OpenVolumeBackend must remain blocked on the
	// caller's own goroutine (preserving caller-side single-flight) until the
	// probe completes or the caller's context is canceled.
	select {
	case rep := <-done:
		t.Fatalf("expected synchronous probe to remain blocked, got %+v", rep)
	case <-time.After(30 * time.Millisecond):
	}

	cancel()
	rep := <-done
	assert.Equal(t, volumecontract.CapabilityDegraded, rep.State)
	assert.Equal(t, "Canceled", rep.Reason)
	close(unblock)
}

func TestOpenVolumeBackendBoundsBlockingMatchAuto(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	cat, err := volumecatalog.New(volumecatalog.DriverDefinition{
		Kind:     volumecatalog.DriverKindJuiceFS,
		Priority: volumecatalog.DefaultPrioritySpecialized,
		MatchAuto: func(_ context.Context, _ volumecatalog.ProbeInput) (bool, error) {
			<-unblock
			return true, nil
		},
	})
	require.NoError(t, err)

	f := New(cat)
	f.statFS = func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil }

	start := time.Now()
	_, report, err := f.OpenVolumeBackend(context.Background(), BackendConfig{
		Driver:       volumecontract.DriverKindAuto,
		MountPath:    t.TempDir(),
		ProbeTimeout: 40 * time.Millisecond,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapabilityUnavailable)
	assert.Less(t, time.Since(start), 500*time.Millisecond)
	assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
	assert.Equal(t, "VolumeAutoDetectFailed", report.Reason)
}

func TestOpenVolumeBackendAutoRejectsMountTypeChangeMidOpen(t *testing.T) {
	var statCalls atomic.Int32
	var closeCalls atomic.Int32

	f := New(volumecatalog.Builtin())
	f.statFS = func(string) (int64, error) {
		if statCalls.Add(1) == 1 {
			return 0x58465342, nil // local XFS before shared mount arrives
		}
		return volumecatalog.FUSESuperMagic, nil // JuiceFS mounted mid-open
	}
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindPOSIX, func(context.Context, BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		drv := drivertest.NewFakeBlockDriver(nil)
		return volumecontract.AssembledVolumeBackend{
			Driver: drv,
			Probe:  drv.Probe,
			Close: func() error {
				closeCalls.Add(1)
				return drv.Close()
			},
		}, nil
	}))

	_, report, err := f.OpenVolumeBackend(context.Background(), BackendConfig{
		Driver:    volumecontract.DriverKindAuto,
		MountPath: t.TempDir(),
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapabilityUnavailable)
	assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
	assert.Equal(t, reasonVolumeAutoDetectChanged, report.Reason)
	assert.Equal(t, int32(1), closeCalls.Load(), "mismatched auto-detected backend must be closed immediately")
}

func TestWrapBoundedSingleFlightProbeCallerCancelDoesNotPoisonFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	wrapped := WrapBoundedSingleFlightProbe(volumecatalog.DriverKindNFS4, func(context.Context) volumecontract.CapabilityReport {
		calls.Add(1)
		close(started)
		<-release
		return volumecontract.CapabilityReport{
			Driver: volumecatalog.DriverKindNFS4,
			State:  volumecontract.CapabilityReady,
			Reason: "Ready",
		}
	}, time.Second)

	caller1Ctx, cancelCaller1 := context.WithCancel(context.Background())
	caller1Done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		caller1Done <- wrapped(caller1Ctx)
	}()
	<-started

	caller2Done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		caller2Done <- wrapped(context.Background())
	}()

	// Cancel caller 1 early while the detached probe's own timeout is still valid.
	cancelCaller1()
	rep1 := <-caller1Done
	assert.Equal(t, volumecontract.CapabilityDegraded, rep1.State)
	assert.NotEqual(t, reasonVolumeProbeTimedOut, rep1.Reason, "early caller cancellation must not report probe timeout")

	// A third caller arriving after caller 1 canceled must still join the active healthy flight, not see timedOut poisoning.
	caller3Done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		caller3Done <- wrapped(context.Background())
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)

	rep2 := <-caller2Done
	rep3 := <-caller3Done
	assert.Equal(t, volumecontract.CapabilityReady, rep2.State)
	assert.Equal(t, volumecontract.CapabilityReady, rep3.State)
	assert.Equal(t, int32(1), calls.Load())
}
