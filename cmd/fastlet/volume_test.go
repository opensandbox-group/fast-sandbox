package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastlet/server"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/nodecleanup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	runtimefactory "fast-sandbox/internal/runtime/factory"
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
	volumefactory "fast-sandbox/internal/volume/factory"
)

func TestRunVolumeBackendAssemblyAndLIFOShutdown(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", "/var/lib/fast-sandbox/volumes")
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "posix")
	t.Setenv("FAST_SANDBOX_VOLUME_DELIVERY_MODE", "hostpath")
	t.Setenv("NODE_NAME", "node-vol-1")

	h := newFastletTestHarness(t)
	fakeVol := drivertest.NewFakeBlockDriver(drivertest.NewFakeBlockStore())
	var capturedVolCfg volumefactory.BackendConfig
	var capturedProbe volumecontract.ProbeFunc

	h.deps.openVolumeBackend = func(_ context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
		capturedVolCfg = cfg
		assembled := fakeVol.Assembled()
		origClose := assembled.Close
		assembled.Close = func() error {
			h.recorder.record("volumeBackend")
			return origClose()
		}
		return assembled, volumecontract.CapabilityReport{
			Driver: fakeVol.Name(),
			State:  volumecontract.CapabilityReady,
			Reason: "Ready",
		}, nil
	}
	baseNewMgr := h.deps.newSandboxManager
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		capturedProbe = cfg.VolumeProbe
		return baseNewMgr(backend, probe, cfg)
	}

	err := runWithDeps(context.Background(), h.deps)
	require.NoError(t, err)

	assert.Equal(t, volumecontract.DriverKind("posix"), capturedVolCfg.Driver)
	assert.Equal(t, "/var/lib/fast-sandbox/volumes", capturedVolCfg.MountPath)
	assert.Equal(t, "node-vol-1", capturedVolCfg.NodeName)
	assert.Equal(t, "hostpath", capturedVolCfg.DeliveryMode)

	require.NotNil(t, h.capturedBackendCfg)
	assert.Same(t, fakeVol, h.capturedBackendCfg.VolumeDriver)
	require.NotNil(t, capturedProbe)

	// LIFO shutdown must close volumeBackend strictly AFTER sandboxManager and runtime.
	assert.Equal(t,
		[]string{"backgroundLoops", "sandboxManager", "runtime", "volumeBackend", "networkManager", "tracing"},
		h.recorder.snapshot(),
	)
}

func TestRunVolumeBackendDegradedProbeReportsStatusWithoutCrashLoop(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", "/var/lib/fast-sandbox/volumes")
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "juicefs")

	h := newFastletTestHarness(t)
	fakeVol := drivertest.NewFakeBlockDriver(drivertest.NewFakeBlockStore())
	fakeVol.SetDegraded(true)

	h.deps.openVolumeBackend = func(ctx context.Context, _ volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
		assembled := fakeVol.Assembled()
		report := assembled.Probe(ctx)
		return assembled, report, nil
	}
	baseOpenBackend := h.deps.openBackend
	h.deps.openBackend = func(ctx context.Context, cfg runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error) {
		assembled, report, err := baseOpenBackend(ctx, cfg)
		assembled.Backend.Capabilities.Node.Volumes = cfg.VolumeDriver != nil
		return assembled, report, err
	}
	baseNewMgr := h.deps.newSandboxManager
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		cfg.RecoverOnStart = false
		return baseNewMgr(backend, probe, cfg)
	}

	var diagDegraded, diagReady fastletapi.RuntimeDiagnostics
	var hbDegraded, hbReady fastletapi.HeartbeatResponse

	h.deps.serveServer = func(ctx context.Context, _ net.Listener, mgr *fastletsandbox.SandboxManager, _ *fastletauth.Authenticator) error {
		srv := server.NewFastletServer(":0", mgr)
		handler := srv.Handler()

		// 1. Degraded probe must report status without crashing or marking RuntimeReady=false.
		diagDegraded = mgr.RuntimeDiagnostics(ctx)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
		require.Equal(t, http.StatusOK, rec.Code)
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&hbDegraded))

		// 2. When storage recovers, CapabilityVolumes reappears on heartbeat.
		fakeVol.SetDegraded(false)
		diagReady = mgr.RuntimeDiagnostics(ctx)
		rec2 := httptest.NewRecorder()
		handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
		require.Equal(t, http.StatusOK, rec2.Code)
		require.NoError(t, json.NewDecoder(rec2.Body).Decode(&hbReady))
		return nil
	}

	require.NoError(t, runWithDeps(context.Background(), h.deps))

	assert.Equal(t, string(volumecontract.CapabilityDegraded), diagDegraded.VolumeState)
	assert.Equal(t, "FakeBlockDegraded", diagDegraded.VolumeReason)
	assert.Equal(t, string(drivertest.DriverKindFakeBlock), diagDegraded.VolumeDriver)

	assert.True(t, hbDegraded.RuntimeReady, "degraded volume probe must not mark core runtime unready")
	assert.Equal(t, string(volumecontract.CapabilityDegraded), hbDegraded.VolumeState)
	assert.Equal(t, "FakeBlockDegraded", hbDegraded.VolumeReason)
	assert.NotContains(t, hbDegraded.Capabilities, fastletapi.CapabilityVolumes)

	assert.Equal(t, string(volumecontract.CapabilityReady), diagReady.VolumeState)
	assert.Equal(t, string(volumecontract.CapabilityReady), hbReady.VolumeState)
	assert.Contains(t, hbReady.Capabilities, fastletapi.CapabilityVolumes)
}

func TestRunVolumeBackendSkippedWhenEnvUnset(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", "")
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "")

	h := newFastletTestHarness(t)
	openCalled := false
	h.deps.openVolumeBackend = func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
		openCalled = true
		return volumecontract.AssembledVolumeBackend{}, volumecontract.CapabilityReport{}, nil
	}
	var capturedProbe volumecontract.ProbeFunc
	baseNewMgr := h.deps.newSandboxManager
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		capturedProbe = cfg.VolumeProbe
		return baseNewMgr(backend, probe, cfg)
	}

	require.NoError(t, runWithDeps(context.Background(), h.deps))
	assert.False(t, openCalled)
	require.NotNil(t, h.capturedBackendCfg)
	assert.Nil(t, h.capturedBackendCfg.VolumeDriver)
	assert.Nil(t, capturedProbe)
}

func TestRunVolumeBackendBlockingInitialProbeDoesNotStallStartup(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", t.TempDir())
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "nfs4")

	unblock := make(chan struct{})
	defer close(unblock)

	f := volumefactory.New(volumecatalog.Builtin())
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindNFS4, func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		drv := drivertest.NewFakeBlockDriver(drivertest.NewFakeBlockStore())
		return volumecontract.AssembledVolumeBackend{
			Driver: drv,
			Probe: func(_ context.Context) volumecontract.CapabilityReport {
				<-unblock
				return volumecontract.CapabilityReport{State: volumecontract.CapabilityReady}
			},
			Close: drv.Close,
		}, nil
	}))

	h := newFastletTestHarness(t)
	h.deps.openVolumeBackend = func(ctx context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
		assert.Equal(t, volumeStartupProbeTimeout, cfg.ProbeTimeout)
		cfg.ProbeTimeout = 40 * time.Millisecond
		return f.OpenVolumeBackend(ctx, cfg)
	}
	baseNewMgr := h.deps.newSandboxManager
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		cfg.RecoverOnStart = false
		return baseNewMgr(backend, probe, cfg)
	}

	var hb fastletapi.HeartbeatResponse
	h.deps.serveServer = func(_ context.Context, _ net.Listener, mgr *fastletsandbox.SandboxManager, _ *fastletauth.Authenticator) error {
		srv := server.NewFastletServer(":0", mgr)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
		require.Equal(t, http.StatusOK, rec.Code)
		return json.NewDecoder(rec.Body).Decode(&hb)
	}

	start := time.Now()
	require.NoError(t, runWithDeps(context.Background(), h.deps))
	assert.Less(t, time.Since(start), time.Second, "blocked volume probe must not stall Fastlet startup")
	assert.True(t, hb.RuntimeReady)
	assert.Equal(t, string(volumecontract.CapabilityDegraded), hb.VolumeState)
	assert.Equal(t, "VolumeProbeTimedOut", hb.VolumeReason)
}

func TestRunAutoVolumeBackendReResolvesAfterDegradedPOSIXFallback(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", t.TempDir())
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "auto")

	var mountArrived atomic.Bool
	var posixCloseCalls atomic.Int32
	var juicefsCloseCalls atomic.Int32
	var posixPrepareCalls atomic.Int32
	var juicefsPrepareCalls atomic.Int32

	posixStore := drivertest.NewFakeBlockStore()
	posixFake := drivertest.NewFakeBlockDriver(posixStore)
	juicefsStore := drivertest.NewFakeBlockStore()
	juicefsFake := drivertest.NewFakeBlockDriver(juicefsStore)

	h := newFastletTestHarness(t)
	h.deps.openVolumeBackend = func(_ context.Context, _ volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
		if !mountArrived.Load() {
			// Mount not yet present: auto fell back to degraded posix.
			return volumecontract.AssembledVolumeBackend{
					Driver: &countingVolumeDriver{VolumeDriver: posixFake, name: volumecatalog.DriverKindPOSIX, prepares: &posixPrepareCalls},
					Probe: func(context.Context) volumecontract.CapabilityReport {
						return volumecontract.CapabilityReport{
							Driver: volumecatalog.DriverKindPOSIX,
							State:  volumecontract.CapabilityDegraded,
							Reason: "MountPointNotIsolated",
						}
					},
					Close: func() error {
						posixCloseCalls.Add(1)
						return nil
					},
				}, volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindPOSIX,
					State:  volumecontract.CapabilityDegraded,
					Reason: "MountPointNotIsolated",
				}, nil
		}
		// Shared JuiceFS mount arrived: auto now resolves Ready juicefs.
		return volumecontract.AssembledVolumeBackend{
				Driver: &countingVolumeDriver{VolumeDriver: juicefsFake, name: volumecatalog.DriverKindJuiceFS, prepares: &juicefsPrepareCalls},
				Probe: func(context.Context) volumecontract.CapabilityReport {
					return volumecontract.CapabilityReport{
						Driver: volumecatalog.DriverKindJuiceFS,
						State:  volumecontract.CapabilityReady,
						Reason: "Ready",
					}
				},
				Close: func() error {
					juicefsCloseCalls.Add(1)
					return nil
				},
			}, volumecontract.CapabilityReport{
				Driver: volumecatalog.DriverKindJuiceFS,
				State:  volumecontract.CapabilityReady,
				Reason: "Ready",
			}, nil
	}
	baseOpenBackend := h.deps.openBackend
	h.deps.openBackend = func(ctx context.Context, cfg runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error) {
		assembled, report, err := baseOpenBackend(ctx, cfg)
		assembled.Backend.Capabilities.Node.Volumes = cfg.VolumeDriver != nil
		return assembled, report, err
	}
	baseNewMgr := h.deps.newSandboxManager
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		cfg.RecoverOnStart = false
		return baseNewMgr(backend, probe, cfg)
	}

	var hbDegraded, hbReady fastletapi.HeartbeatResponse
	h.deps.serveServer = func(ctx context.Context, _ net.Listener, mgr *fastletsandbox.SandboxManager, _ *fastletauth.Authenticator) error {
		srv := server.NewFastletServer(":0", mgr)
		handler := srv.Handler()

		// 1. Degraded posix fallback must have been closed immediately and NOT pinned.
		require.Equal(t, int32(1), posixCloseCalls.Load(), "degraded auto fallback backend must be closed instead of cached")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
		require.Equal(t, http.StatusOK, rec.Code)
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&hbDegraded))

		// Volume operations while unresolved must fail closed and never hit posix.
		_, prepErr := h.capturedBackendCfg.VolumeDriver.Prepare(ctx, fastletapi.SandboxIdentity{Namespace: "default", SandboxUID: "sb-1"}, volumecontract.VolumeRequest{
			ClaimName: "ws-1", SizeBytes: 1 << 30, CreateIfNotExists: true, CacheType: volumecontract.CacheTypeUnsafe,
		})
		require.ErrorIs(t, prepErr, volumecontract.ErrVolumeCapabilityUnavailable)
		assert.Zero(t, posixPrepareCalls.Load())

		// 2. Shared JuiceFS mount arrives: next probe re-resolves and pins juicefs.
		mountArrived.Store(true)
		rec2 := httptest.NewRecorder()
		handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
		require.Equal(t, http.StatusOK, rec2.Code)
		require.NoError(t, json.NewDecoder(rec2.Body).Decode(&hbReady))

		assert.Equal(t, volumecatalog.DriverKindJuiceFS, h.capturedBackendCfg.VolumeDriver.Name())
		_, prepErr = h.capturedBackendCfg.VolumeDriver.Prepare(ctx, fastletapi.SandboxIdentity{Namespace: "default", SandboxUID: "sb-2"}, volumecontract.VolumeRequest{
			ClaimName: "ws-2", SizeBytes: 1 << 30, CreateIfNotExists: true, CacheType: volumecontract.CacheTypeUnsafe,
		})
		require.NoError(t, prepErr)
		assert.Equal(t, int32(1), juicefsPrepareCalls.Load())
		assert.Zero(t, posixPrepareCalls.Load())
		return nil
	}

	require.NoError(t, runWithDeps(context.Background(), h.deps))
	assert.True(t, hbDegraded.RuntimeReady)
	assert.Equal(t, string(volumecontract.CapabilityDegraded), hbDegraded.VolumeState)
	assert.NotContains(t, hbDegraded.Capabilities, fastletapi.CapabilityVolumes)
	assert.Equal(t, string(volumecontract.CapabilityReady), hbReady.VolumeState)
	assert.Contains(t, hbReady.Capabilities, fastletapi.CapabilityVolumes)
	assert.Equal(t, int32(1), juicefsCloseCalls.Load(), "resolved auto backend must close on LIFO shutdown")
}

func TestRunAutoVolumeBackendBoundsBlockingMatchAutoWithSingleFlight(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", t.TempDir())
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "auto")

	unblock := make(chan struct{})
	var matchCalls atomic.Int32
	var closeCalls atomic.Int32

	cat, err := volumecatalog.New(volumecatalog.DriverDefinition{
		Kind:     volumecatalog.DriverKindJuiceFS,
		Priority: volumecatalog.DefaultPrioritySpecialized,
		MatchAuto: func(_ context.Context, _ volumecatalog.ProbeInput) (bool, error) {
			// Ignore ctx.Done() to model FindJuiceFSConfig's blocking os.Stat on a hung FUSE mount.
			if matchCalls.Add(1) == 1 {
				<-unblock
			}
			return true, nil
		},
	})
	require.NoError(t, err)

	f := volumefactory.New(cat)
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindJuiceFS, func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		drv := drivertest.NewFakeBlockDriver(drivertest.NewFakeBlockStore())
		return volumecontract.AssembledVolumeBackend{
			Driver: drv,
			Probe: func(context.Context) volumecontract.CapabilityReport {
				return volumecontract.CapabilityReport{
					Driver: volumecatalog.DriverKindJuiceFS,
					State:  volumecontract.CapabilityReady,
					Reason: "Ready",
				}
			},
			Close: func() error {
				closeCalls.Add(1)
				return drv.Close()
			},
		}, nil
	}))

	h := newFastletTestHarness(t)
	h.deps.volumeStartupTimeout = 40 * time.Millisecond
	h.deps.openVolumeBackend = f.OpenVolumeBackend
	baseOpenBackend := h.deps.openBackend
	h.deps.openBackend = func(ctx context.Context, cfg runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error) {
		assembled, report, err := baseOpenBackend(ctx, cfg)
		assembled.Backend.Capabilities.Node.Volumes = cfg.VolumeDriver != nil
		return assembled, report, err
	}
	baseNewMgr := h.deps.newSandboxManager
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		cfg.RecoverOnStart = false
		return baseNewMgr(backend, probe, cfg)
	}

	var hbBlocked, hbRecovered fastletapi.HeartbeatResponse
	h.deps.serveServer = func(_ context.Context, _ net.Listener, mgr *fastletsandbox.SandboxManager, _ *fastletauth.Authenticator) error {
		srv := server.NewFastletServer(":0", mgr)
		handler := srv.Handler()

		// Multiple heartbeats while MatchAuto is blocked must return immediately
		// and preserve single-flight (matchCalls stays 1).
		for range 3 {
			fastStart := time.Now()
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
			require.Equal(t, http.StatusOK, rec.Code)
			assert.Less(t, time.Since(fastStart), 25*time.Millisecond)
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&hbBlocked))
		}
		assert.Equal(t, int32(1), matchCalls.Load(), "single-flight must prevent piling up blocked MatchAuto goroutines")

		// Once FUSE unblocks, the single flight completes and heartbeat advertises Ready.
		close(unblock)
		require.Eventually(t, func() bool {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
			if rec.Code != http.StatusOK {
				return false
			}
			if err := json.NewDecoder(rec.Body).Decode(&hbRecovered); err != nil {
				return false
			}
			return hbRecovered.VolumeState == string(volumecontract.CapabilityReady)
		}, time.Second, 10*time.Millisecond)
		return nil
	}

	start := time.Now()
	require.NoError(t, runWithDeps(context.Background(), h.deps))
	assert.Less(t, time.Since(start), time.Second, "blocked auto MatchAuto must not stall Fastlet startup")
	assert.True(t, hbBlocked.RuntimeReady)
	assert.Equal(t, string(volumecontract.CapabilityDegraded), hbBlocked.VolumeState)
	assert.Equal(t, "VolumeProbeTimedOut", hbBlocked.VolumeReason)
	assert.Contains(t, hbRecovered.Capabilities, fastletapi.CapabilityVolumes)
	assert.Equal(t, int32(1), closeCalls.Load())
}

type countingVolumeDriver struct {
	volumecontract.VolumeDriver
	name     volumecontract.DriverKind
	prepares *atomic.Int32
}

func (c *countingVolumeDriver) Name() volumecontract.DriverKind { return c.name }

func (c *countingVolumeDriver) Prepare(ctx context.Context, owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest) (volumecontract.PreparedVolume, error) {
	c.prepares.Add(1)
	return c.VolumeDriver.Prepare(ctx, owner, req)
}

func TestRunVolumeBackendAsksNodeJanitorToReconcileLeaseConflicts(t *testing.T) {
	socketDir, err := os.MkdirTemp("", "fsb-janitor")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socketPath := filepath.Join(socketDir, "janitor.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	received := make(chan nodecleanup.ReconcileVolumeRequest, 1)
	janitor := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req nodecleanup.ReconcileVolumeRequest
			if r.URL.Path != nodecleanup.ReconcileVolumePath || json.NewDecoder(r.Body).Decode(&req) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			received <- req
			w.WriteHeader(http.StatusNoContent)
		}),
		ReadHeaderTimeout: time.Second,
	}
	go func() { _ = janitor.Serve(listener) }()
	t.Cleanup(func() { _ = janitor.Close() })

	t.Setenv("FAST_SANDBOX_VOLUME_MOUNT_PATH", "/var/lib/fast-sandbox/volumes")
	t.Setenv("FAST_SANDBOX_VOLUME_DRIVER", "posix")
	t.Setenv("FAST_SANDBOX_NODE_CLEANUP_SOCKET", socketPath)

	h := newFastletTestHarness(t)
	fakeVol := drivertest.NewFakeBlockDriver(drivertest.NewFakeBlockStore())
	var capturedVolCfg volumefactory.BackendConfig
	h.deps.openVolumeBackend = func(_ context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
		capturedVolCfg = cfg
		return fakeVol.Assembled(), volumecontract.CapabilityReport{Driver: fakeVol.Name(), State: volumecontract.CapabilityReady}, nil
	}
	require.NoError(t, runWithDeps(context.Background(), h.deps))

	require.NotNil(t, capturedVolCfg.OnLeaseConflict, "a Prepare blocked by residual leases must be able to ask NodeJanitor for dead-lease recovery")
	require.NoError(t, capturedVolCfg.OnLeaseConflict(context.Background(), volumecontract.VolumeClaimReconcileRequest{
		Namespace: "team-a",
		ClaimName: "workspace",
	}))
	assert.Equal(t, nodecleanup.ReconcileVolumeRequest{Namespace: "team-a", ClaimName: "workspace"}, <-received)
}

func TestAutoVolumeBackendCallerCancelDoesNotPoisonSingleFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var openCalls atomic.Int32

	backend := newDeferredAutoVolumeBackend(
		volumefactory.BackendConfig{Driver: volumecontract.DriverKindAuto, MountPath: t.TempDir()},
		func(_ context.Context, _ volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
			openCalls.Add(1)
			close(started)
			<-release
			drv := drivertest.NewFakeBlockDriver(nil)
			return drv.Assembled(), volumecontract.CapabilityReport{
				Driver: volumecatalog.DriverKindJuiceFS,
				State:  volumecontract.CapabilityReady,
				Reason: "Ready",
			}, nil
		},
		time.Second,
	)
	t.Cleanup(func() { _ = backend.Close() })

	caller1Ctx, cancelCaller1 := context.WithCancel(context.Background())
	caller1Done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		caller1Done <- backend.Probe(caller1Ctx)
	}()
	<-started

	caller2Done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		caller2Done <- backend.Probe(context.Background())
	}()

	cancelCaller1()
	rep1 := <-caller1Done
	assert.Equal(t, volumecontract.CapabilityDegraded, rep1.State)
	assert.NotEqual(t, reasonVolumeAutoResolveTimedOut, rep1.Reason)

	caller3Done := make(chan volumecontract.CapabilityReport, 1)
	go func() {
		caller3Done <- backend.Probe(context.Background())
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)

	assert.Equal(t, volumecontract.CapabilityReady, (<-caller2Done).State)
	assert.Equal(t, volumecontract.CapabilityReady, (<-caller3Done).State)
	assert.Equal(t, int32(1), openCalls.Load())
}
