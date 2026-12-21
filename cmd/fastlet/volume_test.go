package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastlet/server"
	"fast-sandbox/internal/fastletauth"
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
	t.Setenv("FAST_SANDBOX_VOLUME_ALLOW_ROOT_DEVICE", "true")
	t.Setenv("FAST_SANDBOX_VOLUME_IO_ENGINE", "Sync")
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
	assert.True(t, capturedVolCfg.AllowRootDevice)
	assert.Equal(t, "Sync", capturedVolCfg.IOEngine)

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
