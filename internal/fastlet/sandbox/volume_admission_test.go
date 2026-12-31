package sandbox

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	volumecontract "fast-sandbox/internal/volume/contract"
)

type volumeRecordingRuntime struct {
	*admissionRuntime
	gotInput *fastletapi.EnsureSandboxInput
}

func (r *volumeRecordingRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	if input != nil {
		copied := *input
		r.gotInput = &copied
	}
	return r.admissionRuntime.EnsureSandbox(ctx, input)
}

func newVolumeEnabledAdmissionManager(t *testing.T, rt runtimecontract.SandboxRuntime, probe runtimecontract.ProbeFunc, capacity int) *SandboxManager {
	t.Helper()
	backend := runtimecontract.Backend{
		Runtime: rt,
		Capabilities: runtimecontract.Capabilities{
			Node: runtimecontract.NodeCapabilities{Volumes: true},
		},
	}
	mgr, err := NewSandboxManagerWithBackend(backend, probe, SandboxManagerConfig{
		Capacity:      capacity,
		FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)
	return mgr
}

func TestCreateSandboxAdmitsVolumesWhenEnabledAndMapsErrors(t *testing.T) {
	t.Run("admits volume create and forwards explicit ExpectEntrypointRestart without parsing ActionBindings", func(t *testing.T) {
		base := newAdmissionRuntime()
		rt := &volumeRecordingRuntime{admissionRuntime: base}
		mgr := newVolumeEnabledAdmissionManager(t, rt, base.ProbeCapabilities, 2)

		// Opaque ActionBinding.Input must never be parsed to infer ExpectEntrypointRestart.
		opaqueReq := ensureRequest("sb-opaque-binding", 1, 1)
		opaqueReq.ActionBindings = []fastletapi.ActionBindingInput{{
			Handler: "runtime-init",
			Input:   `{"entrypointPolicy":"restart"}`,
		}}
		preparedOpaque, _, failure := mgr.prepareCreateInput(opaqueReq)
		require.Nil(t, failure)
		assert.False(t, preparedOpaque.ExpectEntrypointRestart,
			"opaque ActionBinding.Input must not be parsed for ExpectEntrypointRestart")

		req := ensureRequest("sb-vol-ok", 1, 1)
		req.ExpectEntrypointRestart = true
		req.Sandbox.Volumes = []fastletapi.SandboxVolumeSpec{{
			Name:      "workspace",
			ClaimName: "ws-1",
			SizeBytes: 64 << 20,
			Mounts:    []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
		}}

		resp, err := mgr.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionCreated, resp.Disposition)
		require.NotNil(t, rt.gotInput)
		assert.True(t, rt.gotInput.ExpectEntrypointRestart)
		require.Len(t, rt.gotInput.Sandbox.Desired.Volumes, 1)
		assert.Equal(t, "ws-1", rt.gotInput.Sandbox.Desired.Volumes[0].ClaimName)
	})

	t.Run("admits checkpoint restore with volumes when enabled", func(t *testing.T) {
		base := newAdmissionRuntime()
		rt := &volumeRecordingRuntime{admissionRuntime: base}
		mgr := newVolumeEnabledAdmissionManager(t, rt, base.ProbeCapabilities, 1)
		req := ensureRequest("sb-vol-restore", 2, 1)
		req.Sandbox.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    "s3://bucket/checkpoints/cp-1/manifest.json",
			ArtifactDigest: "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		}
		req.Sandbox.Volumes = []fastletapi.SandboxVolumeSpec{{
			Name:      "workspace",
			ClaimName: "ws-restore",
			SizeBytes: 64 << 20,
			Mounts:    []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
		}}
		resp, err := mgr.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, fastletapi.CreateDispositionCreated, resp.Disposition)
		require.NotNil(t, rt.gotInput)
		require.NotNil(t, rt.gotInput.Sandbox.Desired.Restore)
		assert.Equal(t, req.Sandbox.Restore.ManifestRef, rt.gotInput.Sandbox.Desired.Restore.ManifestRef)
		require.Len(t, rt.gotInput.Sandbox.Desired.Volumes, 1)
		assert.Equal(t, "ws-restore", rt.gotInput.Sandbox.Desired.Volumes[0].ClaimName)
	})

	cases := []struct {
		name     string
		err      error
		wantCode fastletapi.FastletErrorCode
	}{
		{name: "in-use", err: volumecontract.ErrVolumeInUse, wantCode: fastletapi.ErrorVolumeInUse},
		{name: "recovery-required", err: volumecontract.ErrVolumeRecoveryRequired, wantCode: fastletapi.ErrorVolumeInUse},
		{name: "capacity-mismatch", err: volumecontract.ErrVolumeCapacityMismatch, wantCode: fastletapi.ErrorVolumeCapacityMismatch},
		{name: "not-found", err: volumecontract.ErrVolumeNotFound, wantCode: fastletapi.ErrorVolumeNotFound},
		{name: "invalid-request", err: volumecontract.ErrInvalidVolumeRequest, wantCode: fastletapi.ErrorProfileMismatch},
	}
	for _, tc := range cases {
		t.Run("maps "+tc.name, func(t *testing.T) {
			rt := newAdmissionRuntime()
			rt.ensureError = tc.err
			mgr := newVolumeEnabledAdmissionManager(t, rt, rt.ProbeCapabilities, 1)
			req := ensureRequest("sb-vol-err-"+tc.name, 1, 1)
			req.Sandbox.Volumes = []fastletapi.SandboxVolumeSpec{{
				Name:      "workspace",
				ClaimName: "ws-err",
				SizeBytes: 64 << 20,
				Mounts:    []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
			}}
			resp, err := mgr.CreateSandbox(t.Context(), req)
			require.Error(t, err)
			requireFastletCode(t, err, tc.wantCode)
			assert.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
		})
	}
}

func TestVolumeProbeTimeoutSingleFlightDoesNotBlockHeartbeat(t *testing.T) {
	rt := newAdmissionRuntime()
	backend := runtimecontract.Backend{
		Runtime: rt,
		Capabilities: runtimecontract.Capabilities{
			Node: runtimecontract.NodeCapabilities{Volumes: true},
		},
	}

	unblock := make(chan struct{})
	var calls atomic.Int32
	probe := func(_ context.Context) volumecontract.CapabilityReport {
		// Deliberately ignore ctx.Done() to model an uninterruptible NFS/FUSE syscall.
		if calls.Add(1) == 1 {
			<-unblock
		}
		return volumecontract.CapabilityReport{
			Driver: "nfs4",
			State:  volumecontract.CapabilityReady,
			Reason: "Ready",
		}
	}

	mgr, err := NewSandboxManagerWithBackend(backend, rt.ProbeCapabilities, SandboxManagerConfig{
		Capacity:      1,
		FastletPodUID: "pod-uid-a",
		VolumeProbe:   probe,
	})
	require.NoError(t, err)
	mgr.volumeProbeTimeout = 40 * time.Millisecond

	// 1. First call times out cleanly and returns Degraded without waiting for the hung syscall.
	start := time.Now()
	state, reason, configured, ready := mgr.VolumeStatus(t.Context())
	assert.Less(t, time.Since(start), 500*time.Millisecond)
	assert.True(t, configured)
	assert.False(t, ready)
	assert.Equal(t, string(volumecontract.CapabilityDegraded), state)
	assert.Equal(t, "VolumeProbeTimedOut", reason)
	assert.Equal(t, int32(1), calls.Load())

	// 2. Subsequent heartbeat while the syscall is still hung returns immediately and does not spawn a second probe.
	fastStart := time.Now()
	state2, reason2, configured2, ready2 := mgr.VolumeStatus(t.Context())
	assert.Less(t, time.Since(fastStart), 20*time.Millisecond)
	assert.True(t, configured2)
	assert.False(t, ready2)
	assert.Equal(t, string(volumecontract.CapabilityDegraded), state2)
	assert.Equal(t, "VolumeProbeTimedOut", reason2)
	assert.Equal(t, int32(1), calls.Load(), "single-flight must prevent goroutine pile-up")

	// 3. Once the blocked syscall finishes, subsequent probes run normally and recover Ready.
	close(unblock)
	require.Eventually(t, func() bool {
		st, _, _, ok := mgr.VolumeStatus(t.Context())
		return ok && st == string(volumecontract.CapabilityReady)
	}, time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, calls.Load(), int32(2))
}

func TestVolumeProbeCallerCancelDoesNotPoisonSingleFlight(t *testing.T) {
	rt := newAdmissionRuntime()
	backend := runtimecontract.Backend{
		Runtime: rt,
		Capabilities: runtimecontract.Capabilities{
			Node: runtimecontract.NodeCapabilities{Volumes: true},
		},
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	probe := func(_ context.Context) volumecontract.CapabilityReport {
		calls.Add(1)
		close(started)
		<-release
		return volumecontract.CapabilityReport{
			Driver: "nfs4",
			State:  volumecontract.CapabilityReady,
			Reason: "Ready",
		}
	}

	mgr, err := NewSandboxManagerWithBackend(backend, rt.ProbeCapabilities, SandboxManagerConfig{
		Capacity:      1,
		FastletPodUID: "pod-uid-a",
		VolumeProbe:   probe,
	})
	require.NoError(t, err)
	mgr.volumeProbeTimeout = time.Second

	caller1Ctx, cancelCaller1 := context.WithCancel(context.Background())
	type probeResult struct {
		state, reason string
		ready         bool
	}
	caller1Done := make(chan probeResult, 1)
	go func() {
		st, rsn, _, rdy := mgr.VolumeStatus(caller1Ctx)
		caller1Done <- probeResult{state: st, reason: rsn, ready: rdy}
	}()
	<-started

	caller2Done := make(chan probeResult, 1)
	go func() {
		st, rsn, _, rdy := mgr.VolumeStatus(context.Background())
		caller2Done <- probeResult{state: st, reason: rsn, ready: rdy}
	}()

	cancelCaller1()
	res1 := <-caller1Done
	assert.False(t, res1.ready)
	assert.NotEqual(t, "VolumeProbeTimedOut", res1.reason, "caller ctx cancel must not poison flight as timed out")

	caller3Done := make(chan probeResult, 1)
	go func() {
		st, rsn, _, rdy := mgr.VolumeStatus(context.Background())
		caller3Done <- probeResult{state: st, reason: rsn, ready: rdy}
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)

	res2 := <-caller2Done
	res3 := <-caller3Done
	assert.True(t, res2.ready)
	assert.Equal(t, string(volumecontract.CapabilityReady), res2.state)
	assert.True(t, res3.ready)
	assert.Equal(t, int32(1), calls.Load())
}
