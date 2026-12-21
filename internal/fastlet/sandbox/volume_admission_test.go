package sandbox

import (
	"context"
	"testing"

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
	t.Run("admits volume create and extracts entrypointPolicy restart", func(t *testing.T) {
		base := newAdmissionRuntime()
		rt := &volumeRecordingRuntime{admissionRuntime: base}
		mgr := newVolumeEnabledAdmissionManager(t, rt, base.ProbeCapabilities, 2)

		assert.True(t, expectEntrypointRestartFromBindings([]fastletapi.ActionBindingInput{{
			Handler: "runtime-init",
			Input:   `{"entrypointPolicy":"restart"}`,
		}}))
		assert.False(t, expectEntrypointRestartFromBindings([]fastletapi.ActionBindingInput{{
			Handler: "runtime-init",
			Input:   `{"entrypointPolicy":"keep"}`,
		}}))

		req := ensureRequest("sb-vol-ok", 1, 1)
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
		require.Len(t, rt.gotInput.Sandbox.Desired.Volumes, 1)
		assert.Equal(t, "ws-1", rt.gotInput.Sandbox.Desired.Volumes[0].ClaimName)
	})

	t.Run("rejects checkpoint restore with volumes synchronously before side effects", func(t *testing.T) {
		rt := newAdmissionRuntime()
		mgr := newVolumeEnabledAdmissionManager(t, rt, rt.ProbeCapabilities, 1)
		req := ensureRequest("sb-vol-restore", 1, 1)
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
		require.Error(t, err)
		requireFastletCode(t, err, fastletapi.ErrorProfileMismatch)
		assert.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
		assert.Zero(t, rt.ensureCalls)
		assert.Zero(t, resp.Admission.Used)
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
