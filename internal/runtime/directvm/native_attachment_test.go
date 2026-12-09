package directvm_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type fakeVMMNative struct {
	captureCalls atomic.Int32
	resolveCalls atomic.Int32
	captureID    string
	captureErr   error
	resolveOut   *actionapi.NativeAttachment
	resolveErr   error
	lastPID      int
	lastExpected string
	lastSlot     *fastletnetwork.Slot
}

func (f *fakeVMMNative) CaptureProcessIdentity(_ context.Context, _ directvm.VMRef, pid int) (string, error) {
	f.captureCalls.Add(1)
	f.lastPID = pid
	if f.captureErr != nil {
		return "", f.captureErr
	}
	return f.captureID, nil
}

func (f *fakeVMMNative) ResolveNativeAttachment(
	_ context.Context,
	_ directvm.VMRef,
	pid int,
	expectedProcessID string,
	slot *fastletnetwork.Slot,
) (*actionapi.NativeAttachment, error) {
	f.resolveCalls.Add(1)
	f.lastPID = pid
	f.lastExpected = expectedProcessID
	f.lastSlot = slot
	if f.resolveErr != nil {
		return nil, f.resolveErr
	}
	return f.resolveOut, nil
}

func countCommitEvents(events []string) int {
	n := 0
	for _, e := range events {
		if strings.HasPrefix(e, "store.Commit:") {
			n++
		}
	}
	return n
}

func TestBackendCapabilitiesNativeAttachmentWiring(t *testing.T) {
	hNil := newTestHarness(t)
	require.Nil(t, hNil.coord.Backend().Capabilities.NativeAttachment)
	_, err := hNil.coord.ResolveNativeAttachment(t.Context(), makeIdentity("sb-nil", 1, 1))
	require.ErrorIs(t, err, runtimecontract.ErrRuntimeCapabilityUnavailable)

	native := &fakeVMMNative{captureID: "boot-1/1001/10"}
	hWired := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
	require.NotNil(t, hWired.coord.Backend().Capabilities.NativeAttachment)
}

func TestVMMProcessIDLaunchGatingAndZeroExtraCommit(t *testing.T) {
	var v1Commits int
	for _, tc := range []struct {
		name   string
		apiVer string
		wantV2 bool
	}{
		{"v1_default", "", false},
		{"v1_explicit", actionapi.APIVersion, false},
		{"v2_strict", actionapi.APIVersionV2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			native := &fakeVMMNative{captureID: "boot-a/1001/42"}
			h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
			id := makeIdentity("sb-"+tc.name, 1, 1)
			in := makeEnsureInput(id, "img:v1")
			in.Sandbox.ActionsAPIVersion = tc.apiVer

			sb, err := h.coord.EnsureSandbox(t.Context(), in)
			require.NoError(t, err)
			require.True(t, sb.Observation.VerifiedRunning())

			rec, ok := h.store.get(id.SandboxUID)
			require.True(t, ok)
			require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
			commits := countCommitEvents(h.events.snapshot())
			if !tc.wantV2 {
				require.Zero(t, native.captureCalls.Load())
				require.Empty(t, rec.VMMProcessID)
				if tc.apiVer == "" {
					v1Commits = commits
				}
				_, rErr := h.coord.ResolveNativeAttachment(t.Context(), id)
				require.ErrorContains(t, rErr, "requires Actions v2")
				return
			}
			require.Equal(t, int32(1), native.captureCalls.Load())
			require.Equal(t, "boot-a/1001/42", rec.VMMProcessID)
			require.Equal(t, v1Commits, commits, "v2 VMMProcessID must piggyback on Step 9 Running commit with 0 extra commits")
		})
	}

	t.Run("v2_capture_error_rolls_back_post_launch", func(t *testing.T) {
		native := &fakeVMMNative{captureErr: errors.New("boot_id unreadable")}
		h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
		id := makeIdentity("sb-v2-fail", 1, 1)
		in := makeEnsureInput(id, "img:v1")
		in.Sandbox.ActionsAPIVersion = actionapi.APIVersionV2

		_, err := h.coord.EnsureSandbox(t.Context(), in)
		require.ErrorContains(t, err, "VMM process identity")
		require.ErrorContains(t, err, "boot_id unreadable")
		require.Equal(t, int32(1), native.captureCalls.Load())
		_, ok := h.store.get(id.SandboxUID)
		require.False(t, ok, "failed v2 identity capture must roll back and forget attempt")
		require.Len(t, h.vmm.stopped, 1)
		require.Len(t, h.vmm.cleanedUp, 1)
	})
}

func TestVMMProcessIDRecoveryAdoptionAndPreUpgradeFailClosed(t *testing.T) {
	seedStartingV2 := func(h *testHarness, id fastletapi.SandboxIdentity, phase directvm.InstancePhase) directvm.InstanceRecord {
		in := makeEnsureInput(id, "img:v1")
		in.Sandbox.ActionsAPIVersion = actionapi.APIVersionV2
		rec := directvm.InstanceRecord{
			Attempt: directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID},
			Config:  in.Sandbox,
			Phase:   phase,
			Source:  directvm.ArtifactRef{Ref: "img:v1", Digest: "sha256:img"},
			PID:     2020,
		}
		h.store.seed(rec)
		h.vmm.vms[attemptKey(id)] = &fakeVMRuntime{state: directvm.VMProcessRunning, bootVerified: true, pid: 2020}
		return rec
	}

	t.Run("recover_starting_captures_and_promotes", func(t *testing.T) {
		native := &fakeVMMNative{captureID: "boot-rec/2020/7"}
		h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
		id := makeIdentity("sb-rec-ok", 1, 1)
		seedStartingV2(h, id, directvm.InstancePhaseStarting)

		sbs, err := h.coord.Recover(t.Context(), nil)
		require.NoError(t, err)
		require.Len(t, sbs, 1)
		require.True(t, sbs[0].Observation.VerifiedRunning())
		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
		require.Equal(t, "boot-rec/2020/7", rec.VMMProcessID)
		require.Equal(t, int32(1), native.captureCalls.Load())
	})

	t.Run("recover_starting_capture_error_holds_fenced", func(t *testing.T) {
		native := &fakeVMMNative{captureErr: errors.New("socket peer mismatch")}
		h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
		id := makeIdentity("sb-rec-fail", 1, 1)
		seedStartingV2(h, id, directvm.InstancePhaseStarting)

		sbs, err := h.coord.Recover(t.Context(), nil)
		require.NoError(t, err)
		require.Len(t, sbs, 1)
		require.True(t, sbs[0].RecoveryRequired)
		require.True(t, sbs[0].BootRecoveryPending)
		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.Equal(t, directvm.InstancePhaseStarting, rec.Phase)
		require.Empty(t, rec.VMMProcessID)

		// Live ReconcileSandbox captures once capture succeeds and promotes to Running.
		native.captureErr = nil
		native.captureID = "boot-rec/2020/8"
		require.NoError(t, h.coord.ReconcileSandbox(t.Context(), id))
		rec, ok = h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
		require.Equal(t, "boot-rec/2020/8", rec.VMMProcessID)
		require.False(t, rec.RecoveryRequired)
		require.False(t, rec.BootRecoveryPending)
	})

	t.Run("ensure_existing_starting_captures_or_fails", func(t *testing.T) {
		native := &fakeVMMNative{captureErr: errors.New("capture unavailable")}
		h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
		id := makeIdentity("sb-reenter", 1, 1)
		seedStartingV2(h, id, directvm.InstancePhaseStarting)
		in := makeEnsureInput(id, "img:v1")
		in.Sandbox.ActionsAPIVersion = actionapi.APIVersionV2

		_, err := h.coord.EnsureSandbox(t.Context(), in)
		require.ErrorContains(t, err, "capture unavailable")
		rec, _ := h.store.get(id.SandboxUID)
		require.Equal(t, directvm.InstancePhaseStarting, rec.Phase)

		native.captureErr = nil
		native.captureID = "boot-re/2020/9"
		sb, err := h.coord.EnsureSandbox(t.Context(), in)
		require.NoError(t, err)
		require.True(t, sb.Observation.VerifiedRunning())
		rec, _ = h.store.get(id.SandboxUID)
		require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
		require.Equal(t, "boot-re/2020/9", rec.VMMProcessID)
	})

	t.Run("pre_upgrade_running_never_backfilled_and_fails_closed", func(t *testing.T) {
		native := &fakeVMMNative{captureID: "should-not-be-used"}
		h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
		id := makeIdentity("sb-preupgrade", 1, 1)
		seedStartingV2(h, id, directvm.InstancePhaseRunning)

		sbs, err := h.coord.Recover(t.Context(), nil)
		require.NoError(t, err)
		require.Len(t, sbs, 1)
		require.Zero(t, native.captureCalls.Load())
		in := makeEnsureInput(id, "img:v1")
		in.Sandbox.ActionsAPIVersion = actionapi.APIVersionV2
		_, err = h.coord.EnsureSandbox(t.Context(), in)
		require.NoError(t, err)
		require.Zero(t, native.captureCalls.Load())

		rec, _ := h.store.get(id.SandboxUID)
		require.Empty(t, rec.VMMProcessID)
		_, err = h.coord.ResolveNativeAttachment(t.Context(), id)
		require.ErrorContains(t, err, "recreate Sandbox")
		require.Zero(t, native.resolveCalls.Load())
	})
}

func TestCoordinatorResolveNativeAttachmentFencesAndGuestIPValidation(t *testing.T) {
	wantNat := &actionapi.NativeAttachment{
		NetNSPath: "/run/netns/slot-1", NetNSInode: 4026531992, GuestIP: "169.254.24.3",
		VsockUDSPath: "/var/lib/fast-sandbox/firecracker/sandboxes/sb-1/vsock.sock", VsockUDSDev: 10, VsockUDSInode: 20, VsockCID: 3,
	}

	setup := func(t *testing.T, cidr, gw, guestIP string) (*testHarness, *fakeVMMNative, fastletapi.SandboxIdentity, directvm.InstanceRecord) {
		t.Helper()
		native := &fakeVMMNative{captureID: "boot-1/1001/99", resolveOut: wantNat}
		h := newTestHarness(t, func(cfg *directvm.Config) { cfg.VMMNative = native })
		id := makeIdentity("sb-1", 1, 1)
		in := makeEnsureInput(id, "img:v1")
		in.Sandbox.ActionsAPIVersion = actionapi.APIVersionV2
		owner := fastletnetwork.Owner{
			SandboxUID: id.SandboxUID, SandboxName: id.Name, SandboxNamespace: id.Namespace,
			InstanceGeneration: id.InstanceGeneration, RuntimeInstanceID: id.RuntimeInstanceID,
			AssignmentAttempt: id.AssignmentAttempt, ResidualProcess: "firecracker",
		}
		h.network.slots[id.SandboxUID] = &fastletnetwork.Slot{
			ID: "slot-1", Phase: fastletnetwork.SlotPhaseBound, Owner: owner, OwnerPodUID: id.FastletPodUID,
			NetNSPath: "/run/netns/slot-1", PrivateCIDR: cidr, Gateway: gw, GuestIP: guestIP,
		}
		rec := directvm.InstanceRecord{
			Attempt:      directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID},
			Config:       in.Sandbox,
			Phase:        directvm.InstancePhaseRunning,
			Allocation:   fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{SlotID: "slot-1"}},
			PID:          1001,
			VMMProcessID: "boot-1/1001/99",
		}
		h.store.seed(rec)
		return h, native, id, rec
	}

	for _, tc := range []struct {
		name, cidr, gw, guestIP, wantErr string
	}{
		{"rfc1918_valid", "172.30.24.0/24", "172.30.24.1", "172.30.24.3", ""},
		{"link_local_valid", "169.254.24.0/24", "169.254.24.1", "169.254.24.3", ""},
		{"link_local_mismatched", "169.254.24.0/24", "169.254.24.1", "169.254.24.9", "does not match reserved address 169.254.24.3"},
		{"outside_cidr", "169.254.24.0/24", "169.254.24.1", "8.8.8.8", "outside private CIDR 169.254.24.0/24"},
		{"invalid_ip", "169.254.24.0/24", "169.254.24.1", "", "invalid slot baked guest IP"},
	} {
		t.Run("guest_ip_"+tc.name, func(t *testing.T) {
			h, native, id, _ := setup(t, tc.cidr, tc.gw, tc.guestIP)
			got, err := h.coord.ResolveNativeAttachment(t.Context(), id)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Zero(t, native.resolveCalls.Load())
				return
			}
			require.NoError(t, err)
			require.Equal(t, wantNat, got)
			require.Equal(t, int32(1), native.resolveCalls.Load())
			require.Equal(t, 1001, native.lastPID)
			require.Equal(t, "boot-1/1001/99", native.lastExpected)
			require.Equal(t, tc.guestIP, native.lastSlot.GuestIP)
		})
	}

	t.Run("fences_and_identity_rejections", func(t *testing.T) {
		h, native, id, baseRec := setup(t, "172.30.24.0/24", "172.30.24.1", "172.30.24.3")
		badID := id
		badID.RouteGeneration = 0
		_, err := h.coord.ResolveNativeAttachment(t.Context(), badID)
		require.ErrorIs(t, err, runtimecontract.ErrInvalidConfig)

		otherPod := id
		otherPod.FastletPodUID = "pod-other"
		_, err = h.coord.ResolveNativeAttachment(t.Context(), otherPod)
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

		for _, tc := range []struct {
			name    string
			mutate  func(*directvm.InstanceRecord, *fastletnetwork.Slot)
			wantErr error
		}{
			{"capture_fenced", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.CaptureFenced = true }, directvm.ErrCaptureFenced},
			{"boot_recovery_pending", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.BootRecoveryPending = true }, directvm.ErrBootRecoveryPending},
			{"recovery_required", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.RecoveryRequired = true }, directvm.ErrRecoveryRequired},
			{"resources_released", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.ResourcesReleased = true }, runtimecontract.ErrRuntimeCapabilityUnavailable},
			{"starting_phase", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.Phase = directvm.InstancePhaseStarting }, runtimecontract.ErrRuntimeCapabilityUnavailable},
			{"zero_pid", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.PID = 0 }, runtimecontract.ErrRuntimeCapabilityUnavailable},
			{"relative_netns", func(_ *directvm.InstanceRecord, s *fastletnetwork.Slot) { s.NetNSPath = "netns/slot-1" }, runtimecontract.ErrInvalidConfig},
			{"slot_id_mismatch", func(r *directvm.InstanceRecord, _ *fastletnetwork.Slot) { r.Allocation.Network.SlotID = "slot-other" }, directvm.ErrIdentityMismatch},
			{"slot_pod_mismatch", func(_ *directvm.InstanceRecord, s *fastletnetwork.Slot) { s.OwnerPodUID = "pod-other" }, directvm.ErrIdentityMismatch},
		} {
			rec := baseRec
			slot := *h.network.slots[id.SandboxUID]
			tc.mutate(&rec, &slot)
			h.store.seed(rec)
			origSlot := h.network.slots[id.SandboxUID]
			h.network.slots[id.SandboxUID] = &slot
			_, rErr := h.coord.ResolveNativeAttachment(t.Context(), id)
			require.ErrorIs(t, rErr, tc.wantErr, tc.name)
			h.network.slots[id.SandboxUID] = origSlot
		}
		require.Zero(t, native.resolveCalls.Load())
	})
}
