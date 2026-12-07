package directvm

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type captureEvidence struct {
	CaptureRecovery[*InstanceRecord]
	legacy      CaptureFence
	verdict     CaptureVerdict
	observation VMObservation
	resolved    []CaptureFence
}

func (e *captureEvidence) LegacyCaptureFence(context.Context, *InstanceRecord) (CaptureFence, error) {
	return e.legacy, nil
}

func (e *captureEvidence) ResolveCapture(_ context.Context, record *InstanceRecord, fence CaptureFence) (CaptureVerdict, error) {
	if record.CaptureFence == nil || *record.CaptureFence != fence {
		return CaptureUnresolved, errors.New("missing durable capture fence")
	}
	e.resolved = append(e.resolved, fence)
	return e.verdict, nil
}

func (e *captureEvidence) InspectCaptureSource(context.Context, *InstanceRecord) (VMObservation, error) {
	return e.observation, nil
}

func TestCaptureFenceRequiresMatchingOperationAndRunningProof(t *testing.T) {
	ctx := t.Context()
	id := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", AssignmentAttempt: 2}
	engine := &testEngine{record: &InstanceRecord{Config: fastletapi.RuntimeSandboxConfig{Identity: id}, Phase: Running}}
	evidence := &captureEvidence{verdict: SourceRecovered}
	vm := DirectVM[*InstanceRecord, struct{}]{
		Instances: engine, Engine: &fakeVM{testEngine: engine, running: true},
		Capture: evidence, Artifacts: &testBootStore{engine: engine},
	}
	request := &runtimecontract.SnapshotInput{Identity: &id, SandboxID: id.SandboxUID, SnapshotID: "checkpoint-1"}
	err := vm.RunCapture(ctx, request, nil, func(ctx context.Context, _ *runtimecontract.SnapshotInput, window CaptureWindow) error {
		require.NoError(t, window.Enter(ctx))
		require.Equal(t, request.SnapshotID, engine.record.CaptureFence.OperationID)
		newer := CaptureFence{OperationID: "checkpoint-2", Mode: fastletapi.SnapshotModeFull}
		engine.record.CaptureFence = &newer
		return nil
	})
	require.ErrorIs(t, err, ErrCaptureFenced)
	require.Empty(t, evidence.resolved)
	require.Equal(t, "checkpoint-2", engine.record.CaptureFence.OperationID)

	handled, err := vm.ReconcileCaptureLocked(ctx, engine.record)
	require.True(t, handled)
	require.ErrorIs(t, err, ErrCaptureFenced)
	require.Equal(t, "checkpoint-2", engine.record.CaptureFence.OperationID)
	observed, err := vm.InspectSandbox(ctx, id.InstanceRef())
	require.NoError(t, err)
	require.True(t, observed.RecoveryRequired)
	require.Equal(t, runtimecontract.RuntimeUnknown, observed.Observation)

	evidence.observation = VMObservation{State: runtimecontract.RuntimeRunning, BootVerified: true}
	handled, err = vm.ReconcileCaptureLocked(ctx, engine.record)
	require.True(t, handled)
	require.NoError(t, err)
	require.Nil(t, engine.record.CaptureFence)
	require.Len(t, evidence.resolved, 2)
}

func TestDeleteImportsLegacyFenceBeforeResolving(t *testing.T) {
	ctx := t.Context()
	id := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", AssignmentAttempt: 2}
	engine := &testEngine{record: &InstanceRecord{Config: fastletapi.RuntimeSandboxConfig{Identity: id}, Phase: Running}}
	legacy := CaptureFence{OperationID: "legacy", Mode: fastletapi.SnapshotModeRootfsOnly}
	evidence := &captureEvidence{legacy: legacy}
	vm := DirectVM[*InstanceRecord, struct{}]{Instances: engine, Engine: engine, Capture: evidence, Artifacts: &testBootStore{engine: engine}}
	require.ErrorIs(t, vm.DeleteSandbox(ctx, id.InstanceRef()), ErrCaptureFenced)
	require.Equal(t, &legacy, engine.record.CaptureFence)
	require.Equal(t, []string{"commit"}, engine.stages)

	evidence.verdict = SourceExited
	require.NoError(t, vm.DeleteSandbox(ctx, id.InstanceRef()))
	require.Nil(t, engine.record)
	require.Equal(t, []string{"commit", "commit", "cleanup", "release", "forget"}, engine.stages)
}

type captureAdmissionStore struct {
	*testEngine
	onLock func()
}

func (s *captureAdmissionStore) LockLifecycle(ctx context.Context, identity fastletapi.SandboxIdentity) (func(), error) {
	unlock, err := s.testEngine.LockLifecycle(ctx, identity)
	if err == nil {
		s.onLock()
	}
	return unlock, err
}

type captureAdmissionProbe struct {
	SnapshotEngine[struct{}]
	SnapshotControl
	backingError  error
	backingChecks int
	preparations  int
}

func (p *captureAdmissionProbe) CheckSnapshotBacking(context.Context, *runtimecontract.SnapshotInput, fastletapi.RuntimeSandboxConfig) error {
	p.backingChecks++
	return p.backingError
}

func (p *captureAdmissionProbe) PrepareCapture(context.Context, *runtimecontract.SnapshotInput) error {
	p.preparations++
	return errors.New("unexpected staging preparation")
}

func TestSnapshotWorkerRechecksAdmissionBeforeStaging(t *testing.T) {
	for _, test := range []struct {
		name          string
		change        func(*fakeVM, *captureAdmissionProbe)
		want          error
		backingChecks int
	}{
		{"starting", func(vm *fakeVM, _ *captureAdmissionProbe) { vm.record.Phase = Starting }, runtimecontract.ErrRuntimeCapabilityUnavailable, 1},
		{"exit", func(vm *fakeVM, _ *captureAdmissionProbe) { vm.running = false }, runtimecontract.ErrRuntimeCapabilityUnavailable, 1},
		{"boot recovery", func(vm *fakeVM, _ *captureAdmissionProbe) { vm.record.BootRecoveryError = "unverified boot" }, runtimecontract.ErrRuntimeCapabilityUnavailable, 1},
		{"resume pending", func(vm *fakeVM, _ *captureAdmissionProbe) { vm.record.ResumePending = true }, runtimecontract.ErrRuntimeCapabilityUnavailable, 1},
		{"capture fence", func(vm *fakeVM, _ *captureAdmissionProbe) {
			vm.record.CaptureFence = &CaptureFence{OperationID: "other-capture"}
		}, ErrCaptureFenced, 1},
		{"replacement attempt", func(vm *fakeVM, _ *captureAdmissionProbe) { vm.record.Config.Identity.AssignmentAttempt++ }, runtimecontract.ErrSandboxIdentityMismatch, 1},
		{"backing no longer eligible", func(_ *fakeVM, probe *captureAdmissionProbe) {
			probe.backingError = runtimecontract.ErrSnapshotUnsupported
		}, runtimecontract.ErrSnapshotUnsupported, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			id := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", AssignmentAttempt: 2}
			record := &InstanceRecord{Config: fastletapi.RuntimeSandboxConfig{Identity: id}, Phase: Running}
			engine := &fakeVM{testEngine: &testEngine{record: record}, running: true}
			probe := &captureAdmissionProbe{}
			store := &captureAdmissionStore{testEngine: engine.testEngine, onLock: func() { test.change(engine, probe) }}
			coordinator := &DirectVM[*InstanceRecord, struct{}]{Instances: store, Engine: engine, Capture: &captureEvidence{}}
			snapshots := Snapshots[struct{}]{Source: coordinator, Engine: probe, Control: probe}
			input := &runtimecontract.SnapshotInput{Identity: &id, SandboxID: id.SandboxUID, SnapshotID: "capture"}

			require.NoError(t, snapshots.CheckSnapshot(t.Context(), input))
			_, err := snapshots.CreateSnapshot(t.Context(), input)
			require.ErrorIs(t, err, test.want)
			require.Equal(t, test.backingChecks, probe.backingChecks)
			require.Zero(t, probe.preparations)
			require.Empty(t, engine.stages)
		})
	}
}

func TestCaptureWindowReopensSourceBeforeOfflineWork(t *testing.T) {
	ctx := t.Context()
	id := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", RouteGeneration: 5}
	engine := &testEngine{record: &InstanceRecord{Config: fastletapi.RuntimeSandboxConfig{Identity: id}, Phase: Running}}
	vm := DirectVM[*InstanceRecord, struct{}]{Instances: engine, Engine: &fakeVM{testEngine: engine, running: true},
		Capture: &captureEvidence{verdict: SourceRecovered, observation: VMObservation{BootVerified: true, State: runtimecontract.RuntimeRunning}}}
	var events []string
	input := &runtimecontract.SnapshotInput{Identity: &id, SandboxID: id.SandboxUID, SnapshotID: "snap"}
	input.SuspendSource = func(context.Context) error { events = append(events, "suspend"); return nil }
	input.SourceReleased = func() { require.Nil(t, engine.record.CaptureFence); events = append(events, "released") }
	err := vm.RunCapture(ctx, input, nil, func(ctx context.Context, _ *runtimecontract.SnapshotInput, window CaptureWindow) error {
		snapshot, err := vm.InspectSandbox(ctx, id.InstanceRef())
		require.NoError(t, err)
		require.False(t, snapshot.RecoveryRequired)
		events = append(events, "preflight")
		require.NoError(t, window.Enter(ctx))
		snapshot, err = vm.InspectSandbox(ctx, id.InstanceRef())
		require.NoError(t, err)
		require.Equal(t, input.SnapshotID, snapshot.CaptureOperation)
		require.True(t, snapshot.RecoveryRequired)
		require.NoError(t, window.Release(ctx))
		events = append(events, "offline")
		snapshot, err = vm.InspectSandbox(ctx, id.InstanceRef())
		require.NoError(t, err)
		require.False(t, snapshot.RecoveryRequired)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"preflight", "suspend", "released", "offline"}, events)
	unavailable := errors.New("proxy did not acknowledge suspension")
	input.SuspendSource = func(context.Context) error { return unavailable }
	err = vm.RunCapture(ctx, input, nil, func(ctx context.Context, _ *runtimecontract.SnapshotInput, window CaptureWindow) error {
		return window.Enter(ctx)
	})
	require.ErrorIs(t, err, unavailable)
	require.Nil(t, engine.record.CaptureFence)
}
