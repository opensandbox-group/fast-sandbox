package directvm

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type testEngine struct {
	VMMEngine[*InstanceRecord, struct{}]
	InstanceStore[*InstanceRecord]
	record     *InstanceRecord
	stages     []string
	stopErr    error
	releaseErr error
}

func (e *testEngine) FindExact(_ context.Context, id fastletapi.SandboxIdentity) (*InstanceRecord, error) {
	if e.record == nil {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	if !runtimecontract.SameRuntimeIdentity(e.record.Config.Identity, id) {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	copy := *e.record
	return &copy, nil
}

func (e *testEngine) Commit(_ context.Context, record *InstanceRecord) error {
	copy := *record
	e.record = &copy
	e.stages = append(e.stages, "commit")
	return nil
}

func (e *testEngine) Forget(context.Context, fastletapi.SandboxIdentity) error {
	e.record = nil
	e.stages = append(e.stages, "forget")
	return nil
}

func (e *testEngine) LockLifecycle(context.Context, fastletapi.SandboxIdentity) (func(), error) {
	return func() {}, nil
}

func (e *testEngine) Stop(context.Context, *InstanceRecord) error {
	e.stages = append(e.stages, "stop")
	return e.stopErr
}

func (e *testEngine) ClearRuntimeHandles(*InstanceRecord) bool { return false }

func (e *testEngine) Cleanup(context.Context, *InstanceRecord) error {
	e.stages = append(e.stages, "cleanup")
	return nil
}

func (e *testEngine) ReleaseBoot(context.Context, VMRef, ArtifactRef) error {
	e.stages = append(e.stages, "release")
	return e.releaseErr
}

func TestRecoveryRetainsTerminalIdentityAndRetriesRelease(t *testing.T) {
	ctx := t.Context()
	identity := fastletapi.SandboxIdentity{SandboxUID: "example", FastletPodUID: "pod", AssignmentAttempt: 2}
	record := &InstanceRecord{Config: fastletapi.RuntimeSandboxConfig{Identity: identity}, Phase: Running}
	restoreError := errors.New("storage unavailable")
	engine := &testEngine{record: record, releaseErr: restoreError}
	vm := DirectVM[*InstanceRecord, struct{}]{Instances: engine, Engine: engine, Artifacts: &testBootStore{engine: engine}}
	retire := func(_ context.Context, sandbox runtimecontract.RecoveredSandbox) error {
		require.Equal(t, identity, sandbox.Config.Identity)
		require.Equal(t, Failed, engine.record.Phase)
		engine.stages = append(engine.stages, "retire")
		return nil
	}

	require.ErrorIs(t, vm.ReclaimRecovered(ctx, record, retire, true), restoreError)
	require.Equal(t, []string{"stop", "commit", "retire", "cleanup", "release"}, engine.stages)
	require.False(t, engine.record.ResourcesReleased)

	stale := identity
	stale.AssignmentAttempt--
	require.ErrorIs(t, vm.DeleteSandbox(ctx, stale.InstanceRef()), runtimecontract.ErrSandboxIdentityMismatch)
	require.Len(t, engine.stages, 5)

	engine.releaseErr = nil
	require.NoError(t, vm.ReclaimRecovered(ctx, engine.record, retire, true))
	require.True(t, engine.record.ResourcesReleased)
	require.Equal(t, Failed, engine.record.Phase)
	require.Equal(t, []string{"stop", "retire", "cleanup", "release", "commit"}, engine.stages[5:])

	require.NoError(t, vm.DeleteSandbox(ctx, identity.InstanceRef()))
	require.Nil(t, engine.record)
	require.Equal(t, "forget", engine.stages[len(engine.stages)-1])
}

func TestDeleteKeepsResourcesWhenStopCannotProveExit(t *testing.T) {
	identity := fastletapi.SandboxIdentity{SandboxUID: "example"}
	errExitUnknown := errors.New("process state is unknown")
	engine := &testEngine{record: &InstanceRecord{Config: fastletapi.RuntimeSandboxConfig{Identity: identity}, Phase: Running}, stopErr: errExitUnknown}
	vm := DirectVM[*InstanceRecord, struct{}]{Instances: engine, Engine: engine, Artifacts: &testBootStore{engine: engine}}

	require.ErrorIs(t, vm.DeleteSandbox(t.Context(), identity.InstanceRef()), errExitUnknown)
	require.Equal(t, []string{"stop"}, engine.stages)
	require.Equal(t, Running, engine.record.Phase)
	require.False(t, engine.record.ResourcesReleased)
}
