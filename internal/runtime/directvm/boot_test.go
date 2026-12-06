package directvm

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type bootRecorder struct {
	stages   []string
	startErr error
	stopErr  error
	state    VMObservation
}

func (r *bootRecorder) Start(context.Context, VMStartSpec) error {
	r.stages = append(r.stages, "start")
	return r.startErr
}

func (r *bootRecorder) Restore(context.Context, VMStartSpec, VMStateFiles) error {
	r.stages = append(r.stages, "restore")
	return r.startErr
}

func (r *bootRecorder) Inspect(context.Context, VMRef, BootParameters) (VMObservation, error) {
	r.stages = append(r.stages, "inspect")
	return r.state, nil
}

func (r *bootRecorder) Stop(context.Context, VMRef) error {
	r.stages = append(r.stages, "stop")
	return r.stopErr
}

func (r *bootRecorder) Cleanup(context.Context, VMRef) error { return nil }

func (r *bootRecorder) RestorePlatformState(context.Context) error {
	r.stages = append(r.stages, "import")
	return nil
}

func (r *bootRecorder) CommitRunning(context.Context) error {
	r.stages = append(r.stages, "commit")
	return nil
}

func TestBootCommitsAfterVerifiedRestore(t *testing.T) {
	engine := &bootRecorder{state: VMObservation{State: runtimecontract.RuntimeRunning, BootVerified: true}}
	require.NoError(t, Boot(t.Context(), engine, engine, engine, VMStartSpec{}, &VMStateFiles{}))
	require.Equal(t, []string{"restore", "inspect", "import", "commit"}, engine.stages)
}

func TestBootRetainsAttemptWhenLaunchResponseAndExitAreUncertain(t *testing.T) {
	engine := &bootRecorder{startErr: context.DeadlineExceeded, stopErr: errors.New("owner exit is unknown")}
	err := Boot(t.Context(), engine, engine, engine, VMStartSpec{}, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorAs(t, err, new(*BootFailure))
	require.Equal(t, []string{"start", "stop"}, engine.stages)
}
