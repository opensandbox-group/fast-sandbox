package directvm

import (
	"context"
	"errors"
	"testing"
	"time"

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

func (r *bootRecorder) Restore(context.Context, VMStartSpec) error {
	r.stages = append(r.stages, "restore")
	return r.startErr
}

func (r *bootRecorder) InspectBoot(context.Context) (VMObservation, error) {
	r.stages = append(r.stages, "inspect")
	return r.state, nil
}

func (r *bootRecorder) Abort(context.Context) error {
	r.stages = append(r.stages, "abort")
	return r.stopErr
}

func (*bootRecorder) FinishBoot(context.Context, time.Duration) {}
func (*bootRecorder) DidStart(context.Context)                  {}
func (*bootRecorder) Close()                                    {}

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
	require.NoError(t, Boot(t.Context(), engine, VMStartSpec{}, BootRestore, func(ctx context.Context, _ VMObservation) error {
		require.NoError(t, engine.RestorePlatformState(ctx))
		return engine.CommitRunning(ctx)
	}))
	require.Equal(t, []string{"restore", "inspect", "import", "commit"}, engine.stages)
}

func TestBootRequiresExitProofWhenRunningCommitFails(t *testing.T) {
	commitErr := errors.New("Running record could not be written")
	session := &bootRecorder{
		state:   VMObservation{State: runtimecontract.RuntimeRunning, BootVerified: true},
		stopErr: errors.New("owner exit is unknown"),
	}
	err := Boot(t.Context(), session, VMStartSpec{}, BootRestore, func(context.Context, VMObservation) error {
		session.stages = append(session.stages, "commit")
		return commitErr
	})
	require.ErrorIs(t, err, commitErr)
	require.ErrorAs(t, err, new(*BootFailure))
	require.Equal(t, []string{"restore", "inspect", "commit", "abort"}, session.stages)
}

func TestBootRetainsAttemptWhenLaunchResponseAndExitAreUncertain(t *testing.T) {
	engine := &bootRecorder{startErr: context.DeadlineExceeded, stopErr: errors.New("owner exit is unknown")}
	err := Boot(t.Context(), engine, VMStartSpec{}, BootCold, func(ctx context.Context, _ VMObservation) error { return engine.CommitRunning(ctx) })
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorAs(t, err, new(*BootFailure))
	require.Equal(t, []string{"start", "abort"}, engine.stages)
}
