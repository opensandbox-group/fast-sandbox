package containerd

import (
	"context"
	"errors"
	"fmt"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/errdefs"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type taskStarter interface {
	Start(context.Context) error
	Status(context.Context) (containerd.Status, error)
}

// Retry once on the same task, only after observing that the first Start left it Created.
func startTask(ctx context.Context, task taskStarter) (runtimecontract.RuntimeObservation, error) {
	observation, err := attemptTaskStart(ctx, task)
	if observation != runtimecontract.RuntimeStarting || ctx.Err() != nil ||
		!(errdefs.IsUnavailable(err) || errdefs.IsDeadlineExceeded(err) || errdefs.IsCanceled(err)) {
		return observation, err
	}
	retry, cancel := context.WithTimeout(ctx, waitStopTimeout)
	defer cancel()
	return attemptTaskStart(retry, task)
}

// A successful Start can lose its reply. Only a known Created or exited task
// permits a caller to retry or enter the ordinary failed-create cleanup.
func attemptTaskStart(ctx context.Context, task taskStarter) (runtimecontract.RuntimeObservation, error) {
	err := task.Start(ctx)
	if err == nil {
		return runtimecontract.RuntimeRunning, nil
	}
	probe, cancel := context.WithTimeout(context.WithoutCancel(ctx), waitStopTimeout)
	defer cancel()
	state, inspectErr := task.Status(probe)
	switch {
	case inspectErr != nil:
		return runtimecontract.RuntimeUnknown, nil
	case state.Status == containerd.Running:
		return runtimecontract.RuntimeRunning, nil
	case state.Status == containerd.Created:
		return runtimecontract.RuntimeStarting, err
	case state.Status == containerd.Stopped:
		return runtimecontract.RuntimeExited, err
	default:
		return runtimecontract.RuntimeUnknown, nil
	}
}

// ReconcileSandbox handles a Start that was inconclusive at create time and is
// now known to have left a Created task. Fastlet still owns Action retirement
// and resource release after it observes the task exit.
func (r *Driver) ReconcileSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	unlock := r.lockMutation(identity.SandboxUID)
	defer unlock()
	ctx = r.withNamespace(ctx)
	meta, err := r.InspectSandbox(ctx, identity.InstanceRef())
	if err != nil || meta.Observation != runtimecontract.RuntimeStarting {
		return err
	}
	anchor, err := r.readOwner(identity.SandboxUID)
	if err != nil || (anchor != nil && anchor.Deleting) {
		return err
	}
	container, err := r.client.LoadContainer(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	task, err := container.Task(ctx, nil)
	if err != nil {
		return err
	}
	observation, startErr := attemptTaskStart(ctx, task)
	if observation != runtimecontract.RuntimeStarting {
		return nil
	}
	if _, err := task.Delete(ctx, containerd.WithProcessKill); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("stop unstarted containerd task: %w", errors.Join(startErr, err))
	}
	// Keep the container and its ownership metadata for the normal delete path.
	return nil
}
