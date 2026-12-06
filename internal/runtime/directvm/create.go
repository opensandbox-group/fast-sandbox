package directvm

import (
	"context"
	"errors"
	"time"

	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// CreateHost prepares the engine-specific mounts and guest configuration, and
// starts the VM using Boot. Rollback runs only after exit is known.
type CreateHost interface {
	Start(context.Context, PreparedBoot) (*runtimecontract.Sandbox, error)
	Rollback(context.Context) error
}

// CreateAttempt has an exclusive lifecycle lock until Unlock. Record carries
// the owner and source through interrupted attachment and launch.
type CreateAttempt[Record any] struct {
	VM        VMRef
	Record    Record
	Source    ArtifactRef
	Artifacts ArtifactStore
	Host      CreateHost
	Unlock    func()
}

func (d *DirectVM[Record]) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (_ *runtimecontract.Sandbox, resultErr error) {
	if input == nil {
		return nil, runtimecontract.ErrInvalidConfig
	}
	identity := input.Sandbox.Identity
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: input.RequestID, Namespace: identity.Namespace, SandboxName: identity.Name,
		SandboxUID: identity.SandboxUID, FastletPodUID: identity.FastletPodUID,
		InstanceGeneration: identity.InstanceGeneration, AssignmentAttempt: identity.AssignmentAttempt,
	})
	attempt, current, err := d.Adapter.PlanSandbox(ctx, input)
	if err != nil || current != nil {
		return current, err
	}
	if attempt == nil {
		return nil, errors.New("direct runtime returned no create attempt")
	}
	defer attempt.Unlock()
	// Commit before the provider can attach devices. Failed Commit leaves
	// any completed write in place for recovery without making host changes.
	if err := d.Instances.Commit(ctx, attempt.Record); err != nil {
		return nil, err
	}
	defer func() {
		var hold *BootFailure
		if resultErr == nil || errors.As(resultErr, &hold) || errors.Is(resultErr, runtimecontract.ErrSandboxIdentityMismatch) {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if _, err := d.Instances.FindExact(cleanup, attempt.VM.Identity); err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
		if err := attempt.Host.Rollback(cleanup); err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
		resultErr = errors.Join(resultErr, d.Instances.Forget(cleanup, attempt.VM.Identity))
	}()
	prepared, err := attempt.Artifacts.PrepareBoot(ctx, attempt.VM, attempt.Source, input.Sandbox)
	if err != nil {
		return nil, err
	}
	return attempt.Host.Start(ctx, prepared)
}
