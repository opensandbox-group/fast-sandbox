package directvm

import (
	"context"
	"errors"
	"fmt"

	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const abandonedCapture = "previous Pod capture resources reclaimed; interrupted artifact discarded"

func (d *DirectVM[Record, BootInputs]) ownsIdentity(id fastletapi.SandboxIdentity) bool {
	return (d.PodUID == "" || id.FastletPodUID == d.PodUID) && (d.Namespace == "" || id.Namespace == d.Namespace)
}

func (d *DirectVM[Record, BootInputs]) CheckCreateOwner(ctx context.Context, ref runtimecontract.SandboxInstanceRef) error {
	requested := ref.Identity(0)
	current, err := d.Instances.Current(ctx, requested.SandboxUID)
	switch {
	case errors.Is(err, runtimecontract.ErrSandboxNotFound):
		return nil
	case err != nil:
		return err
	case d.ownsIdentity(current.Lifecycle().Config.Identity):
		return nil
	default:
		return d.previousOwnerAbsent(ctx, current)
	}
}

type createResolution struct {
	existing *runtimecontract.Sandbox
}

func (d *DirectVM[Record, BootInputs]) resolveCreateOwner(ctx context.Context, config *fastletapi.RuntimeSandboxConfig) (createResolution, error) {
	record, err := d.Instances.Current(ctx, config.Identity.SandboxUID)
	if errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return createResolution{}, nil
	}
	if err != nil {
		return createResolution{}, fmt.Errorf("read current VM owner: %w", err)
	}
	current := record.Lifecycle().Config.Identity
	if !d.ownsIdentity(current) {
		return createResolution{}, d.replacePreviousOwner(ctx, config.Identity, record)
	}
	if err := d.CheckCaptureFence(ctx, record); err != nil {
		return createResolution{}, err
	}
	if runtimecontract.SameRuntimeIdentity(current, config.Identity) {
		return d.resolveSameAttempt(ctx, config, record)
	}
	if runtimecontract.IdentityOrder(config.Identity, current) <= 0 {
		return createResolution{}, runtimecontract.ErrSandboxIdentityMismatch
	}
	if record.Lifecycle().BootRecoveryError != "" {
		return createResolution{}, runtimecontract.ErrPreviousOwnerPending
	}
	return createResolution{}, d.reclaimForCreate(ctx, record)
}

func (d *DirectVM[Record, BootInputs]) resolveSameAttempt(ctx context.Context, config *fastletapi.RuntimeSandboxConfig, record Record) (createResolution, error) {
	state := record.Lifecycle()
	if state.Phase == Starting {
		resolved, err := d.resolveStarting(ctx, record)
		if err != nil {
			return createResolution{}, err
		}
		if resolved.exited {
			if resolved.retain {
				if err := d.recordLiveBootExit(ctx, record); err != nil {
					return createResolution{}, err
				}
			} else {
				if err := d.recordConfirmedExit(ctx, record, false); err != nil {
					return createResolution{}, err
				}
				return createResolution{}, d.releaseForCreate(ctx, record)
			}
		}
	}
	observation, err := d.observe(ctx, record)
	if err != nil {
		return createResolution{}, err
	}
	if state.Phase == Failed || observation.RecoveryRequired {
		return createResolution{existing: observation}, nil
	}
	if state.Phase == Running && observation.Observation == runtimecontract.RuntimeRunning {
		err := d.Engine.VerifyRunning(ctx, record, config)
		return createResolution{existing: observation}, err
	}
	return createResolution{}, d.reclaimForCreate(ctx, record)
}

func (d *DirectVM[Record, BootInputs]) reclaimForCreate(ctx context.Context, record Record) error {
	if err := d.confirmAndRecordExit(ctx, record, false); err != nil {
		return err
	}
	return d.releaseForCreate(ctx, record)
}

func (d *DirectVM[Record, BootInputs]) releaseForCreate(ctx context.Context, record Record) error {
	if err := d.releaseOwned(ctx, record, false); err != nil {
		return err
	}
	if d.Network != nil {
		return d.Network.Replenish(ctx)
	}
	return nil
}

func (d *DirectVM[Record, BootInputs]) previousOwnerAbsent(ctx context.Context, record Record) error {
	state := record.Lifecycle()
	if state.ResourcesReleased {
		return nil
	}
	id, slot := state.Config.Identity, state.Allocation.Network
	if err := network.ConfirmPreviousSlotAbsent(id.FastletPodUID, slot.SlotID, slot.DNSPath); err != nil {
		return errors.Join(runtimecontract.ErrPreviousOwnerPending, err)
	}
	if err := d.Artifacts.ConfirmPreviousOwnerAbsent(ctx, VMRef{Identity: id}); err != nil {
		return errors.Join(runtimecontract.ErrPreviousOwnerPending, err)
	}
	return nil
}

// CheckPreviousOwnerLocked never inspects or signals PIDs from the old Pod.
func (d *DirectVM[Record, BootInputs]) CheckPreviousOwnerLocked(ctx context.Context, record Record) error {
	if err := d.previousOwnerAbsent(ctx, record); err != nil {
		return errors.Join(err, d.CheckCaptureFence(ctx, record))
	}
	if d.Capture == nil {
		return nil
	}
	abandoned, err := d.Capture.AbandonPreviousCapture(ctx, record)
	if err != nil {
		return errors.Join(runtimecontract.ErrPreviousOwnerPending, fmt.Errorf("capture fence: %w", err))
	}
	if abandoned {
		return d.RecordCaptureExitLocked(ctx, record, abandonedCapture)
	}
	return nil
}

func (d *DirectVM[Record, BootInputs]) replacePreviousOwner(ctx context.Context, requested fastletapi.SandboxIdentity, record Record) error {
	state := record.Lifecycle()
	current := state.Config.Identity
	if requested.Namespace != current.Namespace {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	if err := d.CheckPreviousOwnerLocked(ctx, record); err != nil {
		return err
	}
	if state.FailureMessage != abandonedCapture && runtimecontract.IdentityOrder(requested, current) <= 0 {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	if err := d.Engine.CleanupPrevious(record); err != nil {
		return err
	}
	return d.Instances.Forget(ctx, current)
}
