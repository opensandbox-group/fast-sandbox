package directvm

import (
	"context"
	"errors"
	"fmt"

	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/observability"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func (d *DirectVM[Record, BootData]) RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) error {
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return err
	}
	defer unlock()
	record, err := d.Instances.FindExact(ctx, identity)
	if err != nil {
		return fmt.Errorf("terminal failure identity for Sandbox %s no longer matches the durable runtime: %w", identity.SandboxUID, err)
	}
	if fence, err := d.captureFence(ctx, record); fence.OperationID != "" || err != nil {
		return errors.Join(ErrCaptureFenced, err)
	}
	state := record.Lifecycle()
	switch state.Phase {
	case Running, Stopped, Failed:
		state.FailureMessage = message
		return d.commitPhase(ctx, record, Failed)
	default:
		return fmt.Errorf("cannot record terminal failure for sandbox %s in phase %s", identity.SandboxUID, state.Phase)
	}
}

func (d *DirectVM[Record, BootData]) CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return d.deleteOwned(ctx, identity, true)
}

func (d *DirectVM[Record, BootData]) deleteOwned(ctx context.Context, identity fastletapi.SandboxIdentity, retain bool) error {
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return err
	}
	defer unlock()
	record, err := d.Instances.FindExact(ctx, identity)
	if !retain && errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if retain && record.Lifecycle().Phase != Failed {
		return fmt.Errorf("cannot clean terminal failure for sandbox %s in phase %s", identity.SandboxUID, record.Lifecycle().Phase)
	}
	verdict, err := d.reconcileCapture(ctx, record)
	if err != nil {
		return err
	}
	if verdict != SourceExited {
		if err := d.confirmAndRecordExit(ctx, record, retain); err != nil {
			return err
		}
	}
	return d.releaseOwned(ctx, record, retain)
}

func (d *DirectVM[Record, BootData]) confirmAndRecordExit(ctx context.Context, record Record, retain bool) error {
	state := record.Lifecycle()
	if state.ResourcesReleased {
		return nil
	}
	if err := d.Adapter.Stop(ctx, record); err != nil {
		return err
	}
	return d.recordConfirmedExit(ctx, record, retain)
}

func (d *DirectVM[Record, BootData]) recordConfirmedExit(ctx context.Context, record Record, retain bool) error {
	state := record.Lifecycle()
	if retain && state.Phase != Failed {
		state.FailureMessage = "runtime exited unexpectedly"
		return d.commitPhase(ctx, record, Failed)
	}
	phase := Stopped
	if state.Phase == Failed {
		phase = Failed
	}
	if d.Adapter.ClearRuntimeHandles(record) || state.Phase != phase {
		return d.commitPhase(ctx, record, phase)
	}
	return nil
}

// ReclaimRecovered releases a recovered attempt while the lifecycle lock is
// held. The lock keeps UID-keyed resources attributable until Forget.
func (d *DirectVM[Record, BootData]) ReclaimRecovered(ctx context.Context, record Record, retire runtimecontract.RetireOwner, retain bool) error {
	if err := d.confirmAndRecordExit(ctx, record, retain); err != nil {
		return err
	}
	return d.reclaimExited(ctx, record, retire, retain)
}

func (d *DirectVM[Record, BootData]) reclaimExited(ctx context.Context, record Record, retire runtimecontract.RetireOwner, retain bool) error {
	state := record.Lifecycle()
	if !state.ResourcesReleased {
		if retire != nil {
			if err := retire(ctx, &runtimecontract.Sandbox{Config: state.Config, Allocation: state.Allocation}); err != nil {
				return fmt.Errorf("retire Action owner before recovering dead Sandbox %s: %w", state.Config.Identity.SandboxUID, err)
			}
		} else if version := state.Config.ActionsAPIVersion; version != "" && version != actionapi.APIVersion {
			return fmt.Errorf("Actions apiVersion %q requires owner retirement before recovering dead Sandbox %s", version, state.Config.Identity.SandboxUID)
		}
		// Failed preserves the identity before retiring Actions. Clear the
		// process handles before cleanup so a retry cannot signal an old PID.
		if d.Adapter.ClearRuntimeHandles(record) {
			if err := d.Instances.Commit(ctx, record); err != nil {
				return err
			}
		}
	}
	if err := d.releaseOwned(ctx, record, retain); err != nil {
		return fmt.Errorf("release retired Sandbox network slot and runtime resources: %w", err)
	}
	return nil
}

// releaseOwned is only reached under the exact attempt lock after exit is known.
func (d *DirectVM[Record, BootData]) releaseOwned(ctx context.Context, record Record, retain bool) error {
	state := record.Lifecycle()
	if !state.ResourcesReleased {
		if err := d.releaseResources(ctx, record); err != nil {
			return err
		}
	}
	if !retain {
		return d.Instances.Forget(ctx, state.Config.Identity)
	}
	if state.ResourcesReleased {
		return nil
	}
	state.ResourcesReleased = true
	return d.Instances.Commit(ctx, record)
}

func (d *DirectVM[Record, BootData]) releaseResources(ctx context.Context, record Record) error {
	state := record.Lifecycle()
	if err := d.Adapter.Cleanup(ctx, record); err != nil {
		return err
	}
	if d.Network != nil {
		netCtx, span := observability.Start(ctx, d.TracePrefix+".delete.network_release")
		err := d.Network.Release(netCtx, network.SandboxOwner(state.Config.Identity, d.ResidualProcess))
		observability.End(span, err)
		if err != nil {
			return fmt.Errorf("release network slot: %w", err)
		}
	}
	if d.Infra != nil {
		if err := d.Infra.RemoveInstance(&state.Config); err != nil {
			return fmt.Errorf("remove Infra instance: %w", err)
		}
	}
	if d.Cgroups != nil {
		if err := d.Cgroups.RemoveSandbox(state.Config.Identity.SandboxUID); err != nil {
			return err
		}
	}
	return d.releaseBoot(ctx, record)
}
