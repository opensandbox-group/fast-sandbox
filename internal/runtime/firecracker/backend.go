package firecracker

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type engineAdapter struct{ driver *Driver }

func (d *Driver) Backend() runtimecontract.Backend {
	d.mu.RLock()
	rootfsBoot, networkManager := d.runtimeCgroups != nil, d.networkManager
	d.mu.RUnlock()
	coordinator := &directvm.DirectVM[*SandboxState]{
		Instances: instanceStore{driver: d}, Adapter: engineAdapter{driver: d}, Network: networkManager,
	}
	return runtimecontract.Backend{
		Runtime: coordinator,
		Capabilities: runtimecontract.Capabilities{
			Node: runtimecontract.NodeCapabilities{
				RootfsOnlySnapshots:       d.SupportsRootfsOnlySnapshots(),
				NativeRootfsOnlySnapshots: d.SupportsNativeRootfsOnlySnapshots(),
				RootfsBootCreate:          rootfsBoot,
			},
			Snapshots: d, Cache: d, ImageDelivery: d, CheckpointDelivery: d,
			Access: coordinator, ResourceAdmission: d, LiveRecovery: d,
			TerminalFailure: d, ProcessExit: d,
		},
	}
}

func (a engineAdapter) PlanSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*directvm.CreateAttempt[*SandboxState], *runtimecontract.Sandbox, error) {
	return a.driver.planSandbox(ctx, input)
}

func (a engineAdapter) DeleteOwned(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return a.driver.deleteSandbox(ctx, identity.SandboxUID, false, &identity)
}

func (a engineAdapter) Observe(ctx context.Context, state *SandboxState) (*runtimecontract.Sandbox, error) {
	return a.driver.observeState(ctx, state), nil
}

func (a engineAdapter) RecoverOwners(ctx context.Context, records []*SandboxState, retire runtimecontract.RetireOwner) error {
	return a.driver.recoverOwners(ctx, records, retire)
}

func (a engineAdapter) RecoverCapture(ctx context.Context, attempt directvm.VMRef) error {
	state, err := (instanceStore{driver: a.driver}).FindExact(ctx, attempt.Identity)
	if err != nil {
		return err
	}
	return a.driver.recoverRootfsCapture(ctx, state)
}

func (a engineAdapter) Cleanup(_ context.Context, attempt directvm.VMRef) error {
	return a.driver.removeJailRoot(attempt.Identity.SandboxUID)
}

func (a engineAdapter) AccessLock(ctx context.Context, identity fastletapi.SandboxIdentity) (func(), error) {
	return lockSandboxMutation(ctx, a.driver.config.StateRoot, identity.SandboxUID)
}

// CheckSnapshot checks the durable owner and its backing before Fastlet registers a worker.
// The worker repeats the checks under its capture fence.
func (d *Driver) CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if input == nil || input.Identity == nil || input.Identity.SandboxUID != input.SandboxID {
		return runtimecontract.ErrInvalidConfig
	}
	directory, err := sandboxDir(d.config.StateRoot, input.SandboxID)
	if err != nil {
		return err
	}
	state, err := loadState(directory)
	if err != nil {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(state.Config.Identity, *input.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	if state.Phase != PhaseRunning || state.BootRecoveryError != "" {
		return fmt.Errorf("%w: Sandbox is not eligible for capture", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	observed := d.observeState(ctx, state)
	if observed.Observation != runtimecontract.RuntimeRunning || observed.RecoveryRequired {
		return fmt.Errorf("%w: Sandbox does not have a verified, unfenced VMM", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	source, err := restoreReference(state.Config.Desired)
	if err != nil {
		return err
	}
	if err := validateOCISupport(source); err != nil {
		return err
	}
	switch fastletapi.NormalizeSnapshotMode(input.Mode) {
	case fastletapi.SnapshotModeFull:
		return nil
	case fastletapi.SnapshotModeRootfsOnly:
		if input.Kind == fastletapi.SnapshotKindCheckpoint {
			return fmt.Errorf("%w: RootfsOnly checkpoints cannot resume a VM", runtimecontract.ErrSnapshotUnsupported)
		}
		if strings.HasPrefix(source, ocitemplate.Prefix) {
			layout := ociSandboxLayout(d.ociRoot(), input.SandboxID)
			_, err := layout.WritableUpper()
			return err
		}
		if !d.SupportsNativeRootfsOnlySnapshots() {
			return fmt.Errorf("%w: native RootfsOnly capture is not qualified on this node", runtimecontract.ErrSnapshotUnsupported)
		}
		return nil
	default:
		return errors.New("unrecognized snapshot mode")
	}
}
