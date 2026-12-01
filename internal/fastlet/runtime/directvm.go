package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// DirectVMDependencies reuses Fastlet host managers. The network model is selected when Network is configured.
type DirectVMDependencies struct {
	Instances InstanceStore
	Network   *network.Manager
	Infra     *fastletinfra.Manager
	Cgroups   *podcgroup.RuntimeManager
	Storage   InstanceStorage
}

// DirectVM coordinates instance resources and backend operations for Firecracker and Dragonball.
type DirectVM struct {
	Dependencies DirectVMDependencies
	VMM          VMM
	State        VMMState
	Artifacts    ArtifactStore
	GuestInfra   GuestInfraDelivery
}

func (d *DirectVM) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*Sandbox, error) {
	// Verify identity and resolve artifacts. Commit ownership before shared managers prepare the slot, disk, Infra, and cgroup.
	// Use VMM.Start for cold boot and RootfsOnly, and VMMState.Restore for Full templates and private checkpoints.
	// Commit Running after verifying boot. An uncertain result keeps the record and resources for the same attempt.
	return nil, ErrNotImplemented
}

func (d *DirectVM) InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*Sandbox, error) {
	// Combine the attempt record with the VMM observation and surface any uncertainty about ownership.
	return nil, ErrNotImplemented
}

func (d *DirectVM) DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error {
	// After caller route and Action fences pass, verify exit for the exact owner under the instance lock before cleanup.
	return ErrNotImplemented
}

func (d *DirectVM) ListSandboxes(context.Context) ([]*Sandbox, error) {
	// Return a read-only inventory scoped to the current Fastlet.
	return nil, ErrNotImplemented
}

func (d *DirectVM) Recover(context.Context, runtimecontract.ResourceRecoveryOwnerRetirer) ([]*Sandbox, error) {
	// Classify each durable record for adoption, hold, or cleanup. Honor terminal state and ownership fences before release.
	return nil, ErrNotImplemented
}

func (d *DirectVM) CreateSnapshot(context.Context, *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	// Call VMMState.Capture for the exact identity and mode. Resume the source before publishing through ArtifactStore.
	// Public Pause uses the existing deletion flow after the checkpoint is durable.
	return nil, ErrNotImplemented
}

func (d *DirectVM) DeleteSnapshot(context.Context, string) error {
	// Reclaim local task staging. Published artifacts have a separate lifecycle.
	return ErrNotImplemented
}

var _ SandboxRuntime = (*DirectVM)(nil)
var _ runtimecontract.Snapshotter = (*DirectVM)(nil)

// PlanRecovery reads the record and observes its VM. Revalidate the decision under the instance lock before acting.
func (d *DirectVM) PlanRecovery(ctx context.Context, sandboxUID string) (RecoveryAction, error) {
	record, err := d.Dependencies.Instances.Current(ctx, sandboxUID)
	if err != nil {
		return RecoveryHold, err
	}
	if record == nil {
		return RecoveryNoWork, nil
	}
	if record.Config.Identity.SandboxUID != sandboxUID ||
		!runtimecontract.SameRuntimeIdentity(record.Config.Identity, record.VM.Identity) ||
		!runtimecontract.SameRuntimeIdentity(record.Config.Identity, record.Disk.Identity) {
		return RecoveryHold, ErrIdentityMismatch
	}
	observation, err := d.VMM.Inspect(ctx, record.VM, record.Artifact.Boot)
	if err != nil {
		return RecoveryHold, err
	}
	return decideRecovery(record.Phase, observation), nil
}

// PlanDelete uses the exact identity. Confirmed absence allows idempotent success. Uncertain ownership defers cleanup.
func (d *DirectVM) PlanDelete(ctx context.Context, identity fastletapi.SandboxIdentity) (DeleteAction, error) {
	record, err := d.Dependencies.Instances.FindExact(ctx, identity)
	if err != nil {
		return DeleteHold, err
	}
	if record == nil {
		return DeleteAlreadyAbsent, nil
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) ||
		!runtimecontract.SameRuntimeIdentity(record.VM.Identity, identity) ||
		!runtimecontract.SameRuntimeIdentity(record.Disk.Identity, identity) {
		return DeleteHold, ErrIdentityMismatch
	}
	return DeleteOwned, nil
}

// RecoveryAction describes the next step after observing the attempt again.
type RecoveryAction string

const (
	RecoveryNoWork RecoveryAction = "no-work"
	RecoveryHold   RecoveryAction = "hold"
	RecoveryAdopt  RecoveryAction = "adopt"
	// RecoveryCleanup confirms exit, handles terminal state and required Action retirement, then releases resources.
	RecoveryCleanup RecoveryAction = "cleanup"
)

func decideRecovery(phase InstancePhase, vm VMObservation) RecoveryAction {
	switch phase {
	case InstanceRunning:
		if vm.State == VMRunning && vm.BootVerified {
			return RecoveryAdopt
		}
		if vm.State == VMAbsent {
			return RecoveryCleanup
		}
	case InstancePreparing, InstanceStarting, InstanceDeleting, InstanceFailed:
		if vm.State == VMAbsent || vm.State == VMStarting || vm.State == VMRunning {
			return RecoveryCleanup
		}
	}
	return RecoveryHold
}

// DeleteAction records the identity check result. Cleanup still requires confirmed process exit.
type DeleteAction string

const (
	DeleteAlreadyAbsent DeleteAction = "already-absent"
	DeleteOwned         DeleteAction = "delete-owned"
	DeleteHold          DeleteAction = "hold"
)
