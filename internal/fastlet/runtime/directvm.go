package runtime

import (
	"context"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// DirectVMDependencies reuses Fastlet host managers. The network model is selected when Network is configured.
type DirectVMDependencies struct {
	Instances  InstanceStore
	Network    *network.Manager
	Infra      *fastletinfra.Manager
	Cgroups    *podcgroup.RuntimeManager
	Storage    InstanceStorage
	GuestInfra GuestInfraDelivery
	StateMover runtimecontract.StateMover
}

// DirectVM coordinates instance resources and backend operations for Firecracker and Dragonball.
type DirectVM struct {
	Dependencies DirectVMDependencies
	VMM          VMM
	State        VMMState
	Artifacts    ArtifactStore
}

func (d *DirectVM) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*Sandbox, error) {
	// Resolve the request, commit the owner, and prepare the verified local artifact inputs.
	// Prepare shared resources. A joint artifact attachment owns its disk and rollback.
	// Use offline Infra delivery only before cold boot. Restore requires a qualified delivery path.
	// Verify boot and import carried state before committing Running. Keep ownership on uncertain outcomes.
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

func (d *DirectVM) Recover(context.Context, RetireOwner) ([]*Sandbox, error) {
	// Require a healthy probe and complete inventory before destructive reconciliation.
	// Retain terminal records that still need controller acknowledgement after resource release.
	return nil, ErrNotImplemented
}

func (d *DirectVM) CheckSnapshot(context.Context, *runtimecontract.SnapshotInput) error {
	// Check the mode, owned artifact backing, and node profile before admitting capture.
	return ErrNotImplemented
}

func (d *DirectVM) CreateSnapshot(context.Context, *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	// Bind the RootfsOnly disk cut from the owned storage and let the engine control guest quiescence and recovery.
	// Finish staging and state export, then signal OnPublishing after the source fence is resolved and before upload.
	// Assemble SnapshotResult from captured metadata and the publication reference.
	return nil, ErrNotImplemented
}

func (d *DirectVM) DeleteSnapshot(context.Context, string) error {
	// Reclaim local task staging. Published artifacts have a separate lifecycle.
	return ErrNotImplemented
}

var _ SandboxRuntime = (*DirectVM)(nil)
var _ SnapshotCapability = (*DirectVM)(nil)
var _ AccessProvider = (*DirectVM)(nil)

// GetAccessDescriptor reads current eligibility. Fastlet must revalidate the same attempt at route publication.
func (d *DirectVM) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	record, err := d.Dependencies.Instances.FindExact(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if record == nil {
		return dataplane.AccessDescriptor{}, ErrAccessUnavailable
	}
	if !ownsRecord(record, identity) {
		return dataplane.AccessDescriptor{}, ErrIdentityMismatch
	}
	if record.Phase != InstanceRunning || record.AccessFenced || d.Dependencies.Network == nil {
		return dataplane.AccessDescriptor{}, ErrAccessUnavailable
	}
	observation, err := d.VMM.Inspect(ctx, record.VM, record.Boot.Parameters)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if observation.State != VMRunning || !observation.BootVerified {
		return dataplane.AccessDescriptor{}, ErrAccessUnavailable
	}
	slot, ok := d.Dependencies.Network.Lookup(identity.SandboxUID)
	owner := network.Owner{
		SandboxUID:         identity.SandboxUID,
		InstanceGeneration: identity.InstanceGeneration,
		RuntimeInstanceID:  identity.RuntimeInstanceID,
		AssignmentAttempt:  identity.AssignmentAttempt,
	}
	if !ok || slot.ID != record.Allocation.Network.SlotID || slot.OwnerPodUID != identity.FastletPodUID ||
		slot.Owner.SandboxNamespace != identity.Namespace || !slot.Owner.Equal(owner) {
		return dataplane.AccessDescriptor{}, ErrAccessUnavailable
	}
	if err := slot.Access.Validate(); err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	return slot.Access, nil
}

// PlanRecovery reads the record and observes its VM. Revalidate the decision under the instance lock before acting.
func (d *DirectVM) PlanRecovery(ctx context.Context, sandboxUID string) (RecoveryAction, error) {
	record, err := d.Dependencies.Instances.Current(ctx, sandboxUID)
	if err != nil {
		return RecoveryHold, err
	}
	if record == nil {
		return RecoveryNoWork, nil
	}
	if record.Config.Identity.SandboxUID != sandboxUID || !ownsRecord(record, record.Config.Identity) {
		return RecoveryHold, ErrIdentityMismatch
	}
	observation, err := d.VMM.Inspect(ctx, record.VM, record.Boot.Parameters)
	if err != nil {
		return RecoveryHold, err
	}
	return decideRecovery(record, observation), nil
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
	if !ownsRecord(record, identity) {
		return DeleteHold, ErrIdentityMismatch
	}
	return DeleteOwned, nil
}

func ownsRecord(record *InstanceRecord, identity fastletapi.SandboxIdentity) bool {
	return runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) &&
		runtimecontract.SameRuntimeIdentity(record.VM.Identity, identity) &&
		runtimecontract.SameRuntimeIdentity(record.Disk.Identity, identity)
}

// RecoveryAction describes the next step after observing the attempt again.
type RecoveryAction string

const (
	RecoveryNoWork RecoveryAction = "no-work"
	RecoveryHold   RecoveryAction = "hold"
	RecoveryAdopt  RecoveryAction = "adopt"
	// RecoveryCleanup confirms exit and required retirement before releasing resources and forgetting the attempt.
	RecoveryCleanup RecoveryAction = "cleanup"
	// RecoveryRetainTerminal releases resources after exit but keeps the durable terminal record for acknowledgement.
	RecoveryRetainTerminal RecoveryAction = "retain-terminal"
)

func decideRecovery(record *InstanceRecord, vm VMObservation) RecoveryAction {
	switch record.Phase {
	case InstanceRunning:
		if vm.State == VMRunning && vm.BootVerified && !record.AccessFenced {
			return RecoveryAdopt
		}
		if vm.State == VMAbsent {
			return RecoveryRetainTerminal
		}
	case InstanceFailed:
		if vm.State == VMAbsent {
			return RecoveryRetainTerminal
		}
	case InstancePreparing, InstanceStarting, InstanceDeleting:
		if vm.State == VMAbsent || vm.State == VMStarting || vm.State == VMRunning {
			if record.TerminalAckPending && record.Phase != InstanceDeleting {
				return RecoveryRetainTerminal
			}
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
