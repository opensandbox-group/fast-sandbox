package directvm

import (
	"context"
	"fmt"

	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// InstanceStore keeps the engine's existing durable encoding while exposing
// exact-attempt access to the coordinator.
type InstanceStore[Record any] interface {
	List(context.Context) ([]Record, error)
	Current(context.Context, string) (Record, error)
	FindExact(context.Context, fastletapi.SandboxIdentity) (Record, error)
	Commit(context.Context, Record) error
	Forget(context.Context, fastletapi.SandboxIdentity) error
}

// Adapter binds the format-specific boot, observation and cleanup mechanics.
// Mutations must use the same attempt guard as AccessLock.
type Adapter[Record any] interface {
	PlanSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*CreateAttempt[Record], *runtimecontract.Sandbox, error)
	DeleteOwned(context.Context, fastletapi.SandboxIdentity) error
	Observe(context.Context, Record) (*runtimecontract.Sandbox, error)
	RecoverOwners(context.Context, []Record, runtimecontract.RetireOwner) error
	AccessLock(context.Context, fastletapi.SandboxIdentity) (func(), error)
}

// DirectVM is the Fastlet-facing coordinator for directly managed engines.
type DirectVM[Record any] struct {
	Instances InstanceStore[Record]
	Adapter   Adapter[Record]
	Network   *network.Manager
}

func (d *DirectVM[Record]) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	record, err := d.Instances.FindExact(ctx, identity)
	if err != nil {
		return nil, err
	}
	return d.Adapter.Observe(ctx, record)
}

func (d *DirectVM[Record]) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return d.Adapter.DeleteOwned(ctx, identity)
}

func (d *DirectVM[Record]) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	records, err := d.Instances.List(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]*runtimecontract.Sandbox, 0, len(records))
	for _, record := range records {
		observation, err := d.Adapter.Observe(ctx, record)
		if err != nil {
			return nil, err
		}
		result = append(result, observation)
	}
	return result, nil
}

func (d *DirectVM[Record]) Recover(ctx context.Context, retire runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	records, err := d.Instances.List(ctx)
	if err != nil {
		return nil, err
	}
	if err := d.Adapter.RecoverOwners(ctx, records, retire); err != nil {
		return nil, err
	}
	inventory, err := d.ListSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	if d.Network == nil {
		return inventory, nil
	}
	owners := make([]network.Owner, 0, len(inventory))
	for _, sandbox := range inventory {
		if sandbox.Observation == runtimecontract.RuntimeFailed {
			continue
		}
		identity := sandbox.Config.Identity
		slot, found := d.Network.Lookup(identity.SandboxUID)
		if !found && sandbox.Allocation.Network.SlotID == "" && sandbox.Observation == runtimecontract.RuntimeStarting {
			continue
		}
		if !found || !ownsSlot(slot, sandbox) {
			return nil, fmt.Errorf("%w: sandbox %s has no verified slot owner", network.ErrStateInconsistent, identity.SandboxUID)
		}
		owners = append(owners, slot.Owner)
	}
	if err := d.Network.Reconcile(ctx, owners); err != nil {
		return nil, err
	}
	return inventory, nil
}

func (d *DirectVM[Record]) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	unlock, err := d.Adapter.AccessLock(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	defer unlock()
	sandbox, err := d.InspectSandbox(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if d.Network == nil || sandbox.Observation != runtimecontract.RuntimeRunning || sandbox.RecoveryRequired {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrNetworkUnavailable
	}
	slot, ok := d.Network.Lookup(identity.SandboxUID)
	if !ok || sandbox.Allocation.Network.SlotID == "" || !ownsSlot(slot, sandbox) {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: VM does not own its slot", runtimecontract.ErrNetworkUnavailable)
	}
	return slot.Access, slot.Access.Validate()
}

func ownsSlot(slot *network.Slot, sandbox *runtimecontract.Sandbox) bool {
	id := sandbox.Config.Identity
	owner := network.Owner{
		SandboxUID: id.SandboxUID, InstanceGeneration: max(1, id.InstanceGeneration),
		RuntimeInstanceID: id.RuntimeInstanceID, AssignmentAttempt: max(1, id.AssignmentAttempt),
	}
	slotID := sandbox.Allocation.Network.SlotID
	return slot.OwnerPodUID == id.FastletPodUID && slot.Owner.SandboxNamespace == id.Namespace &&
		slot.Owner.Equal(owner) && (slotID == "" || slot.ID == slotID)
}
