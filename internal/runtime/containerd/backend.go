package containerd

import (
	"context"
	"errors"
	"fmt"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type sandboxRuntime struct{ driver *Driver }

func (r *Driver) Backend() runtimecontract.Backend {
	adapter := &sandboxRuntime{driver: r}
	return runtimecontract.Backend{
		Runtime:      adapter,
		Capabilities: runtimecontract.Capabilities{Cache: r, ResourceAdmission: r},
	}
}

func (a *sandboxRuntime) CheckCreateOwner(ctx context.Context, ref runtimecontract.SandboxInstanceRef) error {
	requested := ref.Identity(0)
	// The first assignment has no superseded Pod. Reassignments can share
	// the same containerd namespace and container ID with the departed Pod.
	if requested.AssignmentAttempt <= 1 {
		return nil
	}
	found, err := a.driver.InspectSandbox(ctx, requested.SandboxUID)
	if errors.Is(err, ErrSandboxNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return a.driver.checkPreviousPod(requested, found.Config.Identity)
}

func (r *Driver) checkPreviousPod(requested, existing fastletapi.SandboxIdentity) error {
	if r.fastletPodUID == "" || existing.FastletPodUID == r.fastletPodUID {
		return nil
	}
	if runtimecontract.IdentityOrder(requested, existing) <= 0 {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	return runtimecontract.ErrPreviousOwnerPending
}

func (a *sandboxRuntime) EnsureSandbox(ctx context.Context, spec runtimecontract.SandboxSpec) (*runtimecontract.Sandbox, error) {
	if spec.Instance.SandboxUID == "" {
		return nil, runtimecontract.ErrInvalidConfig
	}
	return a.driver.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{RequestID: spec.RequestID, Sandbox: spec.Config()})
}

func (a *sandboxRuntime) ListSandboxes(ctx context.Context) (runtimecontract.Inventory, error) {
	sandboxes, err := a.driver.ListManagedSandboxes(ctx)
	return runtimecontract.Inventory{Sandboxes: sandboxes, Complete: err == nil}, err
}

func (a *sandboxRuntime) InspectSandbox(ctx context.Context, instance runtimecontract.SandboxInstanceRef) (*runtimecontract.Sandbox, error) {
	identity := instance.Identity(0)
	meta, err := a.driver.InspectSandbox(ctx, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	if !runtimecontract.SameRuntimeIdentity(meta.Config.Identity, identity) {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	anchor, err := a.driver.readOwner(identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	return meta, applyOwnerObservation(meta, anchor)
}

func applyOwnerObservation(meta *runtimecontract.Sandbox, anchor *ownerRecord) error {
	meta.RecoveryRequired = meta.Observation == runtimecontract.RuntimeUnknown
	if anchor == nil {
		return nil
	}
	if !runtimecontract.SameRuntimeIdentity(anchor.Identity, meta.Config.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	meta.Config.ActionsAPIVersion = anchor.ActionsAPIVersion
	meta.RecoveryRequired = meta.RecoveryRequired || anchor.Deleting
	return nil
}

func (a *sandboxRuntime) DeleteSandbox(ctx context.Context, instance runtimecontract.SandboxInstanceRef) error {
	identity := instance.Identity(0)
	unlock := a.driver.lockMutation(identity.SandboxUID)
	defer unlock()
	return a.driver.deleteOwnedSandbox(ctx, identity)
}

// A bound slot remains the owner anchor after containerd removes its labels.
func (r *Driver) deleteOwnedSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	anchor, err := r.readOwner(identity.SandboxUID)
	if err != nil {
		return err
	}
	if anchor != nil && !runtimecontract.SameRuntimeIdentity(anchor.Identity, identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	meta, err := r.InspectSandbox(ctx, identity.SandboxUID)
	owned := anchor != nil || err == nil
	if err == nil && !runtimecontract.SameRuntimeIdentity(meta.Config.Identity, identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	if err != nil && !errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return err
	}
	if r.networkManager != nil {
		if slot, ok := r.networkManager.Lookup(identity.SandboxUID); ok {
			if slot.OwnerPodUID != identity.FastletPodUID || !slot.Owner.Equal(r.networkOwner(&fastletapi.RuntimeSandboxConfig{Identity: identity})) {
				return runtimecontract.ErrSandboxIdentityMismatch
			}
			owned = true
		}
	}
	if !owned {
		return nil
	}
	if anchor == nil {
		anchor = &ownerRecord{Identity: identity}
		if meta != nil {
			anchor.Identity = meta.Config.Identity
			anchor.ActionsAPIVersion = meta.Config.ActionsAPIVersion
		}
	}
	anchor.Deleting = true
	if err := r.writeOwner(*anchor); err != nil {
		return err
	}
	return r.deleteSandboxByUID(ctx, identity.SandboxUID)
}

func (a *sandboxRuntime) Recover(ctx context.Context, retire runtimecontract.RetireActionBindings) (runtimecontract.Inventory, error) {
	inventory, err := a.ListSandboxes(ctx)
	if err != nil || !inventory.Complete {
		return inventory, err
	}
	anchors, err := a.driver.listOwners()
	if err != nil {
		return runtimecontract.Inventory{}, err
	}
	present := make(map[string]*runtimecontract.Sandbox, len(inventory.Sandboxes))
	for _, sandbox := range inventory.Sandboxes {
		sandbox.RecoveryRequired = sandbox.Observation == runtimecontract.RuntimeUnknown
		present[sandbox.Config.Identity.SandboxUID] = sandbox
	}
	for _, anchor := range anchors {
		if found := present[anchor.Identity.SandboxUID]; found != nil {
			if err := applyOwnerObservation(found, &anchor); err != nil {
				return runtimecontract.Inventory{}, err
			}
		}
	}
	for _, anchor := range anchors {
		id := anchor.Identity.SandboxUID
		found := present[id]
		if found != nil && !anchor.Deleting {
			continue
		}
		if found != nil && found.Observation != runtimecontract.RuntimeExited {
			// A draining task still owns its slot. Its exact delete is retried
			// by Fastlet after the route and Action fences are restored.
			continue
		}
		sandbox := runtimecontract.RecoveredSandbox{Config: fastletapi.RuntimeSandboxConfig{
			Identity: anchor.Identity, ActionsAPIVersion: anchor.ActionsAPIVersion,
		}}
		if found != nil {
			sandbox.Allocation = found.Allocation
		}
		if err := retire.BeforeRelease(ctx, sandbox); err != nil {
			return runtimecontract.Inventory{}, err
		}
		if err := a.DeleteSandbox(ctx, anchor.Identity.InstanceRef()); err != nil {
			return runtimecontract.Inventory{}, err
		}
		delete(present, id)
	}
	retained := inventory.Sandboxes[:0]
	for _, sandbox := range inventory.Sandboxes {
		if present[sandbox.Config.Identity.SandboxUID] != nil {
			retained = append(retained, sandbox)
		}
	}
	inventory.Sandboxes = retained
	if err = a.driver.RecoverRuntimeResources(ctx, inventory.Sandboxes, retire); err != nil {
		return runtimecontract.Inventory{}, err
	}
	return inventory, nil
}

func (a *sandboxRuntime) GetAccessDescriptor(ctx context.Context, ref runtimecontract.SandboxInstanceRef) (dataplane.AccessDescriptor, error) {
	identity := ref.Identity(0)
	unlock := a.driver.lockMutation(identity.SandboxUID)
	defer unlock()
	meta, err := a.InspectSandbox(ctx, identity.InstanceRef())
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if meta.Observation != runtimecontract.RuntimeRunning || meta.RecoveryRequired || a.driver.networkManager == nil {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrNetworkUnavailable
	}
	slot, ok := a.driver.networkManager.Lookup(identity.SandboxUID)
	if !ok || !slot.MatchesAllocation(identity, meta.Allocation.Network.SlotID) {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: containerd task does not own its slot", runtimecontract.ErrNetworkUnavailable)
	}
	return slot.Access, slot.Access.Validate()
}
