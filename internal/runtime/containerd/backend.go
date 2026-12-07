package containerd

import (
	"context"
	"errors"
	"fmt"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

var _ runtimecontract.SandboxRuntime = (*Driver)(nil)

func (r *Driver) Backend() runtimecontract.Backend {
	return runtimecontract.Backend{
		Runtime:      r,
		Capabilities: runtimecontract.Capabilities{Cache: r, ResourceAdmission: r, LiveRecovery: r},
	}
}

func (r *Driver) CheckCreateOwner(ctx context.Context, ref runtimecontract.SandboxInstanceRef) error {
	requested := ref.Identity(0)
	// The first assignment has no superseded Pod. Reassignments can share
	// the same containerd namespace and container ID with the departed Pod.
	if requested.AssignmentAttempt <= 1 && requested.InstanceGeneration <= 1 {
		return nil
	}
	found, err := r.inspectSandbox(ctx, requested.SandboxUID)
	if errors.Is(err, ErrSandboxNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	existing := found.Config.Identity
	if !runtimecontract.SameSandboxInstance(requested, existing) && runtimecontract.IdentityOrder(requested, existing) <= 0 {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	return r.checkPreviousPod(requested, existing)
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

func (r *Driver) EnsureSandbox(ctx context.Context, spec runtimecontract.SandboxSpec) (*runtimecontract.RuntimeSnapshot, error) {
	if spec.Instance.SandboxUID == "" {
		return nil, runtimecontract.ErrInvalidConfig
	}
	return r.ensureSandbox(ctx, &fastletapi.EnsureSandboxInput{RequestID: spec.RequestID, Sandbox: spec.Config()})
}

func (r *Driver) ListSandboxes(ctx context.Context) (runtimecontract.Inventory, error) {
	inventory, _, err := r.collectInventory(ctx)
	return inventory, err
}

func (r *Driver) InspectSandbox(ctx context.Context, instance runtimecontract.SandboxInstanceRef) (*runtimecontract.RuntimeSnapshot, error) {
	identity := instance.Identity(0)
	meta, inspectErr := r.inspectSandbox(ctx, identity.SandboxUID)
	if inspectErr != nil && !errors.Is(inspectErr, ErrSandboxNotFound) {
		return nil, inspectErr
	}
	anchor, err := r.readOwner(identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		if anchor == nil || anchor.Launch == nil {
			return nil, inspectErr
		}
		if !runtimecontract.SameSandboxInstance(anchor.Identity, identity) {
			return nil, runtimecontract.ErrSandboxIdentityMismatch
		}
		return r.missingOwnerSnapshot(ctx, anchor)
	}
	if !runtimecontract.SameSandboxInstance(meta.Config.Identity, identity) {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	if err := applyOwnerObservation(meta, anchor); err != nil {
		return nil, err
	}
	return meta, nil
}

func applyOwnerObservation(meta *runtimecontract.RuntimeSnapshot, anchor *ownerRecord) error {
	meta.RecoveryRequired = meta.Observation == runtimecontract.RuntimeUnknown || meta.Observation == runtimecontract.RuntimeStarting
	if anchor == nil {
		return nil
	}
	if !runtimecontract.SameSandboxInstance(anchor.Identity, meta.Config.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	// Bindings were registered at the route generation persisted with this owner.
	meta.Config.Identity.RouteGeneration = anchor.Identity.RouteGeneration
	meta.Config.ActionsAPIVersion = anchor.ActionsAPIVersion
	meta.RecoveryRequired = meta.RecoveryRequired || anchor.Deleting
	return nil
}

func (r *Driver) DeleteSandbox(ctx context.Context, instance runtimecontract.SandboxInstanceRef) error {
	identity := instance.Identity(0)
	unlock := r.lockMutation(identity.SandboxUID)
	defer unlock()
	return r.deleteOwnedSandbox(ctx, identity)
}

// A bound slot remains the owner anchor after containerd removes its labels.
func (r *Driver) deleteOwnedSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	anchor, err := r.readOwner(identity.SandboxUID)
	if err != nil {
		return err
	}
	if anchor != nil && !runtimecontract.SameSandboxInstance(anchor.Identity, identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	meta, err := r.inspectSandbox(ctx, identity.SandboxUID)
	owned := anchor != nil || err == nil
	if err == nil && !runtimecontract.SameSandboxInstance(meta.Config.Identity, identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	if err != nil && !errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return err
	}
	if meta == nil && anchor != nil && anchor.Launch != nil && !r.confirmMissingOwnerExit(ctx, anchor) {
		return errMissingOwnerExitUnconfirmed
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

// Recover reconciles node-local state before Fastlet opens admission.
func (r *Driver) Recover(ctx context.Context, retire runtimecontract.RetireActionBindings) (runtimecontract.Inventory, error) {
	inventory, anchors, err := r.collectInventory(ctx)
	if err != nil {
		return inventory, err
	}
	present := make(map[string]*runtimecontract.RuntimeSnapshot, len(inventory.Sandboxes))
	for _, sandbox := range inventory.Sandboxes {
		present[sandbox.Config.Identity.SandboxUID] = sandbox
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
		} else if r.networkManager != nil {
			if slot, ok := r.networkManager.Lookup(id); ok {
				if !slot.OwnedBy(anchor.Identity) {
					return runtimecontract.Inventory{}, fmt.Errorf("%w: containerd owner %s conflicts with its slot", fastletnetwork.ErrStateInconsistent, id)
				}
				sandbox.Allocation.Network = networkAllocation(slot)
			}
		}
		if err := retire.BeforeRelease(ctx, sandbox); err != nil {
			return runtimecontract.Inventory{}, err
		}
		if err := r.DeleteSandbox(ctx, anchor.Identity.InstanceRef()); err != nil {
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
	if err = r.recoverNetwork(ctx, inventory.Sandboxes); err != nil {
		return runtimecontract.Inventory{}, err
	}
	return inventory, nil
}

func (r *Driver) collectInventory(ctx context.Context) (runtimecontract.Inventory, []ownerRecord, error) {
	sandboxes, err := r.listManagedSandboxes(ctx)
	if err != nil {
		return runtimecontract.Inventory{}, nil, err
	}
	anchors, err := r.listOwners()
	if err != nil {
		return runtimecontract.Inventory{}, nil, err
	}
	byID := make(map[string]*ownerRecord, len(anchors))
	for i := range anchors {
		byID[anchors[i].Identity.SandboxUID] = &anchors[i]
	}
	for _, sandbox := range sandboxes {
		id := sandbox.Config.Identity.SandboxUID
		if err := applyOwnerObservation(sandbox, byID[id]); err != nil {
			return runtimecontract.Inventory{}, nil, err
		}
		delete(byID, id)
	}
	for _, anchor := range anchors {
		if byID[anchor.Identity.SandboxUID] == nil || anchor.Launch == nil {
			continue
		}
		// An owner absent from metadata inventory can still hold a live task.
		// Retain it in the inventory so reconciliation protects its slot.
		observed, err := r.missingOwnerSnapshot(ctx, &anchor)
		if err != nil {
			return runtimecontract.Inventory{}, nil, err
		}
		if observed.RecoveryRequired {
			sandboxes = append(sandboxes, observed)
		}
	}
	return runtimecontract.Inventory{Sandboxes: sandboxes, Complete: true}, anchors, nil
}

func (r *Driver) GetAccessDescriptor(ctx context.Context, ref runtimecontract.SandboxInstanceRef) (dataplane.AccessDescriptor, error) {
	identity := ref.Identity(0)
	// Fastlet serializes route publication with withdrawal before runtime
	// teardown. The access read must stay independent of slow creates.
	meta, err := r.InspectSandbox(ctx, identity.InstanceRef())
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if meta.Observation != runtimecontract.RuntimeRunning || meta.RecoveryRequired || r.networkManager == nil {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrNetworkUnavailable
	}
	slot, ok := r.networkManager.Lookup(identity.SandboxUID)
	if !ok || !slot.MatchesAllocation(identity, meta.Allocation.Network.SlotID) {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: containerd task does not own its slot", runtimecontract.ErrNetworkUnavailable)
	}
	return slot.Access, slot.Access.Validate()
}
