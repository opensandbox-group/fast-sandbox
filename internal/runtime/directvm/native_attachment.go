package directvm

import (
	"context"
	"fmt"
	"net/netip"
	"path/filepath"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func (c *Coordinator) captureV2ProcessIdentity(ctx context.Context, record InstanceRecord, pid int) (string, error) {
	if c.vmmNative == nil || record.Config.ActionsAPIVersion != actionapi.APIVersionV2 {
		return "", nil
	}
	return c.vmmNative.CaptureProcessIdentity(ctx, record.Attempt, pid)
}

// ResolveNativeAttachment verifies exact attempt ownership, durable fences,
// bound slot identity, and baked guest IP before delegating live VMM, netns,
// and vsock verification to the engine's VMMNativeAttachment extension.
func (c *Coordinator) ResolveNativeAttachment(ctx context.Context, identity fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
	if c.vmmNative == nil {
		return nil, runtimecontract.ErrRuntimeCapabilityUnavailable
	}
	if identity.SandboxUID == "" || identity.FastletPodUID == "" || identity.RuntimeInstanceID == "" ||
		identity.InstanceGeneration <= 0 || identity.AssignmentAttempt <= 0 || identity.RouteGeneration <= 0 {
		return nil, fmt.Errorf("%w: incomplete Sandbox identity for native attachment", runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(identity); err != nil {
		return nil, err
	}
	unlock, err := c.lockSandbox(ctx, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	record, found, err := c.lookupExact(ctx, identity)
	if err != nil {
		return nil, err
	}
	if !found || !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	if record.CaptureFenced {
		return nil, ErrCaptureFenced
	}
	if record.BootRecoveryPending {
		return nil, ErrBootRecoveryPending
	}
	if record.RecoveryRequired {
		return nil, ErrRecoveryRequired
	}
	if record.ResourcesReleased || record.Phase != InstancePhaseRunning {
		return nil, fmt.Errorf("%w: sandbox %s is not running (phase=%s)",
			runtimecontract.ErrRuntimeCapabilityUnavailable, identity.SandboxUID, record.Phase)
	}
	if record.Config.ActionsAPIVersion != actionapi.APIVersionV2 {
		return nil, fmt.Errorf("%w: native attachment requires Actions v2", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	if record.PID <= 0 {
		return nil, fmt.Errorf("%w: sandbox %s has no recorded VMM PID",
			runtimecontract.ErrRuntimeCapabilityUnavailable, identity.SandboxUID)
	}
	if record.VMMProcessID == "" {
		return nil, fmt.Errorf("%w: VMM process identity is not recorded; recreate Sandbox to attach native handlers",
			runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	slot, err := c.validateNativeAttachmentSlot(record, identity)
	if err != nil {
		return nil, err
	}
	return c.vmmNative.ResolveNativeAttachment(ctx, record.Attempt, record.PID, record.VMMProcessID, slot)
}

func (c *Coordinator) validateNativeAttachmentSlot(record InstanceRecord, identity fastletapi.SandboxIdentity) (*fastletnetwork.Slot, error) {
	if c.network == nil {
		return nil, runtimecontract.ErrNetworkUnavailable
	}
	slot, ok := c.network.Lookup(identity.SandboxUID)
	if !ok || slot == nil || slot.Phase != fastletnetwork.SlotPhaseBound ||
		slot.ID == "" || slot.ID != record.Allocation.Network.SlotID ||
		!slot.Owner.Equal(c.networkOwner(identity)) ||
		(slot.OwnerPodUID != "" && slot.OwnerPodUID != identity.FastletPodUID) {
		return nil, fmt.Errorf("%w: network slot is not bound to this Sandbox identity", ErrIdentityMismatch)
	}
	if !filepath.IsAbs(slot.NetNSPath) || filepath.Clean(slot.NetNSPath) != slot.NetNSPath {
		return nil, fmt.Errorf("%w: invalid slot netns path %q for native attachment", runtimecontract.ErrInvalidConfig, slot.NetNSPath)
	}
	prefix, err := netip.ParsePrefix(slot.PrivateCIDR)
	if err != nil {
		return nil, fmt.Errorf("%w: parse slot private CIDR %q: %w", runtimecontract.ErrInvalidConfig, slot.PrivateCIDR, err)
	}
	addr, err := netip.ParseAddr(slot.GuestIP)
	if err != nil || !addr.Is4() {
		return nil, fmt.Errorf("%w: invalid slot baked guest IP %q", runtimecontract.ErrInvalidConfig, slot.GuestIP)
	}
	if !prefix.Contains(addr) {
		return nil, fmt.Errorf("%w: slot baked guest IP %s is outside private CIDR %s", runtimecontract.ErrInvalidConfig, slot.GuestIP, slot.PrivateCIDR)
	}
	conventional, err := fastletnetwork.BakedGuestIP(slot)
	if err != nil {
		return nil, fmt.Errorf("%w: derive reserved guest address: %w", runtimecontract.ErrInvalidConfig, err)
	}
	if slot.GuestIP != conventional {
		return nil, fmt.Errorf("%w: slot baked guest IP %s does not match reserved address %s", runtimecontract.ErrInvalidConfig, slot.GuestIP, conventional)
	}
	return slot, nil
}
