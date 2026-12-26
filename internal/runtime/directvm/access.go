package directvm

import (
	"context"
	"fmt"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// GetAccessDescriptor enforces fence-aware route eligibility for one exact
// Sandbox attempt:
//   - The attempt must exist in InstanceStore with the exact SandboxIdentity.
//   - No capture, boot-recovery, or general recovery fence may be active.
//   - VMM.Inspect must prove ObservationRunningVerified.
//   - The bound network slot must belong to the exact same attempt and carry a
//     valid dataplane.AccessDescriptor.
func (c *Coordinator) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	if identity.SandboxUID == "" {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(identity); err != nil {
		return dataplane.AccessDescriptor{}, err
	}

	record, found, err := c.lookupExact(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if !found || !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrSandboxNotFound
	}
	if record.CaptureFenced || record.PendingCheckpointExport != nil {
		return dataplane.AccessDescriptor{}, ErrCaptureFenced
	}
	if record.BootRecoveryPending {
		return dataplane.AccessDescriptor{}, ErrBootRecoveryPending
	}
	if record.RecoveryRequired {
		return dataplane.AccessDescriptor{}, ErrRecoveryRequired
	}
	if record.Phase != InstancePhaseRunning {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: sandbox %s is in phase %s",
			runtimecontract.ErrRuntimeCapabilityUnavailable, identity.SandboxUID, record.Phase)
	}

	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))
	rtObs := runtimeObservationFromVM(record, obs, inspectErr)
	if !rtObs.VerifiedRunning() {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: sandbox %s observation is %s (%s)",
			runtimecontract.ErrRuntimeCapabilityUnavailable, identity.SandboxUID, rtObs.State, rtObs.Message)
	}

	if c.network == nil {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrNetworkUnavailable
	}
	slot, exists := c.network.Lookup(identity.SandboxUID)
	if !exists {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrSandboxNotFound
	}
	expectedOwner := c.networkOwner(identity)
	if !slot.Owner.Equal(expectedOwner) {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: bound network slot %s belongs to a different attempt",
			ErrIdentityMismatch, slot.ID)
	}
	if err := slot.Access.Validate(); err != nil {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: %w", runtimecontract.ErrNetworkUnavailable, err)
	}
	return slot.Access, nil
}
