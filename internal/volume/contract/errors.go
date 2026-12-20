package contract

import "errors"

var (
	// ErrUnsupportedDriver reports that a requested volume driver kind is not
	// registered or cannot be resolved for the target mount.
	ErrUnsupportedDriver = errors.New("unsupported volume driver")
	// ErrVolumeCapabilityUnavailable reports that the configured volume store
	// failed a fatal capability gate and cannot be opened.
	ErrVolumeCapabilityUnavailable = errors.New("volume capability unavailable")
	// ErrInvalidVolumeRequest reports a malformed volume request or owner fence.
	ErrInvalidVolumeRequest = errors.New("invalid volume request")
	// ErrVolumeNotFound reports that a requested claim does not exist and
	// CreateIfNotExists was false (or resume/recover targeted a missing claim).
	ErrVolumeNotFound = errors.New("volume not found")
	// ErrVolumeInUse reports an RWO/ROX lock or lease conflict on a claim.
	ErrVolumeInUse = errors.New("volume in use")
	// ErrVolumeCapacityMismatch reports a CreateIfNotExists request whose
	// requested size exceeds an existing volume's provisioned capacity.
	ErrVolumeCapacityMismatch = errors.New("volume capacity mismatch")
	// ErrVolumeRecoveryRequired reports that a volume needs an RWO mount to
	// replay/check its filesystem journal before ROX readers may attach.
	ErrVolumeRecoveryRequired = errors.New("volume requires RWO recovery before ROX attachment")
	// ErrVolumeEpochMismatch reports a resume or recovery request whose
	// expected volumeEpoch diverges from durable claim metadata.
	ErrVolumeEpochMismatch = errors.New("volume epoch mismatch")
	// ErrVolumeNotPrepared reports a lifecycle call for a claim not currently
	// held by the specified SandboxIdentity.
	ErrVolumeNotPrepared = errors.New("volume is not prepared for sandbox")
	// ErrVolumeIdentityFenced reports a lifecycle call carrying a stale or
	// mismatched SandboxIdentity fence (InstanceGeneration, AssignmentAttempt,
	// RuntimeInstanceID, or FastletPodUID) for an active or paused claim lease.
	ErrVolumeIdentityFenced = errors.New("volume operation fenced by sandbox identity")
	// ErrVolumeFSUUIDMismatch reports a resume or recovery request whose
	// expected ext4 filesystem UUID does not match durable claim metadata.
	ErrVolumeFSUUIDMismatch = errors.New("volume filesystem UUID mismatch")
)
