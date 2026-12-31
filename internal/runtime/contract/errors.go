package contract

import "errors"

var (
	ErrUnsupportedRuntime           = errors.New("unsupported container runtime")
	ErrSandboxNotFound              = errors.New("sandbox not found")
	ErrSandboxAlreadyExists         = errors.New("sandbox already exists")
	ErrRuntimeNotInitialized        = errors.New("runtime not initialized")
	ErrRuntimeCapabilityUnavailable = errors.New("runtime capability unavailable")
	ErrNetworkUnavailable           = errors.New("sandbox network unavailable")
	ErrInfraUnavailable             = errors.New("sandbox Infra Components unavailable")
	// ErrIncompatibleArtifact reports a snapshot whose compatibility block
	// (CPU provenance / Firecracker version) fails the restore admission.
	ErrIncompatibleArtifact   = errors.New("snapshot incompatible with this node")
	ErrSandboxProfileMismatch = errors.New("sandbox profile mismatch")
	ErrInvalidConfig          = errors.New("invalid sandbox config")
	// ErrImageNotReady reports that a rootfs image has not been converted
	// and cached yet. It is shared between the driver's local cache and the
	// firecracker runtime-agent pull layer so both can fail a create with
	// the same sentinel.
	ErrImageNotReady = errors.New("rootfs image is not ready in the local cache")
	// ErrSnapshotUnsupported reports that the runtime driver does not
	// implement the optional Snapshotter extension.
	ErrSnapshotUnsupported = errors.New("runtime does not support sandbox snapshots")
	// ErrInsufficientStorage reports that the node-local staging space
	// cannot hold the snapshot artifact set (checked before the VM is
	// paused, after a best-effort cache GC). It is retryable: the caller
	// parks the task instead of failing it, and retries when space frees.
	ErrInsufficientStorage = errors.New("insufficient local storage for the snapshot artifact set")
	// ErrLocalArtifactUnavailable reports that a LocalOnly create could not
	// resolve its required manifest or layer blob from the node-local OCI cache.
	ErrLocalArtifactUnavailable = errors.New("required local artifact is unavailable in the node cache")
	// ErrPublishingCanceled is the cancellation cause passed when the control
	// plane explicitly cancels a superseded Publishing checkpoint upload.
	ErrPublishingCanceled = errors.New("publishing upload canceled by control plane")
	// ErrFastletShutdown is the cancellation cause passed when the Fastlet
	// process is shutting down; drivers preserve staging and cache pins on disk
	// so same-Pod restart recovery can resume publication.
	ErrFastletShutdown = errors.New("fastlet process is shutting down")
	// ErrCheckpointPreserved marks a checkpoint-resume failure that aborted
	// strictly before guest vCPUs thawed and rolled back all local and volume
	// state cleanly (e.g., pre-launch VAULT_IMPORT failure), so the control
	// plane may return the Sandbox to Paused/Publishing with its one-shot
	// checkpoint intact for retry after remediation.
	ErrCheckpointPreserved = errors.New("checkpoint preserved before VM resume")
	// ErrBalloonUnsupported reports that the runtime instance has no configured
	// virtio-balloon device or the runtime does not expose balloon control.
	ErrBalloonUnsupported = errors.New("sandbox runtime does not support memory ballooning")
	// ErrBalloonStatsDisabled reports that the virtio-balloon device was
	// configured without statistics polling at boot (stats_polling_interval_s=0)
	// and therefore cannot toggle or report guest memory statistics at runtime.
	ErrBalloonStatsDisabled = errors.New("sandbox balloon statistics are disabled")
)
