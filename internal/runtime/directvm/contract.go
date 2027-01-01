package directvm

import (
	"context"
	"errors"
	"time"

	"fast-sandbox/internal/artifacts"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	volumecontract "fast-sandbox/internal/volume/contract"
)

var (
	// ErrIdentityMismatch reports an operation whose SandboxIdentity does not
	// match the durably recorded attempt or bound slot owner.
	ErrIdentityMismatch = errors.New("sandbox identity does not match durable runtime")
	// ErrRecoveryRequired reports that an owned attempt is fenced pending
	// reconciliation and cannot serve traffic or be captured.
	ErrRecoveryRequired = errors.New("sandbox requires recovery reconciliation")
	// ErrBootRecoveryPending reports that boot verification has not completed
	// and traffic access must remain suspended.
	ErrBootRecoveryPending = errors.New("sandbox boot recovery pending")
	// ErrCaptureFenced reports that a snapshot capture holds the source fence.
	ErrCaptureFenced = errors.New("sandbox is fenced by an in-flight capture")
	// ErrExitUnconfirmed reports that the VMM exit could not be confirmed,
	// blocking destructive cleanup and resource release.
	ErrExitUnconfirmed = errors.New("sandbox VMM exit is not confirmed")
	// ErrRestoreInfraUnqualified reports that a Full or Checkpoint restore
	// requested guest Infra delivery without a qualified restore strategy.
	ErrRestoreInfraUnqualified = errors.New("guest infra restore strategy is not qualified")
	// ErrRestoreBeforeVMResume marks a Checkpoint Restore failure that occurred
	// strictly before the VMM resumed guest vCPUs, proving attached RWO volume
	// disks were never written and may safely roll back to Paused at the same
	// volumeEpoch.
	ErrRestoreBeforeVMResume = errors.New("checkpoint restore failed before resuming VM")
)

// Compile-time guarantees that Fastlet's concrete shared resource managers
// satisfy the narrow resource interfaces consumed by Coordinator.
var (
	_ NetworkManager = (*fastletnetwork.Manager)(nil)
	_ CgroupManager  = (*podcgroup.RuntimeManager)(nil)
	_ InfraManager   = (*fastletinfra.Manager)(nil)
)

// BootKind distinguishes cold disk boots from full VM state restores.
type BootKind string

const (
	BootKindCold       BootKind = "Cold"
	BootKindRootfsOnly BootKind = "RootfsOnly"
	BootKindFull       BootKind = "Full"
	BootKindCheckpoint BootKind = "Checkpoint"
)

// IsRestore reports whether the boot kind loads full VM state via VMMState.Restore.
func (k BootKind) IsRestore() bool {
	return k == BootKindFull || k == BootKindCheckpoint
}

// InstancePhase is the durable lifecycle phase persisted in InstanceStore.
type InstancePhase string

const (
	InstancePhasePreparing      InstancePhase = "Preparing"
	InstancePhaseStarting       InstancePhase = "Starting"
	InstancePhaseRunning        InstancePhase = "Running"
	InstancePhaseReaping        InstancePhase = "Reaping"
	InstancePhaseTerminalFailed InstancePhase = "TerminalFailed"
)

// VMProcessState is the engine-observed state of one VMM process attempt.
type VMProcessState string

const (
	VMProcessStarting VMProcessState = "Starting"
	VMProcessRunning  VMProcessState = "Running"
	VMProcessPaused   VMProcessState = "Paused"
	VMProcessExited   VMProcessState = "Exited"
	VMProcessUnknown  VMProcessState = "Unknown"
)

// ArtifactRef identifies a resolved or published boot artifact by reference
// and content digest.
type ArtifactRef struct {
	Ref             string                            `json:"ref"`
	Digest          string                            `json:"digest"`
	Provider        string                            `json:"provider,omitempty"`
	Mode            fastletapi.SnapshotMode           `json:"mode,omitempty"`
	SizeBytes       int64                             `json:"sizeBytes,omitempty"`
	ResourceLimits  *fastletapi.SandboxResourceVector `json:"resourceLimits,omitempty"`
	LocalConsumable bool                              `json:"localConsumable,omitempty"`
}

// GuestNetworkSpec describes the guest-side network configuration baked into
// an artifact or expected by a VMM boot.
type GuestNetworkSpec struct {
	Iface   string `json:"iface,omitempty"`
	MAC     string `json:"mac,omitempty"`
	IP      string `json:"ip,omitempty"`
	Gateway string `json:"gateway,omitempty"`
	Netmask string `json:"netmask,omitempty"`
	MTU     int    `json:"mtu,omitempty"`
}

// BootParameters carries the verified machine, kernel, and guest parameters
// shared across boot preparation, launch, and VMM.Inspect verification.
type BootParameters struct {
	Kind            BootKind                          `json:"kind,omitempty"`
	VCPUCount       int                               `json:"vcpuCount,omitempty"`
	MemoryMiB       int64                             `json:"memoryMiB,omitempty"`
	RootfsSizeMiB   int64                             `json:"rootfsSizeMiB,omitempty"`
	RootfsDriveID   string                            `json:"rootfsDriveId,omitempty"`
	RootfsDrivePath string                            `json:"rootfsDrivePath,omitempty"`
	KernelPath      string                            `json:"kernelPath,omitempty"`
	KernelSHA256    string                            `json:"kernelSha256,omitempty"`
	KernelCmdline   string                            `json:"kernelCmdline,omitempty"`
	KernelVersion   string                            `json:"kernelVersion,omitempty"`
	GuestNetwork    *GuestNetworkSpec                 `json:"guestNetwork,omitempty"`
	ResourceLimits  *fastletapi.SandboxResourceVector `json:"resourceLimits,omitempty"`
	EngineMetadata  map[string]string                 `json:"engineMetadata,omitempty"`
}

// VMRef identifies one concrete VMM attempt and its local runtime locations.
type VMRef struct {
	Identity        fastletapi.SandboxIdentity `json:"identity"`
	Dir             string                     `json:"dir,omitempty"`
	ContainerID     string                     `json:"containerId,omitempty"`
	ControlEndpoint string                     `json:"controlEndpoint,omitempty"`
}

// DiskRef identifies one attempt-scoped writable disk resource.
type DiskRef struct {
	Identity fastletapi.SandboxIdentity `json:"identity"`
	Path     string                     `json:"path,omitempty"`
	Device   string                     `json:"device,omitempty"`
	Provider string                     `json:"provider,omitempty"`
}

// DiskAttachment describes the prepared writable file or block device
// presented to the VMM.
type DiskAttachment struct {
	Ref      DiskRef      `json:"ref"`
	Path     string       `json:"path"`
	ReadOnly bool         `json:"readOnly,omitempty"`
	Cutter   RootfsCutter `json:"-"`
}

// VMStateFiles locates the local state, memory, and carried platform state
// files for a Full template or private Checkpoint restore.
type VMStateFiles struct {
	StatePath     string                               `json:"statePath"`
	MemoryPath    string                               `json:"memoryPath"`
	PlatformState map[runtimecontract.StateKind]string `json:"platformState,omitempty"`
}

// PreparedBoot carries verified local inputs returned by ArtifactStore.PrepareBoot.
// When the artifact store jointly owns rootfs and snapfiles (e.g. OverlayBD),
// AttachedRootDisk is populated and RootfsCutter (or AttachedRootDisk.Cutter)
// supplies the cut for that disk; InstanceStorage is not used for joint disks.
type PreparedBoot struct {
	Source           ArtifactRef                          `json:"source"`
	Boot             BootParameters                       `json:"boot"`
	RootfsSource     ArtifactRef                          `json:"rootfsSource,omitempty"`
	AttachedRootDisk *DiskAttachment                      `json:"attachedRootDisk,omitempty"`
	RootfsCutter     RootfsCutter                         `json:"-"`
	StateFiles       *VMStateFiles                        `json:"stateFiles,omitempty"`
	PlatformState    map[runtimecontract.StateKind]string `json:"platformState,omitempty"`
	PausedVolumes    []volumecontract.PausedVolumeHandle  `json:"pausedVolumes,omitempty"`
}

// BootArtifact describes staged capture outputs handed to ArtifactStore for
// template or checkpoint publication.
type BootArtifact struct {
	SnapshotID       string                               `json:"snapshotId"`
	SnapshotIdentity *fastletapi.SnapshotIdentity         `json:"snapshotIdentity,omitempty"`
	Kind             fastletapi.SnapshotKind              `json:"kind,omitempty"`
	TemplateName     string                               `json:"templateName,omitempty"`
	Mode             fastletapi.SnapshotMode              `json:"mode,omitempty"`
	Optimize         bool                                 `json:"optimize,omitempty"`
	StagingDir       string                               `json:"stagingDir,omitempty"`
	Rootfs           ArtifactRef                          `json:"rootfs,omitempty"`
	StateFiles       *VMStateFiles                        `json:"stateFiles,omitempty"`
	PlatformState    map[runtimecontract.StateKind]string `json:"platformState,omitempty"`
	PausedVolumes    []volumecontract.PausedVolumeHandle  `json:"pausedVolumes,omitempty"`
	SizeBytes        int64                                `json:"sizeBytes,omitempty"`
	ResourceLimits   *fastletapi.SandboxResourceVector    `json:"resourceLimits,omitempty"`
	LocalConsumable  bool                                 `json:"localConsumable,omitempty"`
	ManifestRef      string                               `json:"manifestRef,omitempty"`
	ArtifactDigest   string                               `json:"artifactDigest,omitempty"`
}

// InstanceRecord is the durable per-attempt state maintained in InstanceStore
// from pre-preparation ownership through verified cleanup or acknowledged
// terminal failure.
type InstanceRecord struct {
	Attempt                    VMRef                                      `json:"attempt"`
	Config                     fastletapi.RuntimeSandboxConfig            `json:"config"`
	Phase                      InstancePhase                              `json:"phase"`
	Source                     ArtifactRef                                `json:"source"`
	Prepared                   *PreparedBoot                              `json:"prepared,omitempty"`
	SeparateDisk               *DiskAttachment                            `json:"separateDisk,omitempty"`
	Allocation                 fastletapi.RuntimeAllocation               `json:"allocation"`
	CgroupPath                 string                                     `json:"cgroupPath,omitempty"`
	PID                        int                                        `json:"pid,omitempty"`
	CreatedAt                  int64                                      `json:"createdAt"`
	UserProcessStartedAt       time.Time                                  `json:"userProcessStartedAt,omitempty"`
	UserProcessStartSource     fastletapi.UserProcessStartSource          `json:"userProcessStartSource,omitempty"`
	InfraServices              []infracontract.ServiceEndpoint            `json:"infraServices,omitempty"`
	InfraDiagnostics           []infracontract.ComponentDiagnostic        `json:"infraDiagnostics,omitempty"`
	Volumes                    []volumecontract.PersistedVolumeAttachment `json:"volumes,omitempty"`
	PendingPlatformStateImport bool                                       `json:"pendingPlatformStateImport,omitempty"`
	RecoveryRequired           bool                                       `json:"recoveryRequired,omitempty"`
	BootRecoveryPending        bool                                       `json:"bootRecoveryPending,omitempty"`
	CaptureFenced              bool                                       `json:"captureFenced,omitempty"`
	// A partial export can seal the source before PausedForCheckpoint exists.
	PendingCheckpointExport *runtimecontract.CheckpointExport `json:"pendingCheckpointExport,omitempty"`
	// PausedForCheckpoint records the checkpoint identity for which this VM
	// was intentionally left paused after becoming consumable/published, so
	// same-Pod startup recovery preserves the pause instead of resuming it as
	// an interrupted capture.
	PausedForCheckpoint string `json:"pausedForCheckpoint,omitempty"`
	// PausedVolumes records handles returned by VolumeDriver.SyncPause for this
	// attempt. While non-empty, volume leases are already in Paused state and
	// checkpoint reaping must preserve them rather than calling Release.
	PausedVolumes []volumecontract.PausedVolumeHandle `json:"pausedVolumes,omitempty"`
	// RollbackCheckpointVolumes durably records that a Checkpoint Restore failed
	// strictly before guest vCPUs resumed, or only holds ROX volumes, so any
	// cleanup retry (DeleteSandbox, startup recovery, or terminal cleanup)
	// re-pauses acquired volume leases instead of calling Release.
	RollbackCheckpointVolumes bool `json:"rollbackCheckpointVolumes,omitempty"`
	// RWORecoveryAll durably records that pre-stop volume quiesce failed or
	// could not attribute a busy-detached writable mount, requiring every
	// attached RWO volume to be released with NeedsRecovery=true across
	// teardown retries or Fastlet restarts.
	RWORecoveryAll bool `json:"rwoRecoveryAll,omitempty"`
	// RWORecoveryClaims durably records sorted RWO claim names whose guest
	// mounts fell back to FIFREEZE + MNT_DETACH before VMM.Stop, preserving
	// the per-volume recovery fence across teardown retries.
	RWORecoveryClaims []string `json:"rwoRecoveryClaims,omitempty"`
	FailureMessage    string   `json:"failureMessage,omitempty"`
	ResourcesReleased bool     `json:"resourcesReleased,omitempty"`
}

// VolumeAttachment pairs a storage-backend-neutral PreparedVolume with its
// requested guest mount targets for VMMEngine staging, drive attach, and mount.
type VolumeAttachment struct {
	Prepared volumecontract.PreparedVolume
	Mounts   []fastletapi.SandboxVolumeMountSpec
}

// VMStartSpec is the engine-neutral launch input passed to VMM.Start and
// VMMState.Restore.
type VMStartSpec struct {
	VM                      VMRef
	Boot                    BootParameters
	Disk                    DiskAttachment
	Slot                    fastletnetwork.Slot
	CgroupPath              string
	PreparedInfra           *fastletinfra.PreparedInstance
	Volumes                 []VolumeAttachment
	ExpectEntrypointRestart bool
}

// VMObservation is the engine's live observation of one VMM attempt. An
// ambiguous control endpoint or failed read must yield VMProcessUnknown rather
// than VMProcessExited.
type VMObservation struct {
	State           VMProcessState
	BootVerified    bool
	CaptureInFlight bool
	PID             int
	Message         string
}

// CaptureSpec configures one VMMState.Capture operation. For RootfsOnly,
// Coordinator binds CutRootFS from the provider that owns Disk (joint
// AttachedRootDisk provider or InstanceStorage), and the engine invokes it
// while the guest and VMM are quiesced.
type CaptureSpec struct {
	VM               VMRef
	SnapshotID       string
	SnapshotIdentity *fastletapi.SnapshotIdentity
	Mode             fastletapi.SnapshotMode
	Kind             fastletapi.SnapshotKind
	TemplateName     string
	Disk             DiskAttachment
	StagingDir       string
	CutRootFS        func(ctx context.Context, stagingDir string) (ArtifactRef, error)
	Volumes          []volumecontract.PersistedVolumeAttachment
	// KeepPaused requests that Capture leave the source VM paused after a
	// successful Full dump instead of resuming it immediately. Capture must
	// still resume the source VM on any error it returns.
	KeepPaused bool
	// Optimize requests best-effort pre-pause checkpoint optimization before
	// pausing the VM on Full Checkpoint captures.
	Optimize bool
}

// ArtifactStore resolves boot sources, manages durable boot preparation and
// joint attachments, and publishes reusable templates or private Checkpoints.
type ArtifactStore interface {
	// ResolveBoot validates and resolves a boot source without side effects.
	ResolveBoot(ctx context.Context, config fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
	// PrepareBoot materializes verified local boot inputs (and any jointly
	// attached writable disk) under durable attempt ownership.
	PrepareBoot(ctx context.Context, attempt VMRef, source ArtifactRef, config fastletapi.RuntimeSandboxConfig) (PreparedBoot, error)
	// RecoverBoot restores artifact protection and reconciles durable
	// attachments. It must accept prepared == nil so a crash before
	// PrepareBoot's result was persisted can still recover attached devices
	// by attempt and source.
	RecoverBoot(ctx context.Context, attempt VMRef, source ArtifactRef, prepared *PreparedBoot) error
	// ReleaseBoot idempotently releases prepared boot inputs and any jointly
	// attached devices for the exact attempt after confirmed VM exit.
	ReleaseBoot(ctx context.Context, attempt VMRef) error
	// PublishTemplate publishes a reusable template artifact under templateName.
	PublishTemplate(ctx context.Context, templateName string, artifact BootArtifact) (ArtifactRef, error)
	// PublishCheckpoint publishes an instance-private checkpoint owned by owner.
	PublishCheckpoint(ctx context.Context, owner artifacts.CheckpointOwner, artifact BootArtifact) (ArtifactRef, error)
}

// InstanceStorage manages separately prepared writable disks by owner. Joint
// attachments (such as OverlayBD rootfs+snapfiles pairs) are owned exclusively
// by ArtifactStore and never passed to InstanceStorage.
type InstanceStorage interface {
	Prepare(ctx context.Context, disk DiskRef, source ArtifactRef) (DiskAttachment, error)
	Recover(ctx context.Context, disk DiskRef) (DiskAttachment, error)
	Release(ctx context.Context, disk DiskRef) error
}

// RootfsCutter produces a staged rootfs artifact from a quiesced writable disk.
type RootfsCutter interface {
	CutRootFS(ctx context.Context, disk DiskRef, stagingDir string) (ArtifactRef, error)
}

// InstanceStore persists attempt records scoped to the current Fastlet Pod and
// namespace, serializing writes and forget operations by Sandbox UID. Reading
// a corrupt or unreadable record must return a non-nil error.
type InstanceStore interface {
	List(ctx context.Context) ([]InstanceRecord, error)
	Current(ctx context.Context, sandboxUID string) (*InstanceRecord, error)
	FindExact(ctx context.Context, identity fastletapi.SandboxIdentity) (*InstanceRecord, error)
	Commit(ctx context.Context, record InstanceRecord) error
	Forget(ctx context.Context, identity fastletapi.SandboxIdentity) error
}

// VMM abstracts process control and observation for a direct VMM engine.
// Stop must prove the owned VM has exited; Cleanup removes engine-private
// state after Stop succeeds.
type VMM interface {
	Start(ctx context.Context, spec VMStartSpec) error
	Inspect(ctx context.Context, vm VMRef, expected BootParameters) (VMObservation, error)
	Stop(ctx context.Context, vm VMRef) error
	Cleanup(ctx context.Context, vm VMRef) error
}

// VMMState is the optional engine extension for state capture, capture
// recovery, and Full/Checkpoint restore.
type VMMState interface {
	Capture(ctx context.Context, spec CaptureSpec) (BootArtifact, error)
	RecoverCapture(ctx context.Context, vm VMRef) error
	Restore(ctx context.Context, spec VMStartSpec, state VMStateFiles) error
}

// VMMVolumeValidator is the optional engine extension that validates whether a
// prepared boot target can attach volumes before VolumeDriver.Prepare runs.
type VMMVolumeValidator interface {
	ValidateVolumeBoot(boot BootParameters, volumes []fastletapi.SandboxVolumeSpec) error
}

// VolumeQuiesceResult reports writable volume recovery requirements from
// pre-stop guest unmount quiesce when one or more RWO mounts hit EBUSY and
// fall back to FIFREEZE + MNT_DETACH without a clean ext4 unmount.
type VolumeQuiesceResult struct {
	NeedsRecoveryFSUUIDs []string
	AllRWONeedRecovery   bool
	BusyMountDiagnostics []string
}

// VMMVolumeQuiescer is the optional engine extension that flushes and unmounts
// attached RWO volumes inside the guest over guest-control prior to VMM.Stop.
type VMMVolumeQuiescer interface {
	QuiesceVolumesForStop(ctx context.Context, vm VMRef, boot BootParameters, volumes []volumecontract.PersistedVolumeAttachment) (VolumeQuiesceResult, error)
}

// NetworkManager is the narrow network slot contract satisfied by
// *fastletnetwork.Manager.
type NetworkManager interface {
	Acquire(ctx context.Context, owner fastletnetwork.Owner) (*fastletnetwork.Slot, error)
	Lookup(sandboxUID string) (*fastletnetwork.Slot, bool)
	ApplyGuest(ctx context.Context, owner fastletnetwork.Owner, guestIP string) error
	Release(ctx context.Context, owner fastletnetwork.Owner) error
	Reconcile(ctx context.Context, runtimeOwners []fastletnetwork.Owner) error
}

// CgroupManager is the narrow leaf-cgroup contract satisfied by
// *podcgroup.RuntimeManager.
type CgroupManager interface {
	EnsureSandbox(sandboxID string, limits podcgroup.SandboxLimits) (string, error)
	ConfirmAbsent(sandboxID string) error
	RemoveSandbox(sandboxID string) error
}

// InfraManager is the narrow Infra preparation contract satisfied by
// *fastletinfra.Manager.
type InfraManager interface {
	PrepareInstance(ctx context.Context, config *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error)
	RecoverInstance(ctx context.Context, config *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error)
	RemoveInstance(config *fastletapi.RuntimeSandboxConfig) error
}

// GuestInfraDeliverer delivers prepared guest Infra files into a cold or
// RootfsOnly writable root disk before VMM.Start.
type GuestInfraDeliverer interface {
	DeliverOffline(ctx context.Context, vm VMRef, disk DiskAttachment, prepared fastletinfra.PreparedInstance) error
}

// RestoreInfraQualifier validates (and optionally prepares) a qualified guest
// Infra delivery strategy for Full or Checkpoint restores before mutating the
// restored disk or launching the VMM.
type RestoreInfraQualifier interface {
	QualifyRestore(ctx context.Context, vm VMRef, boot BootParameters, disk DiskAttachment, prepared fastletinfra.PreparedInstance) error
}

// SnapshotEligibilityChecker is an optional hook for instance- and
// backing-specific snapshot admission checks beyond node capabilities.
type SnapshotEligibilityChecker interface {
	CheckSnapshot(ctx context.Context, record InstanceRecord, input *runtimecontract.SnapshotInput) error
}

// SnapshotStagingCleaner discards node-local snapshot staging files without
// unpublishing stored artifacts.
type SnapshotStagingCleaner interface {
	DeleteSnapshotStaging(ctx context.Context, snapshotID string) error
}

// JointRootfsCutterResolver is an optional ArtifactStore extension that
// resolves the RootfsCutter for a jointly attached root disk from durable
// metadata (attempt, source, and disk ref) after JSON deserialization or
// same-Pod Fastlet restart.
type JointRootfsCutterResolver interface {
	RootfsCutterForBoot(ctx context.Context, attempt VMRef, source ArtifactRef, disk DiskAttachment) (RootfsCutter, error)
}

// PublishingMetadataRecorder is an optional ArtifactStore (or Config)
// extension invoked after local capture finishes and strictly before
// OnPublishing fires, so full SnapshotIdentity and local-pin metadata are
// durably persisted for same-Pod Publishing recovery.
type PublishingMetadataRecorder interface {
	RecordPublishing(ctx context.Context, artifact BootArtifact) (BootArtifact, error)
}

// CheckpointRecoveryHandleChecker is an optional ArtifactStore extension
// queried during startup recovery to verify that a durable, generation-fenced
// recovery handle exists for an intentional checkpoint pause before preserving
// the paused VM across a same-Pod Fastlet restart.
type CheckpointRecoveryHandleChecker interface {
	HasCheckpointRecoveryHandle(ctx context.Context, identity fastletapi.SandboxIdentity, checkpointID string) (bool, error)
}

// TemplateStateMover is the optional runtimecontract.StateMover extension for
// seal-free template state carry (satisfied by Fastlet's *action.Manager).
// Template captures use ExportTemplateState so the running source keeps full
// relay CRUD, and fresh template clones use ImportTemplateState.
type TemplateStateMover interface {
	ExportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error
	ImportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error
}
