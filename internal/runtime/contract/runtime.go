// Package contract defines the runtime-neutral lifecycle boundary consumed by
// Fastlet. It keeps lifecycle, recovery, and routing contracts independent of
// concrete implementations and of user protocols such as exec, file, and
// proxy.
package contract

import (
	"context"
	"fmt"
	"strings"
	"time"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type Metadata struct {
	// RecoveryRequired keeps a live runtime unavailable without declaring it
	// dead or allowing destructive cleanup. Reconciliation must clear the fence.
	RecoveryRequired    bool
	BootRecoveryPending bool
	// Recovered marks a Sandbox reconstructed during Fastlet startup recovery
	// (in-place daemon restart) so one-shot exec handlers with SkipOnRestore do
	// not re-execute.
	Recovered bool
	// ActionTerminalFailed records that terminal failure cleanup was triggered
	// by an Action Handler FailSandbox policy (as opposed to an unexpected VMM
	// or container exit), so CreateSandbox only returns ErrorActionFailed for
	// true action failures.
	ActionTerminalFailed bool
	// CheckpointPreserved records that a background cold-resume attempt aborted
	// strictly before VMM launch/thaw and cleaned up cleanly, leaving the
	// one-shot checkpoint unconsumed and retryable.
	CheckpointPreserved    bool
	Config                 fastletapi.RuntimeSandboxConfig
	Allocation             fastletapi.RuntimeAllocation
	ContainerID            string
	PID                    int
	Phase                  string
	RuntimeMessage         string
	CreatedAt              int64
	UserProcessStartedAt   time.Time
	UserProcessStartSource fastletapi.UserProcessStartSource
	InfraServices          []infracontract.ServiceEndpoint
	InfraDiagnostics       []infracontract.ComponentDiagnostic
	AcceptedGeneration     int64
	AppliedGeneration      int64
	ActionBindingStatuses  []fastletapi.ActionBindingStatus
}

type ArtifactCache interface {
	ListImages(ctx context.Context) ([]string, error)
	PullImage(ctx context.Context, image string) error
}

// WarmImageCancelPolicy is an optional ArtifactCache extension indicating
// whether cancelling the PullImage context for a given reference safely cancels
// only that warm preheat attempt without disturbing shared node-side delivery
// or pin operations. Runtimes that omit this interface default to direct cancel.
type WarmImageCancelPolicy interface {
	SupportsWarmPullCancel(image string) bool
}

// ImageDeliveryStatus reports the delivery state of an image that is not
// (yet) present in the local cache.
type ImageDeliveryStatus string

const (
	// ImageDelivering reports that the artifact delivery is in flight on the
	// node; the caller must poll again later instead of blocking.
	ImageDelivering ImageDeliveryStatus = "Delivering"
	// ImageDelivered reports that the image is committed in the local cache
	// and the Sandbox can boot from it.
	ImageDelivered ImageDeliveryStatus = "Delivered"
)

// ImageDelivery is the optional runtime extension for asynchronous artifact
// delivery. Runtimes whose first boot can require a cold transfer of the
// Sandbox image (Firecracker) implement it so the create path never blocks on
// the network: a missing image parks the Sandbox in a delivery phase while a
// node-side pull runs in the background.
//
// DeliverImage guarantees that an attempt to deliver image is in flight (it is
// idempotent and safe to call concurrently) and reports the current state
// without waiting for the transfer to finish. A non-nil error means delivery
// is impossible right now (e.g. no runtime-agent in local mode) and the caller
// must not park; delivery failures that happen asynchronously are reported by
// a later call.
type ImageDelivery interface {
	DeliverImage(ctx context.Context, image string) (ImageDeliveryStatus, error)
}

// CheckpointDelivery is the optional runtime extension for restoring a paused
// Sandbox from an instance-private checkpoint (RestoreSpec) instead of an
// image index. It mirrors ImageDelivery: the checkpoint artifact set is
// pulled by its manifest ref + digest in the background and the resume parks
// until the complete restore set is committed in the local cache.
type CheckpointDelivery interface {
	DeliverCheckpoint(ctx context.Context, restore *fastletapi.RestoreSpec) (ImageDeliveryStatus, error)
}

// SnapshotResult reports the artifact set produced by one snapshot.
type SnapshotResult struct {
	ResourceLimits *fastletapi.SandboxResourceVector
	// SnapshotID is the node-local identity of the snapshot; it scopes the
	// on-disk staging directory and any cleanup.
	SnapshotID string
	// ManifestRef locates the published manifest in the artifact store
	// (SandboxTemplate layout), e.g. s3://bucket/prefix/<digest>/manifest.json.
	ManifestRef string
	// ArtifactDigest is the sha256 of the published manifest document.
	ArtifactDigest string
	// SizeBytes is the total logical size of the artifact set.
	SizeBytes int64
	// Mode is the artifact class actually produced (the mode the driver
	// executed and recorded in the published manifest, not the raw
	// request). Empty means Full. The Fastlet verifies it against the
	// admitted mode before reporting success.
	Mode fastletapi.SnapshotMode
}

// SnapshotPublishingInfo carries the artifact metadata known once local
// capture and optional local cache pinning finish, right before remote upload
// begins. When LocalConsumable is true, ManifestRef and ArtifactDigest are
// already final and immutable on the producing Fastlet.
type SnapshotPublishingInfo struct {
	ManifestRef     string
	ArtifactDigest  string
	SizeBytes       int64
	Mode            fastletapi.SnapshotMode
	ResourceLimits  *fastletapi.SandboxResourceVector
	LocalConsumable bool
}

// SnapshotInput carries one snapshot request to the runtime driver.
type SnapshotInput struct {
	Mode fastletapi.SnapshotMode
	// Identity binds the asynchronous task to the runtime incarnation verified at admission.
	Identity *fastletapi.SandboxIdentity
	// SnapshotIdentity carries the full control-plane snapshot identity
	// persisted in staging so same-Pod restart recovery can reconstruct the task.
	SnapshotIdentity *fastletapi.SnapshotIdentity
	// SandboxID identifies the running Sandbox to snapshot.
	SandboxID string
	// SnapshotID is the node-local identity of the snapshot; it scopes the
	// staging directory and any cleanup.
	SnapshotID string
	// Kind selects the publication mode: Template (default when empty)
	// publishes the set under TemplateName so later creates boot from it;
	// Checkpoint publishes an instance-private set with no template index
	// that only the owning Sandbox resumes from (the caller persists the
	// result's manifest ref + digest).
	Kind fastletapi.SnapshotKind
	// TemplateName is the artifact-store index key the artifact set is
	// published under. Required for Template snapshots, must be empty for
	// Checkpoint snapshots.
	TemplateName string
	// OnPublishing is invoked once the pause window has closed and the
	// local artifact set is complete — right before the store upload
	// begins. The caller uses it to surface the Publishing phase (and any
	// locally pinned immutable artifact metadata), which no longer touches
	// the VM and therefore does not block the next snapshot of the same
	// Sandbox. Optional; drivers must tolerate nil.
	OnPublishing func(SnapshotPublishingInfo)
	// KeepPaused keeps the source microVM paused after a successful Full dump
	// instead of resuming it immediately. Used by PauseSandbox checkpoints so
	// guest execution stops at dump time while offline pack/publish runs
	// before teardown. Any synchronous failure before the checkpoint becomes
	// locally consumable or durably published must still resume the source VM
	// as part of rollback. Only valid with Full snapshots.
	KeepPaused bool
	// Optimize requests best-effort pre-pause checkpoint optimization for Full
	// Checkpoint snapshots. Ignored by runtimes or templates that do not
	// support it.
	Optimize bool
}

// Snapshotter is the optional runtime extension for snapshotting a running
// Sandbox in place. Runtimes that cannot snapshot (containerd and kata)
// simply do not implement it; Fastlet then rejects the request with
// ErrSnapshotUnsupported instead of attempting a partial fallback.
//
// CreateSnapshot is one-shot per (SandboxID, SnapshotID) pair and blocking;
// it must resume the Sandbox on every synchronous in-process failure path
// before the snapshot becomes locally consumable or durably published (the VM
// is never left paused behind a failed dump, pack, or synchronous publish). A
// host or Fastlet crash mid-dump can still leave the runtime paused —
// SandboxRuntime.Recover must resume or fence such runtimes so recovery never
// strands a paused guest. On success with KeepPaused=false, the VM is resumed
// immediately after the dump window; with KeepPaused=true (PauseSandbox
// checkpoints), the VM stays paused until teardown/deletion releases it (or
// until a canceled/superseded publish rolls it back). DeleteSnapshot discards
// node-local artifacts of a previous snapshot; it never unpublishes stored
// objects.
type Snapshotter interface {
	CreateSnapshot(ctx context.Context, input *SnapshotInput) (*SnapshotResult, error)
	DeleteSnapshot(ctx context.Context, snapshotID string) error
}

// RecoveryReconciler retries a fenced live runtime using its complete identity.
// It must serialize with capture/replacement and never publish interrupted cuts.
type RecoveryReconciler interface {
	ReconcileSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error
}

// CheckpointPauseReconciler is an optional extension of RecoveryReconciler
// that resumes an intentionally paused source VM only when its durable
// PausedForCheckpoint owner still matches checkpointID. This prevents a stale
// or delayed cleanup for an earlier checkpoint from thawing a VM paused for a
// newer checkpoint on the same live SandboxIdentity.
type CheckpointPauseReconciler interface {
	ReconcileCheckpointPause(ctx context.Context, identity fastletapi.SandboxIdentity, checkpointID string) error
}

// TerminalFailureHandler durably fences an unexpectedly exited runtime before
// reclaiming its physical resources. RecordTerminalFailure must commit the
// complete runtime identity before returning success. CleanupTerminalFailure
// is idempotent and must retain that record until the ordinary DeleteSandbox
// path acknowledges the Controller's durable terminal decision.
type TerminalFailureHandler interface {
	RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) error
	CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error
}

type ResourceAdmission interface {
	RuntimeResourceAvailable() bool
}

// AsyncRuntimeReaper splits paused runtime teardown into a fast synchronous
// barrier and asynchronous resource reclamation:
//   - StopAndMarkReaping proves the VMM process has exited (releasing guest
//     RSS) and durably marks the attempt as Reaping so Fastlet restarts finish
//     cleanup without re-admitting the instance.
//   - ReapSandbox performs VMM cleanup, releases owned resources (infra,
//     cgroups, network slot, disks, OCI attachments), and forgets the record.
type AsyncRuntimeReaper interface {
	StopAndMarkReaping(ctx context.Context, identity fastletapi.SandboxIdentity) error
	ReapSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error
}

type Config struct {
	Namespace   string
	Snapshotter string
	Handler     string
	RuntimePath string
	ConfigPath  string
	NeedsTTY    bool
	OptionsType string
}

type CapabilityReport struct {
	Runtime     apiv1alpha2.RuntimeName        `json:"runtime"`
	ProfileHash string                         `json:"profileHash"`
	State       runtimecatalog.CapabilityState `json:"state"`
	Reason      string                         `json:"reason,omitempty"`
	Message     string                         `json:"message,omitempty"`
	Missing     []string                       `json:"missing,omitempty"`
}

func (r CapabilityReport) Ready() bool {
	return r.State == runtimecatalog.CapabilityReady
}

type CapabilityProber interface {
	Probe(ctx context.Context, profile runtimecatalog.RuntimeProfile, socketPath string) CapabilityReport
}

// ValidateProfile rejects an Ensure request that targets an existing runtime
// with a drifted runtime profile, resource profile, Infra revision, or
// resolved limits; a Sandbox attempt stays pinned to the profile it was
// created with. Use ValidateSandboxProfile for SandboxRuntime-based
// implementations.
func ValidateProfile(existing *Metadata, requested *fastletapi.RuntimeSandboxConfig) error {
	if existing == nil {
		return validateRuntimeConfig(nil, requested)
	}
	return validateRuntimeConfig(&existing.Config, requested)
}

// validateRuntimeConfig is the single profile-drift comparison behind
// ValidateProfile and ValidateSandboxProfile. It reports every drifted field
// with both observed values so a mismatch names the exact divergence instead
// of only the Sandbox.
func validateRuntimeConfig(existing, requested *fastletapi.RuntimeSandboxConfig) error {
	if existing == nil || requested == nil {
		return fmt.Errorf("%w: existing and requested runtime specs are required", ErrSandboxProfileMismatch)
	}
	var drifted []string
	if existing.Desired.RuntimeProfileHash != requested.Desired.RuntimeProfileHash {
		drifted = append(drifted, fmt.Sprintf("runtimeProfileHash %q != %q", existing.Desired.RuntimeProfileHash, requested.Desired.RuntimeProfileHash))
	}
	if existing.Desired.ResourceProfileHash != requested.Desired.ResourceProfileHash {
		drifted = append(drifted, fmt.Sprintf("resourceProfileHash %q != %q", existing.Desired.ResourceProfileHash, requested.Desired.ResourceProfileHash))
	}
	if existing.Desired.InfraRevision != requested.Desired.InfraRevision {
		drifted = append(drifted, fmt.Sprintf("infraRevision %q != %q", existing.Desired.InfraRevision, requested.Desired.InfraRevision))
	}
	if existing.Limits != requested.Limits {
		drifted = append(drifted, fmt.Sprintf("limits %+v != %+v", existing.Limits, requested.Limits))
	}
	if len(drifted) == 0 {
		return nil
	}
	return fmt.Errorf("%w: sandbox %q existing runtime profile differs: %s",
		ErrSandboxProfileMismatch, requested.Identity.SandboxUID, strings.Join(drifted, "; "))
}

// LegacyRuntimeInstanceID returns the canonical synthetic RuntimeInstanceID
// assigned to durable containerd sandboxes persisted before the
// runtime-instance-id label existed.
func LegacyRuntimeInstanceID(sandboxUID string) string {
	return "legacy-" + sandboxUID
}

// NormalizeLegacyIdentity fills zero-valued identity fence fields left on
// durable sandboxes persisted before generation, attempt, route generation,
// and runtimeInstanceId labels were introduced. Modern identities already
// populate all fields and are left unchanged.
func NormalizeLegacyIdentity(identity *fastletapi.SandboxIdentity) {
	if identity == nil || identity.SandboxUID == "" {
		return
	}
	if identity.InstanceGeneration <= 0 {
		identity.InstanceGeneration = 1
	}
	if identity.RuntimeInstanceID == "" {
		identity.RuntimeInstanceID = LegacyRuntimeInstanceID(identity.SandboxUID)
	}
	if identity.AssignmentAttempt <= 0 {
		identity.AssignmentAttempt = 1
	}
	if identity.RouteGeneration <= 0 {
		identity.RouteGeneration = 1
	}
}

// SameRuntimeIdentity reports whether an observed runtime belongs to the exact
// Sandbox incarnation and placement represented by requested. Desired runtime
// configuration is intentionally excluded and validated separately.
func SameRuntimeIdentity(existing, requested fastletapi.SandboxIdentity) bool {
	return existing.SandboxUID == requested.SandboxUID &&
		existing.Namespace == requested.Namespace &&
		existing.Name == requested.Name &&
		existing.FastletPodUID == requested.FastletPodUID &&
		existing.InstanceGeneration == requested.InstanceGeneration &&
		existing.RuntimeInstanceID == requested.RuntimeInstanceID &&
		existing.AssignmentAttempt == requested.AssignmentAttempt &&
		existing.RouteGeneration == requested.RouteGeneration
}

// RecoveredPublishingTask describes a locally pinned Publishing task
// reconstructed from durable staging metadata during same-Pod Fastlet startup
// recovery.
type RecoveredPublishingTask struct {
	Identity     fastletapi.SnapshotIdentity
	SnapshotID   string
	Kind         fastletapi.SnapshotKind
	Mode         fastletapi.SnapshotMode
	TemplateName string
	// Optimize records the persisted pre-pause optimization intent when present
	// in durable staging metadata; nil indicates legacy metadata without it.
	Optimize         *bool
	Result           SnapshotResult
	LocalConsumable  bool
	AlreadyPublished bool
	FailedReason     string
	FailedMessage    string
}

// SnapshotPublishRecoverer is an optional Snapshotter extension for
// reconstructing locally pinned Publishing tasks from durable staging files
// before orphan staging cleanup runs, and for resuming their remote upload.
type SnapshotPublishRecoverer interface {
	RecoverPublishingTasks(ctx context.Context) ([]RecoveredPublishingTask, error)
	ResumePublishingTask(ctx context.Context, snapshotID string) (*SnapshotResult, error)
}

// SnapshotPinObserver is an optional Snapshotter extension reporting whether a
// terminal snapshot still holds post-publish local cache pins on disk.
type SnapshotPinObserver interface {
	HasRetainedPublishingPin(snapshotID string) bool
}

// SnapshotPublishDrainController is an optional SnapshotPublishRecoverer or
// SnapshotPinObserver extension notified on Fastlet drain state transitions so
// delayed checkpoint uploads flush immediately when draining begins and new
// eviction pauses skip the upload grace window.
type SnapshotPublishDrainController interface {
	SetPublishingDraining(draining bool)
}

// BalloonConfig describes the active virtio-balloon configuration of a running
// Sandbox runtime.
type BalloonConfig struct {
	AmountMiB             int
	DeflateOnOOM          bool
	StatsPollingIntervalS int
	FreePageReporting     bool
}

// BalloonStats holds guest memory statistics reported by a running Sandbox's
// virtio-balloon device.
type BalloonStats struct {
	TargetPages          uint32
	ActualPages          uint32
	TargetMiB            int
	ActualMiB            int
	AvailableMemoryBytes uint64
	FreeMemoryBytes      uint64
	TotalMemoryBytes     uint64
	DiskCachesBytes      uint64
	OOMKill              uint64
	AllocStall           uint64
}

// MemoryBalloonController is the optional runtime extension for host-driven
// soft memory reclamation via virtio-balloon. Runtimes without a balloon device
// do not implement it; per-instance unsupported templates return
// ErrBalloonUnsupported or ErrBalloonStatsDisabled.
type MemoryBalloonController interface {
	GetBalloonConfig(ctx context.Context, sandboxID string) (BalloonConfig, error)
	UpdateBalloon(ctx context.Context, sandboxID string, amountMiB int) error
	UpdateBalloonStatsInterval(ctx context.Context, sandboxID string, intervalSeconds int) error
	GetBalloonStats(ctx context.Context, sandboxID string) (BalloonStats, error)
}
