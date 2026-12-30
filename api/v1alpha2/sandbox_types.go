package v1alpha2

import (
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "sandbox.fast.io", Version: "v1alpha2"}
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}
	AddToScheme   = SchemeBuilder.AddToScheme
)

// FailurePolicy defines the action to take when the fastlet becomes unreachable.
// +kubebuilder:validation:Enum=Manual;AutoRecreate
type FailurePolicy string

const (
	// FailurePolicyManual means only report the failure in status, do nothing automatically.
	FailurePolicyManual FailurePolicy = "Manual"
	// FailurePolicyAutoRecreate means automatically reschedule the sandbox after timeout.
	FailurePolicyAutoRecreate FailurePolicy = "AutoRecreate"
)

const SandboxConditionReady = "Ready"

// SandboxConditionResourceResolved reports whether the caller-owned runtime
// limits can be compiled into one admissible request/limit pair under the
// referenced Pool's immutable resource policy.
const SandboxConditionResourceResolved = "ResourceResolved"

// SandboxConditionSuspended reflects whether the Sandbox runtime is
// checkpointed and released. It is True only while the pause is durably
// complete (status.runtime.state == Paused); Pausing and Resuming are
// reported as False with a phase-specific reason.
const SandboxConditionSuspended = "Suspended"

// SandboxState is the desired runtime lifecycle.
// +kubebuilder:validation:Enum=Running;Paused
type SandboxState string

const (
	// SandboxStateRunning requests a live runtime. A Sandbox that carries a
	// checkpoint (status.runtime.checkpoint) is resumed from it instead of
	// booting from scratch.
	SandboxStateRunning SandboxState = "Running"
	// SandboxStatePaused requests the runtime be checkpointed to the
	// artifact store and released: the Sandbox stops occupying Fastlet
	// capacity while its object, identity, and checkpoint address survive.
	// Pausing requires a Ready runtime and is one-way through the
	// checkpoint; resuming means flipping this field back to Running.
	SandboxStatePaused SandboxState = "Paused"
)

// PausedRetentionMode defines how a paused Sandbox and its checkpoint are
// retained before automatic expiration.
// +kubebuilder:validation:Enum=Duration;Unlimited
type PausedRetentionMode string

const (
	// PausedRetentionModeDuration retains a paused Sandbox checkpoint for a
	// bounded duration starting at pause acceptance.
	PausedRetentionModeDuration PausedRetentionMode = "Duration"
	// PausedRetentionModeUnlimited retains a paused Sandbox checkpoint until an
	// explicit delete, reset, or resume.
	PausedRetentionModeUnlimited PausedRetentionMode = "Unlimited"
)

// PausedRetentionPolicy configures how long a paused Sandbox remains resumable.
// Cross-field validation runs in Go (FastPath and lifecycle control plane) so
// these CRDs ship without CEL (x-kubernetes-validations) for Kubernetes 1.22+
// compatibility.
type PausedRetentionPolicy struct {
	Mode PausedRetentionMode `json:"mode"`

	// Duration is the retention window applied from pause acceptance when Mode
	// is Duration. Must be positive for Duration and omitted for Unlimited.
	// +optional
	Duration *metav1.Duration `json:"duration,omitempty"`
}

// VolumeCacheMode controls the Firecracker virtio-blk cache policy for an
// attached persistent volume.
// +kubebuilder:validation:Enum=Unsafe;Writeback
type VolumeCacheMode string

const (
	// VolumeCacheModeUnsafe corresponds to the default "fsb-blk" tier
	// (guest/host page-cache coalescing with boundary fdatasync).
	VolumeCacheModeUnsafe VolumeCacheMode = "Unsafe"
	// VolumeCacheModeWriteback corresponds to the "fsb-blk-sync" tier
	// (per-flush durable writes to the backing store).
	VolumeCacheModeWriteback VolumeCacheMode = "Writeback"
)

// NormalizeVolumeCacheMode resolves an omitted cache mode to Unsafe.
func NormalizeVolumeCacheMode(mode VolumeCacheMode) VolumeCacheMode {
	if mode == "" {
		return VolumeCacheModeUnsafe
	}
	return mode
}

// SandboxVolumeMountSpec maps one directory inside a SandboxVolumeSpec onto a
// guest mount path.
type SandboxVolumeMountSpec struct {
	// MountPath is the normalized absolute guest path (e.g. "/mnt/workspace").
	// +kubebuilder:validation:MinLength=2
	MountPath string `json:"mountPath"`

	// SubPath is an optional relative subdirectory inside the volume.
	// +optional
	SubPath string `json:"subPath,omitempty"`

	// ReadOnly mounts this target read-only inside the guest even when the
	// underlying drive is attached read-write.
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
}

// SandboxVolumeSpec describes one persistent shared-filesystem virtio-blk
// volume attached to a Sandbox.
type SandboxVolumeSpec struct {
	// Name uniquely identifies this volume within the Sandbox.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// ClaimName identifies the persistent volume claim scoped to Sandbox.Namespace.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	ClaimName string `json:"claimName"`

	// FSUUID is the initial default RFC 4122 UUIDv5 stamped on first creation;
	// existing claims use the authoritative fsUuid persisted in meta.json.
	// +optional
	// +kubebuilder:validation:Pattern=`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`
	FSUUID string `json:"fsUuid,omitempty"`

	// SizeBytes is the requested capacity in bytes (whole MiB multiple, >= 64 MiB).
	// +kubebuilder:validation:Minimum=67108864
	SizeBytes int64 `json:"sizeBytes"`

	// ReadOnly selects drive-level read-only attachment (ROX shared reader) when
	// true, or exclusive read-write attachment (RWO writer) when false.
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`

	// CreateIfNotExists provisions a new sparse ext4 image when the claim does
	// not yet exist.
	// +optional
	CreateIfNotExists bool `json:"createIfNotExists,omitempty"`

	// DeleteOnTermination reclaims the claim when the Sandbox terminates if this
	// Sandbox created it and no active leases remain.
	// +optional
	DeleteOnTermination bool `json:"deleteOnTermination,omitempty"`

	// CacheMode selects the virtio-blk cache policy. Defaults to Unsafe.
	// +optional
	// +kubebuilder:default="Unsafe"
	CacheMode VolumeCacheMode `json:"cacheMode,omitempty"`

	// Mounts lists the 1..N guest mount targets backed by this drive.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	Mounts []SandboxVolumeMountSpec `json:"mounts"`
}

// SandboxSpec defines the desired state of Sandbox.
type SandboxSpec struct {
	// +kubebuilder:validation:MinLength=1
	Image      string          `json:"image"`
	Command    []string        `json:"command,omitempty"`
	Args       []string        `json:"args,omitempty"`
	Envs       []corev1.EnvVar `json:"envs,omitempty"`
	WorkingDir string          `json:"workingDir,omitempty"`

	// Resources contains caller-owned per-Sandbox runtime limits. It is valid
	// only for ResourceAware Pools and is immutable after creation. When it is
	// omitted, the Pool's sandboxResources CPU and memory limits are used.
	Resources *SandboxResourceRequirements `json:"resources,omitempty"`

	// ExpireTime specifies the active runtime deadline while the Sandbox is
	// Running or Resuming. Pause suspends this deadline, and Resume replaces it
	// atomically. If not set, the runtime does not expire automatically.
	ExpireTime *metav1.Time `json:"expireTime,omitempty"`

	// PausedRetention controls how long a paused Sandbox and its checkpoint
	// remain resumable after each Pause is accepted. When omitted on create,
	// the control plane applies the cluster default. Updates while Running
	// apply to subsequent pauses; updates while Paused recompute
	// status.runtime.pausedExpireTime from pause acceptance when the active
	// pause has not yet expired.
	// +optional
	PausedRetention *PausedRetentionPolicy `json:"pausedRetention,omitempty"`

	// FailurePolicy defines the recovery strategy when the fastlet is lost.
	// Defaults to "Manual".
	// +kubebuilder:default="Manual"
	FailurePolicy FailurePolicy `json:"failurePolicy,omitempty"`

	// RecoveryTimeoutSeconds is the duration to wait before taking action after losing contact with fastlet.
	// Defaults to 60 seconds.
	// +kubebuilder:default=60
	RecoveryTimeoutSeconds int32 `json:"recoveryTimeoutSeconds,omitempty"`

	// ResetRevision is an opaque token (usually a timestamp) used to trigger a manual reset.
	// When Spec.ResetRevision > Status.Runtime.AcceptedResetRevision, the sandbox will be rescheduled.
	ResetRevision *metav1.Time `json:"resetRevision,omitempty"`

	// State is the desired runtime lifecycle. Running (the default) keeps a
	// live runtime; Paused checkpoints the runtime to the artifact store
	// and releases it. Pausing requires a Ready runtime; flipping back to
	// Running resumes the recorded checkpoint, possibly on a different
	// Fastlet.
	// +kubebuilder:default=Running
	State SandboxState `json:"state,omitempty"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// PoolRef specifies which SandboxPool this sandbox should be scheduled to.
	// This field is required.
	PoolRef string `json:"poolRef"`

	// ActionBindings is atomic because its order defines Handler invocation order.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	ActionBindings []ActionBinding `json:"actionBindings,omitempty"`

	// Volumes attaches up to 8 persistent virtio-blk drives (/dev/vdb../dev/vdi).
	// Immutable after creation (enforced in Go; CRDs ship without CEL for
	// Kubernetes 1.22+ compatibility).
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=8
	Volumes []SandboxVolumeSpec `json:"volumes,omitempty"`
}

// SandboxResourceRequirements deliberately exposes only runtime limits.
// Admission requests are derived from the owning Pool's immutable policy.
type SandboxResourceRequirements struct {
	Limits SandboxComputeResources `json:"limits"`
}

type ActionBinding struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	Handler string `json:"handler"`

	// Input is opaque Handler-owned data. Fast Sandbox preserves the UTF-8
	// bytes exactly and never parses or canonicalizes its contents.
	// +kubebuilder:validation:MaxLength=65536
	Input string `json:"input"`
}

// RuntimeState is the lifecycle of the concrete Sandbox runtime.
// +kubebuilder:validation:Enum=Unknown;Pending;Creating;Ready;Pausing;Publishing;Paused;Resuming;Stopping;Stopped;Failed;Unavailable
type RuntimeState string

const (
	RuntimeUnknown  RuntimeState = "Unknown"
	RuntimePending  RuntimeState = "Pending"
	RuntimeCreating RuntimeState = "Creating"
	RuntimeReady    RuntimeState = "Ready"
	// RuntimePausing means the checkpoint window is running: the Fastlet is
	// dumping vmstate/memory/rootfs and preparing the artifact set. The
	// runtime is neither usable nor resumable yet.
	RuntimePausing RuntimeState = "Pausing"
	// RuntimePublishing means local checkpoint capture and cache pinning have
	// completed, the source runtime and Fastlet capacity have been released,
	// and the background upload is still running on the producing Fastlet.
	// Setting spec.state back to Running resumes via hard affinity to that
	// Fastlet.
	RuntimePublishing RuntimeState = "Publishing"
	// RuntimePaused means the checkpoint is durable in the artifact store,
	// the runtime has been released, and the Sandbox occupies no Fastlet
	// capacity. Setting spec.state back to Running resumes it.
	RuntimePaused RuntimeState = "Paused"
	// RuntimeResuming means a new runtime is materializing from
	// status.runtime.checkpoint on a (possibly different) Fastlet.
	RuntimeResuming    RuntimeState = "Resuming"
	RuntimeStopping    RuntimeState = "Stopping"
	RuntimeStopped     RuntimeState = "Stopped"
	RuntimeFailed      RuntimeState = "Failed"
	RuntimeUnavailable RuntimeState = "Unavailable"
)

type RuntimeStatus struct {
	State      RuntimeState `json:"state,omitempty"`
	Generation int64        `json:"generation,omitempty"`

	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
	Message            string       `json:"message,omitempty"`

	AcceptedResetRevision *metav1.Time `json:"acceptedResetRevision,omitempty"`

	// PauseAttempt is the retry epoch of the pause FSM. The controller
	// increments it before triggering a new checkpoint attempt (after a
	// transient failure) and derives the Fastlet checkpoint task identity
	// from it, so retrying a lost outcome replays the same task while a new
	// attempt never reuses a terminated task id. Reset clears it.
	// +optional
	PauseAttempt int64 `json:"pauseAttempt,omitempty"`

	// Checkpoint is the artifact-store checkpoint a paused Sandbox resumes
	// from. It is authoritative only while State is Pausing, Publishing,
	// Paused, or Resuming (see CheckpointActive); in any other state it must
	// be read as "no checkpoint" and is cleared by the controller. A Paused
	// Sandbox without a checkpoint cannot be resumed and must be reset.
	// +optional
	Checkpoint *CheckpointStatus `json:"checkpoint,omitempty"`

	// PausedExpireTime is the active paused-retention deadline for the current
	// pause period (pauseAcceptedAt + pausedRetention.duration). It is set
	// while Pausing, Publishing, or Paused under Duration retention and nil
	// when Unlimited or not paused.
	// +optional
	PausedExpireTime *metav1.Time `json:"pausedExpireTime,omitempty"`
}

// CheckpointPublishState reports whether a recorded checkpoint is still
// uploading on the producing Fastlet or is durably published in the artifact
// store.
// +kubebuilder:validation:Enum=Publishing;Published
type CheckpointPublishState string

const (
	// CheckpointPublishStatePublishing means the checkpoint is pinned locally
	// on the producing Fastlet while background upload is in flight.
	CheckpointPublishStatePublishing CheckpointPublishState = "Publishing"
	// CheckpointPublishStatePublished means the checkpoint is durable in the
	// remote artifact store and resumable from any eligible Fastlet.
	CheckpointPublishStatePublished CheckpointPublishState = "Published"
)

// NormalizeCheckpointPublishState resolves an absent publish state to
// Published for backward compatibility with checkpoints recorded before
// RuntimePublishing existed.
func NormalizeCheckpointPublishState(state CheckpointPublishState) CheckpointPublishState {
	if state == "" {
		return CheckpointPublishStatePublished
	}
	return state
}

// CheckpointStatus describes one checkpoint: the artifact address a paused
// Sandbox resumes from. Unlike a SandboxSnapshot it is instance-private — no
// template-name index is written, so the set is not addressable as a
// CreateSandbox image.
type CheckpointStatus struct {
	// CheckpointID is the Fastlet-side task identity that produced the
	// checkpoint, derived from the Sandbox UID, the spec generation that
	// requested the pause, and the pause attempt epoch.
	CheckpointID string `json:"checkpointID"`

	// ManifestRef is the s3:// URI or immutable oci:// reference of the
	// checkpoint manifest.
	ManifestRef string `json:"manifestRef"`
	// ArtifactDigest is the sha256 of the manifest document. It addresses
	// the artifact set independently of ManifestRef.
	ArtifactDigest string `json:"artifactDigest"`
	// SizeBytes is the total logical size of the published artifact set.
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`
	// PausedAt is when the checkpoint became durable in the store.
	// +optional
	PausedAt *metav1.Time `json:"pausedAt,omitempty"`
	// FastletName/FastletPodUID locate the Fastlet that captured the
	// checkpoint. While PublishState is Publishing they pin hard affinity and
	// detached task observation; once Published they serve as soft affinity
	// hints and diagnostics.
	// +optional
	FastletName string `json:"fastletName,omitempty"`
	// +optional
	FastletPodUID types.UID `json:"fastletPodUID,omitempty"`
	// PublishState distinguishes a checkpoint still uploading locally on the
	// producing Fastlet (Publishing) from a remote-durable checkpoint
	// (Published). Empty normalizes to Published.
	// +optional
	PublishState CheckpointPublishState `json:"publishState,omitempty"`
	// RuntimeInstanceID, InstanceGeneration, and AssignmentAttempt pin the
	// source Sandbox identity fence captured at pause time so the controller
	// can observe or clean up the checkpoint task after RuntimePublishing
	// clears the live assignment.
	// +optional
	RuntimeInstanceID string `json:"runtimeInstanceID,omitempty"`
	// +optional
	InstanceGeneration int64 `json:"instanceGeneration,omitempty"`
	// +optional
	AssignmentAttempt int64 `json:"assignmentAttempt,omitempty"`
}

// CheckpointActive reports whether Status.Runtime.Checkpoint is
// authoritative: only pause-FSM states may carry a resumable checkpoint.
func (s *RuntimeStatus) CheckpointActive() bool {
	if s == nil || s.Checkpoint == nil {
		return false
	}
	switch s.State {
	case RuntimePausing, RuntimePublishing, RuntimePaused, RuntimeResuming:
		return true
	default:
		return false
	}
}

// DataPlaneState is the lifecycle of the Sandbox interaction route.
// +kubebuilder:validation:Enum=Unknown;Pending;Publishing;Ready;Draining;Failed;Unavailable
type DataPlaneState string

const (
	DataPlaneUnknown     DataPlaneState = "Unknown"
	DataPlanePending     DataPlaneState = "Pending"
	DataPlanePublishing  DataPlaneState = "Publishing"
	DataPlaneReady       DataPlaneState = "Ready"
	DataPlaneDraining    DataPlaneState = "Draining"
	DataPlaneFailed      DataPlaneState = "Failed"
	DataPlaneUnavailable DataPlaneState = "Unavailable"
)

type DataPlaneStatus struct {
	State           DataPlaneState `json:"state,omitempty"`
	RouteGeneration int64          `json:"routeGeneration,omitempty"`

	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
	Message            string       `json:"message,omitempty"`
}

type PlacementStatus struct {
	Attempt int64 `json:"attempt,omitempty"`

	FastletName   string    `json:"fastletName,omitempty"`
	FastletPodUID types.UID `json:"fastletPodUID,omitempty"`

	Recovery *RecoveryStatus `json:"recovery,omitempty"`
}

type RecoveryStatus struct {
	DetectedAt metav1.Time `json:"detectedAt"`
	Deadline   metav1.Time `json:"deadline"`
}

// ActionState is the observed lifecycle of one Action Binding.
// +kubebuilder:validation:Enum=Pending;Applying;Ready;Failed
type ActionState string

const (
	ActionPending  ActionState = "Pending"
	ActionApplying ActionState = "Applying"
	ActionReady    ActionState = "Ready"
	ActionFailed   ActionState = "Failed"
)

type ActionBindingStatus struct {
	Handler string      `json:"handler"`
	State   ActionState `json:"state"`

	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
	Message            string       `json:"message,omitempty"`
}

// SandboxStatus defines the observed state of Sandbox.
type SandboxStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	Placement PlacementStatus `json:"placement,omitempty"`
	Runtime   RuntimeStatus   `json:"runtime,omitempty"`
	DataPlane DataPlaneStatus `json:"dataPlane,omitempty"`

	// +listType=map
	// +listMapKey=name
	InfraComponents []InfraComponentStatus `json:"infraComponents,omitempty"`

	// +listType=atomic
	ActionBindings []ActionBindingStatus `json:"actionBindings,omitempty"`

	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// InfraComponentState is the lifecycle of one named local component route.
// +kubebuilder:validation:Enum=Starting;Ready;Failed
type InfraComponentState string

const (
	InfraComponentStarting InfraComponentState = "Starting"
	InfraComponentReady    InfraComponentState = "Ready"
	InfraComponentFailed   InfraComponentState = "Failed"
)

type InfraComponentStatus struct {
	Name  string              `json:"name"`
	State InfraComponentState `json:"state"`

	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
	Message            string       `json:"message,omitempty"`
}

// HasCondition reports whether a canonical condition currently has the given
// status and reason.
func (s *SandboxStatus) HasCondition(conditionType string, conditionStatus metav1.ConditionStatus, reason string) bool {
	if s == nil {
		return false
	}
	for index := range s.Conditions {
		condition := &s.Conditions[index]
		if condition.Type == conditionType && condition.Status == conditionStatus && condition.Reason == reason {
			return true
		}
	}
	return false
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// Sandbox is the Schema for the sandboxes API.
type Sandbox struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SandboxSpec   `json:"spec,omitempty"`
	Status SandboxStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SandboxList contains a list of Sandbox.
type SandboxList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Sandbox `json:"items"`
}

// MarshalJSON preserves fractional reset revisions without changing the public metav1.Time field type or the encoding of other Sandbox timestamps.
func (s SandboxSpec) MarshalJSON() ([]byte, error) {
	type specAlias SandboxSpec
	revision, err := marshalResetRevision(s.ResetRevision)
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		*specAlias
		ResetRevision json.RawMessage `json:"resetRevision,omitempty"`
	}{specAlias: (*specAlias)(&s), ResetRevision: revision})
}

// MarshalJSON acknowledges the exact reset instant. metav1.Time's default second-resolution encoding would leave a fractional request pending forever.
func (s RuntimeStatus) MarshalJSON() ([]byte, error) {
	type statusAlias RuntimeStatus
	revision, err := marshalResetRevision(s.AcceptedResetRevision)
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		*statusAlias
		AcceptedResetRevision json.RawMessage `json:"acceptedResetRevision,omitempty"`
	}{statusAlias: (*statusAlias)(&s), AcceptedResetRevision: revision})
}

func marshalResetRevision(revision *metav1.Time) (json.RawMessage, error) {
	if revision == nil {
		return nil, nil
	}
	if revision.IsZero() {
		return json.RawMessage("null"), nil
	}
	// time.Time emits RFC3339Nano, retaining the same precision accepted by
	// metav1.Time.UnmarshalJSON. Keep the existing UTC normalization.
	return revision.UTC().MarshalJSON()
}

func init() {
	SchemeBuilder.Register(&Sandbox{}, &SandboxList{})
}
