package v1alpha2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// SandboxSnapshotPhase is the lifecycle of one snapshot attempt. The
// sandbox fence covers only Pending/Creating (the pause window): once a
// snapshot reaches Publishing (dump complete, VM resumed, upload running)
// the same Sandbox accepts a new snapshot. The template-name fence holds
// to terminal. A Failed snapshot never moved the store index, so nothing
// it produced is addressable (partial upload objects may linger as
// unreachable garbage).
// +kubebuilder:validation:Enum=Pending;Creating;Publishing;Succeeded;Failed
type SandboxSnapshotPhase string

const (
	// SandboxSnapshotPhasePending means the intent is persisted and the
	// snapshot has not been accepted by a fastlet yet.
	SandboxSnapshotPhasePending SandboxSnapshotPhase = "Pending"
	// SandboxSnapshotPhaseCreating means the fastlet is executing the
	// pause/dump/resume window on the target Sandbox.
	SandboxSnapshotPhaseCreating SandboxSnapshotPhase = "Creating"
	// SandboxSnapshotPhasePublishing means local artifacts are complete and
	// the artifact set is being uploaded to the artifact store.
	SandboxSnapshotPhasePublishing SandboxSnapshotPhase = "Publishing"
	// SandboxSnapshotPhaseSucceeded means the artifact set is published and
	// addressable by status.manifestRef (or spec.templateName for native sets).
	SandboxSnapshotPhaseSucceeded SandboxSnapshotPhase = "Succeeded"
	// SandboxSnapshotPhaseFailed means the attempt terminated; local
	// staging is discarded and nothing was published. Retry with a new
	// request (new object name).
	SandboxSnapshotPhaseFailed SandboxSnapshotPhase = "Failed"
)

// Terminal reports whether the phase is final: the Sandbox and template name
// accept new snapshot requests again.
func (p SandboxSnapshotPhase) Terminal() bool {
	return p == SandboxSnapshotPhaseSucceeded || p == SandboxSnapshotPhaseFailed
}

const (
	// SandboxSnapshotConditionCompleted reflects whether the snapshot
	// reached Succeeded.
	SandboxSnapshotConditionCompleted = "Completed"
)

// SandboxRef identifies the target Sandbox of a snapshot.
type SandboxRef struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace"`

	// UID fences the reference against a Sandbox recreated under the same
	// name. Empty accepts the current Sandbox; fastpath fills it from the
	// live object it validated.
	// +optional
	UID types.UID `json:"uid,omitempty"`
}

// SandboxSnapshotMode selects what a snapshot persists. Full captures
// memory and device state; RootfsOnly persists only the writable rootfs
// layer and consumers boot from disk.
// +kubebuilder:validation:Enum=Full;RootfsOnly
type SandboxSnapshotMode string

const (
	// SandboxSnapshotModeFull persists the writable layer plus guest memory
	// and device state; consumers restore in place.
	SandboxSnapshotModeFull SandboxSnapshotMode = "Full"
	// SandboxSnapshotModeRootfsOnly persists only the writable rootfs layer;
	// consumers cold-boot from the disk. It works on both publication paths
	// and requires the assigned fastlet to advertise the matching rootfs-only
	// capability; it is rejected for checkpoint-style snapshots.
	SandboxSnapshotModeRootfsOnly SandboxSnapshotMode = "RootfsOnly"
)

// NormalizeSandboxSnapshotMode resolves an absent mode to Full, mirroring
// fastletapi.NormalizeSnapshotMode: every pre-mode snapshot is a Full
// snapshot.
func NormalizeSandboxSnapshotMode(mode SandboxSnapshotMode) SandboxSnapshotMode {
	if mode == "" {
		return SandboxSnapshotModeFull
	}
	return mode
}

// SandboxSnapshotSpec defines the desired snapshot. The spec is immutable
// by convention: a snapshot is one-shot and re-snapshotting requires a new
// object. These CRDs ship without CEL (x-kubernetes-validations) for legacy
// (< 1.25) API servers, so the API server will accept spec edits; do not
// rely on API-level rejection.
type SandboxSnapshotSpec struct {
	// SandboxRef is the running Sandbox to snapshot. The Sandbox must be
	// Ready and assigned when the snapshot is triggered.
	// +kubebuilder:validation:Required
	SandboxRef SandboxRef `json:"sandboxRef"`

	// TemplateName is required for native snapshots and selects the artifact-store
	// index key the artifact set is published under: publish writes index/<sha256(templateName)>.json, and
	// a later Sandbox create with image=TemplateName boots from the
	// snapshot through the standard pull/restore chain. Unlike a
	// SandboxTemplate build, no default sha256(image) index is written.
	// The index key is global across namespaces: two concurrently running
	// snapshots with the same TemplateName overwrite each other's artifacts
	// (last writer wins), and FastPath's pre-check therefore rejects a
	// non-terminal holder of a name cluster-wide.
	// OCI snapshots may omit it: their two images use a random snapshotID,
	// and new Sandboxes boot from status.manifestRef without a name index.
	// +optional
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*(/[a-zA-Z0-9._-]+)*(:[a-zA-Z0-9._-]{1,127})?$`
	// +kubebuilder:validation:MaxLength=255
	TemplateName string `json:"templateName,omitempty"`

	// Mode selects what the snapshot persists. RootfsOnly persists only the
	// writable rootfs layer (consumers boot from disk) and requires the
	// assigned fastlet to advertise the matching rootfs-only capability;
	// Full (default) also captures memory and device state. Immutable per
	// the one-shot spec convention.
	// +optional
	// +kubebuilder:default=Full
	Mode SandboxSnapshotMode `json:"mode,omitempty"`

	// TTLSecondsAfterFinished limits the lifetime of a terminal
	// (Succeeded or Failed) SandboxSnapshot CR after completion. When nil,
	// the controller's cluster default (--snapshot-terminal-ttl) applies;
	// zero expires immediately after terminal acknowledgment.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`

	// DeleteManifestOnTTL controls whether automatic TTL expiration also
	// deletes the published remote OCI manifest pair. Defaults to false so
	// automatic CR cleanup frees etcd while retaining the remote artifact
	// for out-of-band lifecycle management (for example via
	// DeleteSnapshotManifest).
	// +optional
	DeleteManifestOnTTL *bool `json:"deleteManifestOnTTL,omitempty"`
}

// SnapshotTrigger pins the target placement a snapshot was triggered
// against. Subsequent observations (and best-effort cleanup) resolve this
// fastlet instead of the Sandbox's current assignment, so a mid-flight
// Sandbox reassignment cannot silently retarget the task: the observation
// keeps hitting the fastlet that owns it until the task terminates.
type SnapshotTrigger struct {
	// FastletName/FastletPodUID identify the fastlet that accepted the task.
	FastletName   string `json:"fastletName,omitempty"`
	FastletPodUID string `json:"fastletPodUid,omitempty"`
	// RuntimeInstanceID/InstanceGeneration/AssignmentAttempt are the Sandbox
	// identity fence captured at trigger time; observations replay them so
	// the fastlet-side claim check matches exactly.
	RuntimeInstanceID  string `json:"runtimeInstanceId,omitempty"`
	InstanceGeneration int64  `json:"instanceGeneration,omitempty"`
	AssignmentAttempt  int64  `json:"assignmentAttempt,omitempty"`
}

// SandboxSnapshotStatus reports the observed state of one snapshot attempt.
// All fields are projections written by the control plane; the artifact
// facts come from the fastlet that executed the snapshot.
type SandboxSnapshotStatus struct {
	// ResourceLimits records the admitted limits bundled with the published artifact.
	// +optional
	ResourceLimits     *SnapshotResourceLimits `json:"resourceLimits,omitempty"`
	ObservedGeneration int64                   `json:"observedGeneration,omitempty"`

	// Phase is the snapshot lifecycle.
	// +optional
	Phase SandboxSnapshotPhase `json:"phase,omitempty"`
	// Message is the latest progress or failure reason.
	// +optional
	Message string `json:"message,omitempty"`

	// SandboxUID is the UID of the snapshotted Sandbox incarnation.
	// +optional
	SandboxUID types.UID `json:"sandboxUID,omitempty"`

	// FastletName/FastletPodUID locate the fastlet the snapshot was
	// triggered on, resolved from the target Sandbox's assignment at
	// trigger time. The assignment annotation stays authoritative; these
	// fields are a projection.
	// +optional
	FastletName   string    `json:"fastletName,omitempty"`
	FastletPodUID types.UID `json:"fastletPodUID,omitempty"`

	// Triggered pins the full trigger-time placement (fastlet plus the
	// Sandbox identity fence) once the snapshot is accepted. Observations
	// resolve against it, not the Sandbox's live assignment. Residual
	// window: if the fastlet crashes exactly during the final index upload,
	// the object can be terminal Failed with the index still landed
	// (last-writer-wins for the template name); every other failure path
	// publishes nothing.
	// +optional
	Triggered *SnapshotTrigger `json:"triggered,omitempty"`

	// SnapshotID is the fastlet-side identity of the snapshot task.
	// +optional
	SnapshotID string `json:"snapshotID,omitempty"`

	// Mode is the artifact class the executing fastlet reported for the
	// produced snapshot (Full or RootfsOnly). It is the fastlet-confirmed
	// produced mode, not the request: a success observation whose produced
	// mode drifts from spec.mode fails the snapshot instead of publishing.
	// +optional
	Mode SandboxSnapshotMode `json:"mode,omitempty"`

	// ManifestRef is the published s3:// manifest.json or immutable oci://
	// snapfiles manifest reference. Set on Succeeded, on Publishing when
	// LocalConsumable is true, and also on a Failed snapshot whose
	// publication already completed (e.g. a mode-drift rejection) so deletion
	// retains ownership of remote cleanup.
	// +optional
	ManifestRef string `json:"manifestRef,omitempty"`
	// ArtifactDigest is the sha256 of the published manifest document.
	// +optional
	ArtifactDigest string `json:"artifactDigest,omitempty"`
	// SizeBytes is the total logical size of the published artifact set.
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`
	// LocalConsumable reports whether the producing Fastlet holds a pinned
	// local copy of the snapshot artifacts during Publishing so consumers
	// pinned to that Fastlet can use ManifestRef before remote upload ends.
	// +optional
	LocalConsumable bool `json:"localConsumable,omitempty"`

	// StartedAt is when the fastlet accepted the snapshot.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// CompletedAt is when the snapshot reached a terminal phase.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type SnapshotResourceLimits struct {
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// SandboxSnapshot is a one-shot snapshot of a running Sandbox: the artifacts
// (rootfs, vmstate, memory) are published to the native artifact store or an
// OCI registry, addressable by status.manifestRef. Native snapshots also
// publish an image-name index under spec.templateName. The object is
// created by fastpath (CreateSandboxSnapshot) and driven to completion by
// the controller; a Sandbox (or template name) with a non-terminal snapshot
// rejects further snapshot requests.
type SandboxSnapshot struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SandboxSnapshotSpec   `json:"spec,omitempty"`
	Status SandboxSnapshotStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SandboxSnapshotList contains a list of SandboxSnapshot.
type SandboxSnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxSnapshot `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SandboxSnapshot{}, &SandboxSnapshotList{})
}
