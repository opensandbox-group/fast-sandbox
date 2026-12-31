package fastlet

import (
	"encoding/json"
	"errors"
	"time"
)

type UserProcessStartSource string

const (
	UserProcessStartRuntimeDirect         UserProcessStartSource = "runtime_direct"
	UserProcessStartSandboxInitUnreported UserProcessStartSource = "sandbox_init_unreported"
	UserProcessStartExistingRuntime       UserProcessStartSource = "existing_runtime"
	UserProcessStartUnknown               UserProcessStartSource = "unknown"
)

// VolumeCacheMode controls the Firecracker virtio-blk cache policy for an
// attached persistent volume.
type VolumeCacheMode string

const (
	VolumeCacheModeUnsafe    VolumeCacheMode = "Unsafe"
	VolumeCacheModeWriteback VolumeCacheMode = "Writeback"
)

// SandboxVolumeMountSpec maps one directory inside a SandboxVolumeSpec onto a
// guest path.
type SandboxVolumeMountSpec struct {
	MountPath string `json:"mountPath"`
	SubPath   string `json:"subPath,omitempty"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

// SandboxVolumeSpec describes one persistent virtio-blk volume attached to a
// Sandbox on the Fastlet internal wire.
type SandboxVolumeSpec struct {
	Name                string                   `json:"name"`
	ClaimName           string                   `json:"claimName"`
	FSUUID              string                   `json:"fsUuid,omitempty"`
	SizeBytes           int64                    `json:"sizeBytes"`
	ReadOnly            bool                     `json:"readOnly,omitempty"`
	CreateIfNotExists   bool                     `json:"createIfNotExists,omitempty"`
	DeleteOnTermination bool                     `json:"deleteOnTermination,omitempty"`
	CacheMode           VolumeCacheMode          `json:"cacheMode,omitempty"`
	Mounts              []SandboxVolumeMountSpec `json:"mounts"`
}

// SandboxDesiredSpec is caller-owned desired state sent to a Fastlet. Runtime
// identity and fencing are owned exclusively by SandboxIdentity. Resolved
// resources travel separately and are validated against the immutable Fastlet
// resource profile before RuntimeSandboxConfig is built.
type SandboxDesiredSpec struct {
	RootfsBootDigest    string              `json:"rootfsBootDigest,omitempty"`
	Image               string              `json:"image"`
	RuntimeProfileHash  string              `json:"runtimeProfileHash,omitempty"`
	ResourceProfileHash string              `json:"resourceProfileHash,omitempty"`
	InfraRevision       string              `json:"infraRevision,omitempty"`
	Command             []string            `json:"command,omitempty"`
	Args                []string            `json:"args,omitempty"`
	Env                 map[string]string   `json:"env,omitempty"`
	WorkingDir          string              `json:"workingDir,omitempty"`
	Volumes             []SandboxVolumeSpec `json:"volumes,omitempty"`
	// Restore, when set, materializes this runtime from a checkpoint
	// artifact set (SnapshotKindCheckpoint) instead of booting Image from
	// scratch: the driver delivers and validates the set, loads vmstate and
	// memory, and resumes the guest. Only a Sandbox resume produces it.
	Restore *RestoreSpec `json:"restore,omitempty"`
	// LocalOnly restricts OCI artifact resolution to the node-local cache
	// without falling back to remote registry fetches. Set only for
	// hard-affinity consumption of a Publishing artifact.
	LocalOnly bool `json:"localOnly,omitempty"`
}

func (s SandboxDesiredSpec) DeepCopy() SandboxDesiredSpec {
	copied := s
	copied.Command = append([]string(nil), s.Command...)
	copied.Args = append([]string(nil), s.Args...)
	if s.Env != nil {
		copied.Env = make(map[string]string, len(s.Env))
		for key, value := range s.Env {
			copied.Env[key] = value
		}
	}
	if s.Volumes != nil {
		copied.Volumes = make([]SandboxVolumeSpec, len(s.Volumes))
		for i, volume := range s.Volumes {
			volume.Mounts = append([]SandboxVolumeMountSpec(nil), volume.Mounts...)
			copied.Volumes[i] = volume
		}
	}
	if s.Restore != nil {
		restore := *s.Restore
		copied.Restore = &restore
	}
	return copied
}

// SandboxRuntimeLimits is the Fastlet-resolved resource boundary consumed by
// runtime backend implementations. It is never accepted from an HTTP caller.
type SandboxRuntimeLimits struct {
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
	PIDs   int64  `json:"pids,omitempty"`
}

// SandboxResourceVector is a CPU and memory vector on the internal wire.
type SandboxResourceVector struct {
	CPU    string `json:"cpu"`
	Memory string `json:"memory"`
}

// ResolvedSandboxResources is the Controller-resolved admission and runtime
// contract. Fastlet validates Requests against Limits and its immutable Pool
// policy before reserving either resource.
type ResolvedSandboxResources struct {
	Requests SandboxResourceVector `json:"requests"`
	Limits   SandboxRuntimeLimits  `json:"limits"`
}

// RestoreSpec selects the checkpoint artifact set a runtime is restored
// from. It is produced by a Checkpoint snapshot and consumed by
// EnsureSandbox at resume.
type RestoreSpec struct {
	// ManifestRef is the s3:// URI of the checkpoint manifest, in the
	// standard artifact-set layout (rootfs/vmstate/memory/SHA256SUMS).
	ManifestRef string `json:"manifestRef"`
	// ArtifactDigest is the sha256 of the manifest document; it addresses
	// the artifact set independently of ManifestRef.
	ArtifactDigest string `json:"artifactDigest"`
}

// RuntimeSandboxConfig is the stable runtime identity and desired
// configuration. The two authorities remain explicitly nested so runtime
// implementations cannot silently merge or overwrite duplicate fields.
type RuntimeSandboxConfig struct {
	Identity   SandboxIdentity      `json:"identity"`
	Desired    SandboxDesiredSpec   `json:"desired"`
	Limits     SandboxRuntimeLimits `json:"limits"`
	CPURequest string               `json:"cpuRequest,omitempty"` // Validated commitment used for host CPU weight.
}

// UnmarshalJSON keeps durable runtime state written before desired state and
// resolved limits were separated readable during an in-place Fastlet upgrade.
// HTTP Create requests do not use RuntimeSandboxConfig and therefore do not
// inherit this compatibility path.
func (c *RuntimeSandboxConfig) UnmarshalJSON(data []byte) error {
	type legacyRuntimeSandboxSpec struct {
		SandboxDesiredSpec
		CPU    string `json:"cpu,omitempty"`
		Memory string `json:"memory,omitempty"`
		PIDs   int64  `json:"pids,omitempty"`
	}
	var wire struct {
		Identity   SandboxIdentity           `json:"identity"`
		Desired    *SandboxDesiredSpec       `json:"desired"`
		Limits     *SandboxRuntimeLimits     `json:"limits"`
		CPURequest string                    `json:"cpuRequest,omitempty"`
		Spec       *legacyRuntimeSandboxSpec `json:"spec"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.Desired != nil && wire.Spec != nil {
		return errors.New("runtime Sandbox config cannot contain both desired and legacy spec")
	}
	*c = RuntimeSandboxConfig{Identity: wire.Identity, CPURequest: wire.CPURequest}
	if wire.Spec != nil {
		c.Desired = wire.Spec.SandboxDesiredSpec
		c.Limits = SandboxRuntimeLimits{CPU: wire.Spec.CPU, Memory: wire.Spec.Memory, PIDs: wire.Spec.PIDs}
		return nil
	}
	if wire.Desired != nil {
		c.Desired = *wire.Desired
	}
	if wire.Limits != nil {
		c.Limits = *wire.Limits
	}
	return nil
}

// EnsureSandboxInput represents one idempotent Ensure call. RequestID
// correlates the invocation but is not part of the stable runtime identity.
type EnsureSandboxInput struct {
	RequestID               string               `json:"requestId,omitempty"`
	Sandbox                 RuntimeSandboxConfig `json:"sandbox"`
	ExpectEntrypointRestart bool                 `json:"expectEntrypointRestart,omitempty"`
}

// NetworkAllocation is produced by a runtime driver after admission. It is
// never accepted as caller-owned desired configuration.
type NetworkAllocation struct {
	SlotID        string `json:"slotId,omitempty"`
	NamespacePath string `json:"namespacePath,omitempty"`
	IP            string `json:"ip,omitempty"`
	Gateway       string `json:"gateway,omitempty"`
	DNSPath       string `json:"dnsPath,omitempty"`
	PrivateCIDR   string `json:"privateCidr,omitempty"`
	HostVeth      string `json:"hostVeth,omitempty"`
}

// RuntimeAllocation contains resources actually assigned to one runtime.
// Allocation is observed/persisted state, separate from RuntimeSandboxConfig.
type RuntimeAllocation struct {
	Network NetworkAllocation `json:"network"`
}

type RuntimeState string

const (
	RuntimeStateUnknown     RuntimeState = "Unknown"
	RuntimeStatePending     RuntimeState = "Pending"
	RuntimeStateCreating    RuntimeState = "Creating"
	RuntimeStateReady       RuntimeState = "Ready"
	RuntimeStateStopping    RuntimeState = "Stopping"
	RuntimeStateStopped     RuntimeState = "Stopped"
	RuntimeStateFailed      RuntimeState = "Failed"
	RuntimeStateUnavailable RuntimeState = "Unavailable"
)

type DataPlaneState string

const (
	DataPlaneStateUnknown     DataPlaneState = "Unknown"
	DataPlaneStatePending     DataPlaneState = "Pending"
	DataPlaneStatePublishing  DataPlaneState = "Publishing"
	DataPlaneStateReady       DataPlaneState = "Ready"
	DataPlaneStateDraining    DataPlaneState = "Draining"
	DataPlaneStateFailed      DataPlaneState = "Failed"
	DataPlaneStateUnavailable DataPlaneState = "Unavailable"
)

type RuntimeObservation struct {
	State   RuntimeState `json:"state"`
	Message string       `json:"message,omitempty"`
	// CheckpointPreserved is true when a checkpoint resume failed strictly
	// before guest vCPUs thawed and local/volume state rolled back cleanly
	// (e.g. cold-resume pre-launch VAULT_IMPORT failure), allowing the control
	// plane to return the Sandbox to Paused/Publishing with its checkpoint
	// intact for retry.
	CheckpointPreserved bool `json:"checkpointPreserved,omitempty"`
}

type DataPlaneObservation struct {
	State   DataPlaneState `json:"state"`
	Message string         `json:"message,omitempty"`
}

// SandboxStatus is a structured Fastlet observation. Phase remains an
// implementation detail of SandboxManager and never crosses the wire.
type SandboxStatus struct {
	SandboxID          string                     `json:"sandboxId"`
	InstanceGeneration int64                      `json:"instanceGeneration,omitempty"`
	RuntimeInstanceID  string                     `json:"runtimeInstanceId,omitempty"`
	AssignmentAttempt  int64                      `json:"assignmentAttempt,omitempty"`
	RouteGeneration    int64                      `json:"routeGeneration,omitempty"`
	AcceptedGeneration int64                      `json:"acceptedGeneration,omitempty"`
	AppliedGeneration  int64                      `json:"appliedGeneration,omitempty"`
	Runtime            RuntimeObservation         `json:"runtime"`
	DataPlane          DataPlaneObservation       `json:"dataPlane"`
	InfraComponents    []InfraComponentDiagnostic `json:"infraComponents,omitempty"`
	ActionBindings     []ActionBindingStatus      `json:"actionBindings,omitempty"`
	// ActiveCheckpointUID reports the SnapshotUID of an unacknowledged
	// SnapshotKindCheckpoint task attached to this live Sandbox identity.
	// Used by reconcileEnsure when spec.state=Running to cancel and recover a
	// detached pause checkpoint that outlived a timed-out or superseded pause.
	ActiveCheckpointUID string `json:"activeCheckpointUid,omitempty"`
	CreatedAt           int64  `json:"createdAt"` // Unix timestamp for orphan cleanup
}

// ActionBindingStatus is Fastlet-local observed state. The digest and fence
// fields are intentionally internal and are not projected to the public
// FastPath or Sandbox CRD status.
type ActionBindingStatus struct {
	Handler                    string    `json:"handler"`
	State                      string    `json:"state"`
	ObservedSpecGeneration     int64     `json:"observedSpecGeneration,omitempty"`
	DesiredInputDigest         string    `json:"desiredInputDigest,omitempty"`
	AppliedInputDigest         string    `json:"appliedInputDigest,omitempty"`
	ObservedAssignmentAttempt  int64     `json:"observedAssignmentAttempt,omitempty"`
	ObservedInstanceGeneration int64     `json:"observedInstanceGeneration,omitempty"`
	ObservedNetworkGeneration  int64     `json:"observedNetworkGeneration,omitempty"`
	LastTransitionTime         time.Time `json:"lastTransitionTime,omitempty"`
	Message                    string    `json:"message,omitempty"`
}

type InfraComponentDiagnostic struct {
	Component               string `json:"component"`
	Protocol                string `json:"protocol,omitempty"`
	Port                    uint32 `json:"port,omitempty"`
	State                   string `json:"state"`
	ObservedRouteGeneration int64  `json:"observedRouteGeneration,omitempty"`
	Message                 string `json:"message,omitempty"`
}

// FastletStatus represents the current status of a fastlet (internal use).
type FastletStatus struct {
	FastletID            string           `json:"fastletId"`
	NodeName             string           `json:"nodeName"`
	SandboxStatuses      []SandboxStatus  `json:"sandboxStatuses"`
	Admission            AdmissionStatus  `json:"admission"`
	RuntimeReady         bool             `json:"runtimeReady"`
	Recovering           bool             `json:"recovering"`
	Draining             bool             `json:"draining"`
	FastletPodUID        string           `json:"fastletPodUid,omitempty"`
	RuntimeProfileHash   string           `json:"runtimeProfileHash,omitempty"`
	ResourceProfileHash  string           `json:"resourceProfileHash,omitempty"`
	InfraRevision        string           `json:"infraRevision,omitempty"`
	InfraReady           bool             `json:"infraReady"`
	PreparedArtifacts    []string         `json:"preparedArtifacts,omitempty"`
	WarmImagesGeneration int64            `json:"warmImagesGeneration,omitempty"`
	WarmImagesRevision   string           `json:"warmImagesRevision,omitempty"`
	WarmImages           []WarmImageState `json:"warmImages,omitempty"`
	// Capabilities are the explicitly advertised feature capabilities of
	// this Fastlet build (CapabilityXxx constants). The control plane gates
	// dispatch on them: an old Fastlet reports none and must never receive
	// a request whose semantics depend on a capability it silently ignores.
	Capabilities []string `json:"capabilities,omitempty"`
	// NodeRuntimeUnavailable reports that node-level runtime daemons (such as
	// firecracker-runtime's agent/ublkd) are draining or restarting. Unlike
	// RuntimeReady=false, existing VM operations and LocalOnly resumes remain
	// allowed while new unpinned creates are fenced away from this node.
	NodeRuntimeUnavailable bool   `json:"nodeRuntimeUnavailable,omitempty"`
	NodeRuntimeReason      string `json:"nodeRuntimeReason,omitempty"`
	// VolumeState and VolumeReason surface the independently probed readiness
	// of the optional shared-filesystem VolumeDriver backend without gating
	// RuntimeReady for non-volume sandboxes.
	VolumeState  string `json:"volumeState,omitempty"`
	VolumeReason string `json:"volumeReason,omitempty"`
}

// CapabilityRootfsOnlySnapshots marks a Fastlet whose runtime driver
// implements rootfs-only snapshot capture (SnapshotSpec.Mode == RootfsOnly).
// The control plane requires this capability before dispatching a
// RootfsOnly snapshot; a Fastlet that does not advertise it would silently
// execute Full (unknown JSON fields are ignored).
const CapabilityRootfsOnlySnapshots = "rootfsOnlySnapshots"

// CapabilityNativeRootfsOnlySnapshots marks file-backed RootfsOnly capture and S3 publication.
const CapabilityNativeRootfsOnlySnapshots = "nativeRootfsOnlySnapshots"

// CapabilityRootfsBootCreate advertises digest-pinned creates with admitted limits.
const CapabilityRootfsBootCreate = "rootfsBootCreate"

// CapabilityPublishingLocalConsume marks a Fastlet whose runtime driver pins
// OCI snapshot/checkpoint artifacts locally before remote upload completes so
// hard-affinity consumers can use Publishing artifacts on the same node.
const CapabilityPublishingLocalConsume = "publishingLocalConsume"

// CapabilityVolumes marks a Fastlet whose runtime backend has a healthy
// VolumeDriver assembled and can attach persistent virtio-blk volumes.
const CapabilityVolumes = "volumes"

// CapabilityVolumeReconcile marks a Fastlet wired to a shared volumeStore and
// node-local NodeJanitor control socket that can forward fenced volume orphan
// reclamation requests for unassigned deleting Sandboxes.
const CapabilityVolumeReconcile = "volumeReconcile"

// CapabilityInPlaceWarmImages marks a Fastlet that accepts dynamic warm-image
// synchronization via POST /api/v2/fastlet/warm-images without Pod recreation.
const CapabilityInPlaceWarmImages = "inPlaceWarmImages"

const RootfsBootCreatePath = "/api/v2/fastlet/create-rootfs"

// ReconcileVolumePath forwards a single-claim volume orphan reconciliation
// request from the singleton control-plane SandboxReconciler to node-local
// NodeJanitor over /run/fast-sandbox/janitor/control.sock.
const ReconcileVolumePath = "/api/v2/fastlet/volumes/reconcile"

// SyncWarmImagesPath is the control-plane push endpoint for dynamic warmImages.
const SyncWarmImagesPath = "/api/v2/fastlet/warm-images"

// MaxWarmImages matches the SandboxPool.spec.warmImages CRD item limit.
const MaxWarmImages = 128

// HeartbeatPath is the periodic heartbeat, excluded from tracing on both sides.
const HeartbeatPath = "/api/v2/fastlet/heartbeat"

type ReconcileVolumeRequest struct {
	Namespace          string `json:"namespace"`
	ClaimName          string `json:"claimName"`
	ExpectedSandboxUID string `json:"expectedSandboxUID,omitempty"`
}

type ReconcileVolumeResponse struct {
	Reconciled bool          `json:"reconciled"`
	Error      *FastletError `json:"error,omitempty"`
}

type WarmImageState struct {
	Image   string `json:"image"`
	State   string `json:"state"`
	Message string `json:"message,omitempty"`
}

// SyncWarmImagesRequest pushes the desired Pool warmImages target to an online Fastlet.
type SyncWarmImagesRequest struct {
	FastletPodUID      string   `json:"fastletPodUid"`
	ExpectedCacheEpoch string   `json:"expectedCacheEpoch"`
	PoolGeneration     int64    `json:"poolGeneration"`
	Revision           string   `json:"revision"`
	Images             []string `json:"images"`
}

// SyncWarmImagesResponse acknowledges the authoritative warmImages target accepted by Fastlet.
type SyncWarmImagesResponse struct {
	FastletPodUID  string        `json:"fastletPodUid"`
	CacheEpoch     string        `json:"cacheEpoch"`
	PoolGeneration int64         `json:"poolGeneration"`
	Revision       string        `json:"revision"`
	Error          *FastletError `json:"error,omitempty"`
}

type FastletErrorCode string

const (
	ErrorCapacityRejected   FastletErrorCode = "CapacityRejected"
	ErrorDraining           FastletErrorCode = "Draining"
	ErrorInProgress         FastletErrorCode = "InProgress"
	ErrorInvalidRequest     FastletErrorCode = "InvalidRequest"
	ErrorConflict           FastletErrorCode = "Conflict"
	ErrorStaleGeneration    FastletErrorCode = "StaleGeneration"
	ErrorStaleAssignment    FastletErrorCode = "StaleAssignment"
	ErrorRuntimeUnavailable FastletErrorCode = "RuntimeUnavailable"
	ErrorNetworkUnavailable FastletErrorCode = "NetworkUnavailable"
	ErrorInfraUnavailable   FastletErrorCode = "InfraUnavailable"
	ErrorActionUnavailable  FastletErrorCode = "ActionUnavailable"
	// ErrorActionFailed reports a terminal per-Sandbox Action failure (such as
	// an exec Action Handler triggering FailSandbox). Unlike node-level
	// ErrorActionUnavailable, it does not indicate an unhealthy Fastlet.
	ErrorActionFailed     FastletErrorCode = "ActionFailed"
	ErrorUnknownOutcome   FastletErrorCode = "UnknownOutcome"
	ErrorNotFound         FastletErrorCode = "NotFound"
	ErrorGenerationFenced FastletErrorCode = "GenerationFenced"
	ErrorProfileMismatch  FastletErrorCode = "ProfileMismatch"
	// ErrorSnapshotInProgress reports the deterministic non-reentrancy
	// rejection: another non-terminal snapshot holds the target Sandbox.
	ErrorSnapshotInProgress FastletErrorCode = "SnapshotInProgress"
	// ErrorSnapshotUnsupported reports that the Fastlet's runtime driver
	// does not implement snapshots.
	ErrorSnapshotUnsupported FastletErrorCode = "SnapshotUnsupported"
	// ErrorVolumeReconcileUnsupported reports that the Fastlet is not configured
	// with a volumeStore + NodeJanitor control socket for volume reclamation.
	ErrorVolumeReconcileUnsupported FastletErrorCode = "VolumeReconcileUnsupported"
	// ErrorWarmImagesUnsupported reports that the Fastlet runtime does not
	// provide an ArtifactCache for in-place warmImages synchronization.
	ErrorWarmImagesUnsupported FastletErrorCode = "WarmImagesUnsupported"
	// ErrorAuthRejected reports that the control authentication middleware
	// rejected the request before admission: the bearer token is missing,
	// malformed, or invalid (HTTP 401).
	ErrorAuthRejected FastletErrorCode = "AuthRejected"
	// ErrorAuthNotAllowed reports a valid token whose ServiceAccount subject
	// is not on the Fastlet allow list (HTTP 403).
	ErrorAuthNotAllowed FastletErrorCode = "AuthNotAllowed"
	// ErrorAuthUnavailable reports that token validation itself could not
	// complete, such as an unreachable issuer (HTTP 503). It is a distinct
	// class from ErrorUnknownOutcome: the request provably never reached
	// admission, so a rejected Create is always safe to retry.
	ErrorAuthUnavailable FastletErrorCode = "AuthUnavailable"
	// ErrorLocalArtifactUnavailable reports that a LocalOnly create could not
	// find the required manifest or layer blob in the Fastlet's local cache.
	ErrorLocalArtifactUnavailable FastletErrorCode = "LocalArtifactUnavailable"
	// ErrorVolumeInUse reports an RWO/ROX claim conflict or unrecovered RWO crash fence.
	ErrorVolumeInUse FastletErrorCode = "VolumeInUse"
	// ErrorVolumeCapacityMismatch reports a requested volume capacity exceeding
	// an existing claim's persisted sizeBytes.
	ErrorVolumeCapacityMismatch FastletErrorCode = "VolumeCapacityMismatch"
	// ErrorVolumeNotFound reports a missing claim when createIfNotExists is false.
	ErrorVolumeNotFound FastletErrorCode = "VolumeNotFound"
)

type FastletError struct {
	Code      FastletErrorCode `json:"code"`
	Reason    AdmissionReason  `json:"reason,omitempty"`
	Message   string           `json:"message"`
	Retryable bool             `json:"retryable"`
	Cause     error            `json:"-"`
}

func (e *FastletError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func (e *FastletError) Error() string {
	if e == nil {
		return ""
	}
	return string(e.Code) + ": " + e.Message
}

type SandboxIdentity struct {
	SandboxUID         string `json:"sandboxUid"`
	Namespace          string `json:"namespace"`
	Name               string `json:"name"`
	InstanceGeneration int64  `json:"instanceGeneration"`
	RuntimeInstanceID  string `json:"runtimeInstanceId"`
	AssignmentAttempt  int64  `json:"assignmentAttempt"`
	RouteGeneration    int64  `json:"routeGeneration,omitempty"`
	FastletPodUID      string `json:"fastletPodUid"`
}

type AdmissionStatus struct {
	Capacity  int                      `json:"capacity"`
	Creating  int                      `json:"creating"`
	Running   int                      `json:"running"`
	Deleting  int                      `json:"deleting"`
	Used      int                      `json:"used"`
	Resources *ResourceAdmissionStatus `json:"resources,omitempty"`
}

type AdmissionState string

const (
	AdmissionStateOpen    AdmissionState = "OPEN"
	AdmissionStateBlocked AdmissionState = "BLOCKED"
	AdmissionStateUnknown AdmissionState = "UNKNOWN"
)

type AdmissionReason string

const (
	AdmissionReasonSlotFull                   AdmissionReason = "SLOT_FULL"
	AdmissionReasonStaticCPUExhausted         AdmissionReason = "STATIC_CPU_EXHAUSTED"
	AdmissionReasonStaticMemoryExhausted      AdmissionReason = "STATIC_MEMORY_EXHAUSTED"
	AdmissionReasonFastletMemoryHighWatermark AdmissionReason = "FASTLET_MEMORY_HIGH_WATERMARK"
	AdmissionReasonFastletMemoryPSI           AdmissionReason = "FASTLET_MEMORY_PSI"
	AdmissionReasonFastletOOMEvent            AdmissionReason = "FASTLET_OOM_EVENT"
	AdmissionReasonHostMemoryPressure         AdmissionReason = "HOST_MEMORY_PRESSURE"
	// AdmissionReasonNodeMemoryPressure is accepted from older Fastlets during
	// rolling upgrades. New observations use AdmissionReasonHostMemoryPressure.
	AdmissionReasonNodeMemoryPressure     AdmissionReason = "NODE_MEMORY_PRESSURE"
	AdmissionReasonTelemetryStale         AdmissionReason = "TELEMETRY_STALE"
	AdmissionReasonTelemetryMissing       AdmissionReason = "TELEMETRY_MISSING"
	AdmissionReasonRecoveryIncomplete     AdmissionReason = "RECOVERY_INCOMPLETE"
	AdmissionReasonUnsupportedProtocol    AdmissionReason = "UNSUPPORTED_PROTOCOL"
	AdmissionReasonNodeRuntimeUnavailable AdmissionReason = "NODE_RUNTIME_UNAVAILABLE"
)

type ResourceAdmissionStatus struct {
	Version   string                `json:"version"`
	Epoch     string                `json:"epoch"`
	Revision  uint64                `json:"revision"`
	Capacity  SandboxResourceVector `json:"capacity"`
	Committed SandboxResourceVector `json:"committed"`
	State     AdmissionState        `json:"state"`
	Reason    AdmissionReason       `json:"reason,omitempty"`
}

type CreateSandboxRequest struct {
	RequestID               string                    `json:"requestId,omitempty"`
	Identity                SandboxIdentity           `json:"identity"`
	Sandbox                 SandboxDesiredSpec        `json:"sandbox"`
	Resources               *ResolvedSandboxResources `json:"resources,omitempty"`
	SpecGeneration          int64                     `json:"specGeneration,omitempty"`
	ActionBindings          []ActionBindingInput      `json:"actionBindings,omitempty"`
	Completion              CreateCompletion          `json:"completion,omitempty"`
	ExpectEntrypointRestart bool                      `json:"expectEntrypointRestart,omitempty"`
}

type CreateCompletion string

const (
	CreateCompletionReady        CreateCompletion = "READY"
	CreateCompletionRuntimeReady CreateCompletion = "RUNTIME_READY"
)

type CreateDisposition string

const (
	CreateDispositionCreated                   CreateDisposition = "CREATED"
	CreateDispositionExisting                  CreateDisposition = "EXISTING"
	CreateDispositionInProgress                CreateDisposition = "IN_PROGRESS"
	CreateDispositionRejectedBeforeSideEffects CreateDisposition = "REJECTED_BEFORE_SIDE_EFFECTS"
	CreateDispositionFailedNeedsCleanup        CreateDisposition = "FAILED_NEEDS_CLEANUP"
	CreateDispositionUnknown                   CreateDisposition = "UNKNOWN"
	CreateDispositionGenerationFenced          CreateDisposition = "GENERATION_FENCED"
)

type CreateSandboxResponse struct {
	Disposition CreateDisposition `json:"disposition"`
	Sandbox     *SandboxStatus    `json:"sandbox,omitempty"`
	Admission   AdmissionStatus   `json:"admission"`
	Error       *FastletError     `json:"error,omitempty"`
}

// CreateCallError attaches the response's single disposition to a decoded
// Fastlet error without duplicating it in the wire error object.
type CreateCallError struct {
	Disposition CreateDisposition
	Failure     *FastletError
}

func (e *CreateCallError) Error() string {
	if e == nil || e.Failure == nil {
		return "Fastlet Create failed"
	}
	return e.Failure.Error()
}

func (e *CreateCallError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Failure
}

func CreateDispositionFromError(err error) CreateDisposition {
	for current := err; current != nil; current = errors.Unwrap(current) {
		failure := &CreateCallError{}
		if errors.As(current, &failure) {
			return failure.Disposition
		}
	}
	return CreateDispositionUnknown
}

type InspectSandboxRequest struct {
	Identity SandboxIdentity `json:"identity"`
}

type InspectSandboxResponse struct {
	Sandbox *SandboxStatus `json:"sandbox,omitempty"`
	Error   *FastletError  `json:"error,omitempty"`
}

type DeleteSandboxRequest struct {
	Identity SandboxIdentity `json:"identity"`
	// ReleasePaused requests immediate owner fencing, route removal, VMM stop,
	// and admission release for a checkpointed runtime while resource cleanup
	// completes asynchronously in the background. Older Fastlets ignore this
	// field and return RuntimeReleased=false, falling back to RuntimeGone polling.
	ReleasePaused bool `json:"releasePaused,omitempty"`
	// WaitMillis asks Fastlet to await asynchronous runtime teardown for up to
	// the specified bounded duration (in milliseconds) before returning,
	// setting RuntimeReleased=true when teardown finishes cleanly within budget.
	WaitMillis int64 `json:"waitMillis,omitempty"`
}

type DeleteSandboxResponse struct {
	Admission AdmissionStatus `json:"admission"`
	// RuntimeReleased reports that Fastlet has synchronously completed owner
	// fencing, route removal, VMM stop, and admission capacity release (or
	// confirmed absence), eliminating synchronous RuntimeGone polling.
	RuntimeReleased bool          `json:"runtimeReleased,omitempty"`
	Error           *FastletError `json:"error,omitempty"`
}

type ActionBindingInput struct {
	Handler string `json:"handler"`
	Input   string `json:"input"`
	// SensitiveInput carries create-time sensitive material delivered in memory
	// to an exec ActionHandler. It is never persisted to the Sandbox CRD.
	SensitiveInput string `json:"sensitiveInput,omitempty"`
}

// ReconcileBindingsRequest carries persisted desired Binding state from
// the Sandbox Controller. Lifecycle Hooks are always dispatched by Fastlet.
type ReconcileBindingsRequest struct {
	Identity       SandboxIdentity      `json:"identity"`
	SpecGeneration int64                `json:"specGeneration"`
	ActionBindings []ActionBindingInput `json:"actionBindings"`
}

type ReconcileBindingsResponse struct {
	Sandbox *SandboxStatus `json:"sandbox,omitempty"`
	Error   *FastletError  `json:"error,omitempty"`
}

// InvokeHandlerRequest relays one opaque payload to a Pool-declared Action
// Handler on the Sandbox's Pod loopback (the FastPath handler-relay channel).
// The Fastlet is the delivery endpoint: it forwards the payload verbatim and
// returns the handler's HTTP status and body verbatim; it never interprets
// either side.
type InvokeHandlerRequest struct {
	Identity SandboxIdentity `json:"identity"`
	// Handler is the Pool-declared Action Handler name; the Fastlet resolves
	// the handler's declared loopback port from its Pool settings.
	Handler string `json:"handler"`
	// Payload is opaque bytes relayed to the handler as the request body.
	Payload []byte `json:"payload,omitempty"`
	// Method is the HTTP method of the relayed request; empty defaults to
	// POST.
	Method string `json:"method,omitempty"`
	// Path is the loopback request path addressed on the handler; it must
	// start with '/'.
	Path string `json:"path"`
}

// InvokeHandlerResponse carries the handler's HTTP response verbatim. Status
// is the handler's HTTP status code (100-599): 0 means the relay produced no
// handler result, and FastPath rejects any other value as Unavailable. Error
// is reserved for relay failures (unknown Sandbox, undeclared handler,
// unreachable handler) and never carries the handler's own outcome.
type InvokeHandlerResponse struct {
	Status int32         `json:"status"`
	Body   []byte        `json:"body,omitempty"`
	Error  *FastletError `json:"error,omitempty"`
}

type SetDrainingRequest struct {
	Draining      bool   `json:"draining"`
	Reason        string `json:"reason,omitempty"`
	DrainID       string `json:"drainId,omitempty"`
	FastletPodUID string `json:"fastletPodUid,omitempty"`
}

type SetDrainingResponse struct {
	Draining              bool             `json:"draining"`
	DrainID               string           `json:"drainId,omitempty"`
	FastletPodUID         string           `json:"fastletPodUid,omitempty"`
	Admission             *AdmissionStatus `json:"admission,omitempty"`
	ActivePublishingTasks int              `json:"activePublishingTasks,omitempty"`
	ActiveReapingTasks    int              `json:"activeReapingTasks,omitempty"`
	Recovering            bool             `json:"recovering"`
	RuntimeReady          bool             `json:"runtimeReady"`
	Error                 *FastletError    `json:"error,omitempty"`
}

type RuntimeDiagnostics struct {
	RuntimeProfileHash string `json:"runtimeProfileHash"`
	InfraRevision      string `json:"infraRevision,omitempty"`
	InfraState         string `json:"infraState,omitempty"`
	InfraMessage       string `json:"infraMessage,omitempty"`
	State              string `json:"state"`
	Reason             string `json:"reason,omitempty"`
	Message            string `json:"message,omitempty"`
	VolumeDriver       string `json:"volumeDriver,omitempty"`
	VolumeState        string `json:"volumeState,omitempty"`
	VolumeReason       string `json:"volumeReason,omitempty"`
	VolumeMessage      string `json:"volumeMessage,omitempty"`
}

// SandboxDiagnosticEvent is a bounded Fastlet-side lifecycle record. It is
// platform diagnostics, not stdout/stderr from a process inside the Sandbox.
type SandboxDiagnosticEvent struct {
	Timestamp time.Time `json:"timestamp"`
	Level     string    `json:"level"`
	Source    string    `json:"source"`
	Phase     string    `json:"phase,omitempty"`
	Message   string    `json:"message"`
}

type SandboxDiagnosticsRequest struct {
	Identity SandboxIdentity `json:"identity"`
	Limit    int             `json:"limit,omitempty"`
}

type SandboxDiagnosticsResponse struct {
	Sandbox *SandboxStatus           `json:"sandbox,omitempty"`
	Events  []SandboxDiagnosticEvent `json:"events,omitempty"`
	Error   *FastletError            `json:"error,omitempty"`
}

type CacheCursor struct {
	Epoch     string `json:"epoch,omitempty"`
	Revision  uint64 `json:"revision,omitempty"`
	ForceFull bool   `json:"forceFull,omitempty"`
}

type CacheSnapshot struct {
	Epoch    string   `json:"epoch"`
	Revision uint64   `json:"revision"`
	Full     bool     `json:"full"`
	Complete bool     `json:"complete"`
	Images   []string `json:"images,omitempty"`
}

type HeartbeatRequest struct {
	Cache CacheCursor `json:"cache"`
}

type HeartbeatResponse struct {
	FastletStatus
	Sequence uint64        `json:"sequence"`
	Cache    CacheSnapshot `json:"cache"`
}

// SnapshotPhase is the Fastlet-side lifecycle of one snapshot task. It
// mirrors the SandboxSnapshot CRD phase; Pending means accepted but the
// worker has not started the dump yet.
type SnapshotPhase string

const (
	SnapshotPhasePending    SnapshotPhase = "Pending"
	SnapshotPhaseCreating   SnapshotPhase = "Creating"
	SnapshotPhasePublishing SnapshotPhase = "Publishing"
	SnapshotPhaseSucceeded  SnapshotPhase = "Succeeded"
	SnapshotPhaseFailed     SnapshotPhase = "Failed"
)

// SnapshotPhaseTerminal reports whether the phase is final.
func SnapshotPhaseTerminal(phase SnapshotPhase) bool {
	return phase == SnapshotPhaseSucceeded || phase == SnapshotPhaseFailed
}

// SnapshotKind selects what a snapshot task publishes.
type SnapshotKind string

const (
	// SnapshotKindTemplate publishes the artifact set under a template name
	// so later Sandbox creates can boot from it (SandboxSnapshot
	// semantics: the set becomes a CreateSandbox image).
	SnapshotKindTemplate SnapshotKind = "Template"
	// SnapshotKindCheckpoint publishes an instance-private checkpoint that
	// only the owning Sandbox resumes from: no template-index object is
	// written, so the set is never addressable as a CreateSandbox image.
	SnapshotKindCheckpoint SnapshotKind = "Checkpoint"
)

// SnapshotIdentity fences one snapshot task. For Template snapshots
// SnapshotUID is the SandboxSnapshot object UID and Namespace/Name identify
// that object; for Checkpoint snapshots SnapshotUID is the checkpoint task
// identity derived from the owning Sandbox (UID + spec generation + pause
// attempt) and Namespace/Name identify nothing further. Sandbox carries the
// full target Sandbox identity fence (validated like every other Sandbox
// request).
type SnapshotIdentity struct {
	SnapshotUID string          `json:"snapshotUid"`
	Namespace   string          `json:"namespace"`
	Name        string          `json:"name"`
	Sandbox     SandboxIdentity `json:"sandbox"`
}

// SnapshotSpec is the desired snapshot configuration.
// SnapshotMode explicitly distinguishes Full from disk-only capture; an empty value preserves legacy Full semantics.
type SnapshotMode string

const (
	SnapshotModeFull       SnapshotMode = "Full"
	SnapshotModeRootfsOnly SnapshotMode = "RootfsOnly"
)

func NormalizeSnapshotMode(mode SnapshotMode) SnapshotMode {
	if mode == "" {
		return SnapshotModeFull
	}
	return mode
}

type SnapshotSpec struct {
	Mode SnapshotMode `json:"mode,omitempty"`
	// Kind selects the publish mode. Empty is treated as SnapshotKindTemplate
	// so callers that predate checkpoints keep working.
	Kind SnapshotKind `json:"kind,omitempty"`
	// TemplateName is required for native template snapshots and selects their
	// artifact-store index key. OCI templates use SnapshotID instead and need
	// no name index. Must be empty for Checkpoint.
	TemplateName string `json:"templateName,omitempty"`
	// Optimize requests best-effort pre-pause checkpoint optimization (e.g.
	// guest page-cache reclamation + FPR wait) for Full Checkpoint snapshots.
	Optimize bool `json:"optimize,omitempty"`
}

// SnapshotStatus is the Fastlet observation of one snapshot task. Reason
// is a stable classification of a Failed task (e.g. InsufficientStorage);
// empty for in-flight and unclassified failures.
type SnapshotStatus struct {
	ResourceLimits *SandboxResourceVector `json:"resourceLimits,omitempty"`
	SnapshotID     string                 `json:"snapshotId,omitempty"`
	Phase          SnapshotPhase          `json:"phase"`
	Reason         string                 `json:"reason,omitempty"`
	Message        string                 `json:"message,omitempty"`
	ManifestRef    string                 `json:"manifestRef,omitempty"`
	ArtifactDigest string                 `json:"artifactDigest,omitempty"`
	SizeBytes      int64                  `json:"sizeBytes,omitempty"`
	// Mode is the artifact class of the task: the admitted mode while
	// in flight, the produced artifact's mode once terminal. Empty means
	// Full (a pre-mode Fastlet never sets it).
	Mode SnapshotMode `json:"mode,omitempty"`
	// LocalConsumable reports whether the producing Fastlet holds a pinned
	// local copy of the snapshot artifacts during Publishing.
	LocalConsumable bool      `json:"localConsumable,omitempty"`
	StartedAt       time.Time `json:"startedAt,omitempty"`
	CompletedAt     time.Time `json:"completedAt,omitempty"`
}

// CreateSnapshotRequest registers one snapshot task. The response returns
// after admission (EXISTING replays report the current task state); the
// dump/publish runs in a Fastlet worker and is observed via
// InspectSnapshotRequest.
type CreateSnapshotRequest struct {
	RequestID string           `json:"requestId,omitempty"`
	Identity  SnapshotIdentity `json:"identity"`
	Snapshot  SnapshotSpec     `json:"snapshot"`
}

type CreateSnapshotResponse struct {
	Disposition CreateDisposition `json:"disposition"`
	Snapshot    *SnapshotStatus   `json:"snapshot,omitempty"`
	Error       *FastletError     `json:"error,omitempty"`
}

type InspectSnapshotRequest struct {
	Identity SnapshotIdentity `json:"identity"`
}

type InspectSnapshotResponse struct {
	Snapshot *SnapshotStatus `json:"snapshot,omitempty"`
	Error    *FastletError   `json:"error,omitempty"`
}

// DeleteSnapshotRequest discards the node-local artifacts of a terminal
// snapshot task, or cancels the background upload of a Publishing task
// (Checkpoint or Template) when CancelPublishing is true. Creating tasks are
// still rejected with ErrorInProgress.
type DeleteSnapshotRequest struct {
	Identity SnapshotIdentity `json:"identity"`
	// CancelPublishing requests best-effort cancellation of a Publishing
	// background upload (for example, once a Checkpoint resume succeeds or
	// when a consumer-free OCI SandboxSnapshot is deleted).
	CancelPublishing bool `json:"cancelPublishing,omitempty"`
}

type DeleteSnapshotResponse struct {
	Error *FastletError `json:"error,omitempty"`
}
