package v1alpha2

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RuntimeName is the canonical runtime profile selected by a SandboxPool.
// +kubebuilder:validation:Enum=container;gvisor;kata-qemu;kata-clh;kata-fc;kata-dragonball;firecracker
type RuntimeName string

const (
	// RuntimeContainer is the default runc runtime (process-level isolation).
	RuntimeContainer RuntimeName = "container"
	// RuntimeGVisor uses gVisor with runsc (user-space kernel).
	RuntimeGVisor RuntimeName = "gvisor"
	// RuntimeKataQemu uses Kata Containers with QEMU hypervisor.
	RuntimeKataQemu RuntimeName = "kata-qemu"
	// RuntimeKataFc uses Kata Containers with Firecracker microVM.
	RuntimeKataFc RuntimeName = "kata-fc"
	// RuntimeKataClh uses Kata Containers with Cloud Hypervisor.
	RuntimeKataClh RuntimeName = "kata-clh"
	// RuntimeKataDragonball uses the Kata Rust runtime with the Dragonball VMM.
	RuntimeKataDragonball RuntimeName = "kata-dragonball"
	// RuntimeFirecracker uses the direct Firecracker microVM runtime driver.
	RuntimeFirecracker RuntimeName = "firecracker"
)

// SandboxComputeResources is one CPU and memory resource vector.
type SandboxComputeResources struct {
	CPU    resource.Quantity `json:"cpu"`
	Memory resource.Quantity `json:"memory"`
}

// SandboxResourceProfile defines the default per-Sandbox runtime limit and,
// in ResourceAware mode, the policy used to derive admission commitments.
// Omitting Mode preserves the historical LegacySlot interpretation.
type SandboxResourceProfile struct {
	// +kubebuilder:validation:Enum=LegacySlot;ResourceAware
	Mode SandboxResourceMode `json:"mode,omitempty"`

	// CPU and Memory are runtime limits. ResourceAware Sandboxes may override
	// them per request; otherwise they are the defaults.
	CPU    *resource.Quantity `json:"cpu,omitempty"`
	Memory *resource.Quantity `json:"memory,omitempty"`

	// OvercommitRatio derives commitment requests from runtime limits. It is
	// required only in ResourceAware mode and remains separate for CPU and
	// memory because the resources have different pressure policies.
	OvercommitRatio *SandboxOvercommitRatio `json:"overcommitRatio,omitempty"`

	// +kubebuilder:validation:Minimum=1
	PIDs int64 `json:"pids"`

	// +kubebuilder:validation:Minimum=0
	// +optional
	GPUs int32 `json:"gpus,omitempty"`

	// GPURequirements optionally restricts every GPU assigned to a Fastlet.
	// It requires a positive GPUs count and is verified before GPU readiness.
	// +optional
	GPURequirements *GPUDeviceRequirements `json:"gpuRequirements,omitempty"`
}

// GPUDeviceRequirements selects a homogeneous GPU model and/or a minimum
// reported total memory per physical device, not a Sandbox memory quota.
type GPUDeviceRequirements struct {
	// Model is an exact nvidia.com/gpu.product label value for exclusive GPUs.
	// When set, the Fastlet Pod also receives the corresponding nodeSelector.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$`
	// +optional
	Model string `json:"model,omitempty"`

	// MinimumMemory is the minimum reported total GPU memory per device.
	// +optional
	MinimumMemory *resource.Quantity `json:"minimumMemory,omitempty"`
}

// SandboxOvercommitRatio controls per-resource request derivation.
type SandboxOvercommitRatio struct {
	CPU    resource.Quantity `json:"cpu"`
	Memory resource.Quantity `json:"memory"`
}

// InfraRestartPolicy controls process restart after exit.
// +kubebuilder:validation:Enum=Never;OnFailure;Always
type InfraRestartPolicy string

const (
	InfraRestartNever     InfraRestartPolicy = "Never"
	InfraRestartOnFailure InfraRestartPolicy = "OnFailure"
	InfraRestartAlways    InfraRestartPolicy = "Always"
)

// InfraArtifactImage selects an immutable OCI image or index as an artifact
// carrier. Fast Sandbox injects mapped files and never starts this image.
type InfraArtifactImage struct {
	// +kubebuilder:validation:Pattern=`^.+@sha256:[a-f0-9]{64}$`
	Reference string `json:"reference"`
}

// InfraArtifactArchive selects one immutable gzip-compressed tar archive.
type InfraArtifactArchive struct {
	// +kubebuilder:validation:Pattern=`^https://`
	URL string `json:"url"`
	// +kubebuilder:validation:Pattern=`^[a-f0-9]{64}$`
	SHA256 string `json:"sha256"`
}

// InfraArtifactSource contains exactly one immutable source.
type InfraArtifactSource struct {
	Image   *InfraArtifactImage   `json:"image,omitempty"`
	Archive *InfraArtifactArchive `json:"archive,omitempty"`
}

// InfraArtifactMapping maps one final file or directory from the verified
// artifact root to one final path in the Sandbox.
type InfraArtifactMapping struct {
	// +kubebuilder:validation:Pattern=`^/`
	SourcePath string `json:"sourcePath"`
	// +kubebuilder:validation:Pattern=`^/\.fast/components/`
	TargetPath string `json:"targetPath"`
}

// InfraArtifact defines immutable delivery for one component.
type InfraArtifact struct {
	Source InfraArtifactSource `json:"source"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Mappings []InfraArtifactMapping `json:"mappings"`
}

// InfraDeliveryMode selects an explicit delivery path for one Infra Component.
// An empty value selects the runtime-defaulted delivery mode. host-process is
// the only explicitly selectable mode today.
// +kubebuilder:validation:Enum=host-process
type InfraDeliveryMode string

const (
	// InfraDeliveryHostProcess declares a component whose process runs in the
	// Fastlet Pod network namespace (deployed by fastletTemplate) instead of
	// inside the Sandbox. It is compiled into the Pool revision and probed by
	// Fastlet on Pod loopback, but never delivered into or supervised by the
	// guest.
	InfraDeliveryHostProcess InfraDeliveryMode = "host-process"
)

// InfraHTTPGet is an HTTP readiness probe on the component endpoint.
type InfraHTTPGet struct {
	// +kubebuilder:validation:Pattern=`^/`
	Path string `json:"path"`
}

// InfraTCPConnect selects a TCP connect readiness probe.
type InfraTCPConnect struct{}

// InfraHealthCheck contains exactly one probe kind.
type InfraHealthCheck struct {
	HTTPGet    *InfraHTTPGet    `json:"httpGet,omitempty"`
	TCPConnect *InfraTCPConnect `json:"tcpConnect,omitempty"`
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=300
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// InfraProcess defines the process supervised inside the user Sandbox.
type InfraProcess struct {
	// +kubebuilder:validation:MinItems=1
	Command []string          `json:"command"`
	Env     map[string]string `json:"env,omitempty"`
	// +kubebuilder:default=OnFailure
	RestartPolicy InfraRestartPolicy `json:"restartPolicy,omitempty"`
	HealthCheck   InfraHealthCheck   `json:"healthCheck"`
}

// InfraEndpoint is the single public endpoint of a component.
type InfraEndpoint struct {
	// +kubebuilder:validation:Enum=HTTP
	Protocol string `json:"protocol"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// InfraComponent injects one artifact-backed managed process with one public
// named endpoint. host-process components are declared for revision,
// Fastlet-side readiness probing, and routing purposes only: they carry no
// artifact and are deployed by fastletTemplate in the Pod network namespace.
type InfraComponent struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// +optional
	Delivery InfraDeliveryMode `json:"delivery,omitempty"`

	// Artifact is required unless delivery selects host-process.
	// +optional
	Artifact *InfraArtifact `json:"artifact,omitempty"`
	Process  InfraProcess   `json:"process"`
	Endpoint InfraEndpoint  `json:"endpoint"`
}

// LifecycleHook is a versioned Fastlet-local Sandbox lifecycle checkpoint.
// It is intentionally a string alias so future hooks do not require changing
// the CRD shape. ValidateActionHandlers rejects names unsupported by this
// Fastlet version instead of silently ignoring them.
type LifecycleHook string

const (
	LifecycleHookRuntimeReady   LifecycleHook = "sandbox.runtime-ready"
	LifecycleHookDataPlaneReady LifecycleHook = "sandbox.data-plane-ready"
)

// ExecActionHandler declares a Fastlet-local command template executed directly
// via execve without invoking a shell. Binding input is piped to stdin,
// checkpoint restores and Fastlet recoveries skip re-execution, and exhausting
// the retry limit or runtime-init time budget fails the Sandbox.
type ExecActionHandler struct {
	// Command is the argv template executed directly via execve.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command"`

	// TimeoutSeconds bounds a single command invocation. Defaults to 15.
	// +kubebuilder:default=15
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=300
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// MaxRetries limits retries after the initial attempt; for runtime-init, positive values instead derive a total time budget from the original attempts and backoff, capping retry waits at 100ms for the first 5s before escalating back to 1s.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxRetries int32 `json:"maxRetries,omitempty"`
}

// ActionHandler declares either one Pod-local HTTP receiver served on loopback
// (targetHTTPPort) or one Fastlet-local execve command handler (exec).
type ActionHandler struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// TargetHTTPPort selects a Pod-local HTTP loopback receiver. Mutually
	// exclusive with Exec.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	TargetHTTPPort int32 `json:"targetHTTPPort,omitempty"`

	// Exec selects a Fastlet-local command template executed via execve.
	// Mutually exclusive with TargetHTTPPort.
	// +optional
	Exec *ExecActionHandler `json:"exec,omitempty"`

	// Hooks selects the lifecycle checkpoints delivered to this Handler. An
	// empty list makes the Handler config-only: it receives SetBinding and
	// RemoveBinding but no lifecycle Hook calls.
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	Hooks []LifecycleHook `json:"hooks,omitempty"`
}

// SandboxPoolSpec defines the desired state of SandboxPool.
type SandboxPoolSpec struct {
	Capacity        PoolCapacity         `json:"capacity"`
	UpgradeStrategy *PoolUpgradeStrategy `json:"upgradeStrategy,omitempty"`

	// +kubebuilder:validation:Minimum=1
	MaxSandboxesPerPod int32 `json:"maxSandboxesPerPod"`

	// Runtime selects one immutable, platform-owned runtime profile.
	// Immutability is convention-only: these CRDs ship without CEL
	// (x-kubernetes-validations) so legacy (< 1.25) API servers can load
	// them, and enforcement lives in Go (pool reconciler validation).
	Runtime RuntimeName `json:"runtime"`

	// SandboxResources is the immutable resource profile applied to each
	// Sandbox created from this Pool. As with Runtime, immutability is
	// convention-only: no CEL rule enforces it at the API server.
	SandboxResources SandboxResourceProfile `json:"sandboxResources"`

	// WarmImages are prepared asynchronously without delaying Fastlet readiness.
	// Warm images pulled into the runtime image cache are protected from ordinary
	// cache GC. For Firecracker OCI templates, prewarming is optional for
	// Create and prepares only template metadata. The node's metadata LRU can
	// evict this metadata.
	// +kubebuilder:validation:MaxItems=128
	WarmImages []string `json:"warmImages,omitempty"`

	// InfraComponents are compiled into an immutable revision. Updating this
	// list rolls Fastlets; existing Sandboxes remain on their admitted revision.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	InfraComponents []InfraComponent `json:"infraComponents,omitempty"`

	// ActionHandlers are Pod-local HTTP receivers (targetHTTPPort) or
	// Fastlet-local execve command handlers (exec) used by ordered per-Sandbox
	// Action Bindings.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	ActionHandlers []ActionHandler `json:"actionHandlers,omitempty"`

	// FastletTemplate is intentionally preserved as a Kubernetes-native pod
	// template. Fast Sandbox validates the platform-owned fields separately.
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:pruning:PreserveUnknownFields
	FastletTemplate corev1.PodTemplateSpec `json:"fastletTemplate"`
}

// PoolUpgradeStrategy bounds temporary Pods during a ResourceAware rollout.
type PoolUpgradeStrategy struct {
	// MaxSurge defaults to one when the strategy is omitted.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	MaxSurge int32 `json:"maxSurge,omitempty"`
}

// PoolCapacity describes the sizing policy of the fastlet pool.
type PoolCapacity struct {
	// +kubebuilder:validation:Minimum=0
	PoolMin int32 `json:"poolMin"`
	// +kubebuilder:validation:Minimum=0
	PoolMax int32 `json:"poolMax"`
	// +kubebuilder:validation:Minimum=0
	BufferMin int32 `json:"bufferMin"`
	// +kubebuilder:validation:Minimum=0
	BufferMax int32 `json:"bufferMax"`
}

// SandboxPoolStatus defines the observed state of SandboxPool.
type SandboxPoolStatus struct {
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Upgrade            *PoolUpgradeStatus `json:"upgrade,omitempty"`

	CurrentPods  int32 `json:"currentPods,omitempty"`
	ReadyPods    int32 `json:"readyPods,omitempty"`
	IdleFastlets int32 `json:"idleFastlets,omitempty"`
	BusyFastlets int32 `json:"busyFastlets,omitempty"`

	Fastlets          *SandboxPoolFastletSummary  `json:"fastlets,omitempty"`
	Resources         *SandboxPoolResourceSummary `json:"resources,omitempty"`
	Sandboxes         *SandboxPoolSandboxSummary  `json:"sandboxes,omitempty"`
	SummaryObservedAt *metav1.Time                `json:"summaryObservedAt,omitempty"`

	RuntimeRevision  string             `json:"runtimeRevision,omitempty"`
	InfraRevision    string             `json:"infraRevision,omitempty"`
	FastletRevision  string             `json:"fastletRevision,omitempty"`
	PreparedFastlets int32              `json:"preparedFastlets,omitempty"`
	WarmImages       []WarmImageStatus  `json:"warmImages,omitempty"`
	Conditions       []metav1.Condition `json:"conditions,omitempty"`
}

// PoolUpgradePhase describes the lifecycle phase of a Fastlet template rollout.
// +kubebuilder:validation:Enum=RollingOut;Draining;Blocked;Completed
type PoolUpgradePhase string

const (
	PoolUpgradePhaseRollingOut PoolUpgradePhase = "RollingOut"
	PoolUpgradePhaseDraining   PoolUpgradePhase = "Draining"
	PoolUpgradePhaseBlocked    PoolUpgradePhase = "Blocked"
	PoolUpgradePhaseCompleted  PoolUpgradePhase = "Completed"
)

// PoolUpgradeStatus describes observed rollout progress toward TargetRevision.
type PoolUpgradeStatus struct {
	TargetRevision string           `json:"targetRevision"`
	Phase          PoolUpgradePhase `json:"phase"`

	Desired  int32 `json:"desired"`
	Updated  int32 `json:"updated"`
	Ready    int32 `json:"ready"`
	Outdated int32 `json:"outdated"`
	Surge    int32 `json:"surge,omitempty"`

	Message string `json:"message,omitempty"`

	StartedAt          *metav1.Time `json:"startedAt,omitempty"`
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
}

type SandboxPoolFastletSummary struct {
	Desired  int32 `json:"desired,omitempty"`
	Current  int32 `json:"current,omitempty"`
	Ready    int32 `json:"ready,omitempty"`
	Idle     int32 `json:"idle,omitempty"`
	Busy     int32 `json:"busy,omitempty"`
	Draining int32 `json:"draining,omitempty"`
}

// SandboxPoolResourceSummary reports request-based commitment accounting.
// Free is schedulable commitment, not host OS idle CPU or memory.
type SandboxPoolResourceSummary struct {
	Capacity  SandboxComputeResources `json:"capacity"`
	Committed SandboxComputeResources `json:"committed"`
	Free      SandboxComputeResources `json:"free"`
}

type SandboxPoolSandboxSummary struct {
	Total       int32 `json:"total,omitempty"`
	Assigned    int32 `json:"assigned,omitempty"`
	Pending     int32 `json:"pending,omitempty"`
	Running     int32 `json:"running,omitempty"`
	Paused      int32 `json:"paused,omitempty"`
	Terminating int32 `json:"terminating,omitempty"`
	Failed      int32 `json:"failed,omitempty"`
}

// WarmImageStatus aggregates cache state for one configured warm image.
type WarmImageStatus struct {
	Image              string `json:"image"`
	DesiredFastlets    int32  `json:"desiredFastlets,omitempty"`
	CachedFastlets     int32  `json:"cachedFastlets,omitempty"`
	PullingFastlets    int32  `json:"pullingFastlets,omitempty"`
	FailedFastlets     int32  `json:"failedFastlets,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	LastError          string `json:"lastError,omitempty"`
}

// Pool condition types
const (
	PoolConditionRuntimeReady       = "RuntimeReady"
	PoolConditionInfraReady         = "InfraReady"
	PoolConditionRegistryReady      = "RegistryReady"
	PoolConditionCapacityAvailable  = "CapacityAvailable"
	PoolConditionScaleDownCandidate = "ScaleDownCandidate"
)

// Pool condition reasons
const (
	ReasonRuntimeAvailable         = "RuntimeAvailable"
	ReasonRuntimeUnavailable       = "RuntimeUnavailable"
	ReasonRuntimeProfileInvalid    = "RuntimeProfileInvalid"
	ReasonRuntimeCapabilityPending = "RuntimeCapabilityPending"
	ReasonRuntimeUnsupported       = "RuntimeUnsupported"
	ReasonResourceProfileInvalid   = "ResourceProfileInvalid"
	ReasonInfraComponentsInvalid   = "InfraComponentsInvalid"
	ReasonInfraComponentsAvailable = "InfraComponentsAvailable"
	ReasonRegistryInvalid          = "RegistryInvalid"
	ReasonRegistryAvailable        = "RegistryAvailable"
	ReasonCapacityAvailable        = "CapacityAvailable"
	ReasonPoolMaxReached           = "PoolMaxReached"
	ReasonExcessCapacity           = "ExcessCapacity"
	ReasonDemandReturned           = "DemandReturned"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// SandboxPool is the Schema for the sandboxpools API.
type SandboxPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SandboxPoolSpec   `json:"spec,omitempty"`
	Status SandboxPoolStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SandboxPoolList contains a list of SandboxPool.
type SandboxPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxPool `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SandboxPool{}, &SandboxPoolList{})
}
