package contract

import (
	"context"
	"time"

	dataplane "fast-sandbox/internal/dataplane/contract"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// ObservationState is the runtime-owned lifecycle observation of one Sandbox
// attempt. It is narrower than Fastlet's wire-phase vocabulary on purpose:
// the runtime reports only what it can prove about the attempt it owns, and
// Fastlet keeps its admission, Actions, and readiness projections on top.
type ObservationState string

const (
	// ObservationStarting reports an attempt that exists but whose boot has
	// not been verified yet. It may still become runnable or fail.
	ObservationStarting ObservationState = "Starting"
	// ObservationRunningVerified reports an attempt whose boot was verified
	// against the runtime itself; only this state proves traffic-serving
	// eligibility.
	ObservationRunningVerified ObservationState = "RunningVerified"
	// ObservationExitedConfirmed reports an attempt whose exit the runtime
	// confirmed. Its resources are releasable after the caller's fences.
	ObservationExitedConfirmed ObservationState = "ExitedConfirmed"
	// ObservationTerminalFailed reports a durably persisted terminal failure
	// that survives resource release until acknowledged.
	ObservationTerminalFailed ObservationState = "TerminalFailed"
	// ObservationUnknown reports that ownership or liveness could not be
	// established (ambiguous control endpoint, failed read). Callers must
	// fence, never clean up destructively based on it.
	ObservationUnknown ObservationState = "Unknown"
)

// Valid reports whether s is one of the defined observation states. The zero
// value is not valid: implementations must always report an explicit state.
func (s ObservationState) Valid() bool {
	switch s {
	case ObservationStarting, ObservationRunningVerified,
		ObservationExitedConfirmed, ObservationTerminalFailed, ObservationUnknown:
		return true
	default:
		return false
	}
}

// RuntimeObservation is the typed runtime verdict for one attempt. Message is
// optional and carries a high-density diagnostic (identity or divergence
// detail) so upper layers can converge scattered log lines.
type RuntimeObservation struct {
	State   ObservationState
	Message string
}

// VerifiedRunning reports whether this observation alone proves the attempt
// can serve traffic. Route publication and access checks must rely on it.
func (o RuntimeObservation) VerifiedRunning() bool {
	return o.State == ObservationRunningVerified
}

// Terminal reports whether this observation proves the attempt is gone and
// will not come back: confirmed exit, or a persisted terminal failure.
func (o RuntimeObservation) Terminal() bool {
	return o.State == ObservationExitedConfirmed || o.State == ObservationTerminalFailed
}

// Sandbox is the runtime-owned projection of one Sandbox attempt. It carries
// only facts the runtime owns and observes; Fastlet-owned projections
// (Actions, accepted/applied generations, action binding statuses) are
// deliberately absent because Fastlet derives them from its own admission
// state, not from the runtime.
type Sandbox struct {
	// Config is the exact runtime identity and desired configuration this
	// attempt was created with, including the full SandboxIdentity fence.
	Config fastletapi.RuntimeSandboxConfig
	// Allocation holds the resources the runtime actually assigned, as
	// observed and persisted state separate from the desired config.
	Allocation fastletapi.RuntimeAllocation
	// Observation is the runtime's typed lifecycle verdict for this attempt.
	Observation RuntimeObservation

	// RecoveryRequired keeps an owned attempt fenced: unavailable without
	// being declared dead, and excluded from destructive cleanup until
	// reconciliation clears the fence.
	RecoveryRequired bool
	// BootRecoveryPending preserves the suspended route identity while boot
	// recovery is still in progress.
	BootRecoveryPending bool
	// Recovered marks a Sandbox reconstructed during same-Pod Fastlet
	// startup recovery so restore-skipping handlers do not re-execute.
	Recovered bool

	// ContainerID is the runtime-local identity of the running instance.
	ContainerID string
	// PID is the observed host process of the instance, if known.
	PID int
	// CreatedAt is the Unix timestamp used for orphan cleanup.
	CreatedAt int64
	// UserProcessStartedAt records when the user process became observable.
	UserProcessStartedAt time.Time
	// UserProcessStartSource records how the user process start was detected.
	UserProcessStartSource fastletapi.UserProcessStartSource
	// InfraServices and InfraDiagnostics are the runtime's observations of
	// the guest Infra endpoints and components; Fastlet stays responsible
	// for Infra readiness decisions.
	InfraServices    []infracontract.ServiceEndpoint
	InfraDiagnostics []infracontract.ComponentDiagnostic
}

// RetireOwner is Fastlet's callback for completing required Action retirement
// after a confirmed exit and before the runtime releases any resource. A
// failure must leave those resources intact so recovery can be retried.
type RetireOwner func(ctx context.Context, sandbox *Sandbox) error

// CreateHooks carries optional lifecycle callbacks attached to EnsureSandbox's
// context. Drivers must tolerate nil callbacks and fall back cleanly when no
// hooks are attached.
type CreateHooks struct {
	// OnNetworkAllocated is invoked synchronously by the runtime driver once
	// the Sandbox's private network slot is bound and its in-namespace data
	// plane is ready, before VMM or container startup finishes. Fastlet uses it
	// to overlap asynchronous Action Handler SetBinding with runtime startup.
	OnNetworkAllocated func(fastletapi.NetworkAllocation)
	// BeforeNetworkRelease is invoked by the runtime driver during EnsureSandbox
	// failure rollback before releasing the acquired network slot. Fastlet uses
	// it to drain any in-flight early SetBinding and send RemoveBinding before
	// the slot IP can be recycled to another Sandbox. Returning a non-nil error
	// keeps the network slot and durable record intact for retry cleanup.
	BeforeNetworkRelease func(ctx context.Context) error
}

type createHooksContextKey struct{}

// WithCreateHooks attaches optional CreateHooks to ctx for EnsureSandbox.
func WithCreateHooks(ctx context.Context, hooks CreateHooks) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, createHooksContextKey{}, hooks)
}

// CreateHooksFromContext returns any CreateHooks attached to ctx.
func CreateHooksFromContext(ctx context.Context) CreateHooks {
	if ctx == nil {
		return CreateHooks{}
	}
	hooks, _ := ctx.Value(createHooksContextKey{}).(CreateHooks)
	return hooks
}

// SandboxRuntime is the FSEP-0006 lifecycle boundary Fastlet drives for one
// backend. Single-instance operations address the full SandboxIdentity so
// retries and stale calls stay fenced; ListSandboxes is a scoped, read-only
// inventory whose completeness gates destructive reconciliation. Recover
// reconciles that inventory, preserves recovery fences, and hands Fastlet
// RetireOwner so Action retirement completes before resource release. Delete
// must verify the exact identity inside the backend's deletion boundary
// before any side effect.
type SandboxRuntime interface {
	EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*Sandbox, error)
	InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*Sandbox, error)
	DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error
	ListSandboxes(ctx context.Context) ([]*Sandbox, error)
	Recover(ctx context.Context, retireOwner RetireOwner) ([]*Sandbox, error)
}

// AccessProvider is the runtime-bound route eligibility check. It verifies
// the exact running attempt and its slot ownership; Fastlet still checks
// Infra readiness and owns route publication.
type AccessProvider interface {
	GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error)
}

// SnapshotCapability is the admission-checked snapshot extension a backend
// binds when it can serve the default snapshot contract. CheckSnapshot runs
// inside a CreateSnapshot request, before any task is registered: it checks
// the requested mode and kind against the actual instance, artifact backing,
// and node eligibility, and its rejection must leave the runtime untouched.
type SnapshotCapability interface {
	Snapshotter
	CheckSnapshot(ctx context.Context, input *SnapshotInput) error
}

// ProbeFunc is the independently wired startup and diagnostics probe. It is
// deliberately separate from SandboxRuntime: node checks run before recovery
// may release resources, and diagnostics keep their own readiness view.
type ProbeFunc func(ctx context.Context) CapabilityReport

// NodeCapabilities is the node-scoped view of what this backend and runtime
// profile can serve. It is instance- and request-independent: heartbeats
// derive from it alone, while per-request admission re-checks the actual
// instance through SnapshotCapability.CheckSnapshot.
type NodeCapabilities struct {
	// RootfsOnlySnapshots reports rootfs-only capture support.
	RootfsOnlySnapshots bool
	// NativeRootfsOnlySnapshots reports file-backed rootfs-only capture and
	// publication. It is only meaningful together with
	// RootfsOnlySnapshots and must not be advertised alone.
	NativeRootfsOnlySnapshots bool
	// RootfsBootCreate reports digest-pinned creates with admitted limits.
	RootfsBootCreate bool
	// PublishingLocalConsume reports local pinning of published artifacts
	// before remote upload completes, enabling Publishing local consumption
	// (FSEP-0007).
	PublishingLocalConsume bool
}

// HeartbeatTokens maps the node-scoped capability view onto the
// fastletapi.Capability* heartbeat tokens. The output is deterministic and
// never contains NativeRootfsOnlySnapshots without RootfsOnlySnapshots,
// matching the runtime capability derivation in internal/fastlet/sandbox.
func (n NodeCapabilities) HeartbeatTokens() []string {
	var tokens []string
	if n.RootfsOnlySnapshots {
		tokens = append(tokens, fastletapi.CapabilityRootfsOnlySnapshots)
		if n.NativeRootfsOnlySnapshots {
			tokens = append(tokens, fastletapi.CapabilityNativeRootfsOnlySnapshots)
		}
	}
	if n.PublishingLocalConsume {
		tokens = append(tokens, fastletapi.CapabilityPublishingLocalConsume)
	}
	if n.RootfsBootCreate {
		tokens = append(tokens, fastletapi.CapabilityRootfsBootCreate)
	}
	return tokens
}

// NodeRuntimeHealthChecker probes whether node-level runtime daemons (for
// example firecracker-runtime's agent/ublkd or a preStop drain marker) are
// available for admitting new unpinned Sandboxes.
type NodeRuntimeHealthChecker interface {
	CheckNodeRuntimeHealth(ctx context.Context) error
}

// Capabilities carries the backend's optional operations. Every field except
// Node is optional: a nil capability means the Fastlet rejects the
// corresponding request instead of attempting a partial fallback. Fastlet
// keeps live reconciliation and terminal-failure handling explicit here so
// neither is hidden inside the runtime lifecycle.
type Capabilities struct {
	Node                    NodeCapabilities
	Snapshots               SnapshotCapability
	SnapshotPublishRecovery SnapshotPublishRecoverer
	SnapshotPins            SnapshotPinObserver
	Cache                   ArtifactCache
	ImageDelivery           ImageDelivery
	CheckpointDelivery      CheckpointDelivery
	Access                  AccessProvider
	ResourceAdmission       ResourceAdmission
	LiveRecovery            RecoveryReconciler
	TerminalFailure         TerminalFailureHandler
	AsyncReaper             AsyncRuntimeReaper
	MemoryBalloon           MemoryBalloonController
	NodeRuntimeHealth       NodeRuntimeHealthChecker

	// PinBootSource protects local boot inputs from eviction across delivery
	// and EnsureSandbox. Each caller must release its pin on every exit.
	PinBootSource func(fastletapi.SandboxDesiredSpec) func()
}

// Backend is the configured runtime a Fastlet process assembles: the
// SandboxRuntime lifecycle plus its optional capabilities. Fastlet's
// SandboxManager consumes it for either runtime family, and assembly owns
// closing the concrete resources the backend opened.
type Backend struct {
	Runtime      SandboxRuntime
	Capabilities Capabilities
}

// ValidateSandboxProfile rejects an Ensure request that targets an existing
// Sandbox attempt with a drifted runtime profile, resource profile, Infra
// revision, or resolved limits. It applies the same comparison rules as
// ValidateProfile through the shared runtime-config comparison.
func ValidateSandboxProfile(existing *Sandbox, requested *fastletapi.RuntimeSandboxConfig) error {
	if existing == nil {
		return validateRuntimeConfig(nil, requested)
	}
	return validateRuntimeConfig(&existing.Config, requested)
}
