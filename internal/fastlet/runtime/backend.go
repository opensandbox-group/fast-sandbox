package runtime

import (
	"context"
	"time"

	dataplane "fast-sandbox/internal/dataplane/contract"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// RuntimeState distinguishes an unknown observation from a confirmed exit.
type RuntimeState string

const (
	RuntimeUnknown  RuntimeState = "unknown"
	RuntimeStarting RuntimeState = "starting"
	RuntimeRunning  RuntimeState = "running"
	RuntimeExited   RuntimeState = "exited"
	RuntimeFailed   RuntimeState = "failed"
)

// Sandbox describes runtime-owned facts. Fastlet projects these into admission, Actions, and routing state.
type Sandbox struct {
	Config                 fastletapi.RuntimeSandboxConfig
	Allocation             fastletapi.RuntimeAllocation
	State                  RuntimeState
	RecoveryRequired       bool // A live or unverified attempt remains fenced for reconciliation.
	BootRecoveryPending    bool // During boot recovery, Fastlet preserves the route identity in a suspended state.
	Recovered              bool
	RuntimeMessage         string
	CreatedAt              int64 // Unix seconds, as reported in Fastlet observations.
	UserProcessStartedAt   time.Time
	UserProcessStartSource fastletapi.UserProcessStartSource
	InfraServices          []infracontract.ServiceEndpoint
	InfraDiagnostics       []infracontract.ComponentDiagnostic
}

// RetireOwner lets Fastlet acknowledge Action retirement after exit and before resource release.
type RetireOwner func(ctx context.Context, sandbox *Sandbox) error

// SandboxRuntime is the SandboxManager contract. Instance operations use the complete attempt identity.
type SandboxRuntime interface {
	// EnsureSandbox may replace an earlier attempt only after its owner and cleanup are verified.
	EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*Sandbox, error)
	// InspectSandbox reports unknown state when process exit cannot be established.
	InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*Sandbox, error)
	// DeleteSandbox requires evidence for the exact owner even after the runtime object disappears.
	DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error
	// ListSandboxes returns an error for an incomplete inventory, which cannot authorize resource release.
	ListSandboxes(ctx context.Context) ([]*Sandbox, error)
	// Recover returns reconciled inventory. It keeps uncertain attempts fenced and retains their records and resources.
	Recover(ctx context.Context, retireOwner RetireOwner) ([]*Sandbox, error)
}

// AccessProvider checks runtime eligibility and resource ownership before handing Fastlet a route target.
type AccessProvider interface {
	GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error)
}

// SnapshotCapability validates the requested mode, artifact backing, and node profile before snapshot side effects.
type SnapshotCapability interface {
	runtimecontract.Snapshotter
	CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error
}

// Capabilities collects backend operations. Fastlet uses node and profile eligibility to advertise them in heartbeats.
type Capabilities struct {
	Snapshots          SnapshotCapability
	Cache              runtimecontract.ArtifactCache
	ImageDelivery      runtimecontract.ImageDelivery
	CheckpointDelivery runtimecontract.CheckpointDelivery
	Access             AccessProvider
	ResourceAdmission  runtimecontract.ResourceAdmission
	LiveRecovery       runtimecontract.RecoveryReconciler
	TerminalFailure    runtimecontract.TerminalFailureHandler
}

// Backend carries the configured runtime and optional operations for SandboxManager.
type Backend struct {
	Runtime      SandboxRuntime
	Capabilities Capabilities
}
