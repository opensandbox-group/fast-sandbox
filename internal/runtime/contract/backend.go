package contract

import (
	"context"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// SandboxRuntime manages the attempts belonging to one Fastlet.
type SandboxRuntime interface {
	EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*Sandbox, error)
	InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*Sandbox, error)
	DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error
	ListSandboxes(context.Context) ([]*Sandbox, error)
	Recover(context.Context, RetireOwner) ([]*Sandbox, error)
}

type RetireOwner = ResourceRecoveryOwnerRetirer

// CreateOwnerChecker detects a conflicting host owner before admission dispatches Action bindings.
type CreateOwnerChecker interface {
	CheckCreateOwner(context.Context, fastletapi.SandboxIdentity) error
}

type AccessProvider interface {
	GetAccessDescriptor(context.Context, fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error)
}

type SnapshotCapability interface {
	Snapshotter
	CheckSnapshot(context.Context, *SnapshotInput) error
}

type NodeCapabilities struct {
	RootfsOnlySnapshots       bool
	NativeRootfsOnlySnapshots bool
	RootfsBootCreate          bool
}

type Capabilities struct {
	CreateOwner        CreateOwnerChecker
	Node               NodeCapabilities
	Snapshots          SnapshotCapability
	Cache              ArtifactCache
	ImageDelivery      ImageDelivery
	CheckpointDelivery CheckpointDelivery
	Access             AccessProvider
	ResourceAdmission  ResourceAdmission
	LiveRecovery       RecoveryReconciler
	TerminalFailure    TerminalFailureHandler
	ProcessExit        ProcessExitObserver
}

type ProcessExitObserver interface {
	SandboxRuntimeExited(context.Context, fastletapi.SandboxIdentity) bool
}

type Backend struct {
	Runtime      SandboxRuntime
	Capabilities Capabilities
}

// NodeProbe is wired separately for startup, recovery readiness, and diagnostics.
type NodeProbe interface {
	ProbeCapabilities(context.Context) CapabilityReport
}

type RuntimeObservation string

const (
	RuntimeUnknown  RuntimeObservation = "Unknown"
	RuntimeStarting RuntimeObservation = "Starting"
	RuntimeRunning  RuntimeObservation = "Running"
	RuntimeExited   RuntimeObservation = "Exited"
	RuntimeFailed   RuntimeObservation = "Failed"
)

// IdentityOrder compares incarnation and placement counters within a Sandbox.
// Route generation has its own protocol and cannot authorize replacing a VM.
func IdentityOrder(a, b fastletapi.SandboxIdentity) int {
	if a.InstanceGeneration < b.InstanceGeneration || (a.InstanceGeneration == b.InstanceGeneration && a.AssignmentAttempt < b.AssignmentAttempt) {
		return -1
	}
	if a.InstanceGeneration > b.InstanceGeneration || a.AssignmentAttempt > b.AssignmentAttempt {
		return 1
	}
	return 0
}
