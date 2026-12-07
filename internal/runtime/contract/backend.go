package contract

import (
	"context"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type SandboxInstanceRef = fastletapi.SandboxInstanceRef

type SandboxSpec struct {
	Instance SandboxInstanceRef
	// BindingRouteGeneration retains the Actions fence from admission across restarts.
	BindingRouteGeneration int64
	ActionsAPIVersion      string
	Desired                fastletapi.SandboxDesiredSpec
	Limits                 fastletapi.SandboxRuntimeLimits
	CPURequest             string
	RequestID              string
}

func SpecFromInput(input *fastletapi.EnsureSandboxInput) SandboxSpec {
	if input == nil {
		return SandboxSpec{}
	}
	config := input.Sandbox
	return SandboxSpec{Instance: config.Identity.InstanceRef(), BindingRouteGeneration: config.Identity.RouteGeneration,
		ActionsAPIVersion: config.ActionsAPIVersion, Desired: config.Desired, Limits: config.Limits,
		CPURequest: config.CPURequest, RequestID: input.RequestID}
}

func (s SandboxSpec) Config() fastletapi.RuntimeSandboxConfig {
	return fastletapi.RuntimeSandboxConfig{Identity: s.Instance.Identity(s.BindingRouteGeneration), ActionsAPIVersion: s.ActionsAPIVersion,
		Desired: s.Desired, Limits: s.Limits, CPURequest: s.CPURequest}
}

// SandboxRuntime manages the attempts belonging to one Fastlet.
type SandboxRuntime interface {
	CreateOwnerChecker
	AccessProvider
	EnsureSandbox(context.Context, SandboxSpec) (*RuntimeSnapshot, error)
	InspectSandbox(context.Context, SandboxInstanceRef) (*RuntimeSnapshot, error)
	DeleteSandbox(context.Context, SandboxInstanceRef) error
	ListSandboxes(context.Context) (Inventory, error)
	Recover(ctx context.Context, retire RetireActionBindings) (Inventory, error)
}

// Inventory is complete only when all durable records and runtime objects were inspected.
// A partial inventory cannot authorize reclaiming resources absent from the list.
type Inventory struct {
	Sandboxes []*RuntimeSnapshot
	Complete  bool
}

// CreateOwnerChecker detects a conflicting host owner before admission dispatches Action bindings.
type CreateOwnerChecker interface {
	CheckCreateOwner(context.Context, SandboxInstanceRef) error
}

type AccessProvider interface {
	GetAccessDescriptor(context.Context, SandboxInstanceRef) (dataplane.AccessDescriptor, error)
}

type SnapshotCapability interface {
	Snapshotter
	CheckSnapshot(context.Context, *SnapshotInput) error
}

type NodeCapabilities struct {
	RootfsOnlySnapshots       bool
	NativeRootfsOnlySnapshots bool
	RootfsBootCreate          bool
	PublishingLocalConsume    bool
}

type Capabilities struct {
	Node               NodeCapabilities
	Snapshots          SnapshotCapability
	Cache              ArtifactCache
	ImageDelivery      ImageDelivery
	CheckpointDelivery CheckpointDelivery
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

// SameSandboxInstance compares runtime ownership independently of route generation.
func SameSandboxInstance(a, b fastletapi.SandboxIdentity) bool {
	return a.InstanceRef() == b.InstanceRef()
}
