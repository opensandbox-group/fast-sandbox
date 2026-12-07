package sandbox

import (
	"slices"
	"time"

	dataplane "fast-sandbox/internal/dataplane/contract"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type ManagedSandbox struct {
	Observation runtimecontract.RuntimeObservation
	// RecoveryRequired keeps a live runtime unavailable without declaring it
	// dead or allowing destructive cleanup. Reconciliation must clear the fence.
	RecoveryRequired    bool
	BootRecoveryPending bool
	CaptureOperation    string
	// Recovered marks a Sandbox reconstructed during Fastlet startup recovery
	// (in-place daemon restart) so one-shot exec handlers with SkipOnRestore do
	// not re-execute.
	Recovered bool
	// ActionTerminalFailed records that terminal failure cleanup was triggered
	// by an Action Handler FailSandbox policy (as opposed to an unexpected VMM
	// or container exit), so CreateSandbox only returns ErrorActionFailed for
	// true action failures.
	ActionTerminalFailed   bool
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

type SandboxMetadata = ManagedSandbox

func managedSandbox(snapshot *runtimecontract.RuntimeSnapshot) *ManagedSandbox {
	if snapshot == nil {
		return nil
	}
	result := &ManagedSandbox{
		Observation: snapshot.Observation, CaptureOperation: snapshot.CaptureOperation,
		RecoveryRequired:       snapshot.RecoveryRequired,
		BootRecoveryPending:    snapshot.BootRecoveryPending,
		Recovered:              snapshot.Recovered,
		Config:                 snapshot.Config,
		Allocation:             snapshot.Allocation,
		ContainerID:            snapshot.ContainerID,
		PID:                    snapshot.PID,
		Phase:                  snapshot.Phase,
		RuntimeMessage:         snapshot.RuntimeMessage,
		CreatedAt:              snapshot.CreatedAt,
		UserProcessStartedAt:   snapshot.UserProcessStartedAt,
		UserProcessStartSource: snapshot.UserProcessStartSource,
		InfraServices:          slices.Clone(snapshot.InfraServices),
		InfraDiagnostics:       slices.Clone(snapshot.InfraDiagnostics),
	}
	result.Config.Desired = snapshot.Config.Desired.DeepCopy()
	return result
}

type RuntimeArtifactCache = runtimecontract.ArtifactCache
type RuntimeResourceRecoverer = runtimecontract.ResourceRecoverer
type RuntimeResourceAdmission = runtimecontract.ResourceAdmission
type RuntimeTerminalFailureHandler = runtimecontract.TerminalFailureHandler
type AccessDescriptorProvider = runtimecontract.AccessDescriptorProvider
type CapabilityReport = runtimecontract.CapabilityReport
type RoutePublication = dataplane.RoutePublication
type RoutePublisher = dataplane.RoutePublisher
type ImageDelivery = runtimecontract.ImageDelivery
type ImageDeliveryStatus = runtimecontract.ImageDeliveryStatus
type CheckpointDelivery = runtimecontract.CheckpointDelivery
type RuntimeSnapshotter = runtimecontract.Snapshotter
type SnapshotResult = runtimecontract.SnapshotResult
type SnapshotPublishingInfo = runtimecontract.SnapshotPublishingInfo
type RuntimeSnapshotInput = runtimecontract.SnapshotInput

const (
	ImageDelivering = runtimecontract.ImageDelivering
	ImageDelivered  = runtimecontract.ImageDelivered
)

var (
	ErrUnsupportedRuntime       = runtimecontract.ErrUnsupportedRuntime
	ErrSandboxNotFound          = runtimecontract.ErrSandboxNotFound
	ErrRuntimeNotInitialized    = runtimecontract.ErrRuntimeNotInitialized
	ErrNetworkUnavailable       = runtimecontract.ErrNetworkUnavailable
	ErrInfraUnavailable         = runtimecontract.ErrInfraUnavailable
	ErrIncompatibleArtifact     = runtimecontract.ErrIncompatibleArtifact
	ErrSandboxProfileMismatch   = runtimecontract.ErrSandboxProfileMismatch
	ErrInvalidConfig            = runtimecontract.ErrInvalidConfig
	ErrImageNotReady            = runtimecontract.ErrImageNotReady
	ErrSnapshotUnsupported      = runtimecontract.ErrSnapshotUnsupported
	ErrInsufficientStorage      = runtimecontract.ErrInsufficientStorage
	ErrLocalArtifactUnavailable = runtimecontract.ErrLocalArtifactUnavailable
)
