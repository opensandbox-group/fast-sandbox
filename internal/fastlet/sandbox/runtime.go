package sandbox

import (
	dataplane "fast-sandbox/internal/dataplane/contract"
	infracontract "fast-sandbox/internal/infra/contract"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type SandboxMetadata = runtimecontract.Metadata
type RuntimeDriver = runtimecontract.Driver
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
type SnapshotChecker = runtimecontract.SnapshotChecker
type RootfsBootCreateCapability = runtimecontract.RootfsBootCreateCapability
type SnapshotResult = runtimecontract.SnapshotResult
type SnapshotPublishingInfo = runtimecontract.SnapshotPublishingInfo
type RuntimeSnapshotInput = runtimecontract.SnapshotInput
type RecoveredPublishingTask = runtimecontract.RecoveredPublishingTask
type SnapshotPublishRecoverer = runtimecontract.SnapshotPublishRecoverer
type SnapshotPinObserver = runtimecontract.SnapshotPinObserver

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

// recordFromRuntimeSandbox projects a runtime-owned Sandbox into
// SandboxManager's internal managed record. Fastlet-owned Action and
// generation fields start empty and are populated by admission or
// reconciliation.
func recordFromRuntimeSandbox(sb *runtimecontract.Sandbox) *SandboxMetadata {
	if sb == nil {
		return nil
	}
	record := &SandboxMetadata{
		Config:                 sb.Config,
		Allocation:             sb.Allocation,
		Phase:                  phaseFromRuntimeObservation(sb.Observation.State),
		RuntimeMessage:         sb.Observation.Message,
		RecoveryRequired:       sb.RecoveryRequired,
		BootRecoveryPending:    sb.BootRecoveryPending,
		Recovered:              sb.Recovered,
		ContainerID:            sb.ContainerID,
		PID:                    sb.PID,
		CreatedAt:              sb.CreatedAt,
		UserProcessStartedAt:   sb.UserProcessStartedAt,
		UserProcessStartSource: sb.UserProcessStartSource,
	}
	if len(sb.InfraServices) > 0 {
		record.InfraServices = append([]infracontract.ServiceEndpoint(nil), sb.InfraServices...)
	}
	if len(sb.InfraDiagnostics) > 0 {
		record.InfraDiagnostics = append([]infracontract.ComponentDiagnostic(nil), sb.InfraDiagnostics...)
	}
	return record
}

func phaseFromRuntimeObservation(state runtimecontract.ObservationState) string {
	switch state {
	case runtimecontract.ObservationRunningVerified:
		return sandboxStateRunning
	case runtimecontract.ObservationStarting:
		return sandboxStateCreating
	case runtimecontract.ObservationTerminalFailed:
		return sandboxStateRuntimeFailed
	case runtimecontract.ObservationExitedConfirmed:
		return "stopped"
	default:
		return sandboxStateUnknown
	}
}
