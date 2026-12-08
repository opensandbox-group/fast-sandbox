package sandbox

import (
	dataplane "fast-sandbox/internal/dataplane/contract"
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
