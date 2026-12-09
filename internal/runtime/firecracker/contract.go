package firecracker

import runtimecontract "fast-sandbox/internal/runtime/contract"

type (
	SandboxMetadata      = runtimecontract.Metadata
	CapabilityReport     = runtimecontract.CapabilityReport
	RuntimeArtifactCache = runtimecontract.ArtifactCache
)

var (
	ErrInvalidConfig         = runtimecontract.ErrInvalidConfig
	ErrNetworkUnavailable    = runtimecontract.ErrNetworkUnavailable
	ErrSandboxNotFound       = runtimecontract.ErrSandboxNotFound
	ErrRuntimeNotInitialized = runtimecontract.ErrRuntimeNotInitialized
	ErrInfraUnavailable      = runtimecontract.ErrInfraUnavailable
	ErrIncompatibleArtifact  = runtimecontract.ErrIncompatibleArtifact
)
