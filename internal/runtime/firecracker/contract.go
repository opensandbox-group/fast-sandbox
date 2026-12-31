package firecracker

import runtimecontract "fast-sandbox/internal/runtime/contract"

type CapabilityReport = runtimecontract.CapabilityReport

var (
	ErrInvalidConfig         = runtimecontract.ErrInvalidConfig
	ErrNetworkUnavailable    = runtimecontract.ErrNetworkUnavailable
	ErrSandboxNotFound       = runtimecontract.ErrSandboxNotFound
	ErrRuntimeNotInitialized = runtimecontract.ErrRuntimeNotInitialized
	ErrInfraUnavailable      = runtimecontract.ErrInfraUnavailable
	ErrIncompatibleArtifact  = runtimecontract.ErrIncompatibleArtifact
)
