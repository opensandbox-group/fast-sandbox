package containerd

import (
	"errors"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type SandboxMetadata = runtimecontract.Metadata
type RuntimeConfig = runtimecontract.Config
type CapabilityReport = runtimecontract.CapabilityReport

var (
	ErrSandboxNotFound        = runtimecontract.ErrSandboxNotFound
	ErrRuntimeNotInitialized  = runtimecontract.ErrRuntimeNotInitialized
	ErrNetworkUnavailable     = runtimecontract.ErrNetworkUnavailable
	ErrSandboxProfileMismatch = runtimecontract.ErrSandboxProfileMismatch
	// ErrIdentityMismatch reports an operation whose SandboxIdentity does not
	// match the live runtime attempt, its durable owner anchor, or its bound
	// network slot owner. It must never be answered by touching resources.
	ErrIdentityMismatch = errors.New("sandbox identity does not match durable runtime")
)
