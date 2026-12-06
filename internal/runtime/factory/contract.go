package factory

import runtimecontract "fast-sandbox/internal/runtime/contract"

type CapabilityReport = runtimecontract.CapabilityReport
type CapabilityProber = runtimecontract.CapabilityProber

var (
	ErrUnsupportedRuntime           = runtimecontract.ErrUnsupportedRuntime
	ErrRuntimeCapabilityUnavailable = runtimecontract.ErrRuntimeCapabilityUnavailable
)
