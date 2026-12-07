package factory

import runtimecontract "fast-sandbox/internal/runtime/contract"

type CapabilityReport = runtimecontract.CapabilityReport
type CapabilityProber = runtimecontract.CapabilityProber
type NodeDriver = runtimecontract.NodeDriver

var (
	ErrUnsupportedRuntime           = runtimecontract.ErrUnsupportedRuntime
	ErrRuntimeCapabilityUnavailable = runtimecontract.ErrRuntimeCapabilityUnavailable
)
