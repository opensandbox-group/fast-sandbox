package factory

import (
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type CapabilityReport = runtimecontract.CapabilityReport
type CapabilityProber = runtimecontract.CapabilityProber

// BackendConfig carries every runtime-backend dependency at construction time
// so OpenBackend can assemble containerd or Firecracker DirectVM without
// post-construction setters.
type BackendConfig struct {
	Profile           runtimecatalog.RuntimeProfile
	SocketPath        string
	FastletPodName    string
	FastletPodUID     string
	FastletNamespace  string
	PodCgroup         *podcgroup.Layout
	RuntimeCgroups    *podcgroup.RuntimeManager
	NetworkManager    *fastletnetwork.Manager
	InfraManager      *fastletinfra.Manager
	RegistryProvider  registryconfig.Provider
	NodeCleanup       nodecleanup.RuntimeProcessCleaner
	StateMover        runtimecontract.StateMover
	AgentSocket       string
	BoundedRootfsBoot bool
	OwnerAnchorRoot   string
}

// AssembledBackend holds the configured FSEP-0006 backend together with its
// independently wired readiness probe and single-owner Close callback.
type AssembledBackend struct {
	Backend runtimecontract.Backend
	Probe   runtimecontract.ProbeFunc
	// NodeCordonProbe reports the node's cordon state (spec.unschedulable)
	// as observed by the runtime-agent, plus whether it was observed at all.
	// Nil when the backend cannot observe the Node (local mode, or a runtime
	// without an agent); the Fastlet then keeps its historical admission.
	NodeCordonProbe func() (cordoned, observed bool)
	Close           func() error
}

var (
	ErrUnsupportedRuntime           = runtimecontract.ErrUnsupportedRuntime
	ErrRuntimeCapabilityUnavailable = runtimecontract.ErrRuntimeCapabilityUnavailable
)
