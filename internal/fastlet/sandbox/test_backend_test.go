package sandbox

import (
	"context"
	"os"
	"strconv"
	"strings"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	infracontract "fast-sandbox/internal/infra/contract"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type testNodeCapabilitiesProvider interface {
	testNodeCapabilities(cfg SandboxManagerConfig) runtimecontract.NodeCapabilities
}

type testProbeProvider interface {
	ProbeCapabilities(context.Context) CapabilityReport
}

func newTestSandboxManager(rt runtimecontract.SandboxRuntime) *SandboxManager {
	manager, _ := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{Capacity: capacityFromEnvironment()})
	return manager
}

func capacityFromEnvironment() int {
	capVal := 5
	if capStr := os.Getenv("FASTLET_CAPACITY"); capStr != "" {
		if v, err := strconv.Atoi(capStr); err == nil && v > 0 {
			capVal = v
		}
	}
	return capVal
}

func newTestSandboxManagerWithConfig(rt runtimecontract.SandboxRuntime, cfg SandboxManagerConfig) (*SandboxManager, error) {
	if rt == nil {
		return nil, ErrRuntimeNotInitialized
	}
	backend, probe := testBackendFor(rt, cfg)
	return NewSandboxManagerWithBackend(backend, probe, cfg)
}

func testBackendFor(rt runtimecontract.SandboxRuntime, cfg SandboxManagerConfig) (runtimecontract.Backend, runtimecontract.ProbeFunc) {
	var caps runtimecontract.Capabilities
	if provider, ok := rt.(testNodeCapabilitiesProvider); ok {
		caps.Node = provider.testNodeCapabilities(cfg)
	}
	if snapshotter, ok := rt.(runtimecontract.SnapshotCapability); ok {
		caps.Snapshots = snapshotter
	}
	if recoverer, ok := rt.(SnapshotPublishRecoverer); ok {
		caps.SnapshotPublishRecovery = recoverer
	}
	if observer, ok := rt.(SnapshotPinObserver); ok {
		caps.SnapshotPins = observer
	}
	if cache, ok := rt.(RuntimeArtifactCache); ok {
		caps.Cache = cache
	}
	if delivery, ok := rt.(ImageDelivery); ok {
		caps.ImageDelivery = delivery
	}
	if delivery, ok := rt.(CheckpointDelivery); ok {
		caps.CheckpointDelivery = delivery
	}
	if access, ok := rt.(runtimecontract.AccessProvider); ok {
		caps.Access = access
	}
	if admission, ok := rt.(RuntimeResourceAdmission); ok {
		caps.ResourceAdmission = admission
	}
	if reconciler, ok := rt.(runtimecontract.RecoveryReconciler); ok {
		caps.LiveRecovery = reconciler
	}
	if handler, ok := rt.(RuntimeTerminalFailureHandler); ok {
		caps.TerminalFailure = handler
	}
	if reaper, ok := rt.(runtimecontract.AsyncRuntimeReaper); ok {
		caps.AsyncReaper = reaper
	}

	probe := func(context.Context) CapabilityReport {
		return CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestRuntimeReady"}
	}
	if prober, ok := rt.(testProbeProvider); ok {
		probe = prober.ProbeCapabilities
	}

	return runtimecontract.Backend{
		Runtime:      rt,
		Capabilities: caps,
	}, probe
}

func sandboxFromTestMetadata(meta *SandboxMetadata) *runtimecontract.Sandbox {
	if meta == nil {
		return nil
	}
	sb := &runtimecontract.Sandbox{
		Config:                 meta.Config,
		Allocation:             meta.Allocation,
		Observation:            observationFromTestMetadata(meta),
		RecoveryRequired:       meta.RecoveryRequired,
		BootRecoveryPending:    meta.BootRecoveryPending,
		Recovered:              meta.Recovered,
		ContainerID:            meta.ContainerID,
		PID:                    meta.PID,
		CreatedAt:              meta.CreatedAt,
		UserProcessStartedAt:   meta.UserProcessStartedAt,
		UserProcessStartSource: meta.UserProcessStartSource,
	}
	if len(meta.InfraServices) > 0 {
		sb.InfraServices = append([]infracontract.ServiceEndpoint(nil), meta.InfraServices...)
	}
	if len(meta.InfraDiagnostics) > 0 {
		sb.InfraDiagnostics = append([]infracontract.ComponentDiagnostic(nil), meta.InfraDiagnostics...)
	}
	return sb
}

func observationFromTestMetadata(meta *SandboxMetadata) runtimecontract.RuntimeObservation {
	phase := strings.TrimSpace(meta.Phase)
	message := meta.RuntimeMessage
	if message == "" {
		message = phase
	}
	switch {
	case phase == sandboxStateRuntimeFailed:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationTerminalFailed,
			Message: meta.RuntimeMessage,
		}
	case strings.EqualFold(phase, "stopped"):
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationExitedConfirmed,
			Message: message,
		}
	case strings.EqualFold(phase, "running") || strings.EqualFold(phase, "created"):
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationRunningVerified,
			Message: message,
		}
	case phase == sandboxStateCreating:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationStarting,
			Message: message,
		}
	default:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: message,
		}
	}
}
