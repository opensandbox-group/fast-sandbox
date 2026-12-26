package factory

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/klog/v2"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/runtime/containerd"
	firecrackerdriver "fast-sandbox/internal/runtime/firecracker"
)

const (
	reasonRuntimeDriverUnsupported = "RuntimeDriverUnsupported"
	reasonAgentUnavailable         = "AgentUnavailable"
	reasonOCIRuntimeUnavailable    = "OCIRuntimeUnavailable"
	reasonRuntimeDraining          = "RuntimeDraining"
)

type backendOpener func(context.Context, BackendConfig) (AssembledBackend, error)

type Factory struct {
	catalog     *runtimecatalog.Catalog
	prober      CapabilityProber
	openBackend backendOpener
}

func New(catalog *runtimecatalog.Catalog, prober CapabilityProber) *Factory {
	if catalog == nil {
		catalog = runtimecatalog.Builtin()
	}
	if prober == nil {
		prober = NewHostCapabilityProber()
	}
	return &Factory{
		catalog:     catalog,
		prober:      prober,
		openBackend: openBackendByDriver,
	}
}

// OpenBackend probes host prerequisites, opens the backend matching
// cfg.Profile.Driver, and verifies its runtime readiness probe. Any failure
// after opening releases the backend's concrete resources before returning.
func (f *Factory) OpenBackend(ctx context.Context, cfg BackendConfig) (AssembledBackend, CapabilityReport, error) {
	report := f.prober.Probe(ctx, cfg.Profile, cfg.SocketPath)
	if report.State == runtimecatalog.CapabilityUnsupported || report.State == runtimecatalog.CapabilityDegraded {
		if report.Reason == reasonRuntimeDriverUnsupported {
			return AssembledBackend{}, report, fmt.Errorf("%w: %s: %s", ErrUnsupportedRuntime, report.Reason, report.Message)
		}
		return AssembledBackend{}, report, fmt.Errorf("%w: %s: %s", ErrRuntimeCapabilityUnavailable, report.Reason, report.Message)
	}

	opener := f.openBackend
	if opener == nil {
		opener = openBackendByDriver
	}
	assembled, err := opener(ctx, cfg)
	if err != nil {
		if errors.Is(err, ErrUnsupportedRuntime) {
			report.State = runtimecatalog.CapabilityUnsupported
			report.Reason = reasonRuntimeDriverUnsupported
			report.Message = err.Error()
			return AssembledBackend{}, report, err
		}
		report.State = runtimecatalog.CapabilityDegraded
		report.Reason = "RuntimeBackendOpenFailed"
		report.Message = err.Error()
		return AssembledBackend{}, report, fmt.Errorf("%w: %w", ErrRuntimeCapabilityUnavailable, err)
	}

	if assembled.Backend.Runtime == nil {
		runtimeErr := fmt.Errorf("%w: RuntimeBackendMissing: assembled runtime backend provides no SandboxRuntime", ErrRuntimeCapabilityUnavailable)
		report.State = runtimecatalog.CapabilityDegraded
		report.Reason = "RuntimeBackendMissing"
		report.Message = "assembled runtime backend provides no SandboxRuntime"
		return AssembledBackend{}, report, joinCloseError(runtimeErr, assembled.Close)
	}
	if assembled.Probe == nil {
		probeErr := fmt.Errorf("%w: RuntimeProbeMissing: assembled runtime backend provides no readiness probe", ErrRuntimeCapabilityUnavailable)
		report.State = runtimecatalog.CapabilityDegraded
		report.Reason = "RuntimeProbeMissing"
		report.Message = "assembled runtime backend provides no readiness probe"
		return AssembledBackend{}, report, joinCloseError(probeErr, assembled.Close)
	}
	report = assembled.Probe(ctx)
	if !report.Ready() {
		// Transient node runtime-agent/ublkd restarts and preStop drains are
		// handled by Fastlet's recovery loop and surfaced through
		// RuntimeDiagnostics; exiting here would crash-loop Fastlet whenever
		// the runtime DaemonSet rolls.
		if report.State == runtimecatalog.CapabilityDegraded &&
			(report.Reason == reasonAgentUnavailable || report.Reason == reasonOCIRuntimeUnavailable || report.Reason == reasonRuntimeDraining) {
			klog.FromContext(ctx).Info("runtime backend assembled while node runtime is unavailable; readiness remains gated by recovery",
				"runtime", cfg.Profile.Name, "profileHash", cfg.Profile.ProfileHash,
				"reason", report.Reason, "message", report.Message)
			return assembled, report, nil
		}
		probeErr := fmt.Errorf("%w: %s: %s", ErrRuntimeCapabilityUnavailable, report.Reason, report.Message)
		return AssembledBackend{}, report, joinCloseError(probeErr, assembled.Close)
	}
	return assembled, report, nil
}

func joinCloseError(baseErr error, closeFn func() error) error {
	if closeFn == nil {
		return baseErr
	}
	if closeErr := closeFn(); closeErr != nil {
		return errors.Join(baseErr, fmt.Errorf("close runtime backend: %w", closeErr))
	}
	return baseErr
}

func openBackendByDriver(ctx context.Context, cfg BackendConfig) (AssembledBackend, error) {
	switch cfg.Profile.Driver {
	case runtimecatalog.DriverKindContainerd:
		if cfg.RuntimeCgroups != nil || cfg.BoundedRootfsBoot {
			return AssembledBackend{}, fmt.Errorf("%w: containerd backend cannot enforce bounded Firecracker cgroup or rootfs boot contract", ErrUnsupportedRuntime)
		}
		assembled, err := containerd.OpenBackend(ctx, containerd.BackendConfig{
			Profile:          cfg.Profile,
			SocketPath:       cfg.SocketPath,
			FastletPodName:   cfg.FastletPodName,
			FastletPodUID:    cfg.FastletPodUID,
			FastletNamespace: cfg.FastletNamespace,
			PodCgroup:        cfg.PodCgroup,
			NetworkManager:   cfg.NetworkManager,
			InfraManager:     cfg.InfraManager,
			RegistryProvider: cfg.RegistryProvider,
			NodeCleanup:      cfg.NodeCleanup,
			OwnerAnchorRoot:  cfg.OwnerAnchorRoot,
			GPU:              cfg.GPU,
		})
		if err != nil {
			return AssembledBackend{}, err
		}
		return AssembledBackend{
			Backend: assembled.Backend,
			Probe:   assembled.Probe,
			Close:   assembled.Close,
		}, nil
	case runtimecatalog.DriverKindFirecracker:
		if cfg.GPU != nil && cfg.GPU.Profile.GPUs > 0 {
			return AssembledBackend{}, fmt.Errorf("%w: GPU allocation requires the container runtime", ErrUnsupportedRuntime)
		}
		assembled, err := firecrackerdriver.OpenBackend(ctx, firecrackerdriver.BackendConfig{
			Profile:           cfg.Profile,
			FastletPodUID:     cfg.FastletPodUID,
			FastletNamespace:  cfg.FastletNamespace,
			NetworkManager:    cfg.NetworkManager,
			InfraManager:      cfg.InfraManager,
			RuntimeCgroups:    cfg.RuntimeCgroups,
			RegistryProvider:  cfg.RegistryProvider,
			NodeCleanup:       cfg.NodeCleanup,
			StateMover:        cfg.StateMover,
			AgentSocket:       cfg.AgentSocket,
			BoundedRootfsBoot: cfg.BoundedRootfsBoot,
			VolumeDriver:      cfg.VolumeDriver,
		})
		if err != nil {
			return AssembledBackend{}, err
		}
		return AssembledBackend{
			Backend: assembled.Backend,
			Probe:   assembled.Probe,
			Close:   assembled.Close,
		}, nil
	default:
		return AssembledBackend{}, fmt.Errorf("%w: driver kind %q", ErrUnsupportedRuntime, cfg.Profile.Driver)
	}
}
