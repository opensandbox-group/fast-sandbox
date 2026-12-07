package factory

import (
	"context"
	"errors"
	"fmt"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/registryconfig"
	"fast-sandbox/internal/runtime/containerd"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	firecrackerdriver "fast-sandbox/internal/runtime/firecracker"
)

// OpenedRuntime is the startup-only handle used to bind node-local dependencies.
type OpenedRuntime interface {
	runtimecontract.NodeProbe
	Backend() runtimecontract.Backend
	Close() error
}

type Factory struct {
	catalog *runtimecatalog.Catalog
	prober  CapabilityProber
}

func New(catalog *runtimecatalog.Catalog, prober CapabilityProber) *Factory {
	if catalog == nil {
		catalog = runtimecatalog.Builtin()
	}
	if prober == nil {
		prober = NewHostCapabilityProber()
	}
	return &Factory{catalog: catalog, prober: prober}
}

// OpenProfile constructs a driver from the immutable runtime plan delivered
// to Fastlet. It deliberately does not resolve the built-in catalog again.
func (f *Factory) OpenProfile(ctx context.Context, profile runtimecatalog.RuntimeProfile, options OpenOptions) (OpenedRuntime, CapabilityReport, error) {
	report := f.prober.Probe(ctx, profile, options.ContainerdSocket)
	if report.State == runtimecatalog.CapabilityUnsupported || report.State == runtimecatalog.CapabilityDegraded {
		return nil, report, fmt.Errorf("%w: %s: %s", ErrRuntimeCapabilityUnavailable, report.Reason, report.Message)
	}

	driver, err := openBackend(ctx, profile, options)
	if err != nil {
		report.State = runtimecatalog.CapabilityDegraded
		report.Reason = "RuntimeDriverInitializeFailed"
		if errors.Is(err, ErrUnsupportedRuntime) {
			report.State = runtimecatalog.CapabilityUnsupported
			report.Reason = "RuntimeDriverUnsupported"
			return nil, report, err
		}
		return nil, report, fmt.Errorf("%w: %w", ErrRuntimeCapabilityUnavailable, err)
	}
	report = driver.ProbeCapabilities(ctx)
	if !report.Ready() {
		_ = driver.Close()
		return nil, report, fmt.Errorf("%w: %s: %s", ErrRuntimeCapabilityUnavailable, report.Reason, report.Message)
	}
	return driver, report, nil
}

type OpenOptions struct {
	Namespace                string
	ContainerdSocket         string
	FastletPodUID            string
	PodName                  string
	ContainerdOwnerStateRoot string
	AgentSocket              string
	Network                  *network.Manager
	Infra                    *infra.Manager
	RuntimeCgroups           *podcgroup.RuntimeManager
	Registry                 registryconfig.Provider
	NodeCleanup              nodecleanup.RuntimeProcessCleaner
	StateMover               runtimecontract.StateMover
}

func openBackend(ctx context.Context, profile runtimecatalog.RuntimeProfile, options OpenOptions) (OpenedRuntime, error) {
	switch profile.Driver {
	case runtimecatalog.DriverKindContainerd:
		if err := validateDependencies(profile, options); err != nil {
			return nil, err
		}
		driver, err := containerd.Open(ctx, profile, containerd.OpenOptions{Namespace: options.Namespace, SocketPath: options.ContainerdSocket, PodName: options.PodName, PodUID: options.FastletPodUID, OwnerStateRoot: options.ContainerdOwnerStateRoot})
		if err != nil {
			return nil, err
		}
		driver.SetInfraManager(options.Infra)
		driver.SetNetworkManager(options.Network)
		driver.SetNodeCleanupClient(options.NodeCleanup)
		driver.SetRegistryProvider(options.Registry)
		return driver, nil
	case runtimecatalog.DriverKindFirecracker:
		if err := validateDependencies(profile, options); err != nil {
			return nil, err
		}
		if options.Network == nil {
			return nil, fmt.Errorf("%w: Firecracker requires a network manager", runtimecontract.ErrInvalidConfig)
		}
		driver, err := firecrackerdriver.Open(ctx, profile, options.Namespace)
		if err != nil {
			return nil, err
		}
		driver.SetInfraManager(options.Infra)
		driver.SetNetworkManager(options.Network)
		driver.SetNodeCleanupClient(options.NodeCleanup)
		driver.SetFastletPodUID(options.FastletPodUID)
		driver.SetAgentSocket(options.AgentSocket)
		driver.SetRegistryProvider(options.Registry)
		driver.SetStateMover(options.StateMover)
		if options.RuntimeCgroups != nil {
			if err := driver.SetRuntimeCgroupManager(options.RuntimeCgroups); err != nil {
				return nil, errors.Join(err, driver.Close())
			}
		}
		return driver.OpenedRuntime(), nil
	default:
		return nil, fmt.Errorf("%w: driver kind %q", ErrUnsupportedRuntime, profile.Driver)
	}
}

func validateDependencies(profile runtimecatalog.RuntimeProfile, options OpenOptions) error {
	switch {
	case options.Infra == nil:
		return fmt.Errorf("%w: runtime profile requires an Infra manager", runtimecontract.ErrInvalidConfig)
	case profile.UsesFastletNetwork() && options.Network == nil:
		return fmt.Errorf("%w: runtime profile requires a network manager", runtimecontract.ErrInvalidConfig)
	case profile.ResidualProcess != runtimecatalog.ResidualProcessNone && options.NodeCleanup == nil:
		return fmt.Errorf("%w: runtime profile requires node process cleanup", runtimecontract.ErrInvalidConfig)
	case options.RuntimeCgroups != nil && !profile.UsesFastletRuntimeCgroups():
		return fmt.Errorf("%w: runtime profile does not use the Fastlet runtime cgroup manager", runtimecontract.ErrInvalidConfig)
	default:
		return nil
	}
}
