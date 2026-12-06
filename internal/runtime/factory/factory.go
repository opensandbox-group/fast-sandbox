package factory

import (
	"context"
	"errors"
	"fmt"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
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
	Namespace        string
	ContainerdSocket string
}

func openBackend(ctx context.Context, profile runtimecatalog.RuntimeProfile, options OpenOptions) (OpenedRuntime, error) {
	switch profile.Driver {
	case runtimecatalog.DriverKindContainerd:
		return containerd.Open(ctx, profile, options.Namespace, options.ContainerdSocket)
	case runtimecatalog.DriverKindFirecracker:
		return firecrackerdriver.Open(ctx, profile, options.Namespace)
	default:
		return nil, fmt.Errorf("%w: driver kind %q", ErrUnsupportedRuntime, profile.Driver)
	}
}
