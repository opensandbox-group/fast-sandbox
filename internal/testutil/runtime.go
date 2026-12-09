package testutil

import (
	"context"
	"sync"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

var (
	_ runtimecontract.SandboxRuntime = (*FakeRuntime)(nil)
	_ runtimecontract.ArtifactCache  = (*FakeRuntime)(nil)
)

// FakeRuntime provides deterministic hooks for Fastlet lifecycle tests on the
// FSEP-0006 SandboxRuntime contract.
type FakeRuntime struct {
	mu sync.Mutex

	EnsureFunc func(context.Context, *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error)
	DeleteFunc func(context.Context, fastletapi.SandboxIdentity) error
	StatusFunc func(context.Context, fastletapi.SandboxIdentity) (runtimecontract.ObservationState, error)
	ImagesFunc func(context.Context) ([]string, error)

	EnsureCalls []fastletapi.EnsureSandboxInput
	DeleteCalls []fastletapi.SandboxIdentity
}

func (f *FakeRuntime) Backend() runtimecontract.Backend {
	return runtimecontract.Backend{
		Runtime: f,
		Capabilities: runtimecontract.Capabilities{
			Cache: f,
		},
	}
}

func (f *FakeRuntime) Probe() runtimecontract.ProbeFunc {
	return func(context.Context) runtimecontract.CapabilityReport {
		return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady}
	}
}

func (f *FakeRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	f.mu.Lock()
	f.EnsureCalls = append(f.EnsureCalls, *input)
	f.mu.Unlock()
	if f.EnsureFunc != nil {
		return f.EnsureFunc(ctx, input)
	}
	return &runtimecontract.Sandbox{
		Config:      input.Sandbox,
		ContainerID: input.Sandbox.Identity.SandboxUID,
		Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified},
	}, nil
}

func (f *FakeRuntime) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	f.mu.Lock()
	f.DeleteCalls = append(f.DeleteCalls, identity)
	f.mu.Unlock()
	if f.DeleteFunc != nil {
		return f.DeleteFunc(ctx, identity)
	}
	return nil
}

func (f *FakeRuntime) ListImages(ctx context.Context) ([]string, error) {
	if f.ImagesFunc != nil {
		return f.ImagesFunc(ctx)
	}
	return nil, nil
}

func (f *FakeRuntime) PullImage(context.Context, string) error { return nil }

func (f *FakeRuntime) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	state := runtimecontract.ObservationRunningVerified
	if f.StatusFunc != nil {
		var err error
		state, err = f.StatusFunc(ctx, identity)
		if err != nil {
			return nil, err
		}
	}
	return &runtimecontract.Sandbox{
		Config:      fastletapi.RuntimeSandboxConfig{Identity: identity},
		Observation: runtimecontract.RuntimeObservation{State: state},
	}, nil
}

func (f *FakeRuntime) ListSandboxes(context.Context) ([]*runtimecontract.Sandbox, error) {
	return nil, nil
}

func (f *FakeRuntime) Recover(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	return nil, nil
}
