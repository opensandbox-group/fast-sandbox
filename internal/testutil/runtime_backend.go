package testutil

import (
	"context"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// RuntimeFixture is the existing SandboxManager test-double shape.
type RuntimeFixture interface {
	runtimecontract.NodeProbe
	EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error)
	InspectSandbox(context.Context, string) (*runtimecontract.Sandbox, error)
	DeleteSandbox(context.Context, string) error
	ListManagedSandboxes(context.Context) ([]*runtimecontract.Sandbox, error)
}

func BackendForFixture(fixture RuntimeFixture) runtimecontract.Backend {
	runtime := runtimeFixture{fixture}
	capabilities := runtimecontract.Capabilities{}
	capabilities.Cache, _ = fixture.(runtimecontract.ArtifactCache)
	capabilities.ImageDelivery, _ = fixture.(runtimecontract.ImageDelivery)
	capabilities.CheckpointDelivery, _ = fixture.(runtimecontract.CheckpointDelivery)
	capabilities.ResourceAdmission, _ = fixture.(runtimecontract.ResourceAdmission)
	capabilities.LiveRecovery, _ = fixture.(runtimecontract.RecoveryReconciler)
	capabilities.TerminalFailure, _ = fixture.(runtimecontract.TerminalFailureHandler)
	capabilities.ProcessExit, _ = fixture.(runtimecontract.ProcessExitObserver)
	if provider, ok := fixture.(runtimecontract.AccessDescriptorProvider); ok {
		capabilities.Access = accessFixture{provider}
	}
	if snapshots, ok := fixture.(runtimecontract.Snapshotter); ok {
		capabilities.Snapshots = snapshotFixture{snapshots}
		if supported, ok := snapshots.(runtimecontract.RootfsOnlySnapshotCapability); ok {
			capabilities.Node.RootfsOnlySnapshots = supported.SupportsRootfsOnlySnapshots()
		}
		if supported, ok := snapshots.(runtimecontract.NativeRootfsOnlySnapshotCapability); ok {
			capabilities.Node.NativeRootfsOnlySnapshots = supported.SupportsNativeRootfsOnlySnapshots()
		}
	}
	return runtimecontract.Backend{Runtime: runtime, Capabilities: capabilities}
}

type runtimeFixture struct{ RuntimeFixture }

func (r runtimeFixture) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	return r.RuntimeFixture.InspectSandbox(ctx, identity.SandboxUID)
}

func (r runtimeFixture) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return r.RuntimeFixture.DeleteSandbox(ctx, identity.SandboxUID)
}

func (r runtimeFixture) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	return r.ListManagedSandboxes(ctx)
}

func (r runtimeFixture) Recover(ctx context.Context, retire runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	inventory, err := r.ListSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	if recovery, ok := r.RuntimeFixture.(runtimecontract.ResourceRecoverer); ok {
		if err := recovery.RecoverRuntimeResources(ctx, inventory, retire); err != nil {
			return nil, err
		}
		return r.ListSandboxes(ctx)
	}
	return inventory, nil
}

type accessFixture struct {
	runtimecontract.AccessDescriptorProvider
}

func (r accessFixture) GetAccessDescriptor(_ context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	return r.AccessDescriptorProvider.GetAccessDescriptor(identity.SandboxUID)
}

type snapshotFixture struct{ runtimecontract.Snapshotter }

func (r snapshotFixture) CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error {
	if checker, ok := r.Snapshotter.(runtimecontract.SnapshotCapability); ok {
		return checker.CheckSnapshot(ctx, input)
	}
	return nil
}
