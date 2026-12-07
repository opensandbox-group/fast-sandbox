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
	if snapshots, ok := fixture.(runtimecontract.Snapshotter); ok {
		capabilities.Snapshots = snapshotFixture{snapshots}
		if supported, ok := snapshots.(runtimecontract.PublishingLocalConsumeCapability); ok {
			capabilities.Node.PublishingLocalConsume = supported.SupportsPublishingLocalConsume()
		}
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

func (r runtimeFixture) EnsureSandbox(ctx context.Context, spec runtimecontract.SandboxSpec) (*runtimecontract.Sandbox, error) {
	return r.RuntimeFixture.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{RequestID: spec.RequestID, Sandbox: spec.Config()})
}

func (r runtimeFixture) InspectSandbox(ctx context.Context, instance runtimecontract.SandboxInstanceRef) (*runtimecontract.Sandbox, error) {
	identity := instance.Identity(0)
	return r.RuntimeFixture.InspectSandbox(ctx, identity.SandboxUID)
}

func (r runtimeFixture) DeleteSandbox(ctx context.Context, instance runtimecontract.SandboxInstanceRef) error {
	identity := instance.Identity(0)
	return r.RuntimeFixture.DeleteSandbox(ctx, identity.SandboxUID)
}

func (r runtimeFixture) ListSandboxes(ctx context.Context) (runtimecontract.Inventory, error) {
	sandboxes, err := r.ListManagedSandboxes(ctx)
	return runtimecontract.Inventory{Sandboxes: sandboxes, Complete: err == nil}, err
}

func (r runtimeFixture) Recover(ctx context.Context, retire runtimecontract.RetireActionBindings) (runtimecontract.Inventory, error) {
	inventory, err := r.ListSandboxes(ctx)
	if err != nil || !inventory.Complete {
		return inventory, err
	}
	if recovery, ok := r.RuntimeFixture.(runtimecontract.ResourceRecoverer); ok {
		if err := recovery.RecoverRuntimeResources(ctx, inventory.Sandboxes, retire); err != nil {
			return runtimecontract.Inventory{}, err
		}
		return r.ListSandboxes(ctx)
	}
	return inventory, nil
}

func (r runtimeFixture) CheckCreateOwner(ctx context.Context, ref runtimecontract.SandboxInstanceRef) error {
	if gate, ok := r.RuntimeFixture.(runtimecontract.CreateOwnerChecker); ok {
		return gate.CheckCreateOwner(ctx, ref)
	}
	return nil
}

func (r runtimeFixture) GetAccessDescriptor(_ context.Context, ref runtimecontract.SandboxInstanceRef) (dataplane.AccessDescriptor, error) {
	provider, ok := r.RuntimeFixture.(runtimecontract.AccessDescriptorProvider)
	if !ok {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrNetworkUnavailable
	}
	return provider.GetAccessDescriptor(ref.SandboxUID)
}

type snapshotFixture struct{ runtimecontract.Snapshotter }

func (r snapshotFixture) CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error {
	if checker, ok := r.Snapshotter.(runtimecontract.SnapshotCapability); ok {
		return checker.CheckSnapshot(ctx, input)
	}
	return nil
}
