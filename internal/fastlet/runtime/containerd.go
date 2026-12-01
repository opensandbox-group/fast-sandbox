package runtime

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// ContainerdRuntime sketches how the existing driver will implement SandboxRuntime directly.
// Update the existing containerd package and reuse its image, OCI spec, snapshotter, and task logic.
type ContainerdRuntime struct{}

func (r *ContainerdRuntime) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*Sandbox, error) {
	// Verify task identity. For a new attempt, acquire a slot, prepare the image and Infra, and start via the shim.
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*Sandbox, error) {
	// Read the containerd task and match its owner labels to the full identity before returning it.
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error {
	// Verify identity, stop the task, and clean up the attempt within the same ownership fence.
	return ErrNotImplemented
}

func (r *ContainerdRuntime) ListSandboxes(context.Context) ([]*Sandbox, error) {
	// Read the containerd namespace inventory scoped to the current Fastlet.
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) Recover(context.Context, runtimecontract.ResourceRecoveryOwnerRetirer) ([]*Sandbox, error) {
	// Reconcile network slots against containerd inventory and return the reconciled inventory to SandboxManager.
	return nil, ErrNotImplemented
}

var _ SandboxRuntime = (*ContainerdRuntime)(nil)
