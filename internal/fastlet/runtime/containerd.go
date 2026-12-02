package runtime

import (
	"context"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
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
	// Use a durable owner record through cleanup of UID-keyed resources, including after container labels disappear.
	return ErrNotImplemented
}

func (r *ContainerdRuntime) ListSandboxes(context.Context) ([]*Sandbox, error) {
	// Return an incomplete read as an error before network reconciliation can release any slot.
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) Recover(context.Context, RetireOwner) ([]*Sandbox, error) {
	// Reconcile network slots only with a complete inventory and a healthy daemon probe.
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) GetAccessDescriptor(context.Context, fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	// Verify the exact running task and its slot ownership before returning a route target.
	return dataplane.AccessDescriptor{}, ErrNotImplemented
}

var _ SandboxRuntime = (*ContainerdRuntime)(nil)
var _ AccessProvider = (*ContainerdRuntime)(nil)
