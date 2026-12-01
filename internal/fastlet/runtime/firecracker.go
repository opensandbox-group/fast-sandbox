package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// FirecrackerVMMConfig describes the installation. The existing driver handles artifact compatibility and binary selection.
type FirecrackerVMMConfig struct {
	BinaryPath string
	JailerPath string
	VMMDir     string
}

// NewFirecrackerDirectVM shows how the existing backend can adopt the shared coordinator.
func NewFirecrackerDirectVM(config FirecrackerVMMConfig, deps DirectVMDependencies, artifacts ArtifactStore) *DirectVM {
	vmm := &FirecrackerVMM{Config: config}
	return &DirectVM{
		Dependencies: deps,
		VMM:          vmm,
		State:        vmm,
		Artifacts:    artifacts,
		GuestInfra:   vmm.DeliverGuestInfra,
	}
}

// FirecrackerVMM owns the API socket, process, and private jail resources.
type FirecrackerVMM struct {
	Config FirecrackerVMMConfig
}

func (v *FirecrackerVMM) Start(context.Context, VMStartSpec) error {
	// Reuse kernel pinning, device configuration, and jailer setup. Interpret device, guest-control, and version fields.
	// Launch atomically in the recorded leaf cgroup. Configure the VM through its control socket and verify cold boot.
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Inspect(context.Context, VMRef, BootParameters) (VMObservation, error) {
	// Check the leaf cgroup. Confirm control socket access, process ownership, and boot settings before adoption.
	return VMObservation{State: VMUnknown}, ErrNotImplemented
}

func (v *FirecrackerVMM) Stop(context.Context, VMRef) error {
	// Stop the verified process and wait for an empty leaf cgroup. Recovery then handles terminal state and Action ownership.
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Cleanup(context.Context, VMRef) error {
	// After exit and owner retirement, unmount private jail mounts, including the shared spill bind mount.
	// Keep the jail and disk reserved until unmount is confirmed.
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Capture(context.Context, VMRef, fastletapi.SnapshotMode, string) (BootArtifact, error) {
	// Full reuses pause and state dump. RootfsOnly reuses guest filesystem freeze and the disk cut.
	return BootArtifact{}, ErrNotImplemented
}

func (v *FirecrackerVMM) Restore(context.Context, VMStartSpec, ArtifactRef) error {
	// Reuse state loading and network overrides with a Firecracker binary compatible with the artifact.
	return ErrNotImplemented
}

func (v *FirecrackerVMM) DeliverGuestInfra(context.Context, DiskAttachment, fastletinfra.PreparedInstance) error {
	// Reuse guest filesystem delivery. Fastlet resolves components and checks readiness.
	return ErrNotImplemented
}
