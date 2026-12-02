package runtime

import "context"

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

func (v *FirecrackerVMM) Capture(context.Context, CaptureSpec) (BootArtifact, error) {
	// Reuse the Full dump and the RootfsOnly guest freeze and pause transaction around the prepared disk cut.
	return BootArtifact{}, ErrNotImplemented
}

func (v *FirecrackerVMM) RecoverCapture(context.Context, VMRef) error {
	// Recover paused or frozen guests from the durable capture journal before clearing their access fence.
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Restore(context.Context, VMStartSpec, VMStateFiles) error {
	// Use the persisted compatible binary selection, local state, and recorded root drive layout.
	// Preserve network overrides and best-effort guest clock sync before returning the restored instance.
	return ErrNotImplemented
}
