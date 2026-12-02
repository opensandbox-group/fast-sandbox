package runtime

import "context"

// DragonballConfig describes direct runtime startup. LauncherPath points to the proposed standalone Rust launcher.
type DragonballConfig struct {
	LauncherPath string
}

// NewDragonball shares the Firecracker coordinator, including its template and checkpoint entry points.
// The engine methods are stubs. Register capabilities after validating their host behavior.
func NewDragonball(config DragonballConfig, deps DirectVMDependencies, artifacts ArtifactStore) *DirectVM {
	vmm := &DragonballVMM{LauncherPath: config.LauncherPath}
	return &DirectVM{
		Dependencies: deps,
		VMM:          vmm,
		State:        vmm,
		Artifacts:    artifacts,
	}
}

// DragonballVMM controls a separate process that embeds Dragonball and consumes the coordinator's prepared resources.
type DragonballVMM struct {
	LauncherPath string
}

func (v *DragonballVMM) Start(context.Context, VMStartSpec) error {
	// Launch the Rust process atomically in the recorded cgroup. Derive its control endpoint and ownership from VMRef.
	// Use the selected network attachment, configure kernel, disk, and guest hardware, and verify the VM is running.
	return ErrNotImplemented
}

func (v *DragonballVMM) Inspect(context.Context, VMRef, BootParameters) (VMObservation, error) {
	// After restart, compare cgroup ownership with the control endpoint's identity and check for an incomplete launch.
	return VMObservation{State: VMUnknown}, ErrNotImplemented
}

func (v *DragonballVMM) Stop(context.Context, VMRef) error {
	// Stop the verified launcher and wait for the leaf cgroup to become empty.
	return ErrNotImplemented
}

func (v *DragonballVMM) Cleanup(context.Context, VMRef) error {
	// Remove the owned launcher socket and private files after confirmed exit and any required owner retirement.
	return ErrNotImplemented
}

func (v *DragonballVMM) Capture(context.Context, CaptureSpec) (BootArtifact, error) {
	// Save Dragonball Full state or quiesce the source around the shared RootfsOnly disk cut.
	return BootArtifact{}, ErrNotImplemented
}

func (v *DragonballVMM) RecoverCapture(context.Context, VMRef) error {
	// Confirm the source can run again before releasing its capture fence.
	return ErrNotImplemented
}

func (v *DragonballVMM) Restore(context.Context, VMStartSpec, VMStateFiles) error {
	// Load the verified local Dragonball state with this attempt's disk and network resources.
	return ErrNotImplemented
}
