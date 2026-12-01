package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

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
		GuestInfra:   vmm.DeliverGuestInfra,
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

func (v *DragonballVMM) Capture(context.Context, VMRef, fastletapi.SnapshotMode, string) (BootArtifact, error) {
	// Capture Dragonball Full state or a RootfsOnly disk cut. Verify the source can resume service after failure.
	return BootArtifact{}, ErrNotImplemented
}

func (v *DragonballVMM) Restore(context.Context, VMStartSpec, ArtifactRef) error {
	// Load compatible Dragonball state with the disk and network resources of this attempt.
	return ErrNotImplemented
}

func (v *DragonballVMM) DeliverGuestInfra(context.Context, DiskAttachment, fastletinfra.PreparedInstance) error {
	// Deliver prepared Fastlet Infra through the disk or an in-guest installation, as the launch mode requires.
	return ErrNotImplemented
}
