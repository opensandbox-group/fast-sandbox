package firecracker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

func (a instanceStore) NewInstance(config fastletapi.RuntimeSandboxConfig) (*SandboxState, error) {
	d := a.driver
	d.mu.RLock()
	manager, cgroups := d.networkManager, d.runtimeCgroups
	d.mu.RUnlock()
	// The cgroup identifies the VMM if Fastlet exits before persisting its PID.
	if config.Desired.RootfsBootDigest != "" && cgroups == nil {
		return nil, fmt.Errorf("%w: RootfsOnly resource overrides require a runtime cgroup manager", ErrInvalidConfig)
	}
	if manager == nil {
		return nil, fmt.Errorf("%w: firecracker requires the Fastlet network manager", ErrNetworkUnavailable)
	}
	state := &SandboxState{InstanceRecord: InstanceRecord{Config: config, Phase: PhasePreparing}}
	source, err := restoreReference(config.Desired)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(source, ocitemplate.Prefix) {
		state.AttachmentOwner = attachmentOwner(config.Identity)
	}
	return state, nil
}

func (a engineAdapter) PrepareLaunch(ctx context.Context, input directvm.LaunchInputs[*SandboxState, bootInputs]) (_ directvm.LaunchSession, resultErr error) {
	d := a.driver
	_, span := observability.Start(ctx, "fastlet.firecracker.runtime.prepare")
	defer func() { observability.End(span, resultErr) }()
	prepared, state := input.Boot, input.Record
	directory, err := sandboxDir(d.config.StateRoot, input.Ref.Identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	manifest, selected := prepared.Inputs.manifest, prepared.Inputs.selection
	binaryPath, jailerPath := d.config.BinaryPath, d.config.JailerPath
	if selected != nil {
		binaryPath, jailerPath = selected.BinaryPath, selected.JailerPath
	}
	drive := rootfsImageName
	if input.Disk.BlockDevice {
		drive = rootfsDeviceName
	}

	rootfsKernel, kernelHash, err := d.prepareBootKernel(directory, manifest)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resultErr != nil && rootfsKernel != "" {
			_ = os.Remove(rootfsKernel)
		}
	}()
	jailRoot, apiAddress, err := d.prepareEngineFiles(input, directory, rootfsKernel, drive)
	if err != nil {
		return nil, err
	}
	state.VMM, state.APIAddress = selected, apiAddress
	state.DirtyPagesTracked = input.Disk.BlockDevice && prepared.Mode == directvm.BootRestore && diffMemorySnapshotEnabled()
	state.BootKernelSHA256 = kernelHash
	if manifest.IsRootfsOnly() {
		if state.Config.Desired.RootfsBootDigest != "" {
			state.BootMachine = &manifest.Machine
		}
		provenance := d.bootCompatibility(selected)
		state.BootCompatibility = &provenance
	}
	logDir := directory
	if jailRoot != "" {
		logDir = jailRoot
	}
	boot := &launchSession{
		driver: d, state: state, metadata: manifest, rootfsDriveName: drive,
		binaryPath: binaryPath, jailerPath: jailerPath, jailRoot: jailRoot, logDir: logDir, directory: directory,
		pinnedKernel: rootfsKernel, snapshot: prepared.Inputs.snapshot, acquireDur: input.AcquiredIn, rootfsDur: input.PreparedIn + time.Since(started),
	}
	return boot, nil
}

func (d *Driver) prepareBootKernel(directory string, manifest ociRestoreMetadata) (string, string, error) {
	if !manifest.IsRootfsOnly() {
		return "", manifest.Kernel.SHA256, nil
	}
	kernel, err := d.rootfsKernel(manifest)
	if err != nil {
		return "", "", err
	}
	pinned := filepath.Join(directory, "boot-kernel")
	sum, err := d.pinBootKernel(d.config.StateRoot, kernel, pinned)
	return pinned, sum, err
}

func (d *Driver) prepareEngineFiles(input directvm.LaunchInputs[*SandboxState, bootInputs], dir, kernel, drive string) (string, string, error) {
	uid := input.Ref.Identity.SandboxUID
	var jail, socket string
	var err error
	switch {
	case input.Boot.Mode == directvm.BootCold:
		_, jail, socket, err = d.prepareRootfsBootInstance(uid, dir, input.Disk.Path, kernel, drive)
	case input.Disk.BlockDevice:
		_, jail, socket, err = d.prepareOCIInstance(uid, dir, input.Disk.Path, input.Boot.Inputs.snapshot.state, input.Boot.Inputs.snapshot.memory)
	default:
		jail, socket, err = d.prepareNativeRestore(uid, dir, input.Disk.Path, input.Boot.Inputs.snapshot)
	}
	return jail, socket, err
}
