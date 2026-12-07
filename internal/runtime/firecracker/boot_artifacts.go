package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	"fast-sandbox/internal/ublkd"
)

type bootInputs struct {
	manifest  artifacts.VMManifest
	selection *firecrackervmm.Selection
	snapshot  restoreFiles
}

type restoreFiles struct {
	state  string
	memory string
}

type bootArtifacts struct{ driver *Driver }

var _ directvm.ArtifactStore[bootInputs] = (*bootArtifacts)(nil)

func (a *bootArtifacts) Source(config fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	ref, err := restoreReference(config.Desired)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	digest := config.Desired.RootfsBootDigest
	if config.Desired.Restore != nil {
		digest = config.Desired.Restore.ArtifactDigest
	}
	return directvm.ArtifactRef{Reference: ref, Digest: digest}, nil
}

func (a *bootArtifacts) ResolveBoot(_ context.Context, config fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	source, err := a.Source(config)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	if err := validateOCISupport(source.Reference); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if err := verifyRestorableImage(a.driver.config.StateRoot, source.Reference); err != nil {
		return directvm.ArtifactRef{}, err
	}
	return source, nil
}

func (a *bootArtifacts) PrepareBoot(ctx context.Context, attempt directvm.VMRef, source directvm.ArtifactRef, config fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot[bootInputs], error) {
	if !runtimecontract.SameRuntimeIdentity(attempt.Identity, config.Identity) {
		return directvm.PreparedBoot[bootInputs]{}, runtimecontract.ErrSandboxIdentityMismatch
	}
	if strings.HasPrefix(source.Reference, ocitemplate.Prefix) {
		return a.prepareOCIBoot(ctx, attempt, source, config)
	}
	prepared, err := a.prepareNativeBoot(ctx, source, config)
	if err == nil {
		prepared.Disk, err = a.nativeDisk().Prepare(ctx, directvm.DiskRef{VM: attempt}, source)
	}
	return prepared, err
}

func (a *bootArtifacts) prepareOCIBoot(ctx context.Context, attempt directvm.VMRef, source directvm.ArtifactRef, config fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot[bootInputs], error) {
	attachment, err := a.driver.prepareOCIRestore(ctx, source.Reference, &config)
	if err != nil {
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	manifest := attachment.metadata
	if err := a.qualifyRootfsBoot(&manifest, source, config); err != nil {
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	if manifest.GuestNetwork == nil {
		return directvm.PreparedBoot[bootInputs]{}, fmt.Errorf("%w: missing guestNetwork", ErrInvalidConfig)
	}
	layout := ociSandboxLayout(a.driver.ociRoot(), attempt.Identity.SandboxUID)
	prepared := directvm.PreparedBoot[bootInputs]{
		Mode:          directvm.BootCold,
		Inputs:        bootInputs{manifest: manifest, selection: attachment.vmm},
		Disk:          directvm.DiskAttachment{Path: attachment.rootfs, BlockDevice: true},
		GuestNetwork:  guestAttachment(manifest.GuestNetwork),
		PlatformState: directvm.PlatformState{TemplateDirectory: layout.BundleDir, CheckpointDirectory: layout.BundleDir},
	}
	if !manifest.IsRootfsOnly() {
		prepared.Mode = directvm.BootRestore
		prepared.Inputs.snapshot = restoreFiles{state: attachment.vmstate, memory: attachment.memory}
	}
	return prepared, nil
}

func (a *bootArtifacts) prepareNativeBoot(ctx context.Context, source directvm.ArtifactRef, config fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot[bootInputs], error) {
	var manifest artifacts.VMManifest
	stateRoot := a.driver.config.StateRoot
	payload, err := os.ReadFile(cachedManifestPath(stateRoot, source.Reference))
	switch {
	case err == nil:
		if sum := config.Desired.RootfsBootDigest; sum != "" && artifacts.SHA256Of(payload) != sum {
			return directvm.PreparedBoot[bootInputs]{}, fmt.Errorf("%w: native rootfs manifest digest mismatch", ErrInvalidConfig)
		}
		manifest, err = artifacts.DecodeVMManifest(payload)
		if err != nil {
			return directvm.PreparedBoot[bootInputs]{}, err
		}
		if manifest.IsRootfsOnly() && config.Desired.Restore != nil {
			return directvm.PreparedBoot[bootInputs]{}, fmt.Errorf("%w: RootfsOnly cannot resume a checkpoint", ErrInvalidConfig)
		}
	case !os.IsNotExist(err):
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	selection, err := a.driver.selectCachedVMM(ctx, source.Reference)
	if err != nil {
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	if err := a.qualifyRootfsBoot(&manifest, source, config); err != nil {
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	if config.Desired.RootfsBootDigest == "" {
		if err := validateRestoreMachineConfig(config.Limits, a.driver.config, stateRoot, source.Reference); err != nil {
			return directvm.PreparedBoot[bootInputs]{}, err
		}
	}
	if err := a.driver.validateRestoreCompatibility(stateRoot, source.Reference); err != nil {
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	guest, err := nativeGuestAttachment(manifest, len(payload) > 0)
	if err != nil {
		return directvm.PreparedBoot[bootInputs]{}, err
	}
	prepared := directvm.PreparedBoot[bootInputs]{
		Mode:          directvm.BootCold,
		Inputs:        bootInputs{manifest: manifest, selection: selection},
		GuestNetwork:  guest,
		PlatformState: directvm.PlatformState{TemplateDirectory: filepath.Dir(cachedManifestPath(stateRoot, source.Reference))},
	}
	if !manifest.IsRootfsOnly() {
		prepared.Mode = directvm.BootRestore
		snapshot := &prepared.Inputs.snapshot
		snapshot.state, snapshot.memory, err = resolveRestoreSnapshotFiles(stateRoot, source.Reference)
		prepared.PlatformState.CheckpointDirectory = filepath.Dir(snapshot.state)
	}
	a.driver.touchImage(source.Reference)
	return prepared, err
}

func nativeGuestAttachment(manifest artifacts.VMManifest, present bool) (*directvm.GuestNetwork, error) {
	if present {
		if err := requireStaticGuestNetwork(manifest.GuestNetwork); err != nil {
			return nil, err
		}
	}
	return guestAttachment(manifest.GuestNetwork), nil
}

func guestAttachment(network *artifacts.VMGuestNetwork) *directvm.GuestNetwork {
	if network == nil {
		return &directvm.GuestNetwork{UseSlotDefault: true}
	}
	return &directvm.GuestNetwork{IP: network.IP, Gateway: network.Gateway, Netmask: network.Netmask, MTU: network.MTU}
}

func (a *bootArtifacts) qualifyRootfsBoot(manifest *artifacts.VMManifest, source directvm.ArtifactRef, config fastletapi.RuntimeSandboxConfig) error {
	sum := config.Desired.RootfsBootDigest
	if sum == "" {
		return nil
	}
	if !manifest.IsRootfsOnly() || config.Desired.Restore != nil {
		return fmt.Errorf("%w: expected a RootfsOnly template", ErrInvalidConfig)
	}
	if strings.HasPrefix(source.Reference, ocitemplate.Prefix) && ocitemplate.ValidateDigestReference(source.Reference, sum) != nil {
		return fmt.Errorf("%w: OCI rootfs digest mismatch", ErrInvalidConfig)
	}
	machine, err := resolveMachineConfig(config.Limits, a.driver.config)
	if err != nil {
		return err
	}
	manifest.Machine.VCPUCount, manifest.Machine.MemoryMiB = machine.VCPUs, int64(machine.MemSizeMiB)
	return nil
}

func (a *bootArtifacts) RecoverBoot(ctx context.Context, attempt directvm.VMRef, source directvm.ArtifactRef) (directvm.PlatformState, error) {
	id := attempt.Identity.SandboxUID
	if !strings.HasPrefix(source.Reference, ocitemplate.Prefix) {
		record, err := (instanceStore{driver: a.driver}).FindExact(ctx, attempt.Identity)
		if err != nil {
			return directvm.PlatformState{}, err
		}
		// Older jailed Full clones kept their writable disk inside the jail.
		if record.BootSource != nil || record.Phase == PhaseRunning && record.BootMachine != nil && record.BootKernelSHA256 != "" {
			if _, err := a.nativeDisk().Recover(ctx, directvm.DiskRef{VM: attempt}); err != nil {
				return directvm.PlatformState{}, err
			}
		}
		a.driver.touchImage(source.Reference)
		return directvm.PlatformState{TemplateDirectory: filepath.Dir(cachedManifestPath(a.driver.config.StateRoot, source.Reference))}, nil
	}
	layout := ociSandboxLayout(a.driver.ociRoot(), id)
	ownership, err := layout.ReadState()
	if err != nil {
		return directvm.PlatformState{}, err
	}
	record, err := (instanceStore{driver: a.driver}).FindExact(ctx, attempt.Identity)
	if err != nil {
		return directvm.PlatformState{}, err
	}
	if record.AttachmentOwner != ownership.Owner {
		return directvm.PlatformState{}, runtimecontract.ErrSandboxIdentityMismatch
	}
	listed, err := ublkd.ListSocket(ctx, filepath.Join(runtime.OCISocketDir, "ublkd.sock"))
	if err != nil {
		return directvm.PlatformState{}, err
	}
	return directvm.PlatformState{TemplateDirectory: layout.BundleDir, CheckpointDirectory: layout.BundleDir}, layout.VerifyBootDevices(ownership, listed)
}

func (a *bootArtifacts) ReleaseBoot(ctx context.Context, attempt directvm.VMRef, source directvm.ArtifactRef) error {
	if !strings.HasPrefix(source.Reference, ocitemplate.Prefix) {
		if err := a.nativeDisk().Release(ctx, directvm.DiskRef{VM: attempt}); err != nil {
			return err
		}
		a.driver.releaseAgentSandbox(ctx, attempt.Identity.SandboxUID, source.Reference)
		return nil
	}
	a.driver.releaseAgentSandbox(ctx, attempt.Identity.SandboxUID, source.Reference)
	record, err := (instanceStore{driver: a.driver}).FindExact(ctx, attempt.Identity)
	if err != nil {
		return err
	}
	return a.driver.releaseOCI(ctx, attempt.Identity.SandboxUID, record.AttachmentOwner)
}

// The Pod-scoped attachment directory survives until device teardown.
func (a *bootArtifacts) ConfirmPreviousOwnerAbsent(ctx context.Context, attempt directvm.VMRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id := attempt.Identity
	layout := ociSandboxLayout(ociRootForPod(a.driver.config.StateRoot, id.FastletPodUID), id.SandboxUID)
	_, err := os.Lstat(layout.Home)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("inspect previous Pod boot attachment: %w", err)
	default:
		return fmt.Errorf("previous Pod still owns boot attachment %s", layout.Home)
	}
}

func (a *bootArtifacts) nativeDisk() nativeInstanceStorage {
	return nativeInstanceStorage{stateRoot: a.driver.config.StateRoot}
}

type stateImporter struct{ driver *Driver }

func (p stateImporter) ImportTemplate(ctx context.Context, config fastletapi.RuntimeSandboxConfig, source directvm.ArtifactRef, bundle string) {
	p.driver.importTemplateCarry(ctx, config.Desired, source.Reference, bundle, config.Identity.SandboxUID)
}

func (p stateImporter) ImportCheckpoint(ctx context.Context, config fastletapi.RuntimeSandboxConfig, source directvm.ArtifactRef, bundle string) {
	p.driver.importRestoreVault(ctx, config.Desired, source.Reference, filepath.Join(bundle, vmstateSnapshotName), config.Identity.SandboxUID)
	p.driver.importRestorePolicy(ctx, config.Desired, source.Reference, filepath.Join(bundle, vmstateSnapshotName), config.Identity.SandboxUID)
}

type nativeInstanceStorage struct{ stateRoot string }

var _ directvm.InstanceStorage = nativeInstanceStorage{}

func (s nativeInstanceStorage) Prepare(_ context.Context, disk directvm.DiskRef, artifact directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	directory, err := sandboxDir(s.stateRoot, disk.VM.Identity.SandboxUID)
	if err != nil {
		return directvm.DiskAttachment{}, err
	}
	path, err := prepareInstanceRootfs(s.stateRoot, artifact.Reference, directory)
	return directvm.DiskAttachment{Path: path}, err
}

func (s nativeInstanceStorage) Recover(_ context.Context, disk directvm.DiskRef) (directvm.DiskAttachment, error) {
	directory, err := sandboxDir(s.stateRoot, disk.VM.Identity.SandboxUID)
	if err != nil {
		return directvm.DiskAttachment{}, err
	}
	path := filepath.Join(directory, instanceRootfsName)
	info, err := os.Stat(path)
	if err != nil {
		return directvm.DiskAttachment{}, err
	}
	if !info.Mode().IsRegular() {
		return directvm.DiskAttachment{}, fmt.Errorf("%w: native writable disk is not a regular file", ErrInvalidConfig)
	}
	return directvm.DiskAttachment{Path: path}, nil
}

func (s nativeInstanceStorage) Release(_ context.Context, disk directvm.DiskRef) error {
	directory, err := sandboxDir(s.stateRoot, disk.VM.Identity.SandboxUID)
	if err != nil {
		return err
	}
	err = os.Remove(filepath.Join(directory, instanceRootfsName))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
