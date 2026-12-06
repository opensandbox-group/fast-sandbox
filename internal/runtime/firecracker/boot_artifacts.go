package firecracker

import (
	"context"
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

// bootArtifacts binds the artifact policy to Firecracker's manifest and
// release chain. Selection belongs to the adapter, not the shared VM spec.
type bootArtifacts struct {
	driver    *Driver
	selection *firecrackervmm.Selection
}

var _ directvm.ArtifactStore = (*bootArtifacts)(nil)

func (a *bootArtifacts) ResolveBoot(_ context.Context, config fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	ref, err := restoreReference(config.Desired)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	if err := validateOCISupport(ref); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if err := verifyRestorableImage(a.driver.config.StateRoot, ref); err != nil {
		return directvm.ArtifactRef{}, err
	}
	digest := config.Desired.RootfsBootDigest
	if config.Desired.Restore != nil {
		digest = config.Desired.Restore.ArtifactDigest
	}
	return directvm.ArtifactRef{Reference: ref, Digest: digest}, nil
}

func (a *bootArtifacts) PrepareBoot(ctx context.Context, attempt directvm.VMRef, source directvm.ArtifactRef, config fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot, error) {
	if !runtimecontract.SameRuntimeIdentity(attempt.Identity, config.Identity) {
		return directvm.PreparedBoot{}, runtimecontract.ErrSandboxIdentityMismatch
	}
	if strings.HasPrefix(source.Reference, ocitemplate.Prefix) {
		attachment, err := a.driver.prepareOCIRestore(ctx, source.Reference, &config)
		if err != nil {
			return directvm.PreparedBoot{}, err
		}
		a.selection = attachment.vmm
		return directvm.PreparedBoot{
			Manifest:       attachment.metadata,
			State:          directvm.VMStateFiles{State: attachment.vmstate, Memory: attachment.memory},
			AttachedRootfs: &directvm.DiskAttachment{Path: attachment.rootfs},
		}, nil
	}
	var manifest artifacts.VMManifest
	stateRoot := a.driver.config.StateRoot
	payload, err := os.ReadFile(cachedManifestPath(stateRoot, source.Reference))
	switch {
	case err == nil:
		if sum := config.Desired.RootfsBootDigest; sum != "" && artifacts.SHA256Of(payload) != sum {
			return directvm.PreparedBoot{}, fmt.Errorf("%w: native rootfs manifest digest mismatch", ErrInvalidConfig)
		}
		manifest, err = artifacts.DecodeVMManifest(payload)
		if err != nil {
			return directvm.PreparedBoot{}, err
		}
		if manifest.IsRootfsOnly() && config.Desired.Restore != nil {
			return directvm.PreparedBoot{}, fmt.Errorf("%w: RootfsOnly cannot resume a checkpoint", ErrInvalidConfig)
		}
	case !os.IsNotExist(err):
		return directvm.PreparedBoot{}, err
	}
	a.selection, err = a.driver.selectCachedVMM(ctx, source.Reference)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}
	return directvm.PreparedBoot{Manifest: manifest}, nil
}

func (a *bootArtifacts) RecoverBoot(ctx context.Context, attempt directvm.VMRef, source directvm.ArtifactRef, _ *directvm.PreparedBoot) error {
	id := attempt.Identity.SandboxUID
	if !strings.HasPrefix(source.Reference, ocitemplate.Prefix) {
		a.driver.touchImage(source.Reference)
		return nil
	}
	layout := ociSandboxLayout(a.driver.ociRoot(), id)
	ownership, err := layout.ReadState()
	if err != nil {
		return err
	}
	listed, err := ublkd.ListSocket(ctx, filepath.Join(runtime.OCISocketDir, "ublkd.sock"))
	if err != nil {
		return err
	}
	return layout.VerifyBootDevices(ownership, listed)
}

func (d *Driver) recoverBootProtection(ctx context.Context, directory string, state *SandboxState) error {
	source, err := restoreReference(state.Config.Desired)
	if err != nil {
		return err
	}
	ref := directvm.VMRef{Identity: state.Config.Identity, Directory: directory}
	if err := (&bootArtifacts{driver: d}).RecoverBoot(ctx, ref, directvm.ArtifactRef{Reference: source}, nil); err != nil {
		return err
	}
	if state.BootMachine != nil && state.BootKernelSHA256 != "" && !strings.HasPrefix(source, ocitemplate.Prefix) {
		_, err = (nativeInstanceStorage{stateRoot: d.config.StateRoot}).Recover(ctx, directvm.DiskRef{VM: ref})
	}
	return err
}

func (a *bootArtifacts) ReleaseBoot(ctx context.Context, attempt directvm.VMRef) error {
	return a.driver.releaseOCI(ctx, attempt.Identity.SandboxUID)
}

func (d *Driver) releaseBootResources(ctx context.Context, attempt directvm.VMRef, source string) error {
	if strings.HasPrefix(source, ocitemplate.Prefix) {
		return (&bootArtifacts{driver: d}).ReleaseBoot(ctx, attempt)
	}
	return (nativeInstanceStorage{stateRoot: d.config.StateRoot}).Release(ctx, directvm.DiskRef{VM: attempt})
}

type nativeInstanceStorage struct{ stateRoot string }

var _ directvm.InstanceStorage = nativeInstanceStorage{}

func (s nativeInstanceStorage) Prepare(_ context.Context, disk directvm.DiskRef, artifact directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	source, err := resolveRootfsImage(s.stateRoot, artifact.Reference)
	if err != nil {
		return directvm.DiskAttachment{}, err
	}
	path := filepath.Join(disk.VM.Directory, instanceRootfsName)
	if err := copyReflinkOrCopy(source, path); err != nil {
		return directvm.DiskAttachment{}, err
	}
	return directvm.DiskAttachment{Path: path}, nil
}

func (s nativeInstanceStorage) Recover(_ context.Context, disk directvm.DiskRef) (directvm.DiskAttachment, error) {
	path := filepath.Join(disk.VM.Directory, instanceRootfsName)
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
	err := os.Remove(filepath.Join(disk.VM.Directory, instanceRootfsName))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
