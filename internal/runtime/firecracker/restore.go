package firecracker

// restore.go implements the golden snapshot restore startup path: restore
// is the only startup path. EnsureSandbox
// validates the request memory
// against the manifest machine tuple, launches the Firecracker process via
// the jailer (which chroots it and pins it to the slot netns; the jail root
// holds the instance rootfs reflink copy and hard-linked snapshots), then
// loads the golden snapshot (vmstate + file-backed memory) as the FIRST API
// call and resumes the instance. Devices (root drive, NIC) are restored
// from the snapshot; only the NIC host tap is replaced per instance via
// network_overrides.

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// cachedManifestPath returns the commit-point manifest of a pulled image.
func cachedManifestPath(stateRoot, image string) string {
	return filepath.Join(stateRoot, imageCacheDir, imageKey(image), "manifest.json")
}

// restoreReference resolves the local cache reference a runtime restores
// from: the canonical checkpoint reference of a resume (spec.Restore), or
// the image reference of a fresh boot. Both the node cache and the driver
// restore paths key off this value, so a checkpoint restored on another host
// reuses the standard image cache layout unchanged.
func restoreReference(spec fastletapi.SandboxDesiredSpec) (string, error) {
	if spec.Restore == nil {
		return spec.Image, nil
	}
	if spec.Restore.ManifestRef == "" || spec.Restore.ArtifactDigest == "" {
		return "", fmt.Errorf("%w: restore requires manifestRef and artifactDigest", ErrInvalidConfig)
	}
	if strings.HasPrefix(spec.Restore.ManifestRef, ocitemplate.Prefix) {
		if err := ocitemplate.ValidateDigestReference(spec.Restore.ManifestRef, spec.Restore.ArtifactDigest); err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return spec.Restore.ManifestRef, nil
	}
	if isProvisionalOCICheckpointRef(spec.Restore.ManifestRef) {
		if err := validateProvisionalOCICheckpointRef(spec.Restore.ManifestRef, spec.Restore.ArtifactDigest); err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return spec.Restore.ManifestRef, nil
	}
	return artifacts.CheckpointReference(spec.Restore.ArtifactDigest), nil
}

// manifestMachine uses the shared integer CPU/MiB contract.
type manifestMachine = artifacts.VMMachine

// manifestGuestNetwork is the guest network baked into a template snapshot
// (clone networking model). MTU is 0 for manifests recorded before the field
// existed (the kernel default was baked implicitly).
type manifestGuestNetwork = artifacts.VMGuestNetwork

func requireStaticGuestNetwork(network *artifacts.VMGuestNetwork) error {
	if network == nil || network.IP == "" || network.Gateway == "" || network.Netmask == "" || network.MTU <= 0 {
		return fmt.Errorf("%w: Fastlet requires a complete guestNetwork", ErrInvalidConfig)
	}
	return nil
}

func validateRestoreMachine(spec fastletapi.SandboxRuntimeLimits, config runtimecatalog.FirecrackerConfig, machine manifestMachine, ok bool) error {
	if !ok {
		_, err := resolveMachineConfig(spec, config)
		return err
	}
	if machine.VCPUCount < 1 || machine.MemoryMiB < 1 {
		return fmt.Errorf("%w: invalid manifest machine", ErrInvalidConfig)
	}
	if spec.CPU != "" {
		quantity, err := resource.ParseQuantity(spec.CPU)
		if err != nil {
			return fmt.Errorf("%w: invalid CPU %q", ErrInvalidConfig, spec.CPU)
		}
		requestedVCPUs := int(math.Ceil(float64(quantity.MilliValue()) / 1000.0))
		if requestedVCPUs < machine.VCPUCount {
			return fmt.Errorf("%w: requested CPU %s permits %d vCPU(s), below the template snapshot vCPU count %d", ErrInvalidConfig, spec.CPU, requestedVCPUs, machine.VCPUCount)
		}
	}
	snapshotMiB := machine.MemoryMiB
	if spec.Memory != "" {
		requestMiB, err := parseMemMiB(spec.Memory)
		if err != nil {
			return err
		}
		if int64(requestMiB) < snapshotMiB {
			return fmt.Errorf("%w: requested memory %d MiB is below the template snapshot memory %d MiB", ErrInvalidConfig, requestMiB, snapshotMiB)
		}
	}
	return nil
}

// checkRestoreCompatibility rejects snapshots incompatible with this node.
func checkRestoreCompatibility(compat artifacts.SnapshotCompatibility, local artifacts.CPUIdentity, localFirecrackerVersion, image string) error {
	if compat.CPUArch != "" && compat.CPUArch != artifacts.HostCPUArch() {
		return fmt.Errorf("%w: snapshot cpuArch %q does not match host %q", ErrIncompatibleArtifact, compat.CPUArch, artifacts.HostCPUArch())
	}
	if err := artifacts.MatchRestoreCompatibility(compat, local, localFirecrackerVersion); err != nil {

		klog.ErrorS(err, "restore compatibility admission rejected", "image", image)
		return fmt.Errorf("%w: %w", ErrIncompatibleArtifact, err)
	}
	return nil
}

// parseMemMiB parses a resource quantity into whole MiB.
func parseMemMiB(value string) (int, error) {
	quantity, err := resource.ParseQuantity(value)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid memory %q", ErrInvalidConfig, value)
	}
	mib := int(math.Ceil(float64(quantity.Value()) / (1024.0 * 1024.0)))
	if mib < 1 {
		return 0, fmt.Errorf("%w: memory %q yields no MiB", ErrInvalidConfig, value)
	}
	return mib, nil
}

// restoreSnapshotPath returns the cache path of a golden snapshot artifact.
func restoreSnapshotPath(stateRoot, image, name string) (string, error) {
	path := filepath.Join(stateRoot, imageCacheDir, imageKey(image), name)
	if info, err := os.Stat(path); err != nil || info.IsDir() {
		return "", fmt.Errorf("%w: %q", ErrImageNotReady, image)
	}
	return path, nil
}

// vmstateSnapshotName and memorySnapshotName are the golden snapshot files
// the pull layer commits into the image cache.
const (
	vmstateSnapshotName = "vmstate.snap"
	memorySnapshotName  = "memory.snap"
)

// resolveRestoreSnapshotFiles returns the cached vmstate and memory snapshot
// paths of an image, both of which restore requires.
func resolveRestoreSnapshotFiles(stateRoot, image string) (vmstate, memory string, err error) {
	vmstate, err = restoreSnapshotPath(stateRoot, image, vmstateSnapshotName)
	if err != nil {
		return "", "", err
	}
	memory, err = restoreSnapshotPath(stateRoot, image, memorySnapshotName)
	if err != nil {
		return "", "", err
	}
	return vmstate, memory, nil
}

// configureRestoreVM drives the Firecracker API for a snapshot restore.
// v1.16 requires LoadSnapshot to be the FIRST configuration call: any
// machine/drive/network API call before it sets the boot path and is
// rejected ("Loading a microVM snapshot not allowed after configuring
// boot-specific resources"). All devices (root drive, NIC) are restored
// from the vmstate; only the NIC host tap can be replaced via
// network_overrides. The boot source is deliberately absent: the snapshot
// already contains the guest state, no kernel is booted.
//
// The root drive path is baked in the vmstate as a relative path
// ("rootfs.img"); in direct mode each instance resolves it to its own
// reflink copy via the process cwd (the Firecracker process working
// directory). In jailer mode the chroot fixes the working directory to the
// jail root, so the snapshot files prepared under snapshots/ are addressed
// with their chroot-relative paths.
func diffMemorySnapshotEnabled() bool {
	return artifacts.DiffMemorySnapshotEnabled(func(msg string) { klog.Warning(msg) })
}

func configureRestoreVM(ctx context.Context, client *Client, slot *fastletnetwork.Slot, vmstatePath, memoryPath string, jailed, trackDirtyPages bool) error {
	tapDevice := slot.GuestTap
	if tapDevice == "" {
		return fmt.Errorf("%w: slot %s has no pre-provisioned guest tap", ErrNetworkUnavailable, slot.ID)
	}
	snapshotPath, memPath := vmstatePath, memoryPath
	if jailed {
		snapshotPath = filepath.ToSlash(filepath.Join("/", jailerChrootSnapshotsDir, vmstateSnapshotName))
		memPath = filepath.ToSlash(filepath.Join("/", jailerChrootSnapshotsDir, memorySnapshotName))
	}
	if err := client.LoadSnapshot(ctx, SnapshotLoadRequest{
		SnapshotPath: snapshotPath,
		MemBackend: SnapshotMemBackend{
			BackendType: "File", BackendPath: memPath,
		},
		TrackDirtyPages: trackDirtyPages,
		ResumeVM:        false,
		NetworkOverrides: []SnapshotNetworkOverride{{
			IfaceID: defaultGuestIfaceID, HostDevName: tapDevice,
		}},
	}); err != nil {
		return fmt.Errorf("load Firecracker snapshot: %w", err)
	}
	return nil
}
