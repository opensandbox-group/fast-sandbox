package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
)

const managedRootfsCaptureVersion = "1.17.0"

func (d *Driver) selectVMM(ctx context.Context, version string) (*firecrackervmm.Selection, error) {
	return resolveVMMSelection(ctx, d.config.VMMDir, d.config.JailerPath != "", version)
}

func resolveVMMSelection(ctx context.Context, vmmDir string, jailed bool, version string) (*firecrackervmm.Selection, error) {
	if vmmDir == "" {
		return nil, nil //nolint:nilnil // Fixed-binary mode has no managed selection.
	}
	if version == "" {
		return nil, fmt.Errorf("existing artifact has no Firecracker version")
	}
	selected, err := firecrackervmm.Resolve(ctx, vmmDir, version, jailed)
	if errors.Is(err, firecrackervmm.ErrVersionUnavailable) {
		return nil, fmt.Errorf("%w: %w", ErrIncompatibleArtifact, err)
	}
	if err != nil {
		return nil, err
	}
	return &selected, nil
}

func (d *Driver) selectCachedVMM(ctx context.Context, image string) (*firecrackervmm.Selection, error) {
	if d.config.VMMDir == "" {
		return nil, nil //nolint:nilnil // Fixed-binary mode has no managed selection.
	}
	raw, err := os.ReadFile(cachedManifestPath(d.config.StateRoot, image))
	if err != nil {
		// The runtime-agent commits manifest.json last: without it the pull
		// is still in flight (or was interrupted). Report it as not ready so
		// the boot worker retries, like validateRestoreCompatibility does,
		// instead of failing the Sandbox on a transient ENOENT.
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %q has no committed manifest yet", ErrImageNotReady, image)
		}
		return nil, err
	}
	manifest, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, err
	}
	return d.selectVMM(ctx, manifest.Compatibility.FirecrackerVersion)
}

func (d *Driver) preparedVMM(ctx context.Context, id string, manifest artifacts.VMManifest) (*firecrackervmm.Selection, error) {
	selected, err := d.selectVMM(ctx, manifest.Compatibility.FirecrackerVersion)
	if err != nil || selected == nil {
		return selected, err
	}
	if err := verifyPreparedOverlayBDVMM(d.overlaybdRoot(), id, selected); err != nil {
		return nil, err
	}
	return selected, nil
}

func verifyPreparedOverlayBDVMM(overlaybdRoot, id string, selected *firecrackervmm.Selection) error {
	if selected == nil {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(overlaybdRoot, "sandboxes", id, "state.json"))
	if err != nil {
		return err
	}
	var state struct {
		VMM *firecrackervmm.Selection `json:"vmm"`
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		return err
	}
	if state.VMM == nil || state.VMM.BinaryPath != selected.BinaryPath || state.VMM.Version != selected.Version {
		return fmt.Errorf("prepared OverlayBD VMM selection disagrees with manifest")
	}
	return nil
}

func (d *Driver) selectionVersion(selected *firecrackervmm.Selection) string {
	if selected != nil {
		return selected.Version
	}
	return d.firecrackerVersion()
}

// Managed releases are verified at delivery. Compare executable contents:
// jailer copies the selected executable into its chroot, producing a new inode.
// Operators need not maintain a second digest profile for managed VMMs.
// qualifyVMMExecutable attests that the running capture process is the
// installed release binary. A selection outside the managed release layout
// has no deployment-rooted identity to attest against.
func qualifyVMMExecutable(state *SandboxState) error {
	if state.VMM == nil {
		return fmt.Errorf("rootfs-only capture requires a managed VMM release layout")
	}
	installed, err := captureFileHash(state.VMM.BinaryPath)
	if err != nil {
		return err
	}
	sum, err := captureFileHash(fmt.Sprintf("/proc/%d/exe", state.PID))
	if err != nil {
		return err
	}
	if sum != installed {
		return fmt.Errorf("VMM executable does not match qualified artifact")
	}
	return nil
}

func checkRootfsCaptureVersion(selected *firecrackervmm.Selection, version string) error {
	if selected != nil && selected.Version != version {
		return fmt.Errorf("running VMM version %s differs from persisted selection %s", version, selected.Version)
	}
	// A digest approves executable contents, not a missing lifecycle capability.
	// Custom binaries must meet the same version gate as managed releases.
	if version != managedRootfsCaptureVersion {
		return fmt.Errorf("RootfsOnly capture requires Firecracker %s; running %s", managedRootfsCaptureVersion, version)
	}
	return nil
}
