package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"fast-sandbox/internal/firecrackervmm"
)

const managedRootfsCaptureVersion = "1.17.0"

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

func verifyPreparedOCIVMM(ociRoot, id string, selected *firecrackervmm.Selection) error {
	if selected == nil {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(ociRoot, "sandboxes", id, "state.json"))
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
		return fmt.Errorf("prepared OCI VMM selection disagrees with manifest")
	}
	return nil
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
