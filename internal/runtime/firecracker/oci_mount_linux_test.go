//go:build linux

package firecracker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOCIInstanceBindsSnapshotSpillBeforeLaunch(t *testing.T) {
	if os.Getenv("FSB_TEST_MOUNTS") != "1" {
		t.Skip("requires a privileged Linux mount namespace")
	}
	stateRoot := t.TempDir()
	profile := testFirecrackerProfile(stateRoot, "")
	profile.Firecracker.JailerPath = "/usr/bin/jailer"
	spill := t.TempDir()
	t.Setenv("FAST_SANDBOX_SNAPSHOT_SPILL_DIR", spill)
	require.NoError(t, os.WriteFile(filepath.Join(spill, "visible-before-launch"), []byte("spill"), 0o600))
	jail := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), filepath.Base(profile.Firecracker.BinaryPath), truncatedSandboxID("test-oci-spill"))
	require.NoError(t, os.MkdirAll(jail, 0o750))
	defer func() {
		_ = removeJailRootDir(stateRoot, profile.Firecracker.BinaryPath, profile.Firecracker.JailerPath, "test-oci-spill")
	}()
	prepareSnapshotSpillAt(jail, spill)
	raw, err := os.ReadFile(filepath.Join(jail, jailerSpillDirName, "visible-before-launch"))
	require.NoError(t, err)
	require.Equal(t, "spill", string(raw))
}
