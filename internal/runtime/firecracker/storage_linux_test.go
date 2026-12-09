//go:build linux

package firecracker

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStateRootStorageXFS(t *testing.T) {
	root := os.Getenv("FAST_SANDBOX_XFS_TEST_ROOT")
	if root == "" {
		t.Skip("set FAST_SANDBOX_XFS_TEST_ROOT to an XFS mount for a real clone check")
	}
	dir, err := os.MkdirTemp(root, ".startup-storage-test-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	profile := testFirecrackerProfile(dir, "")
	assembled, err := OpenBackend(context.Background(), BackendConfig{Profile: profile})
	require.NoError(t, err)
	t.Cleanup(func() { _ = assembled.Close() })
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "real clone check must clean up its probe")
}

func TestStateRootStorageXFSMissingCP(t *testing.T) {
	root := os.Getenv("FAST_SANDBOX_XFS_TEST_ROOT")
	if root == "" {
		t.Skip("set FAST_SANDBOX_XFS_TEST_ROOT to an XFS mount for a real clone check")
	}
	dir, err := os.MkdirTemp(root, ".startup-storage-test-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("PATH", t.TempDir())
	require.ErrorContains(t, checkStateRootStorage(context.Background(), dir), "install GNU cp (coreutils)")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestStateRootStorageRealFilesystem(t *testing.T) {
	root := t.TempDir()
	fsType, err := stateRootFilesystemType(root)
	require.NoError(t, err)
	if fsType == "xfs" {
		t.Skip("non-XFS rejection test requires a non-XFS temporary directory")
	}
	// Exercise the production OpenBackend wiring, not an injected check.
	for _, enabled := range []string{"false", "true"} {
		t.Run("oci="+enabled, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", enabled)
			profile := testFirecrackerProfile(t.TempDir(), "")
			assembled, err := OpenBackend(context.Background(), BackendConfig{Profile: profile})
			if enabled == "true" {
				require.NoError(t, err)
				t.Cleanup(func() { _ = assembled.Close() })
			} else {
				require.ErrorContains(t, err, "must use XFS with reflink=1")
			}
		})
	}
}
