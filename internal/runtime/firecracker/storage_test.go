package firecracker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStateRootStorageRejectsNonXFS(t *testing.T) {
	for _, fsType := range []string{"ext4", "btrfs", "tmpfs", "overlay", "unknown"} {
		t.Run(fsType, func(t *testing.T) {
			root := t.TempDir()
			called := false
			err := probeStateRootStorage(context.Background(), root, fsType, func(context.Context, string, string) error {
				called = true
				return nil
			})
			require.ErrorContains(t, err, "must use XFS with reflink=1")
			require.ErrorContains(t, err, fsType)
			require.False(t, called, "reject filesystem before attempting a clone")
			entries, err := os.ReadDir(root)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

func TestStateRootStorageProbeCleansUp(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "success"
		if fail {
			name = "clone failure"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			cloneErr := errors.New("reflink not supported")
			called := false
			err := probeStateRootStorage(context.Background(), root, "xfs", func(_ context.Context, source, target string) error {
				called = true
				payload, err := os.ReadFile(source)
				require.NoError(t, err)
				require.NotEmpty(t, payload)
				require.Equal(t, filepath.Dir(source), filepath.Dir(target))
				// A failed cp can leave a partial target too.
				require.NoError(t, os.WriteFile(target, payload, 0o600))
				if fail {
					return cloneErr
				}
				return nil
			})
			require.True(t, called)
			if fail {
				require.ErrorIs(t, err, cloneErr)
				require.ErrorContains(t, err, "install GNU cp (coreutils)")
			} else {
				require.NoError(t, err)
			}
			entries, err := os.ReadDir(root)
			require.NoError(t, err)
			require.Empty(t, entries, "startup probes must not leave files in StateRoot")
		})
	}
}

func TestOpenBackendStorageFailureDoesNotStartRuntime(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	stateRoot := t.TempDir()
	profile := testFirecrackerProfile(stateRoot, "")
	want := errors.New("StateRoot must use XFS with reflink=1")
	checks := 0
	checkFn := func(_ context.Context, root string) error {
		checks++
		require.Equal(t, stateRoot, root)
		return want
	}
	_, err := OpenBackend(context.Background(), BackendConfig{Profile: profile, CheckStorage: checkFn})
	require.ErrorIs(t, err, want)
	_, err = OpenBackend(context.Background(), BackendConfig{Profile: profile, CheckStorage: checkFn})
	require.ErrorIs(t, err, want)
	require.Equal(t, 2, checks)

	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile:      profile,
		CheckStorage: func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = assembled.Close() })
}

func TestOpenBackendSkipsXFSValidationOnlyWhenOCIEnabled(t *testing.T) {
	for _, enabled := range []string{"true", "false", "", "invalid"} {
		t.Run("enabled="+enabled, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", enabled)
			profile := testFirecrackerProfile(t.TempDir(), "")
			storageErr := errors.New("non-XFS storage")
			called := false
			assembled, err := OpenBackend(context.Background(), BackendConfig{
				Profile: profile,
				CheckStorage: func(context.Context, string) error {
					called = true
					return storageErr
				},
			})
			if enabled == "true" {
				require.NoError(t, err)
				require.False(t, called)
				t.Cleanup(func() { _ = assembled.Close() })
			} else {
				require.ErrorIs(t, err, storageErr)
				require.True(t, called)
			}
		})
	}
}
