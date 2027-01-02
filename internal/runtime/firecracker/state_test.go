package firecracker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestSandboxDirRejectsUnsafeIDs(t *testing.T) {
	root := t.TempDir()
	for _, sandboxID := range []string{"", ".", "..", "a/b", "a\\b", "a\x00b"} {
		_, err := sandboxDir(root, sandboxID)
		require.ErrorIs(t, err, ErrInvalidConfig, "sandbox id %q", sandboxID)
	}
}

func TestStateRoundTrip(t *testing.T) {
	root := t.TempDir()
	directory, err := ensureSandboxDir(root, "sandbox-1")
	require.NoError(t, err)

	state := &SandboxState{
		Config:     fastletapi.RuntimeSandboxConfig{Desired: fastletapi.SandboxDesiredSpec{Image: "example.com/app:v1"}, Identity: fastletapi.SandboxIdentity{SandboxUID: "sandbox-1"}},
		Phase:      PhaseRunning,
		PID:        4242,
		APIAddress: filepath.Join(directory, "api.sock"),
		CreatedAt:  1720000000,
	}
	require.NoError(t, saveState(directory, state))

	loaded, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, state.Config.Identity.SandboxUID, loaded.Config.Identity.SandboxUID)
	require.Equal(t, state.Config.Desired.Image, loaded.Config.Desired.Image)
	require.Equal(t, PhaseRunning, loaded.Phase)
	require.Equal(t, 4242, loaded.PID)
	require.Equal(t, state.APIAddress, loaded.APIAddress)
}

func TestLoadStateRejectsIncomplete(t *testing.T) {
	root := t.TempDir()
	directory, err := ensureSandboxDir(root, "sandbox-1")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath(directory), []byte(`{"phase":"Running"}`), 0o600))

	_, err = loadState(directory)
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestListAndRemoveSandboxDirs(t *testing.T) {
	root := t.TempDir()
	first, err := ensureSandboxDir(root, "sandbox-1")
	require.NoError(t, err)
	second, err := ensureSandboxDir(root, "sandbox-2")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, sandboxStateDir, "not a valid id!"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, sandboxStateDir, ".removing@sandbox-3@deadbeefdeadbeef"), 0o750))

	directories, err := listSandboxDirs(root)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{first, second}, directories)

	require.NoError(t, os.WriteFile(filepath.Join(first, instanceRootfsName), []byte("rootfs"), 0o600))
	require.NoError(t, removeSandboxDir(first))
	_, err = os.Stat(first)
	require.True(t, os.IsNotExist(err))
	_, err = loadState(first)
	require.True(t, os.IsNotExist(err))
	// Repeating removal of an absent directory is idempotent and leaves no .removing@ residue.
	require.NoError(t, removeSandboxDir(first))
	entries, err := os.ReadDir(filepath.Join(root, sandboxStateDir))
	require.NoError(t, err)
	for _, entry := range entries {
		require.NotContains(t, entry.Name(), ".removing@sandbox-1@")
	}
}

func TestRemoveSandboxDirReapsTombstonesOnRetryAndStaleGC(t *testing.T) {
	root := t.TempDir()
	base := filepath.Join(root, sandboxStateDir)

	// Simulate an interrupted deletion tombstone for "sb" plus a sibling "sb-1"
	// tombstone that must never be conflated by prefix matching.
	tombstoneSB := filepath.Join(base, ".removing@sb@0123456789abcdef")
	tombstoneSB1 := filepath.Join(base, ".removing@sb-1@fedcba9876543210")
	require.NoError(t, os.MkdirAll(tombstoneSB, 0o750))
	require.NoError(t, os.MkdirAll(tombstoneSB1, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(tombstoneSB, instanceRootfsName), []byte("leftover"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(tombstoneSB1, instanceRootfsName), []byte("sibling"), 0o600))

	// Retrying removeSandboxDir for the now-absent "sb" reaps its tombstone
	// without touching sibling "sb-1".
	sbDir, err := sandboxDir(root, "sb")
	require.NoError(t, err)
	require.NoError(t, removeSandboxDir(sbDir))
	require.NoDirExists(t, tombstoneSB)
	require.DirExists(t, tombstoneSB1)

	// Fresh tombstones survive stale GC; aged tombstones are reaped.
	reapStaleRemovingSandboxDirs(root, time.Hour)
	require.DirExists(t, tombstoneSB1)
	oldTime := time.Now().Add(-2 * time.Hour)
	require.NoError(t, os.Chtimes(tombstoneSB1, oldTime, oldTime))
	reapStaleRemovingSandboxDirs(root, time.Hour)
	require.NoDirExists(t, tombstoneSB1)

	// Verify permission-failure retry semantics when non-root.
	if os.Geteuid() != 0 {
		dir, err := ensureSandboxDir(root, "sb-perm")
		require.NoError(t, err)
		lockedSub := filepath.Join(dir, "locked")
		require.NoError(t, os.MkdirAll(lockedSub, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(lockedSub, "file"), []byte("x"), 0o600))
		require.NoError(t, os.Chmod(lockedSub, 0o500))
		t.Cleanup(func() {
			entries, _ := os.ReadDir(base)
			for _, e := range entries {
				_ = os.Chmod(filepath.Join(base, e.Name(), "locked"), 0o700)
			}
		})

		err = removeSandboxDir(dir)
		require.Error(t, err, "first removal must fail while nested dir is read-only")
		require.NoDirExists(t, dir, "original uid path is atomically hidden into a tombstone")

		// Retrying while still read-only must keep failing instead of silently succeeding.
		require.Error(t, removeSandboxDir(dir))

		// Restore permissions on the tombstone and verify retry completes cleanup.
		entries, err := os.ReadDir(base)
		require.NoError(t, err)
		foundTombstone := ""
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".removing@sb-perm@") {
				foundTombstone = filepath.Join(base, e.Name())
				require.NoError(t, os.Chmod(filepath.Join(foundTombstone, "locked"), 0o700))
			}
		}
		require.NotEmpty(t, foundTombstone)
		require.NoError(t, removeSandboxDir(dir))
		require.NoDirExists(t, foundTombstone)
	}
}

func TestRemoveSandboxDirRefusesRoot(t *testing.T) {
	root := t.TempDir()
	err := removeSandboxDir(filepath.Join(root, sandboxStateDir))
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestSaveStateReplacesWithoutTruncatingPreviousRecord(t *testing.T) {
	directory := t.TempDir()
	state := &SandboxState{Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: "sandbox-1"}}, Phase: PhaseStarting}
	require.NoError(t, saveState(directory, state))
	old, err := os.Open(metaPath(directory))
	require.NoError(t, err)
	defer old.Close()
	state.Phase = PhaseRunning
	state.PID = 42
	require.NoError(t, saveState(directory, state))
	var previous SandboxState
	require.NoError(t, json.NewDecoder(old).Decode(&previous))
	require.Equal(t, PhaseStarting, previous.Phase)
	current, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, 42, current.PID)
	info, err := os.Stat(metaPath(directory))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}
