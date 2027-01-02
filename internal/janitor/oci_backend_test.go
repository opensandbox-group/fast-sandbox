package janitor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestOCICleanupKeepsOtherPodsAndRetainsFailedPack(t *testing.T) {
	root := t.TempDir()
	for _, pod := range []string{"old-pod", "replacement-pod"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, "oci/pods", pod, "sandboxes/same-sandbox"), 0750))
	}
	for _, name := range []string{".locks", ".manifest-cache"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, "oci/pods/old-pod/sandboxes", name), 0750))
	}
	staging := filepath.Join(root, "snapshots/old-pod/snapshot-a")
	require.NoError(t, os.MkdirAll(staging, 0750))
	raw, err := json.Marshal(fastletapi.SandboxIdentity{FastletPodUID: "old-pod"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staging, ".pack-owner.json"), raw, 0600))
	backend := NewOCIBackend(root)
	resources, err := backend.Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, resources, 3)
	var commands [][]string
	backend.run = func(_ context.Context, args ...string) error { commands = append(commands, args); return nil }
	for _, resource := range resources {
		if resource.ResourceID == "sandbox/old-pod/same-sandbox" {
			require.NoError(t, backend.Cleanup(context.Background(), resource))
		}
	}
	require.Len(t, commands, 1)
	require.Contains(t, commands[0], filepath.Join(root, "oci/pods/old-pod/sandboxes"))
	require.NotContains(t, commands[0], filepath.Join(root, "oci/pods/replacement-pod/sandboxes"))
	for _, resource := range resources {
		if resource.ResourceID != "pack/old-pod/snapshot-a" {
			continue
		}
		backend.run = func(context.Context, ...string) error { return errors.New("device busy") }
		require.ErrorContains(t, backend.Cleanup(context.Background(), resource), "device busy")
		require.DirExists(t, staging)
		require.NoError(t, os.WriteFile(filepath.Join(staging, ".pack-owner.json"), []byte(`{"fastletPodUid":"replacement-pod"}`), 0600))
		require.ErrorContains(t, backend.Cleanup(context.Background(), resource), "ownership")
	}
}

func TestOCISharedSnapfilesOrphanIdentity(t *testing.T) {
	root := t.TempDir()
	for _, pod := range []string{"old-pod", "replacement-pod"} {
		home := filepath.Join(root, "oci/pods", pod, "sandboxes/.snapfiles", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
		require.NoError(t, os.MkdirAll(home, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), []byte(`{"device":null}`), 0600))
		locks := filepath.Join(filepath.Dir(home), ".locks")
		require.NoError(t, os.MkdirAll(locks, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(locks, "cache.lock"), nil, 0600))
		require.NoError(t, os.MkdirAll(filepath.Join(root, "oci/pods", pod, "runtime"), 0700))
	}
	backend := NewOCIBackend(root)
	resources, err := backend.Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, resources, 2)
	var commands [][]string
	backend.run = func(_ context.Context, args ...string) error {
		commands = append(commands, args)
		return os.RemoveAll(filepath.Join(root, "oci/pods/old-pod/sandboxes/.snapfiles", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	}
	for _, r := range resources {
		if r.FastletPodUID == "old-pod" {
			require.Equal(t, "snapfiles/old-pod", r.ResourceID)
			require.NoError(t, backend.Cleanup(context.Background(), r))
		}
	}
	require.Len(t, commands, 1)
	require.Contains(t, commands[0], "cleanup-snapfiles")
	require.Contains(t, commands[0], filepath.Join(root, "oci/pods/old-pod/sandboxes"))
	require.NoDirExists(t, filepath.Join(root, "oci/pods/old-pod"))
	require.DirExists(t, filepath.Join(root, "oci/pods/replacement-pod/sandboxes/.snapfiles/.locks"))
}

func TestOCISharedSnapfilesCleanupRetriesLockOnlyDirectory(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "oci/pods/old-pod/sandboxes/.snapfiles")
	require.NoError(t, os.MkdirAll(filepath.Join(cache, ".locks"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(cache, ".locks/cache.lock"), nil, 0600))
	backend := NewOCIBackend(root)
	resources, err := backend.Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, resources, 1, "lock-only caches must remain discoverable after an interrupted cleanup")
	backend.run = func(context.Context, ...string) error { return errors.New("device busy") }
	require.ErrorContains(t, backend.Cleanup(context.Background(), resources[0]), "device busy")
	require.DirExists(t, cache)
	backend.run = func(context.Context, ...string) error { return nil }
	require.NoError(t, backend.Cleanup(context.Background(), resources[0]))
	require.NoDirExists(t, filepath.Join(root, "oci/pods/old-pod"))
	require.NoError(t, backend.Cleanup(context.Background(), resources[0]), "cleanup must be idempotent")
}

func TestOCISharedSnapfilesCleanupPreservesRetainedEntries(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "oci/pods/old-pod/sandboxes/.snapfiles")
	require.NoError(t, os.MkdirAll(filepath.Join(cache, ".locks"), 0700))
	require.NoError(t, os.MkdirAll(filepath.Join(cache, "incomplete-cache"), 0700))
	backend := NewOCIBackend(root)
	resources, err := backend.Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, resources, 1)
	backend.run = func(context.Context, ...string) error { return nil }
	require.ErrorContains(t, backend.Cleanup(context.Background(), resources[0]), "retained")
	require.DirExists(t, filepath.Join(cache, "incomplete-cache"))
	require.DirExists(t, filepath.Join(cache, ".locks"))
}

func TestOCICleanupDirectTargetInspectionRemovesAttemptsInputsAndSnapshotParent(t *testing.T) {
	root := t.TempDir()
	podRoot := filepath.Join(root, "oci/pods/lost-pod")
	sbHome := filepath.Join(podRoot, "sandboxes/sb-1")
	require.NoError(t, os.MkdirAll(sbHome, 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(podRoot, "runtime"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(podRoot, "attempts"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(podRoot, "attempts/sb-1.json"), []byte(`{}`), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(podRoot, "inputs"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(podRoot, "inputs/sb-1.json"), []byte(`{}`), 0o600))

	packDir := filepath.Join(root, "snapshots/lost-pod/snap-1")
	require.NoError(t, os.MkdirAll(packDir, 0o750))
	ownerRaw, err := json.Marshal(fastletapi.SandboxIdentity{FastletPodUID: "lost-pod"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(packDir, ".pack-owner.json"), ownerRaw, 0o600))

	backend := NewOCIBackend(root)
	resources, err := backend.Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, resources, 2)

	// Corrupt an unrelated pod's .pack-owner.json so a full b.Scan inside Cleanup would fail;
	// direct target inspection must isolate Cleanup to the requested resource.
	corruptPack := filepath.Join(root, "snapshots/other-pod/snap-bad")
	require.NoError(t, os.MkdirAll(corruptPack, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(corruptPack, ".pack-owner.json"), []byte("{corrupt"), 0o600))

	backend.run = func(_ context.Context, args ...string) error {
		if len(args) >= 2 && args[len(args)-2] == "delete" {
			return os.RemoveAll(sbHome)
		}
		return nil
	}

	for _, res := range resources {
		require.NoError(t, backend.Cleanup(context.Background(), res))
		// Re-running Cleanup after the target disappeared is an idempotent no-op.
		require.NoError(t, backend.Cleanup(context.Background(), res))
	}
	require.NoDirExists(t, podRoot, "lost Pod root including attempts/inputs must be removed once sandboxes and runtime are empty")
	require.NoDirExists(t, filepath.Join(root, "snapshots/lost-pod"), "empty snapshot Pod directory must be removed after pack cleanup")
}
