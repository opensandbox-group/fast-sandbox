package fsimage

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
)

func TestRevalidateAncestorsOrderAndBoundaries(t *testing.T) {
	root := filepath.Join(t.TempDir(), "volstore")
	target := filepath.Join(root, "claims", "ns-a", "claim-1", "disk.ext4")

	t.Run("walks top-down from root to parent dir", func(t *testing.T) {
		var visited []string
		revalidateAncestors(root, target, func(p string) error {
			visited = append(visited, p)
			return nil
		})
		assert.Equal(t, []string{
			root,
			filepath.Join(root, "claims"),
			filepath.Join(root, "claims", "ns-a"),
			filepath.Join(root, "claims", "ns-a", "claim-1"),
		}, visited)
	})

	t.Run("stops early when an ancestor truly does not exist after parent sync", func(t *testing.T) {
		var visited []string
		revalidateAncestors(root, target, func(p string) error {
			visited = append(visited, p)
			if p == filepath.Join(root, "claims") {
				return os.ErrNotExist
			}
			return nil
		})
		assert.Equal(t, []string{
			root,
			filepath.Join(root, "claims"),
		}, visited)
	})

	t.Run("ignores paths outside root", func(t *testing.T) {
		var called int
		revalidateAncestors(root, filepath.Join(filepath.Dir(root), "other", "disk.ext4"), func(string) error {
			called++
			return nil
		})
		assert.Equal(t, 0, called)
	})
}

func stageSyntheticClaim(t *testing.T, creatorUID string) (stagedDir, diskUUID string) {
	t.Helper()
	stagedDir = filepath.Join(t.TempDir(), "staged-claim")
	require.NoError(t, os.MkdirAll(filepath.Join(stagedDir, "leases"), dirPerm))
	diskUUID = uuid.NewString()
	writeSyntheticExt4(
		t,
		filepath.Join(stagedDir, "disk.ext4"),
		4<<20,
		ext4FeatureIncompatCsumSeed,
		ext4FeatureRoCompatMetaCsum,
		ext4Magic,
	)
	require.NoError(t, StampUUIDFile(filepath.Join(stagedDir, "disk.ext4"), diskUUID))
	require.NoError(t, WriteMeta(filepath.Join(stagedDir, "meta.json"), ClaimMeta{
		SchemaVersion:       MetaSchemaVersion,
		FSUUID:              diskUUID,
		SizeBytes:           4 << 20,
		VolumeEpoch:         1,
		CreatedAt:           time.Now().UTC(),
		CreatedBySandboxUID: creatorUID,
	}))
	return stagedDir, diskUUID
}

func TestStoreRevalidatesNegativeDentryOnCrossNodePrepareAndRelease(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	layout := Layout{Root: root}

	// Pre-stage a valid claim outside root so we can move it into place on the
	// first ancestor sync (simulating a cross-node NFSv4 claim hidden by a
	// stale negative dentry until statx(AT_STATX_FORCE_SYNC) refreshes the
	// parent directory's change attribute).
	stagedDir, diskUUID := stageSyntheticClaim(t, "creator-uid")
	claimDir := layout.ClaimDir("default", "cross-node-claim")
	leasesDir := layout.ClaimLeasesDir("default", "cross-node-claim")

	var mu sync.Mutex
	var synced []string
	var materialized atomic.Bool

	store, err := NewStore(StoreConfig{
		DriverKind: volumecontract.DriverKind("nfs4"),
		MountPath:  root,
		NodeName:   "worker-b",
		Locker:     NewOFDLocker(),
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	store.syncPath = func(p string) error {
		mu.Lock()
		synced = append(synced, p)
		mu.Unlock()
		if p == root && materialized.CompareAndSwap(false, true) {
			require.NoError(t, os.MkdirAll(filepath.Dir(claimDir), dirPerm))
			require.NoError(t, os.Rename(stagedDir, claimDir))
		}
		_, err := os.Stat(p)
		return err
	}

	owner := fastletapi.SandboxIdentity{
		Namespace:          "default",
		Name:               "reader-1",
		SandboxUID:         "reader-uid-1",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-b",
	}

	// Prepare with CreateIfNotExists=false initially sees ENOENT, triggers
	// top-down ancestor revalidation, discovers the claim, and succeeds.
	prepared, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "cross-node-claim",
		ReadOnly:          true,
		CreateIfNotExists: false,
	})
	require.NoError(t, err)
	assert.Equal(t, diskUUID, prepared.FSUUID)

	mu.Lock()
	assert.Contains(t, synced, root, "ENOENT must revalidate ancestors starting at root")
	assert.Contains(t, synced, leasesDir, "ReadLeaseInventory must refresh leasesDir")
	synced = nil
	mu.Unlock()

	// Subsequent cache-hit MarkMounted/Release must not trigger ancestor
	// negative-dentry walks; only leasesDir is refreshed before reading leases.
	require.NoError(t, store.MarkMounted(ctx, owner, "cross-node-claim"))
	require.NoError(t, store.Release(ctx, owner, "cross-node-claim", volumecontract.ReleaseOptions{}))

	mu.Lock()
	assert.NotContains(t, synced, root, "cache-hit MarkMounted/Release must not walk ancestors")
	assert.Contains(t, synced, leasesDir, "Release must refresh leasesDir before reading leases")
	mu.Unlock()
}

func TestStoreReconcileClaimRevalidatesNegativeDentry(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	layout := Layout{Root: root}

	stagedDir, _ := stageSyntheticClaim(t, "dead-uid")
	// Stage lock files and a dead Paused lease so ReconcileClaim has work to do.
	require.NoError(t, os.WriteFile(filepath.Join(stagedDir, "lock"), nil, filePerm))
	require.NoError(t, os.WriteFile(filepath.Join(stagedDir, "leases", ".ctl.lock"), nil, filePerm))
	require.NoError(t, WriteLease(filepath.Join(stagedDir, "leases", "rw.json"), LeaseRecord{
		SandboxUID:  "dead-uid",
		SandboxName: "dead-sb",
		Node:        "worker-a",
		State:       LeaseStatePaused,
		Epoch:       1,
		UpdatedAt:   time.Now().UTC().Add(-time.Hour),
	}))

	claimDir := layout.ClaimDir("default", "reconcile-cross-node")
	var materialized atomic.Bool

	store, err := NewStore(StoreConfig{
		DriverKind: volumecontract.DriverKind("nfs4"),
		MountPath:  root,
		NodeName:   "worker-b",
		Locker:     NewOFDLocker(),
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	store.syncPath = func(p string) error {
		if p == root && materialized.CompareAndSwap(false, true) {
			require.NoError(t, os.MkdirAll(filepath.Dir(claimDir), dirPerm))
			require.NoError(t, os.Rename(stagedDir, claimDir))
		}
		_, err := os.Stat(p)
		return err
	}

	res, err := store.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace:          "default",
		ClaimName:          "reconcile-cross-node",
		ExpectedSandboxUID: "dead-uid",
	}, func(_ context.Context, _, _, _ string) (bool, error) {
		return false, nil
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, res.ReclaimedLeases)
	_, statErr := os.Stat(layout.ClaimRWLeasePath("default", "reconcile-cross-node"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestStorePrepareRejectsClaimDirRenamedOnAnotherNode(t *testing.T) {
	const claimName = "renamed-claim"
	owner := fastletapi.SandboxIdentity{
		Namespace:          "default",
		Name:               "writer-1",
		SandboxUID:         "writer-uid-1",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-b",
	}

	// newStore returns a store that still resolves the claim directory at its
	// old path, although another node's auto-delete has renamed it. Refreshing
	// the namespace directory makes the rename visible.
	newStore := func(t *testing.T) (store *Store, deletingDir, oldUUID string) {
		t.Helper()
		layout := Layout{Root: t.TempDir()}
		stagedDir, oldUUID := stageSyntheticClaim(t, "creator-uid")
		claimDir := layout.ClaimDir("default", claimName)
		namespaceDir := layout.NamespaceDir("default")
		deletingDir = layout.ClaimDeletingDir("default", claimName, "creator-uid")
		require.NoError(t, os.MkdirAll(namespaceDir, dirPerm))
		require.NoError(t, os.Rename(stagedDir, claimDir))

		store, err := NewStore(StoreConfig{
			DriverKind: volumecontract.DriverKind("nfs4"),
			MountPath:  layout.Root,
			NodeName:   "worker-b",
			Locker:     NewOFDLocker(),
			Provision: ProvisionOptions{
				FormatExt4: func(_ context.Context, path string, sizeBytes int64) error {
					writeSyntheticExt4(t, path, sizeBytes, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
					return nil
				},
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })

		var renamed atomic.Bool
		store.syncPath = func(p string) error {
			if p == namespaceDir && renamed.CompareAndSwap(false, true) {
				require.NoError(t, os.Rename(claimDir, deletingDir))
			}
			_, err := os.Stat(p)
			return err
		}
		return store, deletingDir, oldUUID
	}

	t.Run("reports an existing-only claim as not found", func(t *testing.T) {
		store, deletingDir, _ := newStore(t)
		_, err := store.Prepare(context.Background(), owner, volumecontract.VolumeRequest{ClaimName: claimName})
		require.ErrorIs(t, err, volumecontract.ErrVolumeNotFound)
		assert.NoFileExists(t, filepath.Join(deletingDir, "leases", "rw.json"))
	})

	t.Run("provisions a new claim when allowed to create", func(t *testing.T) {
		store, deletingDir, oldUUID := newStore(t)
		prepared, err := store.Prepare(context.Background(), owner, volumecontract.VolumeRequest{
			ClaimName:         claimName,
			CreateIfNotExists: true,
			SizeBytes:         4 << 20,
		})
		require.NoError(t, err)
		assert.NotEqual(t, oldUUID, prepared.FSUUID)
		assert.FileExists(t, store.layout.ClaimRWLeasePath("default", claimName))
		assert.NoFileExists(t, filepath.Join(deletingDir, "leases", "rw.json"))
	})
}

func TestStoreReconcileClaimSkipsLockFileReplacedOnAnotherNode(t *testing.T) {
	layout := Layout{Root: t.TempDir()}
	stagedDir, _ := stageSyntheticClaim(t, "dead-uid")
	claimDir := layout.ClaimDir("default", "replaced-lock")
	lockPath := layout.ClaimLockPath("default", "replaced-lock")
	leasePath := layout.ClaimRWLeasePath("default", "replaced-lock")
	require.NoError(t, os.MkdirAll(filepath.Dir(claimDir), dirPerm))
	require.NoError(t, os.Rename(stagedDir, claimDir))
	require.NoError(t, os.WriteFile(lockPath, nil, filePerm))
	require.NoError(t, os.WriteFile(layout.ClaimLeaseCtlLockPath("default", "replaced-lock"), nil, filePerm))
	require.NoError(t, WriteLease(leasePath, LeaseRecord{SandboxUID: "dead-uid", SandboxName: "dead-sb", State: LeaseStatePaused, Epoch: 1}))

	store, err := NewStore(StoreConfig{
		DriverKind: volumecontract.DriverKind("nfs4"),
		MountPath:  layout.Root,
		NodeName:   "worker-b",
		Locker:     NewOFDLocker(),
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	// Another node replaced the lock file. Only refreshing the claim directory
	// makes the new inode visible.
	var replaced atomic.Bool
	store.syncPath = func(p string) error {
		if p == claimDir && replaced.CompareAndSwap(false, true) {
			newLock := filepath.Join(claimDir, "lock.new")
			require.NoError(t, os.WriteFile(newLock, nil, filePerm))
			require.NoError(t, os.Rename(newLock, lockPath))
		}
		_, err := os.Stat(p)
		return err
	}

	res, err := store.ReconcileClaim(context.Background(), volumecontract.VolumeClaimReconcileRequest{
		Namespace: "default",
		ClaimName: "replaced-lock",
	}, func(context.Context, string, string, string) (bool, error) { return false, nil }, nil)
	require.NoError(t, err)
	assert.Zero(t, res.ReclaimedLeases)
	assert.FileExists(t, leasePath)
}

func TestStorePrepareRefreshesLeaseFileRemovedOnAnotherNode(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	layout := Layout{Root: root}

	stagedDir, diskUUID := stageSyntheticClaim(t, "victim-uid")
	claimDir := layout.ClaimDir("default", "released-claim")
	require.NoError(t, os.MkdirAll(filepath.Dir(claimDir), dirPerm))
	require.NoError(t, os.Rename(stagedDir, claimDir))

	// The lease stays readable on this node until the file itself is
	// refreshed, the way an NFSv4.1 client keeps serving rw.json after
	// another node has released it.
	rwPath := layout.ClaimRWLeasePath("default", "released-claim")
	require.NoError(t, WriteLease(rwPath, LeaseRecord{
		SandboxUID: "victim-uid",
		State:      LeaseStateRunning,
	}))

	store, err := NewStore(StoreConfig{
		DriverKind: volumecontract.DriverKind("nfs4"),
		MountPath:  root,
		NodeName:   "worker-a",
		Locker:     NewOFDLocker(),
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	store.syncPath = func(p string) error {
		if p == rwPath {
			require.NoError(t, removeIfExists(rwPath))
		}
		_, err := os.Stat(p)
		return err
	}

	prepared, err := store.Prepare(ctx, fastletapi.SandboxIdentity{
		Namespace:          "default",
		Name:               "reader-1",
		SandboxUID:         "reader-uid-1",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-a",
	}, volumecontract.VolumeRequest{
		ClaimName: "released-claim",
		ReadOnly:  true,
	})
	require.NoError(t, err)
	assert.Equal(t, diskUUID, prepared.FSUUID)
}

func TestStorePrepareRefreshesMetaReplacedOnAnotherNode(t *testing.T) {
	root := t.TempDir()
	layout := Layout{Root: root}

	stagedDir, _ := stageSyntheticClaim(t, "creator-uid")
	claimDir := layout.ClaimDir("default", "fenced-claim")
	require.NoError(t, os.MkdirAll(filepath.Dir(claimDir), dirPerm))
	require.NoError(t, os.Rename(stagedDir, claimDir))

	store, err := NewStore(StoreConfig{
		DriverKind: volumecontract.DriverKind("nfs4"),
		MountPath:  root,
		NodeName:   "worker-a",
		Locker:     NewOFDLocker(),
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	// Another node has marked the claim for recovery; this node sees that
	// only once meta.json itself is refreshed.
	metaPath := layout.ClaimMetaPath("default", "fenced-claim")
	store.syncPath = func(p string) error {
		if p == metaPath {
			meta, err := ReadMeta(metaPath)
			require.NoError(t, err)
			meta.NeedsRecovery = true
			require.NoError(t, WriteMeta(metaPath, meta))
		}
		_, err := os.Stat(p)
		return err
	}

	_, err = store.Prepare(context.Background(), fastletapi.SandboxIdentity{
		Namespace:          "default",
		Name:               "reader-1",
		SandboxUID:         "reader-uid-1",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-a",
	}, volumecontract.VolumeRequest{
		ClaimName: "fenced-claim",
		ReadOnly:  true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)
}
