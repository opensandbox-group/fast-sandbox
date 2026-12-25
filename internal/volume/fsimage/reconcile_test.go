package fsimage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
)

func newTestReconcileStore(t *testing.T, root, nodeName string, nowFn func() time.Time, onConflict func(context.Context, volumecontract.VolumeClaimReconcileRequest) error) *Store {
	t.Helper()
	store, err := NewStore(StoreConfig{
		DriverKind:      "posix",
		MountPath:       root,
		NodeName:        nodeName,
		Locker:          NewOFDLocker(),
		OnLeaseConflict: onConflict,
		Now:             nowFn,
		Provision: ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, size int64) error {
				writeSyntheticExt4(t, path, size, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
				return nil
			},
			ResizeExt4: func(_ context.Context, path string, size int64) error {
				return os.Truncate(path, size)
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func reconcileTestIdentity(ns, name, uid string, gen, attempt int64) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		Namespace:          ns,
		Name:               name,
		SandboxUID:         uid,
		InstanceGeneration: gen,
		AssignmentAttempt:  attempt,
		RuntimeInstanceID:  "inst-" + uid,
		FastletPodUID:      "pod-" + uid,
	}
}

func TestReconcileClaimCrashedRunningRWOMarksNeedsRecoveryUntilRWOMarkMounted(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	now := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	crashedFastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
	ownerDead := reconcileTestIdentity("tenant-a", "sb-dead", "uid-dead", 1, 1)
	_, err := crashedFastlet.Prepare(ctx, ownerDead, volumecontract.VolumeRequest{
		ClaimName:         "vol-1",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, crashedFastlet.MarkMounted(ctx, ownerDead, "vol-1"))
	// Simulate sudden Fastlet/node crash: kernel releases lock fds while rw.json stays Running.
	require.NoError(t, crashedFastlet.Close())

	janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
	res, err := janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace: "tenant-a",
		ClaimName: "vol-1",
	}, func(_ context.Context, ns, name, uid string) (bool, error) {
		assert.Equal(t, "tenant-a", ns)
		assert.Equal(t, "sb-dead", name)
		assert.Equal(t, "uid-dead", uid)
		return false, nil
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, res.ReclaimedLeases)
	assert.True(t, res.MarkedRecovery)
	assert.False(t, res.DeletedClaim)

	meta, err := ReadMeta(janitor.Layout().ClaimMetaPath("tenant-a", "vol-1"))
	require.NoError(t, err)
	assert.True(t, meta.NeedsRecovery)
	inv, err := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "vol-1"))
	require.NoError(t, err)
	assert.True(t, inv.Empty())

	// Subsequent ROX mount must fail closed with ErrVolumeRecoveryRequired.
	nextFastlet := newTestReconcileStore(t, root, "node-b", func() time.Time { return now.Add(2 * time.Minute) }, nil)
	ownerROX := reconcileTestIdentity("tenant-a", "sb-rox", "uid-rox", 1, 1)
	_, err = nextFastlet.Prepare(ctx, ownerROX, volumecontract.VolumeRequest{
		ClaimName: "vol-1",
		ReadOnly:  true,
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, volumecontract.ErrVolumeInUse)
	assert.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)

	// RWO mount succeeds with NeedsRecovery=true and MarkMounted clears it.
	ownerRWO := reconcileTestIdentity("tenant-a", "sb-rwo", "uid-rwo", 1, 1)
	preparedRWO, err := nextFastlet.Prepare(ctx, ownerRWO, volumecontract.VolumeRequest{
		ClaimName: "vol-1",
	})
	require.NoError(t, err)
	assert.True(t, preparedRWO.NeedsRecovery)
	require.NoError(t, nextFastlet.MarkMounted(ctx, ownerRWO, "vol-1"))
	require.NoError(t, nextFastlet.Release(ctx, ownerRWO, "vol-1", volumecontract.ReleaseOptions{}))

	metaAfter, err := ReadMeta(janitor.Layout().ClaimMetaPath("tenant-a", "vol-1"))
	require.NoError(t, err)
	assert.False(t, metaAfter.NeedsRecovery)

	// Now ROX succeeds.
	preparedROX, err := nextFastlet.Prepare(ctx, ownerROX, volumecontract.VolumeRequest{
		ClaimName: "vol-1",
		ReadOnly:  true,
	})
	require.NoError(t, err)
	assert.False(t, preparedROX.NeedsRecovery)
}

func TestReconcileClaimAutoDeleteHonorsCreatedBySandboxUIDAndActiveROX(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	t.Run("deletes autoDelete claim when creator dies and leases empty", func(t *testing.T) {
		root := t.TempDir()
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		creator := reconcileTestIdentity("tenant-a", "sb-creator", "uid-creator", 1, 1)
		_, err := fastlet.Prepare(ctx, creator, volumecontract.VolumeRequest{
			ClaimName:           "ephemeral-1",
			DefaultFSUUID:       uuid.NewString(),
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)
		_, err = fastlet.SyncPause(ctx, creator, "ephemeral-1")
		require.NoError(t, err)

		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		res, err := janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
			Namespace:          "tenant-a",
			ClaimName:          "ephemeral-1",
			ExpectedSandboxUID: "uid-creator",
		}, func(context.Context, string, string, string) (bool, error) {
			return false, nil
		}, nil)
		require.NoError(t, err)
		assert.True(t, res.DeletedClaim)
		assert.False(t, res.MarkedRecovery, "Paused lease reclamation must not set needsRecovery")
		_, statErr := os.Stat(janitor.Layout().ClaimDir("tenant-a", "ephemeral-1"))
		assert.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("never deletes recreated claim with newer createdBySandboxUID", func(t *testing.T) {
		root := t.TempDir()
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		newer := reconcileTestIdentity("tenant-a", "sb-new", "uid-new", 1, 1)
		_, err := fastlet.Prepare(ctx, newer, volumecontract.VolumeRequest{
			ClaimName:           "recreated-1",
			DefaultFSUUID:       uuid.NewString(),
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)
		_, err = fastlet.SyncPause(ctx, newer, "recreated-1")
		require.NoError(t, err)

		// Old Paused delete arrives late with stale expectedSandboxUID="uid-old".
		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		res, err := janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
			Namespace:          "tenant-a",
			ClaimName:          "recreated-1",
			ExpectedSandboxUID: "uid-old",
		}, func(context.Context, string, string, string) (bool, error) {
			t.Fatalf("liveness check must not run for unrelated newer UID")
			return false, nil
		}, nil)
		require.NoError(t, err)
		assert.False(t, res.DeletedClaim)
		assert.Equal(t, 0, res.ReclaimedLeases)
		_, statErr := os.Stat(janitor.Layout().ClaimDir("tenant-a", "recreated-1"))
		require.NoError(t, statErr)
	})

	t.Run("never deletes while live ROX reader remains and still reclaims paused ROX", func(t *testing.T) {
		root := t.TempDir()
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		creator := reconcileTestIdentity("tenant-a", "sb-creator", "uid-creator", 1, 1)
		_, err := fastlet.Prepare(ctx, creator, volumecontract.VolumeRequest{
			ClaimName:           "shared-auto",
			DefaultFSUUID:       uuid.NewString(),
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)
		// Creator releases with DeleteOnTermination=false? Wait: simulate creator
		// attached ROX after initial provision (or paused ROX creator alongside live ROX).
		require.NoError(t, fastlet.Release(ctx, creator, "shared-auto", volumecontract.ReleaseOptions{}))
		// Re-create with autoDelete owned by ROX creator so another live ROX can share it.
		_, err = fastlet.Prepare(ctx, creator, volumecontract.VolumeRequest{
			ClaimName:           "shared-auto-2",
			DefaultFSUUID:       uuid.NewString(),
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)
		// Clear rw lease via SyncPause then simulate two ROX readers: creator paused + reader live.
		metaPath := fastlet.Layout().ClaimMetaPath("tenant-a", "shared-auto-2")
		meta, err := ReadMeta(metaPath)
		require.NoError(t, err)
		require.NoError(t, fastlet.Close())
		require.NoError(t, os.Remove(fastlet.Layout().ClaimRWLeasePath("tenant-a", "shared-auto-2")))

		fastlet2 := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		_, err = fastlet2.Prepare(ctx, creator, volumecontract.VolumeRequest{
			ClaimName: "shared-auto-2",
			ReadOnly:  true,
		})
		require.NoError(t, err)
		_, err = fastlet2.SyncPause(ctx, creator, "shared-auto-2")
		require.NoError(t, err)

		liveReader := reconcileTestIdentity("tenant-a", "sb-live-rox", "uid-live-rox", 1, 1)
		_, err = fastlet2.Prepare(ctx, liveReader, volumecontract.VolumeRequest{
			ClaimName: "shared-auto-2",
			ReadOnly:  true,
		})
		require.NoError(t, err)
		assert.True(t, meta.AutoDelete)

		// Even while liveReader holds LOCK_SH, deleting paused creator reclaims
		// ro-uid-creator.json cleanly without deleting the claim directory.
		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		res, err := janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
			Namespace:          "tenant-a",
			ClaimName:          "shared-auto-2",
			ExpectedSandboxUID: "uid-creator",
		}, func(_ context.Context, _, _, uid string) (bool, error) {
			return uid != "uid-creator", nil
		}, nil)
		require.NoError(t, err)
		assert.Equal(t, 1, res.ReclaimedLeases)
		assert.False(t, res.DeletedClaim)

		inv, err := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "shared-auto-2"))
		require.NoError(t, err)
		assert.NotContains(t, inv.RO, "uid-creator")
		assert.Contains(t, inv.RO, "uid-live-rox")
	})

	t.Run("idempotent success when expectedSandboxUID already gone and newer RWO holds exclusive lock", func(t *testing.T) {
		root := t.TempDir()
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		newer := reconcileTestIdentity("tenant-a", "sb-new", "uid-new", 1, 1)
		_, err := fastlet.Prepare(ctx, newer, volumecontract.VolumeRequest{
			ClaimName:         "vol-busy",
			DefaultFSUUID:     uuid.NewString(),
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)

		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		res, err := janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
			Namespace:          "tenant-a",
			ClaimName:          "vol-busy",
			ExpectedSandboxUID: "uid-old",
		}, func(context.Context, string, string, string) (bool, error) {
			return false, nil
		}, nil)
		require.NoError(t, err)
		assert.Equal(t, 0, res.ReclaimedLeases)
	})
}

func TestPrepareDropsLockBeforeJanitorHandshakePreventingROXSelfEAGAIN(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	t.Run("ROX caller drops shared lock so Janitor acquires exclusive lock and marks needsRecovery", func(t *testing.T) {
		root := t.TempDir()
		deadStore := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		deadOwner := reconcileTestIdentity("tenant-a", "sb-dead", "uid-dead", 1, 1)
		_, err := deadStore.Prepare(ctx, deadOwner, volumecontract.VolumeRequest{
			ClaimName:         "vol-handshake",
			DefaultFSUUID:     uuid.NewString(),
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		require.NoError(t, deadStore.Close())

		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		var calls atomic.Int32
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error {
			calls.Add(1)
			// Proves Fastlet dropped its ROX shared lock before invoking NodeJanitor:
			// a non-blocking exclusive lock here would fail with ErrLockContended if still held.
			res, recErr := janitor.ReconcileClaim(ctx, req, func(context.Context, string, string, string) (bool, error) {
				return false, nil
			}, nil)
			require.NoError(t, recErr)
			assert.Equal(t, 1, res.ReclaimedLeases)
			assert.True(t, res.MarkedRecovery)
			return nil
		})

		roxOwner := reconcileTestIdentity("tenant-a", "sb-rox", "uid-rox", 1, 1)
		_, err = fastlet.Prepare(ctx, roxOwner, volumecontract.VolumeRequest{
			ClaimName: "vol-handshake",
			ReadOnly:  true,
		})
		require.Error(t, err)
		assert.Equal(t, int32(1), calls.Load())
		assert.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)
	})

	t.Run("ROX caller succeeds after Janitor reclaims dead Paused RWO lease", func(t *testing.T) {
		root := t.TempDir()
		deadStore := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		deadOwner := reconcileTestIdentity("tenant-a", "sb-paused-dead", "uid-paused-dead", 1, 1)
		_, err := deadStore.Prepare(ctx, deadOwner, volumecontract.VolumeRequest{
			ClaimName:         "vol-paused-dead",
			DefaultFSUUID:     uuid.NewString(),
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		_, err = deadStore.SyncPause(ctx, deadOwner, "vol-paused-dead")
		require.NoError(t, err)

		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		var calls atomic.Int32
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error {
			calls.Add(1)
			_, recErr := janitor.ReconcileClaim(ctx, req, func(context.Context, string, string, string) (bool, error) {
				return false, nil
			}, nil)
			return recErr
		})

		roxOwner := reconcileTestIdentity("tenant-a", "sb-rox", "uid-rox", 1, 1)
		prepared, err := fastlet.Prepare(ctx, roxOwner, volumecontract.VolumeRequest{
			ClaimName: "vol-paused-dead",
			ReadOnly:  true,
		})
		require.NoError(t, err)
		assert.Equal(t, int32(1), calls.Load())
		assert.True(t, prepared.ReadOnly)
		assert.False(t, prepared.NeedsRecovery)
	})

	t.Run("live paused lease triggers at most one handshake retry", func(t *testing.T) {
		root := t.TempDir()
		store := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		aliveOwner := reconcileTestIdentity("tenant-a", "sb-alive", "uid-alive", 1, 1)
		_, err := store.Prepare(ctx, aliveOwner, volumecontract.VolumeRequest{
			ClaimName:         "vol-live-paused",
			DefaultFSUUID:     uuid.NewString(),
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		_, err = store.SyncPause(ctx, aliveOwner, "vol-live-paused")
		require.NoError(t, err)

		janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
		var calls atomic.Int32
		fastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error {
			calls.Add(1)
			_, recErr := janitor.ReconcileClaim(ctx, req, func(context.Context, string, string, string) (bool, error) {
				return true, nil
			}, nil)
			return recErr
		})

		_, err = fastlet.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-other", "uid-other", 1, 1), volumecontract.VolumeRequest{
			ClaimName: "vol-live-paused",
			ReadOnly:  true,
		})
		require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)
		assert.Equal(t, int32(1), calls.Load())
	})
}

func TestReconcileOrphansNodeShardingAndStaleFallback(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	base := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	// Local-node dead lease (updated 1m ago -> must be inspected immediately by node-a).
	localFastlet := newTestReconcileStore(t, root, "node-a", func() time.Time { return base }, nil)
	_, err := localFastlet.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-local-dead", "uid-local-dead", 1, 1), volumecontract.VolumeRequest{
		ClaimName:         "claim-local",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, localFastlet.Close())

	// Foreign-node recent dead lease (updated 5m ago -> skipped by node-a).
	foreignRecent := newTestReconcileStore(t, root, "node-b", func() time.Time { return base.Add(15 * time.Minute) }, nil)
	_, err = foreignRecent.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-foreign-recent", "uid-foreign-recent", 1, 1), volumecontract.VolumeRequest{
		ClaimName:         "claim-foreign-recent",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, foreignRecent.Close())

	// Foreign-node stale dead lease (updated 20m ago -> swept by node-a fallback).
	foreignStale := newTestReconcileStore(t, root, "node-b", func() time.Time { return base }, nil)
	_, err = foreignStale.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-foreign-stale", "uid-foreign-stale", 1, 1), volumecontract.VolumeRequest{
		ClaimName:         "claim-foreign-stale",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, foreignStale.Close())

	// Leftover expired .deleting-* dir.
	staleDeleting := filepath.Join(root, "claims", "tenant-a", ".deleting-deadbeef01020304-aabbccdd11223344")
	require.NoError(t, os.MkdirAll(staleDeleting, 0o750))
	oldTime := base
	require.NoError(t, os.Chtimes(staleDeleting, oldTime, oldTime))

	sweepTime := base.Add(20 * time.Minute)
	janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return sweepTime }, nil)

	checked := make(map[string]int)
	err = janitor.ReconcileOrphans(ctx, func(_ context.Context, _, _, uid string) (bool, error) {
		checked[uid]++
		return false, nil
	}, nil)
	require.NoError(t, err)

	assert.Equal(t, 1, checked["uid-local-dead"])
	assert.Equal(t, 0, checked["uid-foreign-recent"], "fresh foreign-node lease must not trigger K8s GET")
	assert.Equal(t, 1, checked["uid-foreign-stale"], "stale >15m foreign-node lease must be swept")

	invLocal, err := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "claim-local"))
	require.NoError(t, err)
	assert.True(t, invLocal.Empty())

	invRecent, err := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "claim-foreign-recent"))
	require.NoError(t, err)
	assert.NotNil(t, invRecent.RW)

	invStale, err := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "claim-foreign-stale"))
	require.NoError(t, err)
	assert.True(t, invStale.Empty())

	_, statErr := os.Stat(staleDeleting)
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestReconcileClaimFailsClosedOnLivenessError(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	now := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	store := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
	_, err := store.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-1", "uid-1", 1, 1), volumecontract.VolumeRequest{
		ClaimName:         "claim-err",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store.Close())

	janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
	apiErr := errors.New("apiserver timeout")
	res, err := janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace: "tenant-a",
		ClaimName: "claim-err",
	}, func(context.Context, string, string, string) (bool, error) {
		return false, apiErr
	}, nil)
	require.ErrorIs(t, err, apiErr)
	assert.Equal(t, 0, res.ReclaimedLeases)

	inv, readErr := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "claim-err"))
	require.NoError(t, readErr)
	assert.NotNil(t, inv.RW, "lease must remain intact on API error")
}

// sameFileErrLocker hands out lock handles whose SameFile check fails, as it
// can on a shared filesystem returning EIO or ESTALE.
type sameFileErrLocker struct {
	Locker
	err error
}

type sameFileErrHandle struct {
	LockHandle
	err error
}

func (h sameFileErrHandle) SameFile(string) (bool, error) { return false, h.err }

func (l sameFileErrLocker) wrap(handle LockHandle, err error) (LockHandle, error) {
	if err != nil {
		return nil, err
	}
	return sameFileErrHandle{LockHandle: handle, err: l.err}, nil
}

func (l sameFileErrLocker) TryLock(path string, mode LockMode) (LockHandle, error) {
	return l.wrap(l.Locker.TryLock(path, mode))
}

func (l sameFileErrLocker) Lock(ctx context.Context, path string, mode LockMode) (LockHandle, error) {
	return l.wrap(l.Locker.Lock(ctx, path, mode))
}

func (l sameFileErrLocker) TryLockExisting(path string, mode LockMode) (LockHandle, error) {
	return l.wrap(l.Locker.(existingLocker).TryLockExisting(path, mode))
}

func TestReconcileClaimFailsClosedOnLockVerificationError(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)
	notAlive := func(context.Context, string, string, string) (bool, error) { return false, nil }
	newJanitor := func(t *testing.T, root string) *Store {
		t.Helper()
		janitor, err := NewStore(StoreConfig{
			DriverKind: "posix",
			MountPath:  root,
			NodeName:   "node-a",
			Locker:     sameFileErrLocker{Locker: NewOFDLocker(), err: syscall.EIO},
			Now:        func() time.Time { return now.Add(time.Minute) },
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = janitor.Close() })
		return janitor
	}

	t.Run("exclusive", func(t *testing.T) {
		root := t.TempDir()
		crashed := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		_, err := crashed.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-dead", "uid-dead", 1, 1), volumecontract.VolumeRequest{
			ClaimName:         "claim-eio",
			DefaultFSUUID:     uuid.NewString(),
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		require.NoError(t, crashed.Close())

		janitor := newJanitor(t, root)
		_, err = janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
			Namespace:          "tenant-a",
			ClaimName:          "claim-eio",
			ExpectedSandboxUID: "uid-dead",
		}, notAlive, nil)
		require.ErrorIs(t, err, syscall.EIO, "an unverified lock must keep cleanup retryable")

		inv, readErr := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "claim-eio"))
		require.NoError(t, readErr)
		assert.NotNil(t, inv.RW, "the dead lease is still there to reclaim on retry")
	})

	t.Run("contended", func(t *testing.T) {
		root := t.TempDir()
		reader := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
		t.Cleanup(func() { _ = reader.Close() })
		_, err := reader.Prepare(ctx, reconcileTestIdentity("tenant-a", "sb-reader", "uid-reader", 1, 1), volumecontract.VolumeRequest{
			ClaimName:         "claim-eio",
			DefaultFSUUID:     uuid.NewString(),
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
			ReadOnly:          true,
		})
		require.NoError(t, err)

		_, err = newJanitor(t, root).ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
			Namespace: "tenant-a",
			ClaimName: "claim-eio",
		}, notAlive, nil)
		require.ErrorIs(t, err, syscall.EIO, "an unverified lock must keep cleanup retryable")
	})
}

func TestReconcileClaimContendedRunningROXRequiresDeadSandboxAndAbsentFastletPod(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	now := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	seedStore := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
	seedWriter := reconcileTestIdentity("tenant-a", "sb-seed", "uid-seed", 1, 1)
	_, err := seedStore.Prepare(ctx, seedWriter, volumecontract.VolumeRequest{
		ClaimName:         "rox-shared",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, seedStore.MarkMounted(ctx, seedWriter, "rox-shared"))
	require.NoError(t, seedStore.Release(ctx, seedWriter, "rox-shared", volumecontract.ReleaseOptions{}))

	liveStore := newTestReconcileStore(t, root, "node-a", func() time.Time { return now }, nil)
	liveReader := reconcileTestIdentity("tenant-a", "sb-rox-live", "uid-rox-live", 1, 1)
	_, err = liveStore.Prepare(ctx, liveReader, volumecontract.VolumeRequest{
		ClaimName: "rox-shared",
		ReadOnly:  true,
	})
	require.NoError(t, err)
	require.NoError(t, liveStore.MarkMounted(ctx, liveReader, "rox-shared"))

	crashedStore := newTestReconcileStore(t, root, "node-b", func() time.Time { return now }, nil)
	deadReader1 := fastletapi.SandboxIdentity{
		Namespace:          "tenant-a",
		Name:               "sb-rox-dead-1",
		SandboxUID:         "uid-rox-dead-1",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "inst-dead-1",
		FastletPodUID:      "pod-crashed-b",
	}
	deadReader2 := fastletapi.SandboxIdentity{
		Namespace:          "tenant-a",
		Name:               "sb-rox-dead-2",
		SandboxUID:         "uid-rox-dead-2",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "inst-dead-2",
		FastletPodUID:      "pod-crashed-b",
	}
	deadReader3 := fastletapi.SandboxIdentity{
		Namespace:          "tenant-a",
		Name:               "sb-rox-dead-3",
		SandboxUID:         "uid-rox-dead-3",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "inst-dead-3",
		FastletPodUID:      "pod-crashed-b",
	}
	for _, reader := range []fastletapi.SandboxIdentity{deadReader1, deadReader2, deadReader3} {
		_, err = crashedStore.Prepare(ctx, reader, volumecontract.VolumeRequest{
			ClaimName: "rox-shared",
			ReadOnly:  true,
		})
		require.NoError(t, err)
		require.NoError(t, crashedStore.MarkMounted(ctx, reader, "rox-shared"))
	}
	// Simulate force-deleted Fastlet Pod on node-b: lock fds close while Running ro-*.json remain.
	require.NoError(t, crashedStore.Close())

	janitor := newTestReconcileStore(t, root, "node-a", func() time.Time { return now.Add(time.Minute) }, nil)
	reqDead1 := volumecontract.VolumeClaimReconcileRequest{
		Namespace:          "tenant-a",
		ClaimName:          "rox-shared",
		ExpectedSandboxUID: deadReader1.SandboxUID,
	}
	isDeadSandbox := func(_ context.Context, _, _, uid string) (bool, error) {
		return uid == liveReader.SandboxUID, nil
	}

	// 1. Without FastletPodLivenessFunc, contended Running ROX fails closed with ErrLockContended.
	_, err = janitor.ReconcileClaim(ctx, reqDead1, isDeadSandbox, nil)
	require.ErrorIs(t, err, ErrLockContended)

	// 2. While Sandbox liveness still reports alive, fail closed with ErrLockContended.
	_, err = janitor.ReconcileClaim(ctx, reqDead1,
		func(context.Context, string, string, string) (bool, error) { return true, nil },
		func(context.Context, string, string) (bool, error) { return false, nil },
	)
	require.ErrorIs(t, err, ErrLockContended)

	// 3. While owning Fastlet Pod is still alive/terminating, fail closed with ErrLockContended.
	_, err = janitor.ReconcileClaim(ctx, reqDead1, isDeadSandbox,
		func(_ context.Context, ns, podUID string) (bool, error) {
			assert.Equal(t, "tenant-a", ns)
			assert.Equal(t, "pod-crashed-b", podUID)
			return true, nil
		},
	)
	require.ErrorIs(t, err, ErrLockContended)

	// 4. Pod liveness API error propagates fail-closed.
	podAPIErr := errors.New("pod list unavailable")
	_, err = janitor.ReconcileClaim(ctx, reqDead1, isDeadSandbox,
		func(context.Context, string, string) (bool, error) { return false, podAPIErr },
	)
	require.ErrorIs(t, err, podAPIErr)

	// 5. Once Sandbox is dead and owning Fastlet Pod is confirmed absent, ExpectedSandboxUID reclaims ro-uid-rox-dead-1.json while liveReader holds LOCK_SH.
	res, err := janitor.ReconcileClaim(ctx, reqDead1, isDeadSandbox,
		func(_ context.Context, ns, podUID string) (bool, error) {
			return podUID != "pod-crashed-b", nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, 1, res.ReclaimedLeases)
	assert.False(t, res.MarkedRecovery)
	assert.False(t, res.DeletedClaim)

	// 6. Sweep / un-targeted ReconcileClaim reclaims remaining dead Running ROX leases and caches Pod liveness per FastletPodUID.
	var podChecks atomic.Int32
	res, err = janitor.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace: "tenant-a",
		ClaimName: "rox-shared",
	}, isDeadSandbox, func(_ context.Context, _, podUID string) (bool, error) {
		podChecks.Add(1)
		return podUID != "pod-crashed-b", nil
	})
	require.NoError(t, err)
	assert.Equal(t, 2, res.ReclaimedLeases)
	assert.Equal(t, int32(1), podChecks.Load(), "same FastletPodUID should be checked once per contended sweep")

	inv, err := ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "rox-shared"))
	require.NoError(t, err)
	assert.Len(t, inv.RO, 1)
	assert.Contains(t, inv.RO, liveReader.SandboxUID)

	// After liveReader releases normally, 0 leases remain and an RWO writer attaches cleanly.
	require.NoError(t, liveStore.Release(ctx, liveReader, "rox-shared", volumecontract.ReleaseOptions{}))
	inv, err = ReadLeaseInventory(janitor.Layout().ClaimLeasesDir("tenant-a", "rox-shared"))
	require.NoError(t, err)
	assert.True(t, inv.Empty())

	nextWriter := reconcileTestIdentity("tenant-a", "sb-rwo-next", "uid-rwo-next", 1, 1)
	preparedRWO, err := seedStore.Prepare(ctx, nextWriter, volumecontract.VolumeRequest{
		ClaimName: "rox-shared",
	})
	require.NoError(t, err)
	assert.False(t, preparedRWO.NeedsRecovery)
}
