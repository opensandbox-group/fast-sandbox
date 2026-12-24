package fsimage

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
)

const sharedClaim = "shared"

func createSharedClaim(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	creator := testIdentity("creator")
	_, err := store.Prepare(ctx, creator, volumecontract.VolumeRequest{ClaimName: sharedClaim, SizeBytes: 4 << 20, CreateIfNotExists: true})
	require.NoError(t, err)
	require.NoError(t, store.Release(ctx, creator, sharedClaim, volumecontract.ReleaseOptions{}))
}

func holdControlLock(t *testing.T, store *Store, mode LockMode) LockHandle {
	t.Helper()
	handle, err := store.Locker().TryLock(store.Layout().ClaimLeaseCtlLockPath("default", sharedClaim), mode)
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Unlock() })
	return handle
}

func shortContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

func TestReadersAttachWhileAnotherReaderHoldsControlLock(t *testing.T) {
	for name, locker := range map[string]Locker{"ofd": NewOFDLocker(), "flock": NewFlockLocker()} {
		t.Run(name, func(t *testing.T) {
			store := newTestStore(t, t.TempDir(), nil)
			store.locker = locker
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			createSharedClaim(t, store)
			reader := testIdentity("reader")
			otherReader := holdControlLock(t, store, LockShared)

			_, err := store.Prepare(shortContext(t), reader, volumecontract.VolumeRequest{ClaimName: sharedClaim, ReadOnly: true})
			require.NoError(t, err)
			require.NoError(t, store.MarkMounted(shortContext(t), reader, sharedClaim))

			err = store.Release(shortContext(t), reader, sharedClaim, volumecontract.ReleaseOptions{})
			require.ErrorIs(t, err, context.DeadlineExceeded, "Release may delete the claim, so it must wait for attaching readers")

			require.NoError(t, otherReader.Unlock())
			require.NoError(t, store.Release(context.Background(), reader, sharedClaim, volumecontract.ReleaseOptions{}))
		})
	}
}

func TestAttachWaitsForExclusiveControlLock(t *testing.T) {
	store := newTestStore(t, t.TempDir(), nil)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	createSharedClaim(t, store)
	reader := testIdentity("reader")
	req := volumecontract.VolumeRequest{ClaimName: sharedClaim, ReadOnly: true}
	_, err := store.Prepare(context.Background(), reader, req)
	require.NoError(t, err)

	holdControlLock(t, store, LockExclusive)
	_, err = store.Prepare(shortContext(t), testIdentity("late-reader"), req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, store.MarkMounted(shortContext(t), reader, sharedClaim), context.DeadlineExceeded)
}

func TestWriterAttachWaitsForSharedControlLock(t *testing.T) {
	store := newTestStore(t, t.TempDir(), nil)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	createSharedClaim(t, store)
	writer := testIdentity("writer")
	req := volumecontract.VolumeRequest{ClaimName: sharedClaim}

	reader := holdControlLock(t, store, LockShared)
	_, err := store.Prepare(shortContext(t), writer, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, reader.Unlock())

	_, err = store.Prepare(context.Background(), writer, req)
	require.NoError(t, err)
	holdControlLock(t, store, LockShared)
	require.ErrorIs(t, store.MarkMounted(shortContext(t), writer, sharedClaim), context.DeadlineExceeded)
}

func TestMarkMountedRejectsAccessModeChangedWhileWaiting(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, t.TempDir(), nil)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	createSharedClaim(t, store)
	owner := testIdentity("reader")
	_, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{ClaimName: sharedClaim, ReadOnly: true})
	require.NoError(t, err)

	hold := holdControlLock(t, store, LockExclusive)
	marked := make(chan error, 1)
	go func() { marked <- store.MarkMounted(ctx, owner, sharedClaim) }()
	time.Sleep(25 * time.Millisecond)

	// The same instance comes back as a writer of a claim that needs recovery.
	layout := store.Layout()
	key := handleKey{"default", sharedClaim, owner.SandboxUID}
	removed, _, _ := store.deleteHandleMatchingFence(key, fenceFromIdentity(owner))
	_, _, err = store.installHandle(key, &activeHandle{lock: removed.lock, fence: removed.fence})
	require.NoError(t, err)
	meta, err := ReadMeta(layout.ClaimMetaPath("default", sharedClaim))
	require.NoError(t, err)
	meta.NeedsRecovery = true
	require.NoError(t, WriteMeta(layout.ClaimMetaPath("default", sharedClaim), meta))
	require.NoError(t, WriteLease(layout.ClaimRWLeasePath("default", sharedClaim),
		leaseRecordFor(owner, "node-a", volumecontract.CacheTypeUnsafe, LeaseStateRunning, meta.VolumeEpoch, time.Now())))
	require.NoError(t, hold.Unlock())

	require.ErrorIs(t, <-marked, volumecontract.ErrVolumeNotPrepared)
	meta, err = ReadMeta(layout.ClaimMetaPath("default", sharedClaim))
	require.NoError(t, err)
	require.True(t, meta.NeedsRecovery, "metadata must not be written under a shared lock")
}

func TestReaderAttachDoesNotReadOtherReaderLeases(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, t.TempDir(), nil)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	createSharedClaim(t, store)
	require.NoError(t, os.WriteFile(store.Layout().ClaimROLeasePath("default", sharedClaim, "other"), []byte("{"), filePerm))

	reader := testIdentity("reader")
	_, err := store.Prepare(ctx, reader, volumecontract.VolumeRequest{ClaimName: sharedClaim, ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, store.MarkMounted(ctx, reader, sharedClaim))
}

// The claim lock is shared between readers, so only the control lock keeps two
// of them from provisioning the same disk.
func TestConcurrentReadersProvisionNewClaimOnce(t *testing.T) {
	const readers = 8
	root := t.TempDir()
	start := make(chan struct{})
	uuids := make([]string, readers)
	errs := make([]error, readers)
	var wg sync.WaitGroup
	for i := range readers {
		store := newTestStore(t, root, nil)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		wg.Go(func() {
			<-start
			prepared, err := store.Prepare(context.Background(), testIdentity(fmt.Sprintf("reader-%d", i)), volumecontract.VolumeRequest{
				ClaimName: sharedClaim, SizeBytes: 4 << 20, ReadOnly: true, CreateIfNotExists: true,
			})
			uuids[i], errs[i] = prepared.FSUUID, err
		})
	}
	close(start)
	wg.Wait()
	for i := range readers {
		require.NoError(t, errs[i])
		require.Equal(t, uuids[0], uuids[i], "every reader must get the same disk")
	}
}

func TestConcurrentGenerationsOfOneReaderCannotShareLease(t *testing.T) {
	const generations = 4
	for range 25 {
		root := t.TempDir()
		stores := make([]*Store, generations)
		owners := make([]fastletapi.SandboxIdentity, generations)
		for i := range stores {
			stores[i] = newTestStore(t, root, nil)
			owners[i] = testIdentity("reader")
			owners[i].InstanceGeneration = int64(i + 1)
			owners[i].RuntimeInstanceID = fmt.Sprintf("rt-%d", i+1)
		}
		createSharedClaim(t, stores[0])

		start := make(chan struct{})
		errs := make([]error, generations)
		var wg sync.WaitGroup
		for i := range stores {
			wg.Go(func() {
				<-start
				_, errs[i] = stores[i].Prepare(context.Background(), owners[i], volumecontract.VolumeRequest{ClaimName: sharedClaim, ReadOnly: true})
			})
		}
		close(start)
		wg.Wait()

		lease, err := ReadLease(stores[0].Layout().ClaimROLeasePath("default", sharedClaim, "reader"))
		require.NoError(t, err)
		for i, err := range errs {
			if lease.InstanceGeneration == owners[i].InstanceGeneration {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced, "generation %d attached without owning the lease", i+1)
			}
			require.NoError(t, stores[i].Close())
		}
	}
}
