package containerd

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func newTestAnchorStore(t *testing.T, podUID string) *ownerAnchorStore {
	t.Helper()
	return &ownerAnchorStore{root: t.TempDir(), fastletPodUID: podUID}
}

func TestOwnerAnchorStoreRoundTrip(t *testing.T) {
	store := newTestAnchorStore(t, inventoryTestPodUID)
	identity := anchoredIdentity(recoverTestSandboxUID, 2, 3)
	allocation := fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
		SlotID: "slot-1", NamespacePath: "/host/netns/slot-1", IP: "172.30.0.2",
	}}

	require.Nil(t, mustLoadAnchor(t, store, identity.SandboxUID), "a missing anchor reports absence")

	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocation,
	}))
	anchor := mustLoadAnchor(t, store, identity.SandboxUID)
	require.Equal(t, identity, anchor.Identity)
	require.Equal(t, allocation, anchor.Allocation)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)

	// Rewriting the same anchor replaces the file atomically.
	anchor.Phase = ownerAnchorPhaseDeleting
	require.NoError(t, store.save(anchor))
	anchor = mustLoadAnchor(t, store, identity.SandboxUID)
	require.Equal(t, ownerAnchorPhaseDeleting, anchor.Phase)

	require.NoError(t, store.remove(identity.SandboxUID))
	require.Nil(t, mustLoadAnchor(t, store, identity.SandboxUID))
	require.NoError(t, store.remove(identity.SandboxUID), "removing an absent anchor is idempotent")
}

func TestOwnerAnchorStoreScopesByPodUID(t *testing.T) {
	root := t.TempDir()
	identity := anchoredIdentity(recoverTestSandboxUID, 1, 1)
	current := &ownerAnchorStore{root: root, fastletPodUID: "pod-current"}
	retired := &ownerAnchorStore{root: root, fastletPodUID: "pod-retired"}

	require.NoError(t, current.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive, Identity: identity,
	}))
	anchor := mustLoadAnchor(t, current, identity.SandboxUID)
	require.NotNil(t, anchor)
	require.Nil(t, mustLoadAnchor(t, retired, identity.SandboxUID),
		"anchors of a retired Pod incarnation must not fence a newer one")

	anchors, err := retired.list()
	require.NoError(t, err)
	require.Empty(t, anchors)
}

func TestOwnerAnchorStoreRejectsUnsafeSandboxUID(t *testing.T) {
	store := newTestAnchorStore(t, inventoryTestPodUID)
	identity := anchoredIdentity("../escape", 1, 1)

	err := store.save(&ownerAnchor{Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive, Identity: identity})
	require.ErrorContains(t, err, "not a valid owner anchor file name")
	_, err = store.load(identity.SandboxUID)
	require.ErrorContains(t, err, "not a valid owner anchor file name")
}

func TestOwnerAnchorListFailsClosedOnCorruptRecord(t *testing.T) {
	store := newTestAnchorStore(t, inventoryTestPodUID)
	identity := anchoredIdentity(recoverTestSandboxUID, 1, 1)
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive, Identity: identity,
	}))
	require.NoError(t, writeCorruptAnchor(store, "sandbox-corrupt"))

	anchors, err := store.list()
	require.ErrorContains(t, err, "parse owner anchor")
	require.Nil(t, anchors)
	_, err = store.load(identity.SandboxUID)
	require.NoError(t, err, "healthy records stay readable while the listing fails")
}

func TestOwnerAnchorLoadFailsClosedOnUnknownVersion(t *testing.T) {
	store := newTestAnchorStore(t, inventoryTestPodUID)
	identity := anchoredIdentity(recoverTestSandboxUID, 1, 1)
	path, err := store.anchorPath(identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, atomicWriteFile(path, []byte(`{"version":99,"phase":"Active","identity":{"sandboxUid":"sandbox-1"}}`), 0600))

	_, err = store.load(identity.SandboxUID)
	require.ErrorContains(t, err, "unsupported version")
}

func TestOwnerAnchorListIgnoresPartialStagingFiles(t *testing.T) {
	// A crash between temp file creation and rename leaves a .partial-* file
	// that never became an anchor: it must not fail the listing.
	store := newTestAnchorStore(t, inventoryTestPodUID)
	dir := filepath.Join(store.root, store.scopeDir())
	require.NoError(t, os.MkdirAll(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".partial-leftover"), []byte("junk"), 0600))

	anchors, err := store.list()
	require.NoError(t, err)
	require.Empty(t, anchors)
}

func TestAtomicWriteFileCommitsAndCleansStaging(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "nested", "anchor.json")
	require.NoError(t, atomicWriteFile(path, []byte("payload"), 0600))

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "payload", string(data))

	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1, "the staging temp file must be gone after commit")
}

func TestSandboxUIDLocksSerialize(t *testing.T) {
	var locks sandboxUIDLocks
	release, err := locks.acquire(context.Background(), recoverTestSandboxUID)
	require.NoError(t, err)

	secondEntered := make(chan struct{})
	go func() {
		secondRelease, acquireErr := locks.acquire(context.Background(), recoverTestSandboxUID)
		require.NoError(t, acquireErr)
		close(secondEntered)
		secondRelease()
	}()

	// The second acquirer must stay blocked while the first holds the lock.
	select {
	case <-secondEntered:
		require.FailNow(t, "the second acquirer entered while the UID was held")
	case <-time.After(75 * time.Millisecond):
	}
	release()
	<-secondEntered
}

func TestSandboxUIDLocksAcquireHonorsContextCancellation(t *testing.T) {
	var locks sandboxUIDLocks
	release, err := locks.acquire(context.Background(), recoverTestSandboxUID)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = locks.acquire(ctx, recoverTestSandboxUID)
	require.ErrorIs(t, err, context.Canceled)

	// The cancelled waiter must not have consumed the token or leaked the
	// entry: the lock stays usable and idle entries are recycled.
	locks.mu.Lock()
	entries := len(locks.locks)
	locks.mu.Unlock()
	require.Equal(t, 1, entries, "the held lock entry must remain")
	release()

	locks.mu.Lock()
	entries = len(locks.locks)
	locks.mu.Unlock()
	require.Zero(t, entries, "an idle lock entry must be recycled")
}

func TestSandboxUIDLocksRecycleIdleEntries(t *testing.T) {
	var locks sandboxUIDLocks
	for i := 0; i < 100; i++ {
		release, err := locks.acquire(context.Background(), anchoredIdentity("sandbox", 1, int64(i)).SandboxUID)
		require.NoError(t, err)
		release()
	}

	locks.mu.Lock()
	entries := len(locks.locks)
	locks.mu.Unlock()
	require.Zero(t, entries, "a long-lived Fastlet must not accumulate one entry per Sandbox")
}

func mustLoadAnchor(t *testing.T, store *ownerAnchorStore, sandboxUID string) *ownerAnchor {
	t.Helper()
	anchor, err := store.load(sandboxUID)
	require.NoError(t, err)
	return anchor
}
