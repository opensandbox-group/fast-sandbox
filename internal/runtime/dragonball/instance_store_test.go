//go:build linux

package dragonball

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func newTestStore(t *testing.T) *instanceStore {
	t.Helper()
	store := &instanceStore{root: t.TempDir(), podUID: "pod-a", namespace: "test"}
	require.NoError(t, os.MkdirAll(store.recordsDir(), 0700))
	return store
}

func testRecord(store *instanceStore) directvm.InstanceRecord {
	id := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-a", Name: "sandbox-a", Namespace: store.namespace,
		FastletPodUID: store.podUID, InstanceGeneration: 1,
		RuntimeInstanceID: "attempt-a", AssignmentAttempt: 1, RouteGeneration: 1,
	}
	dir := filepath.Join(store.root, "sandboxes", id.SandboxUID)
	return directvm.InstanceRecord{
		Config:  fastletapi.RuntimeSandboxConfig{Identity: id},
		Attempt: directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID, Dir: dir, ControlEndpoint: filepath.Join(dir, "vmm.sock")},
		Phase:   directvm.InstancePhasePreparing, CreatedAt: 42,
	}
}

func TestInstanceStorePersistsAndFencesAttempts(t *testing.T) {
	ctx := t.Context()
	store := newTestStore(t)
	record := testRecord(store)
	require.NoError(t, store.Commit(ctx, record))
	restarted := &instanceStore{root: store.root, podUID: store.podUID, namespace: store.namespace}
	records, err := restarted.List(ctx)
	require.NoError(t, err)
	require.Equal(t, []directvm.InstanceRecord{record}, records)

	stale := record
	stale.Config.Identity.RouteGeneration++
	stale.Attempt.Identity = stale.Config.Identity
	require.ErrorIs(t, restarted.Commit(ctx, stale), directvm.ErrIdentityMismatch)
	_, err = restarted.FindExact(ctx, stale.Config.Identity)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
	require.ErrorIs(t, restarted.Forget(ctx, stale.Config.Identity), directvm.ErrIdentityMismatch)
	require.NoError(t, restarted.Forget(ctx, record.Config.Identity))
	require.NoError(t, restarted.Forget(ctx, record.Config.Identity))
	_, err = restarted.FindExact(ctx, record.Config.Identity)
	require.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)
	require.NoError(t, restarted.Commit(ctx, stale))
	require.ErrorIs(t, restarted.Forget(ctx, record.Config.Identity), directvm.ErrIdentityMismatch)
}

func TestInstanceStoreFailsClosedOnUnreadableRecord(t *testing.T) {
	ctx := t.Context()
	store := newTestStore(t)
	record := testRecord(store)
	require.NoError(t, store.Commit(ctx, record))
	path, err := store.recordPath(record.Config.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte("{"), 0600))
	_, err = store.FindExact(ctx, record.Config.Identity)
	require.ErrorContains(t, err, "decode")
	require.NotErrorIs(t, err, runtimecontract.ErrSandboxNotFound)
	_, err = store.List(ctx)
	require.ErrorContains(t, err, "decode")
	require.ErrorContains(t, store.Commit(ctx, record), "decode")
	require.ErrorContains(t, store.Forget(ctx, record.Config.Identity), "decode")
	require.FileExists(t, path)
}
