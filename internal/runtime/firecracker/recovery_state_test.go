package firecracker

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func ensureSandboxDir(stateRoot, sandboxID string) (string, error) {
	directory, err := sandboxDir(stateRoot, sandboxID)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return "", err
	}
	return directory, nil
}

func TestInventoryBeforeFirstOwnerCommit(t *testing.T) {
	f := newDriverFixture(t)
	ctx := t.Context()
	f.prepareCachedImage(t, f.sandboxSpec.Desired.Image)
	manifest, err := json.Marshal(newMetadataTestVMManifest())
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cachedManifestPath(f.stateRoot, f.sandboxSpec.Desired.Image), manifest, 0600))
	dir, err := ensureSandboxDir(f.stateRoot, "neighbor")
	require.NoError(t, err)
	neighbor := f.sandboxSpec
	neighbor.Identity.SandboxUID = "neighbor"
	require.NoError(t, saveState(dir, &SandboxState{InstanceRecord: InstanceRecord{Config: neighbor, Phase: PhaseRunning}}))
	record, err := (instanceStore{driver: f.driver}).NewInstance(f.sandboxSpec)
	require.NoError(t, err)
	unlock, err := (instanceStore{driver: f.driver}).LockLifecycle(ctx, record.Config.Identity)
	require.NoError(t, err)
	defer unlock()
	directory, err := sandboxDir(f.stateRoot, record.Config.Identity.SandboxUID)
	require.NoError(t, err)
	stage := filepath.Join(filepath.Dir(directory), "!preparing-"+f.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, os.MkdirAll(stage, 0750))
	store := instanceStore{driver: f.driver}
	inventory, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, inventory, 1)
	require.Equal(t, "neighbor", inventory[0].Config.Identity.SandboxUID)
	require.NoError(t, store.Commit(ctx, record))
	inventory, err = store.List(ctx)
	require.NoError(t, err)
	require.Len(t, inventory, 2)
	_, err = ensureSandboxDir(f.stateRoot, "damaged-owner")
	require.NoError(t, err)
	_, err = store.List(ctx)
	require.ErrorContains(t, err, "inventory is incomplete")
}

func TestFailedResumeFencesAccessUntilVMRunning(t *testing.T) {
	f := newDriverFixture(t)
	ctx := t.Context()
	require.NoError(t, f.driver.Initialize(ctx, ""))
	slot, err := f.manager.Acquire(ctx, f.driver.networkOwner(&f.sandboxSpec))
	require.NoError(t, err)
	dir, err := ensureSandboxDir(f.stateRoot, f.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(dir, &SandboxState{InstanceRecord: InstanceRecord{Config: f.sandboxSpec, Phase: PhaseRunning, Allocation: fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{SlotID: slot.ID}}}, PID: 1234, APIAddress: "vm.sock"}))
	var allowResume, running atomic.Bool
	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/version":
			_, _ = w.Write([]byte(`{"firecracker_version":"1.15.1"}`))
		case "/":
			if running.Load() {
				_, _ = w.Write([]byte(`{"state":"Running"}`))
			} else {
				_, _ = w.Write([]byte(`{"state":"Paused"}`))
			}
		case "/vm":
			if !allowResume.Load() {
				http.Error(w, "resume unavailable", 503)
				return
			}
			running.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	f.driver.newClient = func(string) *Client { return NewClient(socket) }
	backend := f.driver.Backend()
	inventory, err := backend.Runtime.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, inventory.Sandboxes, 1)
	require.True(t, inventory.Sandboxes[0].RecoveryRequired)
	require.Equal(t, runtimecontract.RuntimeUnknown, inventory.Sandboxes[0].Observation)
	_, err = backend.Runtime.GetAccessDescriptor(ctx, f.sandboxSpec.Identity.InstanceRef())
	require.ErrorIs(t, err, runtimecontract.ErrNetworkUnavailable)
	allowResume.Store(true)
	require.NoError(t, f.driver.ReconcileSandbox(ctx, f.sandboxSpec.Identity))
	require.True(t, running.Load())
	_, err = backend.Runtime.GetAccessDescriptor(ctx, f.sandboxSpec.Identity.InstanceRef())
	require.NoError(t, err)
}
