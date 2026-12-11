package sandbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type fakeMemoryReclaimHooks struct {
	mu           sync.Mutex
	activeCalls  []string
	forgotCalls  []string
	reconciled   []string
	snapBegun    []string
	snapReleased int
	snapErr      error
	releaseBlock chan struct{}
}

func (f *fakeMemoryReclaimHooks) MarkActive(sandboxUID, source string) {
	f.mu.Lock()
	f.activeCalls = append(f.activeCalls, sandboxUID+":"+source)
	f.mu.Unlock()
}

func (f *fakeMemoryReclaimHooks) ForgetSandbox(sandboxUID string) {
	f.mu.Lock()
	f.forgotCalls = append(f.forgotCalls, sandboxUID)
	f.mu.Unlock()
}

func (f *fakeMemoryReclaimHooks) ReconcileRecovered(_ context.Context, sandboxUIDs []string) {
	f.mu.Lock()
	f.reconciled = append(f.reconciled, sandboxUIDs...)
	f.mu.Unlock()
}

func (f *fakeMemoryReclaimHooks) ScheduleRecoveredReset(sandboxUID string) {
	f.mu.Lock()
	f.reconciled = append(f.reconciled, sandboxUID)
	f.mu.Unlock()
}

func (f *fakeMemoryReclaimHooks) BeginSnapshot(_ context.Context, sandboxUID string) (func(), error) {
	f.mu.Lock()
	f.snapBegun = append(f.snapBegun, sandboxUID)
	retErr := f.snapErr
	f.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			f.snapReleased++
			f.mu.Unlock()
		})
	}, retErr
}

func TestSandboxManagerMemoryReclaimHooks(t *testing.T) {
	rt := newSnapshotRuntime()
	rt.block = make(chan struct{})
	rt.blockBeforePublishing = true

	manager := newSnapshotManager(t, rt)
	manager.sandboxes["uid-a"].Config.Limits.Memory = "2Gi"
	manager.sandboxes["uid-creating"] = &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: fastletapi.SandboxIdentity{SandboxUID: "uid-creating"},
			Limits:   fastletapi.SandboxRuntimeLimits{Memory: "1Gi"},
		},
		Phase: sandboxStateCreating,
	}

	hooks := &fakeMemoryReclaimHooks{}
	manager.SetMemoryReclaimHooks(hooks)

	running := manager.ListRunningSandboxesForReclaim()
	require.Equal(t, []RunningSandboxMemory{{SandboxUID: "uid-a", MemoryMiB: 2048}}, running)

	// InvokeHandler notifies MarkActive even when ActionManager is nil.
	_, err := manager.InvokeHandler(context.Background(), &fastletapi.InvokeHandlerRequest{
		Identity: manager.sandboxes["uid-a"].Config.Identity,
		Handler:  "exec",
		Method:   "POST",
		Path:     "/run",
	})
	require.Error(t, err) // ActionManager is nil, but MarkActive must already have fired.
	hooks.mu.Lock()
	require.Equal(t, []string{"uid-a:invoke_handler"}, hooks.activeCalls)
	hooks.mu.Unlock()

	// CreateSnapshot must acquire BeginSnapshot before pausing and release once OnPublishing fires.
	createDone := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-1"))
		createDone <- createErr
	}()
	require.Eventually(t, func() bool {
		hooks.mu.Lock()
		defer hooks.mu.Unlock()
		return len(hooks.snapBegun) == 1 && hooks.snapBegun[0] == "uid-a" && hooks.snapReleased == 1
	}, 2*time.Second, 10*time.Millisecond)
	close(rt.block)
	require.NoError(t, <-createDone)

	// Removing sandbox notifies ForgetSandbox.
	manager.mu.Lock()
	manager.removeSandboxLocked("uid-creating")
	manager.mu.Unlock()
	hooks.mu.Lock()
	require.Equal(t, []string{"uid-creating"}, hooks.forgotCalls)
	hooks.mu.Unlock()
}

func TestSandboxManagerSnapshotReleasesFenceOnError(t *testing.T) {
	rt := newSnapshotRuntime()
	manager := newSnapshotManager(t, rt)
	hooks := &fakeMemoryReclaimHooks{snapErr: errors.New("deflate timeout")}
	manager.SetMemoryReclaimHooks(hooks)

	_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-err"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		hooks.mu.Lock()
		defer hooks.mu.Unlock()
		return len(hooks.snapBegun) == 1 && hooks.snapReleased == 1
	}, 2*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		status, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{
			Identity: snapshotRequest("snap-err").Identity,
		})
		return err == nil && status.Snapshot != nil && status.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
	}, 2*time.Second, 10*time.Millisecond)
	rt.mu.Lock()
	require.Zero(t, rt.createCalls, "failed reclaim fence must abort Full snapshot before pausing VM")
	rt.mu.Unlock()

	// RootfsOnly snapshots do not export VM memory/device state: retain the fence
	// but proceed despite balloon cleanup warnings.
	rtRootfs := capableSnapshotRuntime{snapshotRuntime: newSnapshotRuntime()}
	mgrRootfs := newSnapshotManager(t, rtRootfs)
	mgrRootfs.sandboxes["uid-a"].Config.Desired.Image = "oci://r.example/ns/template:base"
	rootfsHooks := &fakeMemoryReclaimHooks{snapErr: errors.New("deflate timeout")}
	mgrRootfs.SetMemoryReclaimHooks(rootfsHooks)
	req := snapshotRequest("snap-rootfs-err")
	req.Snapshot.Mode = fastletapi.SnapshotModeRootfsOnly
	_, err = mgrRootfs.CreateSnapshot(context.Background(), req)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		rootfsHooks.mu.Lock()
		defer rootfsHooks.mu.Unlock()
		return len(rootfsHooks.snapBegun) == 1 && rootfsHooks.snapReleased == 1
	}, 2*time.Second, 10*time.Millisecond)
	rtRootfs.mu.Lock()
	require.Equal(t, 1, rtRootfs.createCalls)
	rtRootfs.mu.Unlock()
}

func TestSandboxManagerRecoverReconcilesMemoryReclaim(t *testing.T) {
	rt := newSnapshotRuntime()
	rt.managed = []*SandboxMetadata{
		{Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: "uid-live"}}, Phase: sandboxStateRunning},
		{Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: "uid-fenced"}}, Phase: sandboxStateRunning, RecoveryRequired: true},
		{Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: "uid-failed"}}, Phase: sandboxStateRuntimeFailed},
	}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{Capacity: 4, RecoverOnStart: true})
	require.NoError(t, err)
	defer manager.Close()

	hooks := &fakeMemoryReclaimHooks{}
	manager.SetMemoryReclaimHooks(hooks)
	require.NoError(t, manager.Recover(context.Background()))
	require.Equal(t, []string{"uid-live"}, hooks.reconciled)

	manager.mu.Lock()
	manager.setCommitmentPhaseLocked(manager.sandboxes["uid-live"], sandboxStateRuntimeFailed)
	manager.mu.Unlock()
	require.Equal(t, []string{"uid-live"}, hooks.forgotCalls)
}

func TestSandboxManagerCheckpointKeepsFenceAndExcludesReclaimList(t *testing.T) {
	rt := newSnapshotRuntime()
	rt.block = make(chan struct{})
	rt.blockBeforePublishing = true

	manager := newSnapshotManager(t, rt)
	manager.sandboxes["uid-a"].Config.Limits.Memory = "2Gi"
	hooks := &fakeMemoryReclaimHooks{}
	manager.SetMemoryReclaimHooks(hooks)

	req := snapshotRequest("snap-ckpt")
	req.Snapshot.Kind = fastletapi.SnapshotKindCheckpoint
	req.Snapshot.TemplateName = ""

	createDone := make(chan error, 1)
	go func() {
		_, err := manager.CreateSnapshot(context.Background(), req)
		createDone <- err
	}()

	// OnPublishing must keep the reclaim fence held for KeepPaused checkpoints
	// and exclude the paused sandbox from ListRunningSandboxesForReclaim.
	require.Eventually(t, func() bool {
		status, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: req.Identity})
		return err == nil && status.Snapshot != nil && status.Snapshot.Phase == fastletapi.SnapshotPhasePublishing
	}, 2*time.Second, 10*time.Millisecond)
	hooks.mu.Lock()
	require.Equal(t, []string{"uid-a"}, hooks.snapBegun)
	require.Zero(t, hooks.snapReleased, "KeepPaused checkpoint must not release reclaim fence in OnPublishing")
	hooks.mu.Unlock()
	require.Empty(t, manager.ListRunningSandboxesForReclaim())

	// After checkpoint finishes (Succeeded), the VM remains paused until teardown
	// or CancelPublishing cleanup, so it must stay excluded from reclaim listing.
	close(rt.block)
	require.NoError(t, <-createDone)
	require.Eventually(t, func() bool {
		hooks.mu.Lock()
		released := hooks.snapReleased
		hooks.mu.Unlock()
		status, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: req.Identity})
		return err == nil && status.Snapshot != nil && status.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded && released == 1
	}, 2*time.Second, 10*time.Millisecond)
	require.Empty(t, manager.ListRunningSandboxesForReclaim())

	// Removing the checkpoint task makes the running sandbox eligible again.
	_, err := manager.DeleteSnapshot(context.Background(), &fastletapi.DeleteSnapshotRequest{Identity: req.Identity})
	require.NoError(t, err)
	require.Equal(t, []RunningSandboxMemory{{SandboxUID: "uid-a", MemoryMiB: 2048}}, manager.ListRunningSandboxesForReclaim())
}
