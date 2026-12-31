package sandbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type reapingMockRuntime struct {
	*MockRuntime
	reapMu            sync.Mutex
	reapingUIDs       map[string]bool
	stopErr           error
	stopCalls         int
	reapCalls         int
	directDeleteCalls int
	reapErrs          []error
	reapEntered       chan fastletapi.SandboxIdentity
	reapBlock         chan struct{}
	ensureHook        func(fastletapi.SandboxIdentity)
	reapFinished      chan fastletapi.SandboxIdentity
}

func (r *reapingMockRuntime) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	r.reapMu.Lock()
	r.directDeleteCalls++
	r.reapMu.Unlock()
	return r.MockRuntime.DeleteSandbox(ctx, identity)
}

func newReapingMockRuntime() *reapingMockRuntime {
	return &reapingMockRuntime{
		MockRuntime: NewMockRuntime(),
		reapingUIDs: make(map[string]bool),
	}
}

func (r *reapingMockRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	r.reapMu.Lock()
	hook := r.ensureHook
	r.reapMu.Unlock()
	if hook != nil {
		hook(input.Sandbox.Identity)
	}
	return r.MockRuntime.EnsureSandbox(ctx, input)
}

func (r *reapingMockRuntime) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	r.reapMu.Lock()
	isReaping := r.reapingUIDs[identity.SandboxUID]
	r.reapMu.Unlock()
	if isReaping {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	return r.MockRuntime.InspectSandbox(ctx, identity)
}

func (r *reapingMockRuntime) StopAndMarkReaping(_ context.Context, identity fastletapi.SandboxIdentity) error {
	r.reapMu.Lock()
	defer r.reapMu.Unlock()
	r.stopCalls++
	if r.stopErr != nil {
		return r.stopErr
	}
	r.reapingUIDs[identity.SandboxUID] = true
	return nil
}

func (r *reapingMockRuntime) ReapSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	r.reapMu.Lock()
	r.reapCalls++
	callIdx := r.reapCalls
	var err error
	if len(r.reapErrs) > 0 {
		if callIdx-1 < len(r.reapErrs) {
			err = r.reapErrs[callIdx-1]
		}
	}
	entered := r.reapEntered
	block := r.reapBlock
	finished := r.reapFinished
	r.reapMu.Unlock()

	if entered != nil {
		select {
		case entered <- identity:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}

	r.reapMu.Lock()
	delete(r.reapingUIDs, identity.SandboxUID)
	r.reapMu.Unlock()
	_ = r.MockRuntime.DeleteSandbox(ctx, identity)

	if finished != nil {
		select {
		case finished <- identity:
		default:
		}
	}
	return nil
}

func TestDeleteSandboxReleasePausedReturnsImmediatelyAndReapsAsync(t *testing.T) {
	rt := newReapingMockRuntime()
	rt.reapEntered = make(chan fastletapi.SandboxIdentity, 2)
	rt.reapBlock = make(chan struct{})
	rt.reapFinished = make(chan fastletapi.SandboxIdentity, 2)
	publisher := &admissionRoutePublisher{}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity:       1,
		FastletPodUID:  "pod-uid-a",
		RoutePublisher: publisher,
	})
	require.NoError(t, err)

	req1 := ensureRequest("sb-reap-async", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req1)
	require.NoError(t, err)

	beforeAdm, _, _ := manager.State()
	require.Equal(t, 1, beforeAdm.Used)

	resp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
		Identity:      req1.Identity,
		ReleasePaused: true,
	})
	require.NoError(t, err)
	require.True(t, resp.RuntimeReleased)
	require.Equal(t, 0, resp.Admission.Used)
	require.Equal(t, 0, resp.Admission.Running)

	// Background reaper starts while DeleteSandboxContext has already returned.
	select {
	case gotID := <-rt.reapEntered:
		require.Equal(t, req1.Identity, gotID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background reaper to start")
	}

	publisher.mu.Lock()
	require.Len(t, publisher.removed, 1)
	publisher.mu.Unlock()

	rt.reapMu.Lock()
	require.Equal(t, 1, rt.stopCalls)
	rt.reapMu.Unlock()

	_, inspectErr := manager.InspectSandbox(&fastletapi.InspectSandboxRequest{Identity: req1.Identity})
	requireFastletCode(t, inspectErr, fastletapi.ErrorNotFound)

	// A different sandbox UID can immediately take the released slot while sb-1 is still reaping.
	req2 := ensureRequest("sb-other-uid", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req2)
	require.NoError(t, err)

	close(rt.reapBlock)
	select {
	case <-rt.reapFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background reaper to finish")
	}

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return len(manager.reaping) == 0
	}, 2*time.Second, 5*time.Millisecond)
}

func TestCreateSandboxJoinsInFlightSameUIDReaper(t *testing.T) {
	rt := newReapingMockRuntime()
	rt.reapEntered = make(chan fastletapi.SandboxIdentity, 2)
	rt.reapBlock = make(chan struct{})
	rt.reapFinished = make(chan fastletapi.SandboxIdentity, 2)

	var orderMu sync.Mutex
	var order []string
	rt.ensureHook = func(id fastletapi.SandboxIdentity) {
		orderMu.Lock()
		order = append(order, "ensure:"+id.RuntimeInstanceID)
		orderMu.Unlock()
	}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity:      2,
		FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req1 := ensureRequest("sb-same-uid", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req1)
	require.NoError(t, err)

	resp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
		Identity:      req1.Identity,
		ReleasePaused: true,
	})
	require.NoError(t, err)
	require.True(t, resp.RuntimeReleased)

	<-rt.reapEntered

	req2 := ensureRequest("sb-same-uid", 2, 2)
	createDone := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSandbox(context.Background(), req2)
		createDone <- createErr
	}()

	// Attempt 2 must wait while attempt 1 is still reaping.
	select {
	case err := <-createDone:
		t.Fatalf("CreateSandbox returned before in-flight same-UID reaper finished: %v", err)
	case <-time.After(60 * time.Millisecond):
	}

	orderMu.Lock()
	require.Equal(t, []string{"ensure:" + req1.Identity.RuntimeInstanceID}, order)
	order = append(order, "unblock-reap")
	orderMu.Unlock()

	close(rt.reapBlock)

	select {
	case err := <-createDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CreateSandbox after reaper completed")
	}

	orderMu.Lock()
	require.Equal(t, []string{
		"ensure:" + req1.Identity.RuntimeInstanceID,
		"unblock-reap",
		"ensure:" + req2.Identity.RuntimeInstanceID,
	}, order)
	orderMu.Unlock()
}

func TestDeleteSandboxReleasePausedFailureRetainsAdmission(t *testing.T) {
	t.Run("route_removal_failure", func(t *testing.T) {
		rt := newReapingMockRuntime()
		publisher := &admissionRoutePublisher{removeError: errors.New("proxy unavailable")}
		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity:       1,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: publisher,
		})
		require.NoError(t, err)

		req := ensureRequest("sb-route-fail", 1, 1)
		_, err = manager.CreateSandbox(context.Background(), req)
		require.NoError(t, err)

		resp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: true,
		})
		requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
		require.False(t, resp.RuntimeReleased)
		require.Equal(t, 1, resp.Admission.Used)

		rt.reapMu.Lock()
		require.Equal(t, 0, rt.stopCalls)
		require.Equal(t, 0, rt.reapCalls)
		rt.reapMu.Unlock()
	})

	t.Run("stop_and_mark_reaping_failure", func(t *testing.T) {
		rt := newReapingMockRuntime()
		rt.stopErr = errors.New("vmm stop failed")
		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity:      1,
			FastletPodUID: "pod-uid-a",
		})
		require.NoError(t, err)

		req := ensureRequest("sb-stop-fail", 1, 1)
		_, err = manager.CreateSandbox(context.Background(), req)
		require.NoError(t, err)

		resp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: true,
		})
		requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
		require.False(t, resp.RuntimeReleased)
		require.Equal(t, 1, resp.Admission.Used)

		rt.reapMu.Lock()
		require.Equal(t, 1, rt.stopCalls)
		require.Equal(t, 0, rt.reapCalls)
		rt.reapMu.Unlock()
	})
}

func TestCreateSandboxRetriesFailedBackgroundReaperBeforeAdmitting(t *testing.T) {
	origBackoff := reapRetryBackoff
	reapRetryBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	defer func() { reapRetryBackoff = origBackoff }()

	rt := newReapingMockRuntime()
	// Fail all 4 background attempts + 1st synchronous retry; succeed on 6th call.
	reapFail := errors.New("ublk busy")
	rt.reapErrs = []error{reapFail, reapFail, reapFail, reapFail, reapFail}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity:      2,
		FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req1 := ensureRequest("sb-reap-retry", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req1)
	require.NoError(t, err)

	resp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
		Identity:      req1.Identity,
		ReleasePaused: true,
	})
	require.NoError(t, err)
	require.True(t, resp.RuntimeReleased)

	// Wait until the failed background reaper finishes all 4 attempts and retains the error entry.
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		entry := manager.reaping[req1.Identity.SandboxUID]
		manager.mu.RUnlock()
		if entry == nil {
			return false
		}
		select {
		case <-entry.done:
			return true
		default:
			return false
		}
	}, 2*time.Second, 5*time.Millisecond)

	// First same-UID Create retries synchronously, fails on call #5, and rejects retryably.
	req2 := ensureRequest("sb-reap-retry", 2, 2)
	_, err = manager.CreateSandbox(context.Background(), req2)
	requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)

	// Second same-UID Create retries synchronously, succeeds on call #6, clears reaping, and creates attempt 2.
	_, err = manager.CreateSandbox(context.Background(), req2)
	require.NoError(t, err)

	manager.mu.RLock()
	_, stillReaping := manager.reaping[req1.Identity.SandboxUID]
	manager.mu.RUnlock()
	require.False(t, stillReaping)

	rt.reapMu.Lock()
	require.Equal(t, 6, rt.reapCalls)
	rt.reapMu.Unlock()
}

func TestSetDrainingReportsActiveReapingTasksAndRetriesFailedReaper(t *testing.T) {
	t.Run("active_reaper_blocks_drain_without_charging_admission", func(t *testing.T) {
		rt := newReapingMockRuntime()
		rt.reapEntered = make(chan fastletapi.SandboxIdentity, 2)
		rt.reapBlock = make(chan struct{})

		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity:      1,
			FastletPodUID: "pod-uid-a",
		})
		require.NoError(t, err)

		req := ensureRequest("sb-drain-reap", 1, 1)
		_, err = manager.CreateSandbox(context.Background(), req)
		require.NoError(t, err)

		delResp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: true,
		})
		require.NoError(t, err)
		require.True(t, delResp.RuntimeReleased)
		<-rt.reapEntered

		drainResp, err := manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining:      true,
			DrainID:       "drain-1",
			FastletPodUID: "pod-uid-a",
		})
		require.NoError(t, err)
		require.Equal(t, 0, drainResp.Admission.Used)
		require.Equal(t, 1, drainResp.ActiveReapingTasks)

		close(rt.reapBlock)
		require.Eventually(t, func() bool {
			resp, drainErr := manager.SetDraining(&fastletapi.SetDrainingRequest{
				Draining:      true,
				DrainID:       "drain-1",
				FastletPodUID: "pod-uid-a",
			})
			return drainErr == nil && resp.ActiveReapingTasks == 0
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("failed_reaper_retries_on_drain", func(t *testing.T) {
		origBackoff := reapRetryBackoff
		reapRetryBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
		defer func() { reapRetryBackoff = origBackoff }()

		rt := newReapingMockRuntime()
		reapFail := errors.New("transient ublk busy")
		rt.reapErrs = []error{reapFail, reapFail, reapFail, reapFail}

		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity:      1,
			FastletPodUID: "pod-uid-a",
		})
		require.NoError(t, err)

		req := ensureRequest("sb-drain-retry", 1, 1)
		_, err = manager.CreateSandbox(context.Background(), req)
		require.NoError(t, err)

		_, err = manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: true,
		})
		require.NoError(t, err)

		// Wait for initial 4 attempts to fail and retain the error entry.
		require.Eventually(t, func() bool {
			manager.mu.RLock()
			entry := manager.reaping[req.Identity.SandboxUID]
			manager.mu.RUnlock()
			if entry == nil {
				return false
			}
			select {
			case <-entry.done:
				return true
			default:
				return false
			}
		}, 2*time.Second, 5*time.Millisecond)

		// Polling SetDraining reports the outstanding reaper and relaunches it.
		drainResp, err := manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining:      true,
			DrainID:       "drain-2",
			FastletPodUID: "pod-uid-a",
		})
		require.NoError(t, err)
		require.Equal(t, 1, drainResp.ActiveReapingTasks)

		require.Eventually(t, func() bool {
			resp, drainErr := manager.SetDraining(&fastletapi.SetDrainingRequest{
				Draining:      true,
				DrainID:       "drain-2",
				FastletPodUID: "pod-uid-a",
			})
			return drainErr == nil && resp.ActiveReapingTasks == 0
		}, 2*time.Second, 5*time.Millisecond)
	})
}

func TestSandboxManagerCloseWaitsForActiveReapers(t *testing.T) {
	rt := newReapingMockRuntime()
	rt.reapEntered = make(chan fastletapi.SandboxIdentity, 2)
	rt.reapBlock = make(chan struct{})

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity:      1,
		FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req := ensureRequest("sb-close-wait", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req)
	require.NoError(t, err)

	_, err = manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
		Identity:      req.Identity,
		ReleasePaused: true,
	})
	require.NoError(t, err)
	<-rt.reapEntered

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- manager.Close()
	}()

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before active background reaper finished: %v", err)
	case <-time.After(60 * time.Millisecond):
	}

	close(rt.reapBlock)
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Close after reaper completed")
	}
}

func TestSandboxManagerCloseWaitsForPublishingWorkersAndReapersConcurrently(t *testing.T) {
	rt := newReapingMockRuntime()
	rt.reapEntered = make(chan fastletapi.SandboxIdentity, 2)
	rt.reapBlock = make(chan struct{})

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity:      1,
		FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req := ensureRequest("sb-close-both", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req)
	require.NoError(t, err)

	_, err = manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
		Identity:      req.Identity,
		ReleasePaused: true,
	})
	require.NoError(t, err)
	<-rt.reapEntered

	uploadCtx, cancelUpload := context.WithCancelCause(context.Background())
	workerDone := make(chan struct{})
	publishBlock := make(chan struct{})
	publishCanceled := make(chan error, 1)
	go func() {
		defer close(workerDone)
		<-uploadCtx.Done()
		publishCanceled <- context.Cause(uploadCtx)
		<-publishBlock
	}()

	manager.mu.Lock()
	manager.snapshots["snap-close-both"] = &snapshotTask{
		snapshotID:   "snap-close-both",
		phase:        fastletapi.SnapshotPhasePublishing,
		cancelUpload: cancelUpload,
		workerDone:   workerDone,
	}
	manager.mu.Unlock()

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- manager.Close()
	}()

	select {
	case cause := <-publishCanceled:
		require.ErrorIs(t, cause, runtimecontract.ErrFastletShutdown)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for publishing worker shutdown cancellation")
	}

	close(rt.reapBlock)
	select {
	case closeErr := <-closeDone:
		t.Fatalf("Close returned before publishing worker finished after reaper exited: %v", closeErr)
	case <-time.After(60 * time.Millisecond):
	}

	close(publishBlock)
	select {
	case closeErr := <-closeDone:
		require.NoError(t, closeErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Close after both reaper and publishing worker completed")
	}
}

func TestReleasePausedFailureRetryUsesReaperNotDeleteSandbox(t *testing.T) {
	t.Run("heartbeat_retry_after_route_failure_uses_reaper", func(t *testing.T) {
		rt := newReapingMockRuntime()
		rt.reapFinished = make(chan fastletapi.SandboxIdentity, 2)
		publisher := &admissionRoutePublisher{removeError: errors.New("proxy transient error")}
		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity:       1,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: publisher,
		})
		require.NoError(t, err)

		req := ensureRequest("sb-rp-retry", 1, 1)
		_, err = manager.CreateSandbox(context.Background(), req)
		require.NoError(t, err)

		// Initial ReleasePaused=true fails transiently during route removal.
		resp, err := manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: true,
		})
		requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
		require.False(t, resp.RuntimeReleased)

		// Clear transient error and trigger heartbeat retryFailedDeletion.
		publisher.mu.Lock()
		publisher.removeError = nil
		publisher.mu.Unlock()

		manager.mu.RLock()
		metaCopy := *manager.sandboxes[req.Identity.SandboxUID]
		manager.mu.RUnlock()
		require.Equal(t, sandboxStateDeleteFailed, metaCopy.Phase)

		manager.retryFailedDeletion(metaCopy)

		select {
		case gotID := <-rt.reapFinished:
			require.Equal(t, req.Identity, gotID)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for paused-release retry reaper to finish")
		}

		rt.reapMu.Lock()
		require.Equal(t, 1, rt.stopCalls, "retry must call StopAndMarkReaping")
		require.Equal(t, 1, rt.reapCalls, "retry must call ReapSandbox")
		require.Equal(t, 0, rt.directDeleteCalls, "paused-release retry must never fall back to runtime.DeleteSandbox")
		rt.reapMu.Unlock()
	})

	t.Run("real_delete_overrides_failed_release_paused", func(t *testing.T) {
		rt := newReapingMockRuntime()
		publisher := &admissionRoutePublisher{removeError: errors.New("proxy transient error")}
		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity:       1,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: publisher,
		})
		require.NoError(t, err)

		req := ensureRequest("sb-rp-override", 1, 1)
		_, err = manager.CreateSandbox(context.Background(), req)
		require.NoError(t, err)

		_, err = manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: true,
		})
		requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)

		publisher.mu.Lock()
		publisher.removeError = nil
		publisher.mu.Unlock()

		// A real deletion (ReleasePaused=false) must clear paused-release intent
		// and execute full runtime.DeleteSandbox so volumes are released.
		_, err = manager.DeleteSandboxContext(context.Background(), &fastletapi.DeleteSandboxRequest{
			Identity:      req.Identity,
			ReleasePaused: false,
		})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			rt.reapMu.Lock()
			defer rt.reapMu.Unlock()
			return rt.directDeleteCalls == 1
		}, 2*time.Second, 10*time.Millisecond)
		rt.reapMu.Lock()
		require.Equal(t, 0, rt.stopCalls)
		require.Equal(t, 0, rt.reapCalls)
		rt.reapMu.Unlock()
	})
}
