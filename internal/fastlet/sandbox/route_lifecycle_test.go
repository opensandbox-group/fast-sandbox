package sandbox

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	dataplane "fast-sandbox/internal/dataplane/contract"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type routeErrorAccessRuntime struct {
	*admissionRuntime
	accessMu  sync.Mutex
	accessErr error
}

func (r *routeErrorAccessRuntime) setAccessErr(err error) {
	r.accessMu.Lock()
	r.accessErr = err
	r.accessMu.Unlock()
}

func (r *routeErrorAccessRuntime) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	r.accessMu.Lock()
	err := r.accessErr
	r.accessMu.Unlock()
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	return r.admissionRuntime.GetAccessDescriptor(ctx, identity)
}

func TestPublishRouteSandboxScopedErrorsPreserveRouteReadiness(t *testing.T) {
	cases := []struct {
		name      string
		accessErr error
	}{
		{
			name:      "sandbox not found",
			accessErr: ErrSandboxNotFound,
		},
		{
			name:      "runtime capability unavailable after exit",
			accessErr: runtimecontract.ErrRuntimeCapabilityUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runtime := &routeErrorAccessRuntime{admissionRuntime: newAdmissionRuntime()}
			publisher := &admissionRoutePublisher{}
			manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
				Capacity: 2, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
			})
			require.NoError(t, err)

			_, err = manager.CreateSandbox(t.Context(), ensureRequest("sandbox-a", 1, 1))
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				manager.mu.RLock()
				defer manager.mu.RUnlock()
				return manager.sandboxes["sandbox-a"].Phase == sandboxStateRunning
			}, time.Second, 10*time.Millisecond)
			require.True(t, manager.RouteReady())
			require.True(t, manager.Ready())

			runtime.setAccessErr(tc.accessErr)
			manager.mu.RLock()
			meta := manager.sandboxes["sandbox-a"]
			manager.mu.RUnlock()

			err = manager.publishRoute(t.Context(), meta)
			require.ErrorIs(t, err, tc.accessErr)
			require.True(t, manager.RouteReady(), "sandbox-scoped access failure must not revoke Pod-wide route readiness")
			require.True(t, manager.Ready(), "Pod /readyz must stay ready after per-sandbox exit")

			select {
			case <-manager.RouteUnavailableNotify():
				t.Fatal("RouteUnavailableNotify must not fire for sandbox-scoped errors")
			default:
			}
		})
	}
}

func TestPublishRouteTeardownCancelPreservesRouteReadiness(t *testing.T) {
	runtime := &routeErrorAccessRuntime{admissionRuntime: newAdmissionRuntime()}
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("sandbox-a", 1, 1))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["sandbox-a"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	manager.mu.RLock()
	meta := manager.sandboxes["sandbox-a"]
	manager.mu.RUnlock()

	// Simulate the Sandbox being retired while ApplyRoute is canceled.
	publisher.mu.Lock()
	publisher.applyError = context.Canceled
	publisher.applyEntered = make(chan struct{}, 1)
	publisher.applyBlock = make(chan struct{})
	publisher.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		done <- manager.publishRoute(t.Context(), meta)
	}()
	<-publisher.applyEntered

	manager.mu.Lock()
	meta.Phase = sandboxStateTerminating
	manager.mu.Unlock()
	close(publisher.applyBlock)

	err = <-done
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, manager.RouteReady(), "teardown cancellation must not revoke Pod-wide route readiness")
	require.True(t, manager.Ready())
}

func TestPublishRouteProxyFailureRevokesAndNotifies(t *testing.T) {
	runtime := &routeErrorAccessRuntime{admissionRuntime: newAdmissionRuntime()}
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("sandbox-a", 1, 1))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["sandbox-a"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	manager.mu.RLock()
	meta := manager.sandboxes["sandbox-a"]
	manager.mu.RUnlock()

	proxyErr := errors.New("proxy unix socket broken pipe")
	publisher.mu.Lock()
	publisher.applyError = proxyErr
	publisher.mu.Unlock()

	err = manager.publishRoute(t.Context(), meta)
	require.ErrorIs(t, err, proxyErr)
	require.False(t, manager.RouteReady(), "proxy transport failure must still fail closed")
	require.False(t, manager.Ready())

	select {
	case <-manager.RouteUnavailableNotify():
	default:
		t.Fatal("expected RouteUnavailableNotify signal when proxy route readiness is revoked")
	}
}

func TestReconcileProxyRoutesPreservesCompletionAndDataPlaneHook(t *testing.T) {
	caller := newOverlapActionCaller()
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, caller)

	runtime := newAdmissionRuntime()
	runtime.allocation = fastletapi.RuntimeAllocation{Network: testOverlapNetwork()}
	// Keep ApplyRoute failing so the background data-plane worker cannot race
	// and complete the sandbox; only ReconcileProxyRoutes (via ReconcileRoutes)
	// can heal it.
	publisher := &admissionRoutePublisher{applyError: errors.New("proxy temporarily unavailable")}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager, RoutePublisher: publisher,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sandbox-self-heal-actions", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	done := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSandbox(t.Context(), req)
		done <- createErr
	}()

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		meta := manager.sandboxes["sandbox-self-heal-actions"]
		return meta != nil && meta.Phase == sandboxStateRouteUnavailable && !manager.routeReady
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, manager.ReconcileProxyRoutes(t.Context()))

	select {
	case hook := <-caller.hookEntered:
		require.Equal(t, actionapi.LifecycleHookDataPlaneReady, hook)
	case <-time.After(2 * time.Second):
		t.Fatal("expected DataPlaneReady hook to run when self-healing proxy routes")
	}

	select {
	case createErr := <-done:
		require.NoError(t, createErr)
	case <-time.After(2 * time.Second):
		t.Fatal("CreateSandbox(READY) timed out instead of waking after ReconcileProxyRoutes")
	}

	manager.mu.RLock()
	phase := manager.sandboxes["sandbox-self-heal-actions"].Phase
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateRunning, phase)
	require.True(t, manager.RouteReady())
}

func TestReconcileProxyRoutesSignalsReadinessWithoutActions(t *testing.T) {
	runtime := newAdmissionRuntime()
	// Keep ApplyRoute failing so only ReconcileProxyRoutes can complete readiness.
	publisher := &admissionRoutePublisher{applyError: errors.New("proxy temporarily unavailable")}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sandbox-self-heal-ready", nil)
	done := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSandbox(t.Context(), req)
		done <- createErr
	}()

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		meta := manager.sandboxes["sandbox-self-heal-ready"]
		return meta != nil && meta.Phase == sandboxStateRouteUnavailable && !manager.routeReady
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, manager.ReconcileProxyRoutes(t.Context()))

	select {
	case createErr := <-done:
		require.NoError(t, createErr)
	case <-time.After(2 * time.Second):
		t.Fatal("CreateSandbox(READY) timed out instead of waking after ReconcileProxyRoutes")
	}

	manager.mu.RLock()
	phase := manager.sandboxes["sandbox-self-heal-ready"].Phase
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateRunning, phase)
	require.True(t, manager.RouteReady())
}

type blockingAccessRuntime struct {
	*admissionRuntime
	hangUID     string
	armed       atomic.Bool
	hangEntered chan struct{}
	hangOnce    sync.Once
	hangExited  atomic.Bool
	release     chan struct{}
}

func (r *blockingAccessRuntime) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	if identity.SandboxUID == r.hangUID && r.armed.Load() {
		r.hangOnce.Do(func() { close(r.hangEntered) })
		if r.release != nil {
			select {
			case <-r.release:
			case <-ctx.Done():
				r.hangExited.Store(true)
				return dataplane.AccessDescriptor{}, ctx.Err()
			}
			return r.admissionRuntime.GetAccessDescriptor(ctx, identity)
		}
		<-ctx.Done()
		r.hangExited.Store(true)
		return dataplane.AccessDescriptor{}, ctx.Err()
	}
	return r.admissionRuntime.GetAccessDescriptor(ctx, identity)
}

func TestReconcileProxyRoutesUnresponsiveSandboxDoesNotBlockDeleteOrReadiness(t *testing.T) {
	rt := &blockingAccessRuntime{
		admissionRuntime: newAdmissionRuntime(),
		hangUID:          "thrashing-vm",
		hangEntered:      make(chan struct{}),
	}
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 4, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)
	manager.routeProbeTimeout = 400 * time.Millisecond

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("thrashing-vm", 1, 1))
	require.NoError(t, err)
	_, err = manager.CreateSandbox(t.Context(), ensureRequest("healthy-vm", 1, 1))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["thrashing-vm"].Phase == sandboxStateRunning &&
			manager.sandboxes["healthy-vm"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	rt.armed.Store(true)
	manager.MarkProxyRouteUnavailable()
	reconcileDone := make(chan error, 1)
	go func() {
		reconcileDone <- manager.ReconcileProxyRoutes(t.Context())
	}()

	select {
	case <-rt.hangEntered:
	case <-time.After(time.Second):
		t.Fatal("reconcile did not enter GetAccessDescriptor(thrashing-vm)")
	}

	_, err = manager.DeleteSandbox(&fastletapi.DeleteSandboxRequest{
		Identity: ensureRequest("healthy-vm", 1, 1).Identity,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["healthy-vm"] == nil
	}, time.Second, 5*time.Millisecond, "DeleteSandbox(healthy-vm) must complete without waiting for route probe")
	require.False(t, rt.hangExited.Load(), "routeMu must not be held during GetAccessDescriptor probe")

	select {
	case recErr := <-reconcileDone:
		require.NoError(t, recErr)
	case <-time.After(2 * time.Second):
		t.Fatal("ReconcileProxyRoutes did not complete after probe timeout")
	}

	require.True(t, rt.hangExited.Load())
	require.True(t, manager.RouteReady())
	require.True(t, manager.Ready())

	manager.mu.RLock()
	thrashingPhase := manager.sandboxes["thrashing-vm"].Phase
	_, healthyStillPresent := manager.sandboxes["healthy-vm"]
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateRuntimeUnavailable, thrashingPhase)
	require.False(t, healthyStillPresent)

	publisher.mu.Lock()
	require.NotEmpty(t, publisher.reconciled)
	last := publisher.reconciled[len(publisher.reconciled)-1]
	publisher.mu.Unlock()
	require.Len(t, last, 1)
	require.Equal(t, "thrashing-vm", last[0].SandboxUID)
	require.True(t, last[0].Suspended)
}

func TestReconcileProxyRoutesIncludesConcurrentNewSandbox(t *testing.T) {
	reconcileRelease := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() { releaseOnce.Do(func() { close(reconcileRelease) }) }
	defer closeRelease()
	rt := &blockingAccessRuntime{
		admissionRuntime: newAdmissionRuntime(),
		hangUID:          "existing-vm",
		hangEntered:      make(chan struct{}),
		release:          reconcileRelease,
	}
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 4, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)
	manager.routeProbeTimeout = 2 * time.Second

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("existing-vm", 1, 1))
	require.NoError(t, err)
	// Let existing-vm finish its initial route publish before blocking on reconcile.
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["existing-vm"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	rt.armed.Store(true)
	// Keep manager.routeReady == true so concurrent-new finishes publishRoute and
	// reaches Running without spawning a second ReconcileProxyRoutes call.
	reconcileDone := make(chan error, 1)
	go func() {
		reconcileDone <- manager.ReconcileProxyRoutes(t.Context())
	}()

	select {
	case <-rt.hangEntered:
	case <-time.After(time.Second):
		t.Fatal("reconcile did not enter GetAccessDescriptor(existing-vm)")
	}

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("concurrent-new", 1, 1))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["concurrent-new"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	rt.armed.Store(false)
	closeRelease()
	select {
	case recErr := <-reconcileDone:
		require.NoError(t, recErr)
	case <-time.After(2 * time.Second):
		t.Fatal("ReconcileProxyRoutes did not finish")
	}

	publisher.mu.Lock()
	require.Len(t, publisher.reconciled, 1)
	only := publisher.reconciled[0]
	publisher.mu.Unlock()
	uids := make(map[string]bool, len(only))
	for _, pub := range only {
		uids[pub.SandboxUID] = true
		require.False(t, pub.Suspended)
	}
	require.True(t, uids["existing-vm"])
	require.True(t, uids["concurrent-new"], "sandbox created mid-reconcile must not be omitted from ReconcileRoutes")
}

func TestReconcileProxyRoutesParentCancelDoesNotMarkSandboxUnavailable(t *testing.T) {
	rt := &blockingAccessRuntime{
		admissionRuntime: newAdmissionRuntime(),
		hangUID:          "healthy-slow-vm",
		hangEntered:      make(chan struct{}),
	}
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)
	manager.routeProbeTimeout = 2 * time.Second

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("healthy-slow-vm", 1, 1))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["healthy-slow-vm"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	rt.armed.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	reconcileDone := make(chan error, 1)
	go func() {
		reconcileDone <- manager.ReconcileProxyRoutes(ctx)
	}()

	select {
	case <-rt.hangEntered:
	case <-time.After(time.Second):
		t.Fatal("reconcile did not enter GetAccessDescriptor(healthy-slow-vm)")
	}
	cancel()

	select {
	case recErr := <-reconcileDone:
		require.ErrorIs(t, recErr, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("ReconcileProxyRoutes did not exit on parent cancel")
	}

	manager.mu.RLock()
	phase := manager.sandboxes["healthy-slow-vm"].Phase
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateRunning, phase, "parent cancellation must not mark a healthy sandbox RuntimeUnavailable")
}

func TestPublishRouteTimeoutDoesNotBlockDeleteOrRevokeReadiness(t *testing.T) {
	rt := &blockingAccessRuntime{
		admissionRuntime: newAdmissionRuntime(),
		hangUID:          "slow-vm",
		hangEntered:      make(chan struct{}),
	}
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 4, FastletPodUID: "pod-uid-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)
	manager.routeProbeTimeout = 400 * time.Millisecond

	_, err = manager.CreateSandbox(t.Context(), ensureRequest("slow-vm", 1, 1))
	require.NoError(t, err)
	_, err = manager.CreateSandbox(t.Context(), ensureRequest("healthy-vm", 1, 1))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["slow-vm"].Phase == sandboxStateRunning &&
			manager.sandboxes["healthy-vm"].Phase == sandboxStateRunning
	}, time.Second, 10*time.Millisecond)

	manager.mu.RLock()
	slowMeta := manager.sandboxes["slow-vm"]
	manager.mu.RUnlock()

	rt.armed.Store(true)
	pubDone := make(chan error, 1)
	go func() {
		pubDone <- manager.publishRoute(t.Context(), slowMeta)
	}()

	select {
	case <-rt.hangEntered:
	case <-time.After(time.Second):
		t.Fatal("publishRoute did not enter GetAccessDescriptor(slow-vm)")
	}

	_, err = manager.DeleteSandbox(&fastletapi.DeleteSandboxRequest{
		Identity: ensureRequest("healthy-vm", 1, 1).Identity,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["healthy-vm"] == nil
	}, time.Second, 5*time.Millisecond, "DeleteSandbox(healthy-vm) must not block behind publishRoute probe")
	require.False(t, rt.hangExited.Load(), "routeMu must not be held during publishRoute GetAccessDescriptor probe")

	select {
	case pubErr := <-pubDone:
		require.ErrorIs(t, pubErr, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("publishRoute did not time out promptly")
	}

	require.True(t, manager.RouteReady(), "per-sandbox probe timeout must not revoke Pod-wide route readiness")
	require.True(t, manager.Ready())
	select {
	case <-manager.RouteUnavailableNotify():
		t.Fatal("RouteUnavailableNotify must not fire on per-sandbox probe timeout")
	default:
	}
}
