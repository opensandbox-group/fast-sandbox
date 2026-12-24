package sandbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	dataplane "fast-sandbox/internal/dataplane/contract"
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
