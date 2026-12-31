package sandbox

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletaction "fast-sandbox/internal/fastlet/action"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestWaitUntilSandboxReadyUsesLocalStateNotification(t *testing.T) {
	identity := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-a", FastletPodUID: "pod-a", InstanceGeneration: 1,
		RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, RouteGeneration: 2,
	}
	metadata := &SandboxMetadata{
		Config:            fastletapi.RuntimeSandboxConfig{Identity: identity},
		Phase:             "route-pending",
		AppliedGeneration: 6,
		InfraDiagnostics: []fastletinfra.ComponentDiagnostic{{
			Component: "execd", State: "Ready",
		}},
		InfraServices: []fastletinfra.ServiceEndpoint{{
			Component: "execd", Protocol: "HTTP", Port: 44772,
		}},
	}
	manager := &SandboxManager{
		fastletPodUID: "pod-a", sandboxes: map[string]*SandboxMetadata{"sandbox-a": metadata},
		readinessChanged: make(chan struct{}), clock: realClock{},
		diagnostics: make(map[string][]fastletapi.SandboxDiagnosticEvent),
	}

	result := make(chan *fastletapi.SandboxStatus, 1)
	errors := make(chan error, 1)
	go func() {
		status, err := manager.waitUntilSandboxReady(context.Background(), identity, 6)
		result <- status
		errors <- err
	}()

	select {
	case <-result:
		t.Fatal("wait returned before route publication")
	case <-time.After(10 * time.Millisecond):
	}

	manager.mu.Lock()
	metadata.Phase = "running"
	manager.recordDiagnosticLocked("sandbox-a", "info", "route", "running", "route published")
	manager.mu.Unlock()

	select {
	case status := <-result:
		require.NoError(t, <-errors)
		require.Equal(t, fastletapi.RuntimeStateReady, status.Runtime.State)
		require.Equal(t, fastletapi.DataPlaneStateReady, status.DataPlane.State)
		require.Equal(t, int64(2), status.InfraComponents[0].ObservedRouteGeneration)
	case <-time.After(time.Second):
		t.Fatal("wait was not released by a local readiness change")
	}
}

func TestUnknownInternalPhaseProjectsExplicitFailure(t *testing.T) {
	runtime, dataPlane := observationsForPhase("unexpected-phase", false)
	require.Equal(t, fastletapi.RuntimeStateFailed, runtime.State)
	require.Equal(t, fastletapi.DataPlaneStateFailed, dataPlane.State)
	require.Contains(t, runtime.Message, "unexpected-phase")
	require.Equal(t, runtime.Message, dataPlane.Message)
}

func TestWaitUntilSandboxReadyWaitsForExpectedGeneration(t *testing.T) {
	identity := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-a", FastletPodUID: "pod-a", InstanceGeneration: 1,
		RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, RouteGeneration: 1,
	}
	metadata := &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{Identity: identity},
		Phase:  "running", AppliedGeneration: 3,
	}
	manager := &SandboxManager{
		fastletPodUID: "pod-a", sandboxes: map[string]*SandboxMetadata{"sandbox-a": metadata},
		readinessChanged: make(chan struct{}), clock: realClock{}, diagnostics: make(map[string][]fastletapi.SandboxDiagnosticEvent),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := manager.waitUntilSandboxReady(ctx, identity, 4)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestWaitUntilSandboxReadyFailsWhenSandboxTerminates(t *testing.T) {
	identity := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-a", FastletPodUID: "pod-a", InstanceGeneration: 1,
		RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, RouteGeneration: 1,
	}
	manager := &SandboxManager{
		fastletPodUID: "pod-a",
		sandboxes: map[string]*SandboxMetadata{"sandbox-a": {
			Config: fastletapi.RuntimeSandboxConfig{Identity: identity},
			Phase:  "terminating", AppliedGeneration: 1,
		}},
		readinessChanged: make(chan struct{}), clock: realClock{}, diagnostics: make(map[string][]fastletapi.SandboxDiagnosticEvent),
	}
	_, err := manager.waitUntilSandboxReady(context.Background(), identity, 1)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorConflict, failure.Code)
}

func TestHealthRegressionRevokesRouteAndReadiness(t *testing.T) {
	runtime := newAdmissionRuntime()
	metadata := &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{
			SandboxUID: "sandbox-a", Namespace: "fast-sandbox", FastletPodUID: "pod-a",
			InstanceGeneration: 1, RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, RouteGeneration: 2,
		}},
		Phase: "running",
		InfraDiagnostics: []fastletinfra.ComponentDiagnostic{{
			Component: "execd", State: "Failed", Message: "connection refused",
		}},
		InfraServices: []fastletinfra.ServiceEndpoint{{
			Component: "execd", Protocol: "HTTP", Port: 44772,
		}},
	}
	runtime.sandboxes["sandbox-a"] = metadata
	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-a", RoutePublisher: publisher,
	})
	require.NoError(t, err)
	manager.sandboxes["sandbox-a"] = metadata

	manager.markDataPlaneUnhealthy(metadata, errors.New("connection refused"))

	manager.mu.RLock()
	require.Equal(t, "infra-unavailable", metadata.Phase)
	status := manager.sandboxStatusLocked(metadata)
	manager.mu.RUnlock()
	require.Equal(t, fastletapi.RuntimeStateReady, status.Runtime.State)
	require.Equal(t, fastletapi.DataPlaneStateUnavailable, status.DataPlane.State)
	publisher.mu.Lock()
	require.Len(t, publisher.removed, 1)
	require.Equal(t, int64(2), publisher.removed[0].RouteGeneration)
	publisher.mu.Unlock()
}

func TestReconcileProxyRoutesWakesReadyWaiterAndRespectsActionBindings(t *testing.T) {
	t.Run("wakes waitUntilSandboxReady when routeReady flips true", func(t *testing.T) {
		runtime := newAdmissionRuntime()
		publisher := &admissionRoutePublisher{}
		manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
			Capacity: 2, FastletPodUID: "pod-a", RoutePublisher: publisher,
		})
		require.NoError(t, err)

		identity := fastletapi.SandboxIdentity{
			SandboxUID: "sb-route-wake", Namespace: "default", Name: "sb-route-wake",
			FastletPodUID: "pod-a", InstanceGeneration: 1, RuntimeInstanceID: "rt-wake",
			AssignmentAttempt: 1, RouteGeneration: 2,
		}
		meta := &SandboxMetadata{
			Config:             fastletapi.RuntimeSandboxConfig{Identity: identity},
			Phase:              sandboxStateRouteUnavailable,
			AcceptedGeneration: 1,
			AppliedGeneration:  1,
		}
		runtime.sandboxes[identity.SandboxUID] = meta
		manager.mu.Lock()
		manager.sandboxes[identity.SandboxUID] = meta
		manager.mu.Unlock()
		manager.MarkProxyRouteUnavailable()

		waitDone := make(chan error, 1)
		go func() {
			_, waitErr := manager.waitUntilSandboxReady(context.Background(), identity, 1)
			waitDone <- waitErr
		}()
		select {
		case err := <-waitDone:
			t.Fatalf("waitUntilSandboxReady returned before ReconcileProxyRoutes: %v", err)
		case <-time.After(15 * time.Millisecond):
		}

		require.NoError(t, manager.ReconcileProxyRoutes(context.Background()))
		select {
		case err := <-waitDone:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("ReconcileProxyRoutes did not wake waitUntilSandboxReady")
		}
	})

	t.Run("keeps action-bound sandbox in action-pending until DataPlaneReady hook completes", func(t *testing.T) {
		runtime := newAdmissionRuntime()
		runtime.allocation = fastletapi.RuntimeAllocation{
			Network: fastletapi.NetworkAllocation{IP: "172.30.0.20", Gateway: "172.30.0.1", NamespacePath: "/run/netns/sb-act"},
		}
		hookStarted := make(chan struct{})
		releaseHook := make(chan struct{})
		actionManager, err := fastletaction.NewManager([]apiv1alpha2.ActionHandler{{
			Name:  "runtime-init",
			Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady},
			Exec: &apiv1alpha2.ExecActionHandler{
				Command: []string{"/usr/bin/init-helper"},
			},
		}}, nil)
		require.NoError(t, err)
		actionManager.SetExecRunner(stubExecRunner{
			fn: func(_ context.Context, _ fastletaction.ExecRequest) fastletaction.ExecResult {
				close(hookStarted)
				<-releaseHook
				return fastletaction.ExecResult{ExitCode: 0}
			},
		})

		publisher := &admissionRoutePublisher{}
		manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
			Capacity: 2, FastletPodUID: "pod-a", RoutePublisher: publisher, ActionManager: actionManager,
		})
		require.NoError(t, err)

		identity := fastletapi.SandboxIdentity{
			SandboxUID: "sb-route-act", Namespace: "default", Name: "sb-route-act",
			FastletPodUID: "pod-a", InstanceGeneration: 1, RuntimeInstanceID: "rt-act",
			AssignmentAttempt: 1, RouteGeneration: 1,
		}
		meta := &SandboxMetadata{
			Config:             fastletapi.RuntimeSandboxConfig{Identity: identity},
			Allocation:         runtime.allocation,
			Phase:              sandboxStateRouteUnavailable,
			AcceptedGeneration: 1,
			ActionBindingStatuses: []fastletapi.ActionBindingStatus{{
				Handler: "runtime-init", State: "Pending",
			}},
		}
		runtime.sandboxes[identity.SandboxUID] = meta
		manager.mu.Lock()
		manager.sandboxes[identity.SandboxUID] = meta
		manager.mu.Unlock()
		require.NoError(t, manager.registerDesiredActions(context.Background(), meta, 1, []fastletapi.ActionBindingInput{{
			Handler: "runtime-init", Input: "{}",
		}}))

		require.NoError(t, manager.ReconcileProxyRoutes(context.Background()))
		select {
		case <-hookStarted:
		case <-time.After(time.Second):
			t.Fatal("ReconcileProxyRoutes did not trigger LifecycleHookDataPlaneReady")
		}
		manager.mu.RLock()
		require.Equal(t, sandboxStateActionPending, meta.Phase, "must stay action-pending until DataPlaneReady hook finishes")
		manager.mu.RUnlock()

		close(releaseHook)
		require.Eventually(t, func() bool {
			manager.mu.RLock()
			defer manager.mu.RUnlock()
			return meta.Phase == sandboxStateRunning
		}, time.Second, 10*time.Millisecond)
	})
}

func TestReconcileBindingsForwardsSensitiveInput(t *testing.T) {
	runtime := newAdmissionRuntime()
	runtime.allocation = fastletapi.RuntimeAllocation{
		Network: fastletapi.NetworkAllocation{IP: "172.30.0.21", Gateway: "172.30.0.1", NamespacePath: "/run/netns/sb-sens"},
	}
	var gotSensitive string
	actionManager, err := fastletaction.NewManager([]apiv1alpha2.ActionHandler{{
		Name: "secret-hook",
		Exec: &apiv1alpha2.ExecActionHandler{
			Command: []string{"/usr/bin/secret-helper", "{{.Sensitive.File}}"},
		},
	}}, nil)
	require.NoError(t, err)
	actionManager.SetExecRunner(stubExecRunner{
		fn: func(_ context.Context, req fastletaction.ExecRequest) fastletaction.ExecResult {
			if len(req.Command) == 2 && req.Command[1] != "" {
				gotSensitive = req.Command[1]
			}
			return fastletaction.ExecResult{ExitCode: 0}
		},
	})

	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)
	req := ensureRequest("sb-sens", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req)
	require.NoError(t, err)
	manager.mu.Lock()
	manager.sandboxes[req.Identity.SandboxUID].Allocation = runtime.allocation
	manager.mu.Unlock()

	_, err = manager.ReconcileBindings(context.Background(), &fastletapi.ReconcileBindingsRequest{
		Identity:       req.Identity,
		SpecGeneration: 2,
		ActionBindings: []fastletapi.ActionBindingInput{{
			Handler:        "secret-hook",
			Input:          `{"mode":"apply"}`,
			SensitiveInput: "top-secret-token",
		}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, gotSensitive, "ReconcileBindings must forward SensitiveInput so {{.Sensitive.File}} is materialized")
}

func TestCloseCancelsWorkersAndFencesCreate(t *testing.T) {
	runtime := newAsyncBootRuntime(ImageDelivering)
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req := ensureRequest("sb-parked-close", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req)
	require.NoError(t, err)

	dataCtx, dataCancel := context.WithCancel(context.Background())
	dataDone := make(chan struct{})
	go func() {
		<-dataCtx.Done()
		close(dataDone)
	}()
	manager.mu.Lock()
	require.Len(t, manager.imageBootWorkers, 1)
	manager.dataPlaneWorkers["sb-dp-close"] = dataPlaneWorker{cancel: dataCancel, done: dataDone}
	manager.mu.Unlock()

	require.NoError(t, manager.Close())
	require.Error(t, dataCtx.Err(), "Close must cancel active dataPlaneWorkers")
	manager.mu.RLock()
	require.Empty(t, manager.dataPlaneWorkers)
	require.Empty(t, manager.imageBootWorkers)
	require.Equal(t, sandboxStateImagePending, manager.sandboxes[req.Identity.SandboxUID].Phase, "graceful Close must not fail parked Sandboxes")
	manager.mu.RUnlock()

	localReq := ensureRequest("sb-after-close", 1, 1)
	localReq.Sandbox.LocalOnly = true
	resp, createErr := manager.CreateSandbox(context.Background(), localReq)
	requireFastletCode(t, createErr, fastletapi.ErrorRuntimeUnavailable)
	require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
}

type blockingColdBootRuntime struct {
	*asyncBootRuntime
	ensureStarted  chan struct{}
	ensureFinished chan struct{}
	deleteCalls    atomic.Int32
}

func (r *blockingColdBootRuntime) EnsureSandbox(ctx context.Context, _ *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	close(r.ensureStarted)
	<-ctx.Done()
	time.Sleep(15 * time.Millisecond)
	close(r.ensureFinished)
	return nil, ctx.Err()
}

func (r *blockingColdBootRuntime) DeleteSandbox(ctx context.Context, id fastletapi.SandboxIdentity) error {
	r.deleteCalls.Add(1)
	return r.asyncBootRuntime.DeleteSandbox(ctx, id)
}

func TestCloseDuringColdBootAwaitsWorkerWithoutDestroyingRuntime(t *testing.T) {
	rt := &blockingColdBootRuntime{
		asyncBootRuntime: newAsyncBootRuntime(ImageDelivering),
		ensureStarted:    make(chan struct{}),
		ensureFinished:   make(chan struct{}),
	}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req := ensureRequest("sb-midboot-close", 1, 1)
	_, err = manager.CreateSandbox(context.Background(), req)
	require.NoError(t, err)
	rt.setDeliverStatus(ImageDelivered)

	select {
	case <-rt.ensureStarted:
	case <-time.After(time.Second):
		t.Fatal("cold-boot worker did not enter EnsureSandbox")
	}

	require.NoError(t, manager.Close())
	select {
	case <-rt.ensureFinished:
	default:
		t.Fatal("Close returned before in-flight imageBootWorker finished")
	}
	require.Zero(t, rt.deleteCalls.Load(), "graceful Close must not call cleanupFailedCreate/DeleteSandbox on cold-booting Sandboxes")
}

func TestHandleRuntimeCreateFailurePreservesTerminatingDeleteRetry(t *testing.T) {
	runtime := newAdmissionRuntime()
	runtime.ensureError = errors.New("vmm start failed")
	runtime.deleteError = errors.New("transient cleanup error")
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a",
	})
	require.NoError(t, err)

	req := ensureRequest("sb-term-fail", 1, 1)
	placeholder := &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: req.Identity,
			Desired:  req.Sandbox,
		},
		Phase: sandboxStateTerminating,
	}
	runtime.sandboxes[req.Identity.SandboxUID] = placeholder
	manager.mu.Lock()
	manager.sandboxes[req.Identity.SandboxUID] = placeholder
	manager.mu.Unlock()

	input := fastletapi.EnsureSandboxInput{RequestID: req.RequestID, Sandbox: placeholder.Config}
	_, createErr := manager.handleRuntimeCreateFailure(context.Background(), &input, placeholder, runtime.ensureError)
	require.Error(t, createErr)

	manager.mu.RLock()
	require.Equal(t, sandboxStateDeleteFailed, placeholder.Phase, "terminating placeholder must enter delete-failed so heartbeats retry cleanup")
	manager.mu.RUnlock()

	runtime.mu.Lock()
	runtime.deleteError = nil
	runtime.mu.Unlock()
	manager.GetSandboxStatuses(context.Background())
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes[req.Identity.SandboxUID] == nil
	}, time.Second, 10*time.Millisecond)
}

func (m *SandboxManager) markDataPlaneUnhealthy(metadata *SandboxMetadata, healthErr error) {
	m.markDataPlaneUnhealthyWithDiagnostics(metadata, nil, healthErr)
}
