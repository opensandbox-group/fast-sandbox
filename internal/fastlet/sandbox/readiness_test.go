package sandbox

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestCreateReadyWaitsForBootVerificationWithoutDataPlane(t *testing.T) {
	req := ensureRequest("boot-pending", 1, 1)
	req.Completion = fastletapi.CreateCompletionReady
	var verifiable, reconciled atomic.Bool
	retry := make(chan struct{}, 1)
	runtime := &fakeBackendRuntime{
		ensureFn: func(_ context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			return &runtimecontract.Sandbox{
				Config: input.Sandbox, Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationStarting},
				RecoveryRequired: true, BootRecoveryPending: true,
			}, nil
		},
		inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			sb := &runtimecontract.Sandbox{Config: fastletapi.RuntimeSandboxConfig{Identity: id}}
			if reconciled.Load() {
				sb.Observation.State = runtimecontract.ObservationRunningVerified
			} else {
				sb.Observation.State = runtimecontract.ObservationStarting
				sb.RecoveryRequired, sb.BootRecoveryPending = true, true
			}
			return sb, nil
		},
		reconcileFn: func(_ context.Context, id fastletapi.SandboxIdentity) error {
			if id != req.Identity {
				return errors.New("unexpected recovery identity")
			}
			if !verifiable.Load() {
				select {
				case retry <- struct{}{}:
				default:
				}
				return errors.New("boot status unavailable")
			}
			reconciled.Store(true)
			return nil
		},
	}
	manager, err := NewSandboxManagerWithBackend(runtimecontract.Backend{
		Runtime: runtime, Capabilities: runtimecontract.Capabilities{LiveRecovery: runtime},
	}, readyProbe, SandboxManagerConfig{Capacity: 1, FastletPodUID: req.Identity.FastletPodUID})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		response *fastletapi.CreateSandboxResponse
		err      error
	}
	done := make(chan result, 1)
	go func() {
		response, err := manager.CreateSandbox(ctx, req)
		done <- result{response, err}
	}()
	select {
	case result := <-done:
		t.Fatalf("Create returned before boot verification: %+v, %v", result.response, result.err)
	case <-retry:
	case <-ctx.Done():
		t.Fatal("Create did not retry boot verification")
	}
	status, err := manager.InspectSandbox(&fastletapi.InspectSandboxRequest{Identity: req.Identity})
	require.NoError(t, err)
	require.Equal(t, fastletapi.RuntimeStateUnavailable, status.Sandbox.Runtime.State)
	require.Equal(t, fastletapi.DataPlaneStateUnavailable, status.Sandbox.DataPlane.State)
	admission, _, _ := manager.State()
	require.Equal(t, 1, admission.Used)

	verifiable.Store(true)
	select {
	case result := <-done:
		require.NoError(t, result.err)
		require.Equal(t, fastletapi.CreateDispositionCreated, result.response.Disposition)
		require.Equal(t, req.Identity.RuntimeInstanceID, result.response.Sandbox.RuntimeInstanceID)
		require.Equal(t, fastletapi.RuntimeStateReady, result.response.Sandbox.Runtime.State)
		require.Equal(t, fastletapi.DataPlaneStateReady, result.response.Sandbox.DataPlane.State)
	case <-ctx.Done():
		t.Fatal("Create did not reach Ready after verification")
	}
}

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
