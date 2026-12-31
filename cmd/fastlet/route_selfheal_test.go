package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type fakeProxyRouteReconciler struct {
	mu           sync.Mutex
	routeReady   bool
	notifyCh     chan struct{}
	reconcileErr []error
	calls        int
	deadlines    []bool
	blockFirst   bool
}

func newFakeProxyRouteReconciler(ready bool, errs ...error) *fakeProxyRouteReconciler {
	return &fakeProxyRouteReconciler{
		routeReady:   ready,
		notifyCh:     make(chan struct{}, 1),
		reconcileErr: errs,
	}
}

func (f *fakeProxyRouteReconciler) RouteReady() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.routeReady
}

func (f *fakeProxyRouteReconciler) RouteUnavailableNotify() <-chan struct{} {
	return f.notifyCh
}

func (f *fakeProxyRouteReconciler) markUnavailable() {
	f.mu.Lock()
	f.routeReady = false
	f.mu.Unlock()
	select {
	case f.notifyCh <- struct{}{}:
	default:
	}
}

func (f *fakeProxyRouteReconciler) ReconcileProxyRoutes(ctx context.Context) error {
	_, hasDeadline := ctx.Deadline()
	f.mu.Lock()
	f.calls++
	callNum := f.calls
	f.deadlines = append(f.deadlines, hasDeadline)
	block := f.blockFirst && callNum == 1
	var err error
	if !block && len(f.reconcileErr) > 0 {
		err = f.reconcileErr[0]
		f.reconcileErr = f.reconcileErr[1:]
	}
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		f.mu.Lock()
		f.routeReady = false
		f.mu.Unlock()
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		f.routeReady = false
		return err
	}
	f.routeReady = true
	return nil
}

func (f *fakeProxyRouteReconciler) reconcileCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeProxyRouteReconciler) recordedDeadlines() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool(nil), f.deadlines...)
}

func TestReconcileUnavailableProxyRoutesSelfHealsAfterTransientFailure(t *testing.T) {
	fake := newFakeProxyRouteReconciler(true, errors.New("transient proxy error"), nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconcileUnavailableProxyRoutes(ctx, fake, 10*time.Millisecond, time.Second)
	}()

	// While healthy, self-heal must stay idle.
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, 0, fake.reconcileCalls())

	// Trip route readiness without dropping proxyClient.Watch; self-heal must
	// retry past the transient error and restore RouteReady().
	fake.markUnavailable()
	require.Eventually(t, func() bool {
		return fake.RouteReady() && fake.reconcileCalls() == 2
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, []bool{true, true}, fake.recordedDeadlines(), "each self-heal attempt must carry a context deadline")

	// Once recovered, no further reconciles should run.
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, 2, fake.reconcileCalls())

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconcileUnavailableProxyRoutes did not exit on context cancellation")
	}
}

func TestReconcileUnavailableProxyRoutesTimeoutAndRetry(t *testing.T) {
	fake := newFakeProxyRouteReconciler(false)
	fake.blockFirst = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconcileUnavailableProxyRoutes(ctx, fake, 10*time.Millisecond, 60*time.Millisecond)
	}()

	require.Eventually(t, func() bool {
		return fake.RouteReady() && fake.reconcileCalls() == 2
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, []bool{true, true}, fake.recordedDeadlines())

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconcileUnavailableProxyRoutes did not exit on context cancellation")
	}
}

type selfHealTestRuntime struct {
	mu          sync.Mutex
	sandboxes   map[string]*runtimecontract.Sandbox
	hangUID     string
	armed       atomic.Bool
	hangEntered chan struct{}
	hangOnce    sync.Once
	hangExited  atomic.Bool
}

func (r *selfHealTestRuntime) EnsureSandbox(_ context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sb := &runtimecontract.Sandbox{
		Config: input.Sandbox,
		Observation: runtimecontract.RuntimeObservation{
			State: runtimecontract.ObservationRunningVerified,
		},
	}
	r.sandboxes[input.Sandbox.Identity.SandboxUID] = sb
	return sb, nil
}

func (r *selfHealTestRuntime) InspectSandbox(_ context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if identity.SandboxUID == r.hangUID && r.armed.Load() {
		return &runtimecontract.Sandbox{
			Config:      fastletapi.RuntimeSandboxConfig{Identity: identity},
			Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "VMM unresponsive"},
		}, nil
	}
	sb := r.sandboxes[identity.SandboxUID]
	if sb == nil {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	return sb, nil
}

func (r *selfHealTestRuntime) DeleteSandbox(_ context.Context, identity fastletapi.SandboxIdentity) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sandboxes, identity.SandboxUID)
	return nil
}

func (r *selfHealTestRuntime) ListSandboxes(_ context.Context) ([]*runtimecontract.Sandbox, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*runtimecontract.Sandbox, 0, len(r.sandboxes))
	for _, sb := range r.sandboxes {
		out = append(out, sb)
	}
	return out, nil
}

func (r *selfHealTestRuntime) Recover(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	return r.ListSandboxes(ctx)
}

func (r *selfHealTestRuntime) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	if identity.SandboxUID == r.hangUID && r.armed.Load() {
		r.hangOnce.Do(func() { close(r.hangEntered) })
		<-ctx.Done()
		r.hangExited.Store(true)
		return dataplane.AccessDescriptor{}, ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sandboxes[identity.SandboxUID] == nil {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrSandboxNotFound
	}
	return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.2"}, nil
}

type noopSelfHealRoutePublisher struct{}

func (noopSelfHealRoutePublisher) ApplyRoute(context.Context, dataplane.RoutePublication) error {
	return nil
}
func (noopSelfHealRoutePublisher) RemoveRoute(context.Context, dataplane.RoutePublication) error {
	return nil
}
func (noopSelfHealRoutePublisher) ReconcileRoutes(context.Context, []dataplane.RoutePublication) error {
	return nil
}

func selfHealCreateRequest(uid string) *fastletapi.CreateSandboxRequest {
	return &fastletapi.CreateSandboxRequest{
		RequestID:      "req-" + uid,
		SpecGeneration: 1,
		Identity: fastletapi.SandboxIdentity{
			Namespace:          "default",
			Name:               uid,
			SandboxUID:         uid,
			RuntimeInstanceID:  "rt-" + uid,
			FastletPodUID:      "pod-uid-a",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
			RouteGeneration:    1,
		},
		Sandbox: fastletapi.SandboxDesiredSpec{Image: "busybox:latest"},
	}
}

func TestReconcileUnavailableProxyRoutesUnresponsiveVMDoesNotDeadlockDelete(t *testing.T) {
	rt := &selfHealTestRuntime{
		sandboxes:   make(map[string]*runtimecontract.Sandbox),
		hangUID:     "thrashing-vm",
		hangEntered: make(chan struct{}),
	}
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		nil,
		fastletsandbox.SandboxManagerConfig{
			Capacity:       4,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: noopSelfHealRoutePublisher{},
		},
	)
	require.NoError(t, err)

	_, err = manager.CreateSandbox(t.Context(), selfHealCreateRequest("thrashing-vm"))
	require.NoError(t, err)
	_, err = manager.CreateSandbox(t.Context(), selfHealCreateRequest("healthy-vm"))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconcileUnavailableProxyRoutes(ctx, manager, 10*time.Millisecond, proxyRouteReconcileTimeout)
	}()

	require.Eventually(t, func() bool {
		ready := 0
		for _, st := range manager.GetSandboxStatuses(t.Context()) {
			if (st.SandboxID == "thrashing-vm" || st.SandboxID == "healthy-vm") && st.DataPlane.State == fastletapi.DataPlaneStateReady {
				ready++
			}
		}
		return ready == 2
	}, time.Second, 10*time.Millisecond)

	rt.armed.Store(true)
	manager.MarkProxyRouteUnavailable()
	select {
	case <-rt.hangEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("self-heal loop did not start probing thrashing-vm")
	}

	_, err = manager.DeleteSandbox(&fastletapi.DeleteSandboxRequest{
		Identity: selfHealCreateRequest("healthy-vm").Identity,
	})
	require.NoError(t, err)

	// DeleteSandbox must finish promptly while thrashing-vm is still blocked inside GetAccessDescriptor.
	require.Eventually(t, func() bool {
		for _, st := range manager.GetSandboxStatuses(t.Context()) {
			if st.SandboxID == "healthy-vm" {
				return false
			}
		}
		return true
	}, time.Second, 10*time.Millisecond, "DeleteSandbox(healthy-vm) must not deadlock behind unresponsive thrashing-vm")
	require.False(t, rt.hangExited.Load(), "healthy-vm deletion should finish before thrashing-vm probe times out")

	// After the per-sandbox probe timeout, thrashing-vm is suspended and Pod readiness self-heals.
	require.Eventually(t, func() bool {
		return manager.RouteReady() && manager.Ready()
	}, 5*time.Second, 20*time.Millisecond)
	require.True(t, rt.hangExited.Load())

	var foundThrashing bool
	for _, st := range manager.GetSandboxStatuses(t.Context()) {
		if st.SandboxID == "thrashing-vm" {
			foundThrashing = true
			require.Equal(t, fastletapi.RuntimeStateUnavailable, st.Runtime.State)
		}
	}
	require.True(t, foundThrashing)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconcileUnavailableProxyRoutes did not exit on context cancellation")
	}
}
