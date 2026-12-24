package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeProxyRouteReconciler struct {
	mu           sync.Mutex
	routeReady   bool
	notifyCh     chan struct{}
	reconcileErr []error
	calls        int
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

func (f *fakeProxyRouteReconciler) ReconcileProxyRoutes(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if len(f.reconcileErr) > 0 {
		err := f.reconcileErr[0]
		f.reconcileErr = f.reconcileErr[1:]
		if err != nil {
			f.routeReady = false
			return err
		}
	}
	f.routeReady = true
	return nil
}

func (f *fakeProxyRouteReconciler) reconcileCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestReconcileUnavailableProxyRoutesSelfHealsAfterTransientFailure(t *testing.T) {
	fake := newFakeProxyRouteReconciler(true, errors.New("transient proxy error"), nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconcileUnavailableProxyRoutes(ctx, fake, 10*time.Millisecond)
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
