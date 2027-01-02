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

type stubNodeRuntimeHealthChecker struct {
	mu  sync.RWMutex
	err error
}

func (s *stubNodeRuntimeHealthChecker) setErr(err error) {
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
}

func (s *stubNodeRuntimeHealthChecker) CheckNodeRuntimeHealth(context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.err
}

func TestNodeRuntimeUnavailableFencesUnpinnedCreatesOnly(t *testing.T) {
	rt := newAdmissionRuntime()
	cfg := SandboxManagerConfig{Capacity: 4, FastletPodUID: "pod-uid-a", RecoverOnStart: true}
	backend, probe := testBackendFor(rt, cfg)
	checker := &stubNodeRuntimeHealthChecker{}
	backend.Capabilities.NodeRuntimeHealth = checker

	manager, err := NewSandboxManagerWithBackend(backend, probe, cfg)
	require.NoError(t, err)
	require.NoError(t, manager.Recover(t.Context()))

	// Create an existing Sandbox before the node runtime starts rolling.
	existingReq := ensureRequest("existing-sb", 1, 1)
	created, err := manager.CreateSandbox(t.Context(), existingReq)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, created.Disposition)

	// Simulate firecracker-runtime preStop / socket outage.
	checker.setErr(errors.New("node runtime is draining (/run/fast-sandbox/firecracker/draining)"))
	require.False(t, manager.CheckNodeRuntimeHealth(t.Context()))

	unavailable, reason := manager.NodeRuntimeStatus()
	require.True(t, unavailable)
	require.Contains(t, reason, "draining")
	require.True(t, manager.RuntimeReady(), "RuntimeReady must stay true so existing VM operations keep working")

	// Unpinned creates are rejected immediately before any side effects.
	unpinnedReq := ensureRequest("unpinned-sb", 1, 1)
	resp, err := manager.CreateSandbox(t.Context(), unpinnedReq)
	require.Error(t, err)
	require.NotNil(t, resp)
	require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorRuntimeUnavailable, failure.Code)
	require.Equal(t, fastletapi.AdmissionReasonNodeRuntimeUnavailable, failure.Reason)
	require.True(t, failure.Retryable)

	// LocalOnly creates/resumes are still allowed so they ride out the restart via dial retries.
	localReq := ensureRequest("local-only-sb", 1, 1)
	localReq.Sandbox.LocalOnly = true
	localResp, err := manager.CreateSandbox(t.Context(), localReq)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, localResp.Disposition)

	// Existing VM inspection and deletion remain operational.
	inspected, err := manager.InspectSandboxContext(t.Context(), &fastletapi.InspectSandboxRequest{Identity: existingReq.Identity})
	require.NoError(t, err)
	require.NotNil(t, inspected.Sandbox)
	_, err = manager.DeleteSandboxContext(t.Context(), &fastletapi.DeleteSandboxRequest{Identity: existingReq.Identity})
	require.NoError(t, err)

	// Recovery reopens unpinned creates.
	checker.setErr(nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		manager.RunNodeRuntimeHealthMonitor(ctx, 10*time.Millisecond)
	}()
	require.Eventually(t, func() bool {
		unavail, _ := manager.NodeRuntimeStatus()
		return !unavail
	}, time.Second, 10*time.Millisecond)
	cancel()
	<-done

	recoveredResp, err := manager.CreateSandbox(t.Context(), ensureRequest("after-recovery-sb", 1, 1))
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, recoveredResp.Disposition)
}
