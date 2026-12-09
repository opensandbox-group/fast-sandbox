package sandbox

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletaction "fast-sandbox/internal/fastlet/action"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type stubNativeAttachmentProvider struct {
	calls     atomic.Int32
	result    *actionapi.NativeAttachment
	onResolve func()
}

func (p *stubNativeAttachmentProvider) ResolveNativeAttachment(context.Context, fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
	p.calls.Add(1)
	if p.onResolve != nil {
		p.onResolve()
	}
	return p.result, nil
}

type nativeActionCaller struct {
	statusCalls atomic.Int32
}

func (c *nativeActionCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	c.statusCalls.Add(1)
	return actionapi.HandlerStatus{APIVersion: apiVersion, Ready: true, InstanceID: "ws-1", OwnerStatus: apiVersion == actionapi.APIVersionV2, NativeAttachment: true}, nil
}
func (*nativeActionCaller) Invoke(context.Context, int32, actionapi.Request) error { return nil }
func (*nativeActionCaller) Relay(context.Context, int32, string, actionapi.Owner, string, string, []byte) (int, []byte, error) {
	return 200, nil, nil
}

func TestSandboxManagerNativeAttachmentWiringAndOwnerFence(t *testing.T) {
	ctx := t.Context()
	readyProbe := func(context.Context) CapabilityReport {
		return CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestRuntimeReady"}
	}
	handlers := []apiv1alpha2.ActionHandler{{Name: "workspace", TargetHTTPPort: 18090, Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady}}}
	plainCaller := &nativeActionCaller{}
	plainActions, err := fastletaction.NewManagerWithAPIVersion(handlers, actionapi.APIVersionV2, plainCaller)
	require.NoError(t, err)
	_, err = NewSandboxManagerWithBackend(runtimecontract.Backend{Runtime: NewMockRuntime()}, readyProbe, SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-a", ActionManager: plainActions})
	require.NoError(t, err)
	plainActions.Start(ctx)
	require.Eventually(t, func() bool { return plainCaller.statusCalls.Load() > 0 }, time.Second, 5*time.Millisecond)
	require.False(t, plainActions.Ready())

	wantNat := &actionapi.NativeAttachment{
		NetNSPath: "/run/netns/slot-1", NetNSInode: 1001, GuestIP: "172.30.0.3",
		VsockUDSPath: "/var/lib/fast-sandbox/firecracker/sandboxes/uid-a/vsock.sock", VsockUDSDev: 2002, VsockUDSInode: 3003, VsockCID: 3,
	}
	provider := &stubNativeAttachmentProvider{result: wantNat}
	actionMgr, err := fastletaction.NewManagerWithAPIVersion(handlers, actionapi.APIVersionV2, &nativeActionCaller{})
	require.NoError(t, err)
	backend := runtimecontract.Backend{
		Runtime:      NewMockRuntime(),
		Capabilities: runtimecontract.Capabilities{NativeAttachment: provider},
	}
	mgr, err := NewSandboxManagerWithBackend(backend, readyProbe, SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-a", ActionManager: actionMgr})
	require.NoError(t, err)
	actionMgr.Start(ctx)
	require.Eventually(t, actionMgr.Ready, time.Second, 5*time.Millisecond)

	activeID := relayIdentity("uid-a")
	activeMeta := &SandboxMetadata{Config: fastletapi.RuntimeSandboxConfig{Identity: activeID, ActionsAPIVersion: actionapi.APIVersionV2}, Phase: sandboxStateRunning}
	mgr.sandboxes["uid-a"] = activeMeta
	got, err := mgr.resolveNativeAttachment(ctx, activeID)
	require.NoError(t, err)
	require.Equal(t, wantNat, got)
	require.Equal(t, int32(1), provider.calls.Load())

	assertBlocked := func(id fastletapi.SandboxIdentity) {
		t.Helper()
		before := provider.calls.Load()
		_, resolveErr := mgr.resolveNativeAttachment(ctx, id)
		require.Error(t, resolveErr)
		require.Equal(t, before, provider.calls.Load())
	}
	for _, id := range []fastletapi.SandboxIdentity{
		{SandboxUID: "uid-unknown", Namespace: "default", Name: "uid-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-uid-a", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-a"},
		{SandboxUID: "uid-a", Namespace: "default", Name: "uid-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-uid-a", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-other"},
		{SandboxUID: "uid-a", Namespace: "default", Name: "uid-a", InstanceGeneration: 0, RuntimeInstanceID: "runtime-uid-a", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-a"},
		{SandboxUID: "uid-a", Namespace: "default", Name: "uid-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-uid-a", AssignmentAttempt: 0, RouteGeneration: 1, FastletPodUID: "pod-a"},
		{SandboxUID: "uid-a", Namespace: "default", Name: "uid-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-uid-a", AssignmentAttempt: 1, RouteGeneration: 2, FastletPodUID: "pod-a"},
		{SandboxUID: "uid-a", Namespace: "default", Name: "uid-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-other", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-a"},
	} {
		assertBlocked(id)
	}
	for _, phase := range []string{sandboxStateCreating, sandboxStateTerminating, sandboxStateDeleting, sandboxStateDeleteFailed, sandboxStateRuntimeFailureCleanup, sandboxStateRuntimeFailed} {
		activeMeta.Phase = phase
		assertBlocked(activeID)
	}
	activeMeta.Phase, activeMeta.RecoveryRequired = sandboxStateRunning, true
	assertBlocked(activeID)
	activeMeta.RecoveryRequired, mgr.terminalFailureWorkers["uid-a"] = false, activeMeta
	assertBlocked(activeID)
	delete(mgr.terminalFailureWorkers, "uid-a")

	provider.onResolve = func() { mgr.mu.Lock(); activeMeta.Phase = sandboxStateTerminating; mgr.mu.Unlock() }
	got, err = mgr.resolveNativeAttachment(ctx, activeID)
	require.ErrorContains(t, err, "ceased to be active")
	require.Nil(t, got)
}
