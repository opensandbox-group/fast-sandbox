package sandbox

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletaction "fast-sandbox/internal/fastlet/action"
	"fast-sandbox/internal/observability/observabilitytest"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type overlapActionCaller struct {
	mu          sync.Mutex
	instanceID  string
	requests    []actionapi.Request
	traceIDs    []oteltrace.TraceID
	onInvoke    func(ctx context.Context, req actionapi.Request) error
	setDone     chan actionapi.Request
	removeDone  chan actionapi.Request
	hookEntered chan actionapi.LifecycleHook
}

func newOverlapActionCaller() *overlapActionCaller {
	return &overlapActionCaller{
		instanceID:  "handler-1",
		setDone:     make(chan actionapi.Request, 8),
		removeDone:  make(chan actionapi.Request, 8),
		hookEntered: make(chan actionapi.LifecycleHook, 8),
	}
}

func (c *overlapActionCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	if apiVersion == "" {
		apiVersion = actionapi.APIVersion
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return actionapi.HandlerStatus{APIVersion: apiVersion, Ready: true, InstanceID: c.instanceID}, nil
}

func (c *overlapActionCaller) Invoke(ctx context.Context, _ int32, req actionapi.Request) error {
	if req.Operation == actionapi.OperationLifecycleHook && req.Hook != nil {
		select {
		case c.hookEntered <- req.Hook.Name:
		default:
		}
	}
	if c.onInvoke != nil {
		if err := c.onInvoke(ctx, req); err != nil {
			return err
		}
	}
	c.mu.Lock()
	c.requests = append(c.requests, req)
	c.traceIDs = append(c.traceIDs, oteltrace.SpanContextFromContext(ctx).TraceID())
	c.mu.Unlock()
	switch req.Operation {
	case actionapi.OperationSetBinding:
		select {
		case c.setDone <- req:
		default:
		}
	case actionapi.OperationRemoveBinding:
		select {
		case c.removeDone <- req:
		default:
		}
	}
	return nil
}

func (c *overlapActionCaller) Relay(_ context.Context, _ int32, _ string, _ actionapi.Owner, _, _ string, _ []byte) (int, []byte, error) {
	return 200, []byte(`{"state":"Absent"}`), nil
}

func (c *overlapActionCaller) snapshot() ([]actionapi.Request, []oteltrace.TraceID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	reqs := append([]actionapi.Request(nil), c.requests...)
	traces := append([]oteltrace.TraceID(nil), c.traceIDs...)
	return reqs, traces
}

type overlapRuntime struct {
	*admissionRuntime
	onEnsure func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error)
}

func (r *overlapRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	if r.onEnsure != nil {
		return r.onEnsure(ctx, input)
	}
	return r.admissionRuntime.EnsureSandbox(ctx, input)
}

func testOverlapNetwork() fastletapi.NetworkAllocation {
	return fastletapi.NetworkAllocation{
		SlotID:        "slot-overlap-1",
		NamespacePath: "/run/fast-sandbox/netns/sb-overlap",
		IP:            "172.30.0.42",
		Gateway:       "172.30.0.1",
		PrivateCIDR:   "172.30.0.0/24",
		HostVeth:      "veth-overlap",
	}
}

func readyOverlapActionManager(t *testing.T, handlers []apiv1alpha2.ActionHandler, apiVersion string, caller fastletaction.Caller) *fastletaction.Manager {
	t.Helper()
	actionManager, err := fastletaction.NewManagerWithAPIVersion(handlers, apiVersion, caller)
	require.NoError(t, err)
	actionManager.Start(t.Context())
	require.Eventually(t, func() bool {
		return actionManager.Ready()
	}, time.Second, 5*time.Millisecond)
	return actionManager
}

func overlapCreateRequest(uid string, bindings []fastletapi.ActionBindingInput) *fastletapi.CreateSandboxRequest {
	req := ensureRequest(uid, 1, 1)
	req.SpecGeneration = 1
	req.Completion = fastletapi.CreateCompletionReady
	req.ActionBindings = bindings
	return req
}

func TestCreateSandboxOverlapsSetBindingWithRuntimeStartup(t *testing.T) {
	caller := newOverlapActionCaller()
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	releaseVM := make(chan struct{})
	vmBooting := make(chan struct{})
	base := newAdmissionRuntime()
	base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
	rt := &overlapRuntime{
		admissionRuntime: base,
		onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			hooks := runtimecontract.CreateHooksFromContext(ctx)
			require.NotNil(t, hooks.OnNetworkAllocated, "overlap callback must be attached to EnsureSandbox ctx")
			hooks.OnNetworkAllocated(netAlloc)
			close(vmBooting)
			<-releaseVM
			return base.EnsureSandbox(ctx, input)
		},
	}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-overlap-ok", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	done := make(chan error, 1)
	var resp *fastletapi.CreateSandboxResponse
	go func() {
		var createErr error
		resp, createErr = manager.CreateSandbox(t.Context(), req)
		done <- createErr
	}()

	<-vmBooting

	// SET_BINDING must arrive and finish BEFORE EnsureSandbox finishes booting the VM.
	select {
	case setReq := <-caller.setDone:
		require.Equal(t, netAlloc.IP, setReq.Attachment.Network.IP)
		require.Equal(t, netAlloc.Gateway, setReq.Attachment.Network.Gateway)
		require.Equal(t, netAlloc.HostVeth, setReq.Attachment.Network.HostVeth)
		require.Equal(t, netAlloc.PrivateCIDR, setReq.Attachment.Network.PrivateCIDR)
	case <-time.After(2 * time.Second):
		t.Fatal("SET_BINDING did not overlap with runtime startup")
	}

	// Sandbox must still be Creating and CreateSandbox must not return yet.
	select {
	case err := <-done:
		t.Fatalf("CreateSandbox returned before VM finished booting: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseVM)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("CreateSandbox did not converge to Ready")
	}
	require.NotNil(t, resp)
	require.NotNil(t, resp.Sandbox)
	require.Equal(t, fastletapi.RuntimeStateReady, resp.Sandbox.Runtime.State)
	require.Equal(t, int64(1), resp.Sandbox.AppliedGeneration)

	// Exact fail-closed sequence with NO duplicate SET_BINDING after EnsureSandbox returns.
	reqs, _ := caller.snapshot()
	require.Len(t, reqs, 3)
	require.Equal(t, actionapi.OperationSetBinding, reqs[0].Operation)
	require.Equal(t, actionapi.OperationLifecycleHook, reqs[1].Operation)
	require.Equal(t, actionapi.LifecycleHookRuntimeReady, reqs[1].Hook.Name)
	require.Equal(t, actionapi.OperationLifecycleHook, reqs[2].Operation)
	require.Equal(t, actionapi.LifecycleHookDataPlaneReady, reqs[2].Hook.Name)
}

func TestCreateSandboxEarlySetBindingDoesNotPrematurelyReadyBeforeDataPlaneHook(t *testing.T) {
	releaseDataPlaneHook := make(chan struct{})
	dataPlaneHookStarted := make(chan struct{})
	caller := newOverlapActionCaller()
	caller.onInvoke = func(_ context.Context, req actionapi.Request) error {
		if req.Operation == actionapi.OperationLifecycleHook && req.Hook != nil && req.Hook.Name == actionapi.LifecycleHookDataPlaneReady {
			close(dataPlaneHookStarted)
			<-releaseDataPlaneHook
		}
		return nil
	}
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	releaseVM := make(chan struct{})
	base := newAdmissionRuntime()
	base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
	rt := &overlapRuntime{
		admissionRuntime: base,
		onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated(netAlloc)
			<-releaseVM
			return base.EnsureSandbox(ctx, input)
		},
	}

	publisher := &admissionRoutePublisher{}
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager, RoutePublisher: publisher,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-overlap-dataplane-gate", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	done := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSandbox(t.Context(), req)
		done <- createErr
	}()

	// Wait for early SET_BINDING to finish while VM is still booting.
	select {
	case <-caller.setDone:
	case <-time.After(2 * time.Second):
		t.Fatal("early SET_BINDING did not complete")
	}
	close(releaseVM)

	// Wait until data-plane-ready hook is in flight (blocked on releaseDataPlaneHook).
	select {
	case <-dataPlaneHookStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("sandbox.data-plane-ready hook did not start")
	}

	// While data-plane-ready is still blocked, CreateSandbox MUST NOT return Ready
	// and Sandbox phase must stay action-pending rather than running.
	select {
	case err := <-done:
		t.Fatalf("CreateSandbox returned prematurely before data-plane-ready hook completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	manager.mu.RLock()
	phase := manager.sandboxes[req.Identity.SandboxUID].Phase
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateActionPending, phase)

	close(releaseDataPlaneHook)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("CreateSandbox did not finish after data-plane-ready hook completed")
	}
}

func TestCreateSandboxEarlySetBindingHooklessHTTPHandlerPromotesToRunning(t *testing.T) {
	for _, withRoutePublisher := range []bool{false, true} {
		name := "sync_data_plane"
		if withRoutePublisher {
			name = "async_route_publisher"
		}
		t.Run(name, func(t *testing.T) {
			caller := newOverlapActionCaller()
			actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
				Name:           "audit",
				TargetHTTPPort: 18081,
			}}, actionapi.APIVersion, caller)

			netAlloc := testOverlapNetwork()
			releaseVM := make(chan struct{})
			base := newAdmissionRuntime()
			base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
			rt := &overlapRuntime{
				admissionRuntime: base,
				onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
					runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated(netAlloc)
					<-releaseVM
					return base.EnsureSandbox(ctx, input)
				},
			}

			cfg := SandboxManagerConfig{
				Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
			}
			if withRoutePublisher {
				cfg.RoutePublisher = &admissionRoutePublisher{}
			}
			manager, err := newTestSandboxManagerWithConfig(rt, cfg)
			require.NoError(t, err)

			req := overlapCreateRequest("sb-hookless-http", []fastletapi.ActionBindingInput{
				{Handler: "audit", Input: `{"sink":"stdout"}`},
			})
			done := make(chan error, 1)
			go func() {
				_, createErr := manager.CreateSandbox(t.Context(), req)
				done <- createErr
			}()

			// Wait for the hookless HTTP SET_BINDING to finish completely BEFORE VM finishes.
			select {
			case <-caller.setDone:
			case <-time.After(2 * time.Second):
				t.Fatal("early SET_BINDING did not complete")
			}
			require.Eventually(t, func() bool {
				statuses, applied := actionManager.Statuses(req.Identity.SandboxUID)
				return applied == 1 && len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionReady)
			}, time.Second, 5*time.Millisecond)

			close(releaseVM)
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("CreateSandbox hung waiting for readiness after early hookless SET_BINDING")
			}

			reqs, _ := caller.snapshot()
			require.Len(t, reqs, 1)
			require.Equal(t, actionapi.OperationSetBinding, reqs[0].Operation)
		})
	}
}

func TestCreateSandboxEarlySetBindingCleanedUpOnRuntimeFailure(t *testing.T) {
	caller := newOverlapActionCaller()
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	base := newAdmissionRuntime()
	rt := &overlapRuntime{
		admissionRuntime: base,
		onEnsure: func(ctx context.Context, _ *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated(netAlloc)
			// Wait until SET_BINDING completes, then fail runtime launch.
			select {
			case <-caller.setDone:
			case <-time.After(2 * time.Second):
				return nil, errors.New("timed out waiting for early SET_BINDING")
			}
			return nil, errors.New("firecracker restore failed")
		},
	}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-overlap-fail", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	_, createErr := manager.CreateSandbox(t.Context(), req)
	require.Error(t, createErr)

	select {
	case rmReq := <-caller.removeDone:
		require.Equal(t, netAlloc.IP, rmReq.Attachment.Network.IP)
		require.Equal(t, netAlloc.HostVeth, rmReq.Attachment.Network.HostVeth)
	case <-time.After(2 * time.Second):
		t.Fatal("REMOVE_BINDING was not sent after failed runtime creation")
	}

	admission, _, _ := manager.State()
	require.Zero(t, admission.Used)
}

func TestCreateSandboxEarlySetBindingSkippedAfterConcurrentDelete(t *testing.T) {
	caller := newOverlapActionCaller()
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	ensureEntered := make(chan struct{})
	allowCallback := make(chan struct{})
	base := newAdmissionRuntime()
	base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
	rt := &overlapRuntime{
		admissionRuntime: base,
		onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			close(ensureEntered)
			<-allowCallback
			runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated(netAlloc)
			return base.EnsureSandbox(ctx, input)
		},
	}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-overlap-del", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	done := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSandbox(t.Context(), req)
		done <- createErr
	}()

	<-ensureEntered
	_, delErr := manager.DeleteSandboxContext(t.Context(), &fastletapi.DeleteSandboxRequest{Identity: req.Identity})
	require.NoError(t, delErr)

	close(allowCallback)
	select {
	case createErr := <-done:
		require.Error(t, createErr)
	case <-time.After(3 * time.Second):
		t.Fatal("CreateSandbox did not exit after concurrent delete")
	}

	reqs, _ := caller.snapshot()
	for _, r := range reqs {
		require.NotEqual(t, actionapi.OperationSetBinding, r.Operation, "deleted Sandbox must not dispatch early SET_BINDING")
	}
}

func TestCreateSandboxOverlapSafetyGuards(t *testing.T) {
	t.Run("strict Actions v2 skips early dispatch", func(t *testing.T) {
		caller := &strictDeleteActionCaller{}
		actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
			Name:           "egress",
			TargetHTTPPort: 18080,
			Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady},
		}}, actionapi.APIVersionV2, caller)

		netAlloc := testOverlapNetwork()
		var hookAttached bool
		base := newAdmissionRuntime()
		base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
		rt := &overlapRuntime{
			admissionRuntime: base,
			onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
				hookAttached = runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated != nil
				return base.EnsureSandbox(ctx, input)
			},
		}

		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
		})
		require.NoError(t, err)

		req := overlapCreateRequest("sb-strict-v2", []fastletapi.ActionBindingInput{
			{Handler: "egress", Input: `{"default":"deny"}`},
		})
		_, err = manager.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		require.False(t, hookAttached, "strict Actions v2 must not attach early overlap hook")
	})

	t.Run("hookless exec handler skips early dispatch", func(t *testing.T) {
		var execRan atomic.Bool
		actionManager, err := fastletaction.NewManager([]apiv1alpha2.ActionHandler{{
			Name: "init-now",
			Exec: &apiv1alpha2.ExecActionHandler{
				Command: []string{"/usr/bin/init-helper", "{{.Attachment.Network.IP}}"},
			},
		}}, nil)
		require.NoError(t, err)
		actionManager.SetExecRunner(stubExecRunner{
			fn: func(_ context.Context, _ fastletaction.ExecRequest) fastletaction.ExecResult {
				execRan.Store(true)
				return fastletaction.ExecResult{ExitCode: 0}
			},
		})

		netAlloc := testOverlapNetwork()
		var hookAttached bool
		base := newAdmissionRuntime()
		base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
		rt := &overlapRuntime{
			admissionRuntime: base,
			onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
				hookAttached = runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated != nil
				return base.EnsureSandbox(ctx, input)
			},
		}

		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
		})
		require.NoError(t, err)

		req := overlapCreateRequest("sb-hookless-exec", []fastletapi.ActionBindingInput{
			{Handler: "init-now", Input: `{}`},
		})
		_, err = manager.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		require.False(t, hookAttached, "hookless exec handler must not dispatch before VM boots")
		require.True(t, execRan.Load())
	})

	t.Run("egress plus hook-subscribed exec still overlaps egress SET_BINDING", func(t *testing.T) {
		caller := newOverlapActionCaller()
		var execRanBeforeVM atomic.Bool
		var vmReady atomic.Bool
		actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{
			{
				Name:           "egress",
				TargetHTTPPort: 18080,
				Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
			},
			{
				Name:  "runtime-init",
				Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady},
				Exec: &apiv1alpha2.ExecActionHandler{
					Command: []string{"/usr/bin/init-helper", "{{.Attachment.Network.IP}}"},
				},
			},
		}, actionapi.APIVersion, caller)
		actionManager.SetExecRunner(stubExecRunner{
			fn: func(_ context.Context, _ fastletaction.ExecRequest) fastletaction.ExecResult {
				if !vmReady.Load() {
					execRanBeforeVM.Store(true)
				}
				return fastletaction.ExecResult{ExitCode: 0}
			},
		})

		netAlloc := testOverlapNetwork()
		releaseVM := make(chan struct{})
		base := newAdmissionRuntime()
		base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
		rt := &overlapRuntime{
			admissionRuntime: base,
			onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
				runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated(netAlloc)
				<-releaseVM
				vmReady.Store(true)
				return base.EnsureSandbox(ctx, input)
			},
		}

		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
		})
		require.NoError(t, err)

		req := overlapCreateRequest("sb-egress-and-exec", []fastletapi.ActionBindingInput{
			{Handler: "egress", Input: `{"default":"deny"}`},
			{Handler: "runtime-init", Input: `{"ok":true}`},
		})
		done := make(chan error, 1)
		go func() {
			_, createErr := manager.CreateSandbox(t.Context(), req)
			done <- createErr
		}()

		select {
		case <-caller.setDone:
		case <-time.After(2 * time.Second):
			t.Fatal("egress SET_BINDING did not overlap when paired with hook-subscribed exec handler")
		}
		require.False(t, execRanBeforeVM.Load(), "hook-subscribed exec handler must wait until its lifecycle hook")

		close(releaseVM)
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("CreateSandbox did not finish")
		}
		require.False(t, execRanBeforeVM.Load())
	})
}

func TestCreateSandboxEarlySetBindingPropagatesTraceContext(t *testing.T) {
	_ = observabilitytest.Install(t)
	caller := newOverlapActionCaller()
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	releaseVM := make(chan struct{})
	base := newAdmissionRuntime()
	base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}
	rt := &overlapRuntime{
		admissionRuntime: base,
		onEnsure: func(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			runtimecontract.CreateHooksFromContext(ctx).OnNetworkAllocated(netAlloc)
			<-releaseVM
			return base.EnsureSandbox(ctx, input)
		},
	}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	ctx, callerSpan := startCallerTrace(t.Context())
	defer callerSpan.End()

	req := overlapCreateRequest("sb-overlap-trace", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	done := make(chan error, 1)
	go func() {
		_, createErr := manager.CreateSandbox(ctx, req)
		done <- createErr
	}()

	select {
	case <-caller.setDone:
	case <-time.After(2 * time.Second):
		t.Fatal("early SET_BINDING did not execute")
	}
	close(releaseVM)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("CreateSandbox did not complete")
	}

	reqs, traceIDs := caller.snapshot()
	require.Len(t, reqs, 3)
	require.Equal(t, callerSpan.SpanContext().TraceID(), traceIDs[0], "early SET_BINDING must inherit CreateSandbox trace ID")
}

func TestCreateSandboxEarlySetBindingRollbackRetiresActionsBeforeNetworkRelease(t *testing.T) {
	setEntered := make(chan struct{})
	releaseSet := make(chan struct{})
	caller := newOverlapActionCaller()
	caller.onInvoke = func(_ context.Context, req actionapi.Request) error {
		if req.Operation == actionapi.OperationSetBinding {
			close(setEntered)
			<-releaseSet
		}
		return nil
	}
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	var slotReleased atomic.Bool
	var removeSeenBeforeRelease atomic.Bool
	base := newAdmissionRuntime()
	rt := &overlapRuntime{
		admissionRuntime: base,
		onEnsure: func(ctx context.Context, _ *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
			hooks := runtimecontract.CreateHooksFromContext(ctx)
			require.NotNil(t, hooks.OnNetworkAllocated)
			require.NotNil(t, hooks.BeforeNetworkRelease)
			hooks.OnNetworkAllocated(netAlloc)

			// Wait until SET_BINDING is actively in flight, then fail runtime startup
			// and simulate the driver rollback releasing the slot after BeforeNetworkRelease.
			select {
			case <-setEntered:
			case <-time.After(2 * time.Second):
				return nil, errors.New("timed out waiting for SET_BINDING to start")
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				close(releaseSet)
			}()

			retireErr := hooks.BeforeNetworkRelease(ctx)
			require.NoError(t, retireErr)
			reqs, _ := caller.snapshot()
			if len(reqs) == 2 &&
				reqs[0].Operation == actionapi.OperationSetBinding &&
				reqs[1].Operation == actionapi.OperationRemoveBinding {
				removeSeenBeforeRelease.Store(true)
			}
			slotReleased.Store(true)
			return nil, errors.New("vmm start failed")
		},
	}

	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-overlap-rollback-order", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	_, createErr := manager.CreateSandbox(t.Context(), req)
	require.Error(t, createErr)
	require.True(t, slotReleased.Load())
	require.True(t, removeSeenBeforeRelease.Load(), "in-flight SET_BINDING must drain and REMOVE_BINDING must complete before slot release")
}

func TestPromoteDataPlaneReadyActionsEmptyBindingListDoesNotStall(t *testing.T) {
	caller := newOverlapActionCaller()
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
		Hooks:          []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady},
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	base := newAdmissionRuntime()
	base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}

	manager, err := newTestSandboxManagerWithConfig(base, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-empty-bindings-promote", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	req.Completion = ""
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	// Simulate an async data-plane Sandbox parked in publishing-route when a
	// concurrent ReconcileBindings removes the last binding (statuses = [], applied = 2).
	manager.mu.Lock()
	metadata := manager.sandboxes[req.Identity.SandboxUID]
	require.NotNil(t, metadata)
	metadata.Phase = sandboxStatePublishingRoute
	manager.mu.Unlock()

	_, err = manager.ReconcileBindings(t.Context(), &fastletapi.ReconcileBindingsRequest{
		Identity:       req.Identity,
		SpecGeneration: 2,
		ActionBindings: nil,
	})
	require.NoError(t, err)

	manager.promoteDataPlaneReadyActions(metadata)

	manager.mu.RLock()
	phase := metadata.Phase
	applied := metadata.AppliedGeneration
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateRunning, phase, "empty converged binding list must promote to running instead of stalling in action-pending")
	require.Equal(t, int64(2), applied)
}

func TestPromoteDataPlaneReadyActionsFailedBindingSetsActionUnavailable(t *testing.T) {
	caller := newOverlapActionCaller()
	caller.onInvoke = func(_ context.Context, req actionapi.Request) error {
		if req.Operation == actionapi.OperationSetBinding {
			return errors.New("egress nftables install failed")
		}
		return nil
	}
	actionManager := readyOverlapActionManager(t, []apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
	}}, actionapi.APIVersion, caller)

	netAlloc := testOverlapNetwork()
	base := newAdmissionRuntime()
	base.allocation = fastletapi.RuntimeAllocation{Network: netAlloc}

	manager, err := newTestSandboxManagerWithConfig(base, SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "pod-uid-a", ActionManager: actionManager,
	})
	require.NoError(t, err)

	req := overlapCreateRequest("sb-failed-early-promote", []fastletapi.ActionBindingInput{
		{Handler: "egress", Input: `{"default":"deny"}`},
	})
	req.Completion = ""
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	// Wait until SET_BINDING fails and settles in ActionFailed (backoff prevents
	// an immediate retry during the assertion window).
	require.Eventually(t, func() bool {
		statuses, _ := actionManager.Statuses(req.Identity.SandboxUID)
		return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionFailed)
	}, 2*time.Second, 5*time.Millisecond)

	manager.mu.Lock()
	metadata := manager.sandboxes[req.Identity.SandboxUID]
	require.NotNil(t, metadata)
	metadata.Phase = sandboxStatePublishingRoute
	manager.mu.Unlock()

	manager.promoteDataPlaneReadyActions(metadata)

	manager.mu.RLock()
	phase := metadata.Phase
	manager.mu.RUnlock()
	require.Equal(t, sandboxStateActionUnavailable, phase)
}
