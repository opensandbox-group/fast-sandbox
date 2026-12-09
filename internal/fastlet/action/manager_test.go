package action

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type recordedRequest struct {
	port    int32
	request actionapi.Request
}

type recordedRelay struct {
	port       int32
	apiVersion string
	owner      actionapi.Owner
	sandboxUID string
	method     string
	path       string
	body       []byte
}

type fakeCaller struct {
	mu                  sync.Mutex
	instanceID          string
	vaultTransfer       bool
	policyTransfer      bool
	templateStateExport bool
	nativeAttachment    bool
	statusErr           error
	requests            []recordedRequest
	fail                map[actionapi.Operation]int
	statusCall          atomic.Int32
	relayCalls          []recordedRelay
	relayStatus         int
	relayBody           []byte
	relayErr            error
}

func (f *fakeCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	f.statusCall.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.statusErr != nil {
		return actionapi.HandlerStatus{}, f.statusErr
	}
	return actionapi.HandlerStatus{
		APIVersion: apiVersion, Ready: true, InstanceID: f.instanceID, OwnerStatus: apiVersion == actionapi.APIVersionV2,
		VaultTransfer:       f.vaultTransfer,
		PolicyTransfer:      f.policyTransfer,
		TemplateStateExport: f.templateStateExport,
		NativeAttachment:    f.nativeAttachment,
	}, nil
}

func (f *fakeCaller) Invoke(_ context.Context, port int32, request actionapi.Request) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, recordedRequest{port: port, request: request})
	if f.fail[request.Operation] > 0 {
		f.fail[request.Operation]--
		return errors.New("injected failure")
	}
	return nil
}

func (f *fakeCaller) snapshot() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedRequest(nil), f.requests...)
}

func (f *fakeCaller) Relay(_ context.Context, port int32, apiVersion string, owner actionapi.Owner, method, path string, body []byte) (int, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.relayCalls = append(f.relayCalls, recordedRelay{port: port, apiVersion: apiVersion, owner: owner, sandboxUID: owner.SandboxUID, method: method, path: path, body: append([]byte(nil), body...)})
	if f.relayErr != nil {
		return 0, nil, f.relayErr
	}
	status := f.relayStatus
	if status == 0 {
		status = http.StatusOK
	}
	return status, f.relayBody, nil
}

func handler(name string, port int32, hooks ...apiv1alpha2.LifecycleHook) apiv1alpha2.ActionHandler {
	return apiv1alpha2.ActionHandler{Name: name, TargetHTTPPort: port, Hooks: hooks}
}

func strictHandler(name string, port int32, hooks ...apiv1alpha2.LifecycleHook) apiv1alpha2.ActionHandler {
	return handler(name, port, hooks...)
}

func attachment(uid string) Attachment {
	return Attachment{
		ID: "attachment-" + uid, SandboxUID: uid, SandboxName: "sandbox-" + uid,
		InstanceGeneration: 1, AssignmentAttempt: 1,
		RuntimeInstanceID: "runtime-" + uid, RouteGeneration: 1,
		IP: "172.30.0.2", Gateway: "172.30.0.1", PrivateCIDR: "172.30.0.0/24", HostVeth: "host-" + uid,
	}
}

func input(name, value string) DesiredInput { return DesiredInput{Handler: name, Input: value} }

func readyManager(t *testing.T, handlers []apiv1alpha2.ActionHandler, caller *fakeCaller) *Manager {
	return readyManagerWithAPIVersion(t, handlers, actionapi.APIVersion, caller)
}

func readyManagerWithAPIVersion(t *testing.T, handlers []apiv1alpha2.ActionHandler, apiVersion string, caller *fakeCaller) *Manager {
	t.Helper()
	manager, err := NewManagerWithAPIVersion(handlers, apiVersion, caller)
	require.NoError(t, err)
	manager.probe(context.Background())
	require.True(t, manager.Ready())
	return manager
}

func TestBindingAndLifecycleHooksAreOrderedOrthogonally(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	hooks := []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{
		handler("audit", 18081, hooks...), handler("egress", 18080, hooks...),
	}, caller)
	desired := []DesiredInput{input("audit", "audit: raw"), input("egress", `{"policy":"deny"}`)}

	statuses, generation, err := manager.Reconcile(context.Background(), attachment("a"), 1, desired)
	require.NoError(t, err)
	require.Equal(t, int64(1), generation)
	require.Len(t, statuses, 2)
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookRuntimeReady, 1))
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookDataPlaneReady, 2))

	requests := caller.snapshot()
	require.Len(t, requests, 6)
	require.Equal(t, []int32{18081, 18080, 18081, 18080, 18081, 18080}, requestPorts(requests))
	require.Equal(t, []actionapi.Operation{
		actionapi.OperationSetBinding, actionapi.OperationSetBinding,
		actionapi.OperationLifecycleHook, actionapi.OperationLifecycleHook,
		actionapi.OperationLifecycleHook, actionapi.OperationLifecycleHook,
	}, requestOperations(requests))
	require.Equal(t, "audit: raw", *requests[0].request.Binding.Input)
	require.Equal(t, actionapi.LifecycleHookRuntimeReady, requests[2].request.Hook.Name)
	require.Equal(t, actionapi.LifecycleHookDataPlaneReady, requests[4].request.Hook.Name)
}

// TestSetBindingDefersWhileAttachmentHasNoNetwork pins the #136 fix: desired
// Bindings registered at admission precede the runtime, so the attachment has
// no IP and every Handler would reject the envelope with 400. The Bindings
// park as Pending-with-reason with no Handler I/O until the post-boot
// attachment re-registration carries the IP and convergence fires.
func TestSetBindingDefersWhileAttachmentHasNoNetwork(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	unattached := attachment("a")
	unattached.IP = ""

	require.NoError(t, manager.RegisterDesired(unattached, 1, []DesiredInput{input("egress", "v1")}))
	require.Empty(t, caller.snapshot(), "an IP-less attachment must not reach the Handler")
	var statuses []fastletapi.ActionBindingStatus
	var applied int64
	require.Eventually(t, func() bool {
		statuses, applied = manager.Statuses("a")
		return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionPending) &&
			strings.Contains(statuses[0].Message, "network attachment has no IP") && applied == 0
	}, time.Second, 10*time.Millisecond)

	manager.probe(context.Background())
	require.Empty(t, caller.snapshot(), "probe ticks must not turn the parked Binding into Handler traffic")

	attached := attachment("a")
	require.NoError(t, manager.RegisterDesired(attached, 1, []DesiredInput{input("egress", "v1")}))
	require.Eventually(t, func() bool {
		statuses, applied = manager.Statuses("a")
		return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionReady) && applied == 1
	}, time.Second, 10*time.Millisecond)
	requests := caller.snapshot()
	require.Len(t, requests, 1)
	require.Equal(t, actionapi.OperationSetBinding, requests[0].request.Operation)
	require.Equal(t, attached.IP, requests[0].request.Attachment.Network.IP)
	require.Equal(t, "v1", *requests[0].request.Binding.Input)
}

func TestOrdinaryInputUpdateDoesNotReplayReachedHooks(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{
		handler("egress", 18080, apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady),
	}, caller)
	require.NoError(t, manager.RegisterDesired(attachment("a"), 1, []DesiredInput{input("egress", "v1")}))
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookRuntimeReady, 1))
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookDataPlaneReady, 2))
	before := len(caller.snapshot())

	statuses, applied, err := manager.Reconcile(context.Background(), attachment("a"), 2, []DesiredInput{input("egress", "v2")})
	require.NoError(t, err)
	require.Equal(t, int64(2), applied)
	require.Equal(t, "Ready", statuses[0].State)
	requests := caller.snapshot()[before:]
	require.Len(t, requests, 1)
	require.Equal(t, actionapi.OperationSetBinding, requests[0].request.Operation)
	require.Equal(t, "v2", *requests[0].request.Binding.Input)
}

func TestNewBindingAfterCheckpointsReceivesSetThenHookReplay(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{
		handler("audit", 18081, apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady),
	}, caller)
	require.NoError(t, manager.RegisterDesired(attachment("a"), 1, nil))
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookRuntimeReady, 1))
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookDataPlaneReady, 2))

	_, _, err := manager.Reconcile(context.Background(), attachment("a"), 2, []DesiredInput{input("audit", "new")})
	require.NoError(t, err)
	requests := caller.snapshot()
	require.Equal(t, []actionapi.Operation{
		actionapi.OperationSetBinding, actionapi.OperationLifecycleHook, actionapi.OperationLifecycleHook,
	}, requestOperations(requests))
}

func TestOpaqueInputPresenceAndReverseRemovalSemantics(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("first", 18080), handler("second", 18081)}, caller)

	_, _, err := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("first", ""), input("second", "null")})
	require.NoError(t, err)
	requests := caller.snapshot()
	require.NotNil(t, requests[0].request.Binding.Input)
	require.Equal(t, "", *requests[0].request.Binding.Input)
	require.Equal(t, "null", *requests[1].request.Binding.Input)

	_, _, err = manager.Reconcile(context.Background(), attachment("a"), 2, nil)
	require.NoError(t, err)
	requests = caller.snapshot()
	require.Equal(t, []int32{18081, 18080}, requestPorts(requests[2:4]))
	for _, request := range requests[2:4] {
		require.Equal(t, actionapi.OperationSetBinding, request.request.Operation)
		require.NotNil(t, request.request.Binding)
		require.Nil(t, request.request.Binding.Input)
	}
}

func TestHandlerRestartReplaysSetThenReachedHooks(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{
		handler("egress", 18080, apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady),
	}, caller)
	_, _, err := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookRuntimeReady, 1))
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookDataPlaneReady, 2))
	before := len(caller.snapshot())

	caller.mu.Lock()
	caller.instanceID = "handler-2"
	caller.mu.Unlock()
	manager.probe(context.Background())
	require.Eventually(t, func() bool { return len(caller.snapshot()) >= before+3 }, time.Second, 10*time.Millisecond)
	replayed := caller.snapshot()[before : before+3]
	require.Equal(t, []actionapi.Operation{
		actionapi.OperationSetBinding, actionapi.OperationLifecycleHook, actionapi.OperationLifecycleHook,
	}, requestOperations(replayed))
	require.Equal(t, "Ready", mustStatus(t, manager, "a").State)
}

func TestFailedInvocationIsReadyBarrierAndRetryReusesIdentity(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: map[actionapi.Operation]int{actionapi.OperationSetBinding: 1}}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	desired := []DesiredInput{input("egress", "v1")}

	statuses, applied, err := manager.Reconcile(context.Background(), attachment("a"), 1, desired)
	require.Error(t, err)
	require.Zero(t, applied)
	require.Equal(t, "Failed", statuses[0].State)
	firstID := caller.snapshot()[0].request.InvocationID

	statuses, applied, err = manager.Reconcile(context.Background(), attachment("a"), 1, desired)
	require.NoError(t, err)
	require.Equal(t, int64(1), applied)
	require.Equal(t, "Ready", statuses[0].State)
	require.Equal(t, firstID, caller.snapshot()[1].request.InvocationID)
}

func TestStatusesDoNotWaitForSlowHandlerIO(t *testing.T) {
	caller := &blockingCaller{entered: make(chan struct{}, 1), release: make(chan struct{})}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	require.NoError(t, err)
	manager.probe(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, reconcileErr := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
		done <- reconcileErr
	}()
	<-caller.entered
	started := time.Now()
	statuses, _ := manager.Statuses("a")
	require.Less(t, time.Since(started), 100*time.Millisecond)
	require.Equal(t, "Applying", statuses[0].State)
	close(caller.release)
	require.NoError(t, <-done)
}

type blockingCaller struct {
	entered chan struct{}
	release chan struct{}
}

func (*blockingCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	return actionapi.HandlerStatus{APIVersion: apiVersion, Ready: true, InstanceID: "handler-1", OwnerStatus: apiVersion == actionapi.APIVersionV2}, nil
}

func (b *blockingCaller) Invoke(context.Context, int32, actionapi.Request) error {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return nil
}

func (*blockingCaller) Relay(context.Context, int32, string, actionapi.Owner, string, string, []byte) (int, []byte, error) {
	return http.StatusOK, nil, nil
}

func TestDifferentSandboxesInvokeConcurrently(t *testing.T) {
	caller := &multiBlockingCaller{entered: make(chan string, 2), release: make(chan struct{})}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	require.NoError(t, err)
	manager.probe(context.Background())
	done := make(chan error, 2)
	for _, uid := range []string{"a", "b"} {
		uid := uid
		go func() {
			_, _, reconcileErr := manager.Reconcile(context.Background(), attachment(uid), 1, []DesiredInput{input("egress", uid)})
			done <- reconcileErr
		}()
	}
	seen := map[string]bool{}
	for range 2 {
		select {
		case uid := <-caller.entered:
			seen[uid] = true
		case <-time.After(time.Second):
			t.Fatal("different Sandboxes were serialized")
		}
	}
	close(caller.release)
	require.NoError(t, <-done)
	require.NoError(t, <-done)
	require.Equal(t, map[string]bool{"a": true, "b": true}, seen)
}

type multiBlockingCaller struct {
	entered chan string
	release chan struct{}
}

func (*multiBlockingCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	return actionapi.HandlerStatus{APIVersion: apiVersion, Ready: true, InstanceID: "handler-1", OwnerStatus: apiVersion == actionapi.APIVersionV2}, nil
}

func (b *multiBlockingCaller) Invoke(_ context.Context, _ int32, request actionapi.Request) error {
	b.entered <- request.Sandbox.UID
	<-b.release
	return nil
}

func (*multiBlockingCaller) Relay(context.Context, int32, string, actionapi.Owner, string, string, []byte) (int, []byte, error) {
	return http.StatusOK, nil, nil
}

func TestDeleteUsesReverseOrderAndForgetsStateOnFailure(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("first", 18080), handler("second", 18081)}, caller)
	_, _, err := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("first", "1"), input("second", "2")})
	require.NoError(t, err)
	caller.mu.Lock()
	caller.fail[actionapi.OperationRemoveBinding] = 1
	caller.mu.Unlock()

	err = manager.Delete(context.Background(), "a")
	require.Error(t, err)
	requests := caller.snapshot()
	require.Equal(t, []int32{18081, 18080}, requestPorts(requests[2:]))
	require.Equal(t, actionapi.OperationRemoveBinding, requests[2].request.Operation)
	require.Nil(t, requests[2].request.Binding)
	statuses, generation := manager.Statuses("a")
	require.Nil(t, statuses)
	require.Zero(t, generation)
}

func TestDeleteFencesLateWorkForTheSameAttachment(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	oldAttachment := attachment("a")
	_, _, err := manager.Reconcile(context.Background(), oldAttachment, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	require.NoError(t, manager.Delete(context.Background(), "a"))
	requestCount := len(caller.snapshot())

	_, _, err = manager.Reconcile(context.Background(), oldAttachment, 1, []DesiredInput{input("egress", "v1")})
	require.ErrorContains(t, err, "terminal")
	require.ErrorContains(t, manager.RecordHook("a", oldAttachment, actionapi.LifecycleHookRuntimeReady, 1), "terminal")
	require.Len(t, caller.snapshot(), requestCount, "late work must not recreate Handler state")

	newAttachment := oldAttachment
	newAttachment.ID = "attachment-a-generation-2"
	newAttachment.InstanceGeneration = 2
	newAttachment.RuntimeInstanceID = "runtime-a-generation-2"
	_, applied, err := manager.Reconcile(context.Background(), newAttachment, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	require.Equal(t, int64(1), applied)
}

func TestDeleteUsesOneSharedContextDeadline(t *testing.T) {
	caller := &deleteDeadlineCaller{}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler("first", 18080), handler("second", 18081)}, caller)
	require.NoError(t, err)
	manager.probe(context.Background())
	_, _, err = manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("first", "1"), input("second", "2")})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	err = manager.Delete(ctx, "a")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), 200*time.Millisecond)
	require.Equal(t, []int32{18081}, caller.removePorts(), "deadline is shared; the next Handler does not get a fresh timeout")
}

type deleteDeadlineCaller struct {
	mu      sync.Mutex
	removes []int32
}

func (*deleteDeadlineCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	return actionapi.HandlerStatus{APIVersion: apiVersion, Ready: true, InstanceID: "handler-1", OwnerStatus: apiVersion == actionapi.APIVersionV2}, nil
}

func (c *deleteDeadlineCaller) Invoke(ctx context.Context, port int32, request actionapi.Request) error {
	if request.Operation != actionapi.OperationRemoveBinding {
		return nil
	}
	c.mu.Lock()
	c.removes = append(c.removes, port)
	c.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

func (*deleteDeadlineCaller) Relay(context.Context, int32, string, actionapi.Owner, string, string, []byte) (int, []byte, error) {
	return http.StatusOK, nil, nil
}

func (c *deleteDeadlineCaller) removePorts() []int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int32(nil), c.removes...)
}

func TestStartIsIdempotent(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	manager.Start(ctx)
	manager.Start(ctx)
	require.Eventually(t, func() bool { return caller.statusCall.Load() == 1 }, time.Second, 10*time.Millisecond)
	cancel()
}

func TestActionsV2PinsCompleteOwnerAcrossSetHookAndRelay(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManagerWithAPIVersion(t, []apiv1alpha2.ActionHandler{strictHandler("egress", 18080, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, caller)
	owner := attachment("a")
	owner.APIVersion = actionapi.APIVersionV2
	owner.FastletPodUID = "pod-a"
	_, _, err := manager.Reconcile(context.Background(), owner, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	require.NoError(t, manager.ReachHook(context.Background(), "a", owner, actionapi.LifecycleHookRuntimeReady, 1))
	status, body, err := manager.RelayHandler(context.Background(), owner, "egress", http.MethodGet, "/vault/a", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, body)

	requests := caller.snapshot()
	require.Len(t, requests, 2)
	for _, recorded := range requests {
		require.Equal(t, actionapi.APIVersionV2, recorded.request.APIVersion)
		require.NotNil(t, recorded.request.Owner)
		require.Equal(t, ownerFromAttachment(owner), *recorded.request.Owner)
	}
	for _, relay := range caller.snapshotRelay() {
		require.Equal(t, actionapi.APIVersionV2, relay.apiVersion)
		require.Equal(t, ownerFromAttachment(owner), relay.owner)
	}
	require.ErrorContains(t, manager.ValidateAPIVersion(actionapi.APIVersion), "does not match")
}

func TestActionsV2HandlerRestartReplaysSameOwnerBeforeReachedHooks(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManagerWithAPIVersion(t, []apiv1alpha2.ActionHandler{
		strictHandler("egress", 18080, apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady),
	}, actionapi.APIVersionV2, caller)
	owner := attachment("a")
	owner.APIVersion = actionapi.APIVersionV2
	owner.FastletPodUID = "pod-a"
	_, _, err := manager.Reconcile(context.Background(), owner, 1, []DesiredInput{input("egress", "legacy-policy")})
	require.NoError(t, err)
	require.NoError(t, manager.ReachHook(context.Background(), "a", owner, actionapi.LifecycleHookRuntimeReady, 1))
	require.NoError(t, manager.ReachHook(context.Background(), "a", owner, actionapi.LifecycleHookDataPlaneReady, 2))
	before := len(caller.snapshot())

	caller.mu.Lock()
	caller.instanceID = "handler-2"
	caller.mu.Unlock()
	manager.probe(context.Background())
	require.Eventually(t, func() bool { return len(caller.snapshot()) >= before+3 }, time.Second, 10*time.Millisecond)
	replayed := caller.snapshot()[before : before+3]
	require.Equal(t, []actionapi.Operation{
		actionapi.OperationSetBinding, actionapi.OperationLifecycleHook, actionapi.OperationLifecycleHook,
	}, requestOperations(replayed))
	for _, request := range replayed {
		require.Equal(t, actionapi.APIVersionV2, request.request.APIVersion)
		require.Equal(t, "legacy", request.request.Mode)
		require.NotNil(t, request.request.Owner)
		require.Equal(t, ownerFromAttachment(owner), *request.request.Owner)
	}
	require.Equal(t, "Ready", mustStatus(t, manager, "a").State)
}

func TestActionsV2DeleteReadbackDoesNotInvokeRetiredOwner(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManagerWithAPIVersion(t, []apiv1alpha2.ActionHandler{strictHandler("egress", 18080)}, actionapi.APIVersionV2, caller)
	owner := attachment("a")
	owner.APIVersion = actionapi.APIVersionV2
	owner.FastletPodUID = "pod-a"
	ownerState := actionapi.OwnerObservation{State: actionapi.OwnerStateRetired, Owner: ownerFromAttachment(owner)}
	body, err := json.Marshal(ownerState)
	require.NoError(t, err)
	caller.mu.Lock()
	caller.relayBody = body
	caller.mu.Unlock()
	require.NoError(t, manager.DeleteOwned(context.Background(), owner))
	require.Empty(t, caller.snapshot(), "a read-back-confirmed retired owner must not receive another REMOVE")
	relays := caller.snapshotRelay()
	require.Len(t, relays, 1)
	require.Equal(t, "GET", relays[0].method)
	require.Equal(t, "/_fastlet/v2/owners/a", relays[0].path)
	require.Equal(t, actionapi.OwnerStateRetired, ownerState.State)
}

func TestActionsV2RemoveRequiresExactOwnerReadback(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManagerWithAPIVersion(t, []apiv1alpha2.ActionHandler{strictHandler("egress", 18080)}, actionapi.APIVersionV2, caller)
	owner := attachment("a")
	owner.APIVersion = actionapi.APIVersionV2
	owner.FastletPodUID = "pod-a"
	_, _, err := manager.Reconcile(context.Background(), owner, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	current := actionapi.OwnerObservation{State: actionapi.OwnerStateCurrent, Owner: ownerFromAttachment(owner)}
	body, err := json.Marshal(current)
	require.NoError(t, err)
	caller.mu.Lock()
	caller.relayBody = body
	caller.mu.Unlock()

	stale := owner
	stale.RuntimeInstanceID = "runtime-stale"
	require.ErrorContains(t, manager.DeleteOwned(context.Background(), stale), "stale Sandbox owner")
	require.NoError(t, manager.DeleteOwned(context.Background(), owner))
	requests := caller.snapshot()
	require.Equal(t, []actionapi.Operation{actionapi.OperationSetBinding, actionapi.OperationRemoveBinding}, requestOperations(requests))
	require.Equal(t, ownerFromAttachment(owner), *requests[1].request.Owner)
	statuses, _ := manager.Statuses("a")
	require.Nil(t, statuses, "terminal owner state is removed after an acknowledged exact-owner REMOVE")
}

func TestHTTPCallerAcceptsOnlyStatus200AndIgnoresBody(t *testing.T) {
	caller := &HTTPCaller{client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("not-json"))}, nil
	})}}
	require.NoError(t, caller.Invoke(context.Background(), 18080, actionapi.Request{APIVersion: actionapi.APIVersion}))
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func requestOperations(requests []recordedRequest) []actionapi.Operation {
	result := make([]actionapi.Operation, 0, len(requests))
	for _, request := range requests {
		result = append(result, request.request.Operation)
	}
	return result
}

func requestPorts(requests []recordedRequest) []int32 {
	result := make([]int32, 0, len(requests))
	for _, request := range requests {
		result = append(result, request.port)
	}
	return result
}

func mustStatus(t *testing.T, manager *Manager, uid string) fastletapi.ActionBindingStatus {
	t.Helper()
	statuses, _ := manager.Statuses(uid)
	require.Len(t, statuses, 1)
	return statuses[0]
}

func TestActionsV2AbsentOwnerNeedsDurableRemoveBeforeCleanup(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManagerWithAPIVersion(t, []apiv1alpha2.ActionHandler{strictHandler("egress", 18080)}, actionapi.APIVersionV2, caller)
	owner := attachment("a")
	owner.APIVersion = actionapi.APIVersionV2
	owner.FastletPodUID = "pod-a"
	body, err := json.Marshal(actionapi.OwnerObservation{State: actionapi.OwnerStateAbsent, Owner: ownerFromAttachment(owner)})
	require.NoError(t, err)
	caller.mu.Lock()
	caller.relayBody = body
	caller.mu.Unlock()
	require.Error(t, manager.ConfirmOwnerRetired(context.Background(), owner), "absence alone is not a retirement fence")
	require.NoError(t, manager.DeleteOwned(context.Background(), owner))
	requests := caller.snapshot()
	require.Len(t, requests, 1)
	require.Equal(t, actionapi.OperationRemoveBinding, requests[0].request.Operation)
	require.Equal(t, "legacy", requests[0].request.Mode)
}

func TestHTTPCallerConfiguresLoopbackConnectionPool(t *testing.T) {
	caller := NewHTTPCaller()
	transport, ok := caller.client.Transport.(*http.Transport)
	require.True(t, ok, "HTTPCaller should configure an explicit *http.Transport")
	require.Equal(t, defaultMaxIdleConnsPerHost, transport.MaxIdleConnsPerHost)
	require.Equal(t, defaultMaxIdleConns, transport.MaxIdleConns)
	require.NotSame(t, http.DefaultTransport, transport, "HTTPCaller must not mutate http.DefaultTransport")
}

func TestProbeSkipsAlreadyConvergedSandboxes(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{
		handler("egress", 18080, apiv1alpha2.LifecycleHookRuntimeReady),
	}, caller)
	_, _, err := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	require.NoError(t, manager.ReachHook(context.Background(), "a", attachment("a"), actionapi.LifecycleHookRuntimeReady, 1))
	before := len(caller.snapshot())

	// Hold state.op directly: if probe() tried to spawn a retry goroutine for
	// an already-converged sandbox, retryInFlight would become true.
	state := manager.getState("a")
	require.NotNil(t, state)
	require.True(t, state.lockOperations(context.Background()))
	defer state.unlockOperations()

	for range 5 {
		manager.probe(context.Background())
	}
	state.mu.RLock()
	inFlight := state.retryInFlight
	state.mu.RUnlock()
	require.False(t, inFlight, "probe must skip already-converged sandboxes without launching retry goroutines")
	require.Len(t, caller.snapshot(), before)
}

type slowTrackingCaller struct {
	mu           sync.Mutex
	inFlight     int
	maxInFlight  int
	invocations  int
	remaining    []time.Duration
	entered      chan struct{}
	release      chan struct{}
	failAttempts int
}

func (*slowTrackingCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	return actionapi.HandlerStatus{APIVersion: apiVersion, Ready: true, InstanceID: "handler-1", OwnerStatus: apiVersion == actionapi.APIVersionV2}, nil
}

func (c *slowTrackingCaller) Invoke(ctx context.Context, _ int32, _ actionapi.Request) error {
	deadline, hasDeadline := ctx.Deadline()
	c.mu.Lock()
	c.invocations++
	c.inFlight++
	if c.inFlight > c.maxInFlight {
		c.maxInFlight = c.inFlight
	}
	if hasDeadline {
		c.remaining = append(c.remaining, time.Until(deadline))
	}
	fail := c.failAttempts > 0
	if fail {
		c.failAttempts--
	}
	release := c.release
	c.mu.Unlock()

	select {
	case c.entered <- struct{}{}:
	default:
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
		}
	}

	c.mu.Lock()
	c.inFlight--
	c.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if fail {
		return errors.New("slow egress timeout")
	}
	return nil
}

func (*slowTrackingCaller) Relay(context.Context, int32, string, actionapi.Owner, string, string, []byte) (int, []byte, error) {
	return http.StatusOK, nil, nil
}

func TestProbeDeduplicatesSlowInFlightRetriesAndDefersAttemptDeadline(t *testing.T) {
	caller := &slowTrackingCaller{
		entered: make(chan struct{}, 8),
		release: make(chan struct{}),
	}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	require.NoError(t, err)
	manager.probe(context.Background())

	require.NoError(t, manager.RegisterDesired(attachment("a"), 1, []DesiredInput{input("egress", "v1")}))
	select {
	case <-caller.entered:
	case <-time.After(time.Second):
		t.Fatal("initial SetBinding did not start")
	}

	// Repeated 1s probe ticks while egress is slow must NOT pile up extra
	// retry goroutines or queue doomed invocations behind state.op.
	for range 5 {
		manager.probe(context.Background())
	}

	close(caller.release)
	require.Eventually(t, func() bool {
		statuses, applied := manager.Statuses("a")
		return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionReady) && applied == 1
	}, time.Second, 10*time.Millisecond)

	caller.mu.Lock()
	invocations := caller.invocations
	maxInFlight := caller.maxInFlight
	caller.mu.Unlock()
	require.Equal(t, 1, invocations, "slow in-flight retry must not be duplicated by repeated probe ticks")
	require.Equal(t, 1, maxInFlight)

	// Verify attempt timeout starts AFTER acquiring state.op: hold state.op for
	// 150ms while a retry waits, then release and verify the Invoke ctx gets a
	// fresh full attempt timeout (well above 4s).
	state := manager.getState("a")
	require.NotNil(t, state)
	require.True(t, state.lockOperations(context.Background()))
	caller.mu.Lock()
	caller.release = nil
	caller.remaining = nil
	caller.mu.Unlock()
	require.NoError(t, manager.RegisterDesired(attachment("a"), 2, []DesiredInput{input("egress", "v2")}))
	time.Sleep(150 * time.Millisecond)
	state.unlockOperations()

	require.Eventually(t, func() bool {
		statuses, applied := manager.Statuses("a")
		return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionReady) && applied == 2
	}, time.Second, 10*time.Millisecond)

	caller.mu.Lock()
	require.Len(t, caller.remaining, 1)
	require.Greater(t, caller.remaining[0], defaultTimeout-500*time.Millisecond,
		"attempt timeout must start after acquiring state.op, not before waiting")
	caller.mu.Unlock()
}

func TestProbeRetryExponentialBackoffAndImmediateResetOnRecovery(t *testing.T) {
	caller := &fakeCaller{
		instanceID: "handler-1",
		fail:       map[actionapi.Operation]int{actionapi.OperationSetBinding: 100},
	}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)

	var clockMu sync.Mutex
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	currentNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	manager.now = currentNow
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	require.NoError(t, manager.RegisterDesired(attachment("a"), 1, []DesiredInput{input("egress", "v1")}))
	state := manager.getState("a")
	require.NotNil(t, state)
	waitRetryIdle := func(wantAttempts int) time.Time {
		t.Helper()
		var nextRetry time.Time
		require.Eventually(t, func() bool {
			state.mu.RLock()
			defer state.mu.RUnlock()
			nextRetry = state.nextRetryAt
			return !state.retryInFlight && state.retryAttempt == wantAttempts && !nextRetry.IsZero()
		}, time.Second, 5*time.Millisecond)
		return nextRetry
	}

	// Attempt 1 fails -> backoff in [250ms*0.75, 250ms*1.25].
	next1 := waitRetryIdle(1)
	delay1 := next1.Sub(currentNow())
	require.GreaterOrEqual(t, delay1, 180*time.Millisecond)
	require.LessOrEqual(t, delay1, 320*time.Millisecond)

	// Probing before nextRetryAt must NOT trigger another invocation.
	beforeCount := len(caller.snapshot())
	manager.probe(context.Background())
	require.Len(t, caller.snapshot(), beforeCount)

	// Advance past backoff across attempts 2..6 to verify exponential growth up
	// to defaultRetryMaxBackoff (5s).
	expectedBase := []time.Duration{
		500 * time.Millisecond,
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		5 * time.Second,
	}
	prevNext := next1
	for i, base := range expectedBase {
		attempt := i + 2
		advance(prevNext.Sub(currentNow()) + time.Millisecond)
		manager.probe(context.Background())
		nextAt := waitRetryIdle(attempt)
		delay := nextAt.Sub(currentNow())
		minExpected := base - base/4
		maxExpected := min(base+base/4, defaultRetryMaxBackoff)
		require.GreaterOrEqual(t, delay, minExpected, "attempt %d delay too small", attempt)
		require.LessOrEqual(t, delay, maxExpected, "attempt %d delay too large", attempt)
		prevNext = nextAt
	}

	// When the handler recovers/restarts, backoff is cleared immediately without
	// waiting for the 5s window.
	caller.mu.Lock()
	caller.fail[actionapi.OperationSetBinding] = 0
	caller.instanceID = "handler-2"
	caller.mu.Unlock()
	manager.probe(context.Background())
	require.Eventually(t, func() bool {
		statuses, applied := manager.Statuses("a")
		return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionReady) && applied == 1
	}, time.Second, 10*time.Millisecond)
}

func TestRetryStateStopsCleanlyWhenManagerContextCanceled(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	manager.Start(ctx)
	require.Eventually(t, manager.Ready, time.Second, 10*time.Millisecond)

	// Create state and hold state.op so the retry goroutine blocks waiting for it.
	state, err := manager.getOrCreateState(attachment("a"))
	require.NoError(t, err)
	require.True(t, state.lockOperations(context.Background()))

	require.NoError(t, manager.RegisterDesired(attachment("a"), 1, []DesiredInput{input("egress", "v1")}))
	state.mu.RLock()
	require.True(t, state.retryInFlight)
	state.mu.RUnlock()

	// Cancel Start(ctx): waiting retryState must exit cleanly and clear retryInFlight.
	cancel()
	require.Eventually(t, func() bool {
		state.mu.RLock()
		defer state.mu.RUnlock()
		return !state.retryInFlight
	}, time.Second, 5*time.Millisecond)
	state.unlockOperations()
	require.Empty(t, caller.snapshot())
}

type gatedDeletePriorityCaller struct {
	mu              sync.Mutex
	owner           actionapi.Owner
	failFirstSet    bool
	blockSecondSet  bool
	firstSetEntered chan struct{}
	releaseFirstSet chan struct{}
	ops             []actionapi.Operation
	setCalls        int
}

func (*gatedDeletePriorityCaller) Status(_ context.Context, _ int32, apiVersion string) (actionapi.HandlerStatus, error) {
	return actionapi.HandlerStatus{
		APIVersion:  apiVersion,
		Ready:       true,
		InstanceID:  "handler-1",
		OwnerStatus: apiVersion == actionapi.APIVersionV2,
	}, nil
}

func (c *gatedDeletePriorityCaller) Invoke(ctx context.Context, _ int32, req actionapi.Request) error {
	c.mu.Lock()
	c.ops = append(c.ops, req.Operation)
	var setNum int
	var failFirst, blockSecond bool
	if req.Operation == actionapi.OperationSetBinding {
		c.setCalls++
		setNum = c.setCalls
		failFirst = c.failFirstSet
		blockSecond = c.blockSecondSet
	}
	c.mu.Unlock()

	if req.Operation != actionapi.OperationSetBinding {
		return nil
	}
	if setNum == 1 {
		select {
		case c.firstSetEntered <- struct{}{}:
		default:
		}
		select {
		case <-c.releaseFirstSet:
		case <-ctx.Done():
			return ctx.Err()
		}
		if failFirst {
			return errors.New("transient first SetBinding failure")
		}
		return nil
	}
	if blockSecond {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (c *gatedDeletePriorityCaller) Relay(_ context.Context, _ int32, _ string, _ actionapi.Owner, _ string, _ string, _ []byte) (int, []byte, error) {
	c.mu.Lock()
	owner := c.owner
	c.mu.Unlock()
	body, err := json.Marshal(actionapi.OwnerObservation{
		State: actionapi.OwnerStateCurrent,
		Owner: owner,
	})
	if err != nil {
		return http.StatusInternalServerError, nil, err
	}
	return http.StatusOK, body, nil
}

func TestDeleteOwnedNotStarvedByRetryDirty(t *testing.T) {
	for _, tc := range []struct {
		name         string
		failFirstSet bool
	}{
		{name: "after_first_attempt_success", failFirstSet: false},
		{name: "after_first_attempt_failure", failFirstSet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := attachment("a")
			owner.APIVersion = actionapi.APIVersionV2
			owner.FastletPodUID = "pod-a"
			caller := &gatedDeletePriorityCaller{
				owner:           ownerFromAttachment(owner),
				failFirstSet:    tc.failFirstSet,
				blockSecondSet:  true,
				firstSetEntered: make(chan struct{}, 1),
				releaseFirstSet: make(chan struct{}),
			}
			manager, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("egress", 18080)}, actionapi.APIVersionV2, caller)
			require.NoError(t, err)
			mgrCtx, cancelMgr := context.WithCancel(context.Background())
			t.Cleanup(cancelMgr)
			manager.mu.Lock()
			manager.baseCtx = mgrCtx
			manager.mu.Unlock()
			manager.probe(mgrCtx)
			require.True(t, manager.Ready())

			require.NoError(t, manager.RegisterDesired(owner, 1, []DesiredInput{input("egress", "v1")}))
			select {
			case <-caller.firstSetEntered:
			case <-time.After(time.Second):
				t.Fatal("first SetBinding did not start")
			}

			state := manager.getState("a")
			require.NotNil(t, state)

			// Queue DeleteOwned with a 500ms budget while attempt 1 holds state.op.
			deleteCtx, cancelDelete := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancelDelete()
			waiting := &operationWaitContext{Context: deleteCtx, waiting: make(chan struct{})}
			deleteDone := make(chan error, 1)
			go func() {
				deleteDone <- manager.DeleteOwned(waiting, owner)
			}()
			select {
			case <-waiting.waiting:
			case <-time.After(time.Second):
				t.Fatal("DeleteOwned did not reach state.op")
			}
			// Give DeleteOwned's select time to park on state.op before marking
			// retryDirty and releasing attempt 1.
			time.Sleep(15 * time.Millisecond)

			require.NoError(t, manager.RegisterDesired(owner, 2, []DesiredInput{input("egress", "v2")}))
			state.mu.RLock()
			require.True(t, state.retryDirty, "second revision must mark in-flight retry dirty")
			state.mu.RUnlock()

			close(caller.releaseFirstSet)

			require.NoError(t, <-deleteDone, "DeleteOwned must acquire state.op before a second retry attempt")
			require.Eventually(t, func() bool {
				state.mu.RLock()
				defer state.mu.RUnlock()
				return !state.retryInFlight
			}, time.Second, 5*time.Millisecond)

			caller.mu.Lock()
			ops := append([]actionapi.Operation(nil), caller.ops...)
			caller.mu.Unlock()
			require.Equal(t, []actionapi.Operation{
				actionapi.OperationSetBinding,
				actionapi.OperationRemoveBinding,
			}, ops, "second SetBinding must not execute after DeleteOwned retires the owner")
			statuses, _ := manager.Statuses("a")
			require.Nil(t, statuses)
		})
	}
}

func TestRetryDirtyReschedulesNextAttemptAfterReleasingOperationLock(t *testing.T) {
	for _, tc := range []struct {
		name         string
		failFirstSet bool
	}{
		{name: "after_first_attempt_success", failFirstSet: false},
		{name: "after_first_attempt_failure", failFirstSet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := attachment("a")
			owner.APIVersion = actionapi.APIVersionV2
			owner.FastletPodUID = "pod-a"
			caller := &gatedDeletePriorityCaller{
				owner:           ownerFromAttachment(owner),
				failFirstSet:    tc.failFirstSet,
				blockSecondSet:  false,
				firstSetEntered: make(chan struct{}, 1),
				releaseFirstSet: make(chan struct{}),
			}
			manager, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("egress", 18080)}, actionapi.APIVersionV2, caller)
			require.NoError(t, err)
			mgrCtx, cancelMgr := context.WithCancel(context.Background())
			t.Cleanup(cancelMgr)
			manager.mu.Lock()
			manager.baseCtx = mgrCtx
			manager.mu.Unlock()
			manager.probe(mgrCtx)
			require.True(t, manager.Ready())

			require.NoError(t, manager.RegisterDesired(owner, 1, []DesiredInput{input("egress", "v1")}))
			select {
			case <-caller.firstSetEntered:
			case <-time.After(time.Second):
				t.Fatal("first SetBinding did not start")
			}

			require.NoError(t, manager.RegisterDesired(owner, 2, []DesiredInput{input("egress", "v2")}))
			close(caller.releaseFirstSet)

			require.Eventually(t, func() bool {
				statuses, applied := manager.Statuses("a")
				return len(statuses) == 1 && statuses[0].State == string(apiv1alpha2.ActionReady) && applied == 2
			}, time.Second, 10*time.Millisecond)
		})
	}
}

func sampleNativeAttachment() *actionapi.NativeAttachment {
	return &actionapi.NativeAttachment{
		NetNSPath: "/run/netns/slot-1", NetNSInode: 9007199254740993, GuestIP: "172.30.0.3",
		VsockUDSPath: "/var/lib/fast-sandbox/firecracker/sandboxes/a/vsock.sock",
		VsockUDSDev:  9007199254740995, VsockUDSInode: 9007199254740997, VsockCID: 3,
	}
}

func TestNativeAttachmentStatusValidationAndCapabilityFlip(t *testing.T) {
	ctx, wantNat := t.Context(), sampleNativeAttachment()
	staticResolver := func(context.Context, fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		return wantNat, nil
	}
	for _, tc := range []struct {
		name, apiVer, wantErr string
		hooks                 []apiv1alpha2.LifecycleHook
		resolver              bool
	}{
		{"requires_v2", actionapi.APIVersion, "nativeAttachment requires Actions v2", []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady}, true},
		{"requires_runtime_ready_hook", actionapi.APIVersionV2, "sandbox.runtime-ready", []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady}, true},
		{"requires_resolver", actionapi.APIVersionV2, "runtime does not provide native attachments", []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookRuntimeReady}, false},
	} {
		mgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{handler("workspace", 18090, tc.hooks...)}, tc.apiVer, &fakeCaller{instanceID: "h-1", nativeAttachment: true})
		require.NoError(t, err)
		if tc.resolver {
			mgr.SetNativeAttachmentResolver(staticResolver)
		}
		mgr.probe(ctx)
		require.False(t, mgr.Ready(), tc.name)
		mgr.mu.RLock()
		require.Contains(t, mgr.message, tc.wantErr, tc.name)
		mgr.mu.RUnlock()
	}

	caller := &fakeCaller{instanceID: "h-1", nativeAttachment: false}
	mgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, caller)
	require.NoError(t, err)
	mgr.SetNativeAttachmentResolver(staticResolver)
	mgr.probe(ctx)
	require.True(t, mgr.Ready())
	owner := attachment("a")
	owner.APIVersion, owner.FastletPodUID = actionapi.APIVersionV2, "pod-a"
	_, gen, err := mgr.Reconcile(ctx, owner, 1, []DesiredInput{input("workspace", `{"mounts":[]}`)})
	require.NoError(t, err)
	require.Equal(t, int64(1), gen)
	require.NoError(t, mgr.ReachHook(ctx, "a", owner, actionapi.LifecycleHookRuntimeReady, 1))
	h1Reqs := caller.snapshot()
	require.Len(t, h1Reqs, 2)
	for _, rec := range h1Reqs {
		require.Nil(t, rec.request.Attachment.Native)
	}

	// (a) Live nativeAttachment flip without rotating instanceId is rejected fail-closed.
	caller.mu.Lock()
	caller.nativeAttachment, caller.requests = true, nil
	caller.mu.Unlock()
	mgr.probe(ctx)
	require.False(t, mgr.Ready())
	mgr.mu.RLock()
	require.Contains(t, mgr.message, "without rotating instanceId")
	mgr.mu.RUnlock()
	statuses, _ := mgr.Statuses("a")
	require.Equal(t, string(apiv1alpha2.ActionFailed), statuses[0].State)

	// (b) Rotating instanceId replays SET_BINDING + runtime-ready with fresh InvocationIDs and Native attached.
	caller.mu.Lock()
	caller.instanceID, caller.nativeAttachment, caller.requests = "h-2", true, nil
	caller.mu.Unlock()
	mgr.probe(ctx)
	require.True(t, mgr.Ready())
	require.Eventually(t, func() bool {
		reqs := caller.snapshot()
		return len(reqs) == 2 && reqs[0].request.Operation == actionapi.OperationSetBinding && reqs[1].request.Operation == actionapi.OperationLifecycleHook
	}, time.Second, 10*time.Millisecond)
	h2Reqs := caller.snapshot()
	for i, rec := range h2Reqs {
		require.Equal(t, wantNat, rec.request.Attachment.Native)
		require.NotEqual(t, h1Reqs[i].request.InvocationID, rec.request.InvocationID)
	}

	// (c) Action Manager restart keeps stable InvocationID for same (instanceId, nativeAttachment)
	// and stays collision-free across offline capability toggle or rotated instanceId.
	restartCaller := &fakeCaller{instanceID: "h-2", nativeAttachment: true}
	restarted, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, restartCaller)
	require.NoError(t, err)
	restarted.SetNativeAttachmentResolver(staticResolver)
	restarted.probe(ctx)
	_, _, err = restarted.Reconcile(ctx, owner, 1, []DesiredInput{input("workspace", `{"mounts":[]}`)})
	require.NoError(t, err)
	require.NoError(t, restarted.ReachHook(ctx, "a", owner, actionapi.LifecycleHookRuntimeReady, 1))
	for i, rec := range restartCaller.snapshot() {
		require.Equal(t, h2Reqs[i].request.InvocationID, rec.request.InvocationID)
	}
	require.Equal(t, "", capabilityExtra("", false))
	require.Equal(t, "sandbox.runtime-ready/1", capabilityExtra("sandbox.runtime-ready/1", false))
	require.NotEqual(t, capabilityExtra("", false), capabilityExtra("", true))
	require.NotEqual(t, capabilityExtra("sandbox.runtime-ready/1", false), capabilityExtra("sandbox.runtime-ready/1", true))

	// Flipping capability during resolveNativeAttachment aborts before Invoke.
	flipCaller := &fakeCaller{instanceID: "h-1", nativeAttachment: true}
	flipMgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, flipCaller)
	require.NoError(t, err)
	flipMgr.SetNativeAttachmentResolver(func(context.Context, fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		flipCaller.mu.Lock()
		flipCaller.instanceID, flipCaller.nativeAttachment = "h-2", false
		flipCaller.mu.Unlock()
		flipMgr.probe(ctx)
		return wantNat, nil
	})
	flipMgr.probe(ctx)
	_, _, err = flipMgr.Reconcile(ctx, owner, 1, []DesiredInput{input("workspace", `{"mounts":["x"]}`)})
	require.ErrorContains(t, err, "obsolete Sandbox or Handler revision")
	require.Empty(t, flipCaller.snapshot())

	badCID := *wantNat
	badCID.VsockCID = ^uint32(0)
	mgr.SetNativeAttachmentResolver(func(resolveCtx context.Context, _ fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		_, hasDeadline := resolveCtx.Deadline()
		require.True(t, hasDeadline)
		return &badCID, nil
	})
	_, err = mgr.resolveNativeAttachment(context.Background(), owner, 2*time.Second, 2)
	require.ErrorContains(t, err, "incomplete native attachment")
}

func TestNativeAttachmentBindingUpdateAndTimeoutBudgets(t *testing.T) {
	ctx, wantNat := t.Context(), sampleNativeAttachment()
	owner := attachment("a")
	owner.APIVersion, owner.FastletPodUID = actionapi.APIVersionV2, "pod-a"

	// P1 regression: gen-2 binding update must NOT mark previously failed runtime-ready hook applied/Ready.
	caller := &fakeCaller{instanceID: "h-1", nativeAttachment: true}
	mgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, caller)
	require.NoError(t, err)
	var failResolve atomic.Bool
	failResolve.Store(true)
	mgr.SetNativeAttachmentResolver(func(context.Context, fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		if failResolve.Load() {
			return nil, errors.New("vmm still booting")
		}
		return wantNat, nil
	})
	mgr.probe(ctx)
	_, gen, err := mgr.Reconcile(ctx, owner, 1, []DesiredInput{input("workspace", `{"v":1}`)})
	require.NoError(t, err)
	require.Equal(t, int64(1), gen)
	require.ErrorContains(t, mgr.ReachHook(ctx, "a", owner, actionapi.LifecycleHookRuntimeReady, 1), "vmm still booting")
	statuses, gen, err := mgr.Reconcile(ctx, owner, 2, []DesiredInput{input("workspace", `{"v":2}`)})
	require.ErrorContains(t, err, "vmm still booting")
	require.Equal(t, int64(1), gen)
	require.Equal(t, string(apiv1alpha2.ActionFailed), statuses[0].State)

	failResolve.Store(false)
	statuses, gen, err = mgr.Reconcile(ctx, owner, 2, []DesiredInput{input("workspace", `{"v":2}`)})
	require.NoError(t, err)
	require.Equal(t, int64(2), gen)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	reqs := caller.snapshot()
	require.Equal(t, actionapi.OperationLifecycleHook, reqs[len(reqs)-1].request.Operation)
	require.Equal(t, wantNat, reqs[len(reqs)-1].request.Attachment.Native)

	// P2 regression: blocking resolver on RegisterDesiredContext single-handler SET_BINDING degrades within sub-budget so Invoke succeeds.
	slowCaller := &fakeCaller{instanceID: "h-1", nativeAttachment: true}
	slowMgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, slowCaller)
	require.NoError(t, err)
	slowMgr.SetNativeAttachmentResolver(func(resolveCtx context.Context, _ fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		<-resolveCtx.Done()
		return nil, resolveCtx.Err()
	})
	slowMgr.probe(ctx)
	started := time.Now()
	require.NoError(t, slowMgr.RegisterDesiredContext(ctx, owner, 1, []DesiredInput{input("workspace", `{"v":1}`)}))
	require.Eventually(t, func() bool {
		st, applied := slowMgr.Statuses("a")
		return len(st) == 1 && st[0].State == string(apiv1alpha2.ActionReady) && applied == 1
	}, 2*time.Second, 20*time.Millisecond)
	require.Less(t, time.Since(started), 2*time.Second)
	require.Nil(t, slowCaller.snapshot()[0].request.Attachment.Native)
}

func TestNativeAttachmentDeliveryContractAndWireJSON(t *testing.T) {
	ctx, wantNat := t.Context(), sampleNativeAttachment()
	encoded, err := json.Marshal(wantNat)
	require.NoError(t, err)
	var wire map[string]any
	require.NoError(t, json.Unmarshal(encoded, &wire))
	require.Equal(t, map[string]any{
		"netnsPath": wantNat.NetNSPath, "netnsInode": "9007199254740993", "guestIp": wantNat.GuestIP,
		"vsockUdsPath": wantNat.VsockUDSPath, "vsockUdsDev": "9007199254740995", "vsockUdsInode": "9007199254740997", "vsockCid": float64(3),
	}, wire)
	var decoded actionapi.NativeAttachment
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, *wantNat, decoded)

	caller := &fakeCaller{instanceID: "h-1", nativeAttachment: true}
	mgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady, apiv1alpha2.LifecycleHookDataPlaneReady)}, actionapi.APIVersionV2, caller)
	require.NoError(t, err)
	var resolverCalls atomic.Int32
	var resolverErr atomic.Pointer[error]
	notUp := errors.New("runtime not active yet")
	resolverErr.Store(&notUp)
	mgr.SetNativeAttachmentResolver(func(_ context.Context, id fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		resolverCalls.Add(1)
		require.Equal(t, "a", id.SandboxUID)
		if errPtr := resolverErr.Load(); errPtr != nil {
			return nil, *errPtr
		}
		return wantNat, nil
	})
	mgr.probe(ctx)
	require.True(t, mgr.Ready())

	owner := attachment("a")
	owner.APIVersion, owner.FastletPodUID = actionapi.APIVersionV2, "pod-a"
	_, _, err = mgr.Reconcile(ctx, owner, 1, []DesiredInput{input("workspace", `{"v":1}`)})
	require.NoError(t, err)
	require.Nil(t, caller.snapshot()[0].request.Attachment.Native)
	require.ErrorContains(t, mgr.ReachHook(ctx, "a", owner, actionapi.LifecycleHookRuntimeReady, 1), "runtime not active yet")
	require.Len(t, caller.snapshot(), 1)
	statuses, _ := mgr.Statuses("a")
	require.Equal(t, string(apiv1alpha2.ActionFailed), statuses[0].State)

	resolverErr.Store(nil)
	require.NoError(t, mgr.ReachHook(ctx, "a", owner, actionapi.LifecycleHookRuntimeReady, 1))
	require.Equal(t, wantNat, caller.snapshot()[1].request.Attachment.Native)
	callsBefore := resolverCalls.Load()
	require.NoError(t, mgr.ReachHook(ctx, "a", owner, actionapi.LifecycleHookDataPlaneReady, 2))
	require.Equal(t, callsBefore, resolverCalls.Load())
	require.Nil(t, caller.snapshot()[2].request.Attachment.Native)

	_, _, err = mgr.Reconcile(ctx, owner, 2, []DesiredInput{input("workspace", `{"v":2}`)})
	require.NoError(t, err)
	require.Equal(t, wantNat, caller.snapshot()[3].request.Attachment.Native)
	callsBefore = resolverCalls.Load()
	_, _, err = mgr.Reconcile(ctx, owner, 3, nil)
	require.NoError(t, err)
	require.Equal(t, callsBefore, resolverCalls.Load())
	require.Nil(t, caller.snapshot()[4].request.Binding.Input)
	require.Nil(t, caller.snapshot()[4].request.Attachment.Native)

	_, _, err = mgr.Reconcile(ctx, owner, 4, []DesiredInput{input("workspace", `{"v":4}`)})
	require.NoError(t, err)
	obsBody, err := json.Marshal(actionapi.OwnerObservation{State: actionapi.OwnerStateCurrent, Owner: ownerFromAttachment(owner)})
	require.NoError(t, err)
	caller.mu.Lock()
	caller.relayBody = obsBody
	caller.mu.Unlock()
	callsBefore = resolverCalls.Load()
	require.NoError(t, mgr.DeleteOwned(ctx, owner))
	require.Equal(t, callsBefore, resolverCalls.Load())
	reqs := caller.snapshot()
	require.Equal(t, actionapi.OperationRemoveBinding, reqs[len(reqs)-1].request.Operation)
	require.Nil(t, reqs[len(reqs)-1].request.Attachment.Native)
}

func TestNativeAttachmentStaleReplayHooksOnInstanceRotation(t *testing.T) {
	ctx, wantNat := t.Context(), sampleNativeAttachment()
	owner := attachment("a")
	owner.APIVersion, owner.FastletPodUID = actionapi.APIVersionV2, "pod-a"
	caller := &fakeCaller{instanceID: "inst-1"}
	mgr, err := NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{strictHandler("workspace", 18090, apiv1alpha2.LifecycleHookRuntimeReady)}, actionapi.APIVersionV2, caller)
	require.NoError(t, err)
	var failResolve atomic.Bool
	failResolve.Store(true)
	mgr.SetNativeAttachmentResolver(func(context.Context, fastletapi.SandboxIdentity) (*actionapi.NativeAttachment, error) {
		if failResolve.Load() {
			return nil, errors.New("vmm still booting")
		}
		return wantNat, nil
	})
	mgr.probe(ctx)
	_, gen, err := mgr.Reconcile(ctx, owner, 1, []DesiredInput{input("workspace", `{"v":1}`)})
	require.NoError(t, err)
	require.Equal(t, int64(1), gen)
	require.NoError(t, mgr.ReachHook(ctx, "a", owner, actionapi.LifecycleHookRuntimeReady, 1))

	// Simulate convergeLocked computing replayHooks=false from inst-1 before probe publishes inst-2 (native=true) and before applyProbeResultsToState runs.
	v2 := `{"v":2}`
	d2 := input("workspace", v2)
	canonical, sig, err := mgr.validateDesired([]DesiredInput{d2})
	require.NoError(t, err)
	mgr.mu.Lock()
	state := mgr.states["a"]
	mgr.observed["workspace"] = handlerObservation{instanceID: "inst-2", native: true}
	mgr.mu.Unlock()
	require.NoError(t, mgr.registerDesired(state, owner, 2, canonical, sig))

	require.NoError(t, mgr.setBinding(ctx, state, "workspace", 2, owner, &v2, "", canonical[0].Digest, false))
	statuses, applied := mgr.Statuses("a")
	require.Equal(t, int64(1), applied)
	require.NotEqual(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	reqs := caller.snapshot()
	require.Equal(t, actionapi.OperationSetBinding, reqs[len(reqs)-1].request.Operation)
	require.Nil(t, reqs[len(reqs)-1].request.Attachment.Native)

	statuses, applied, err = mgr.Reconcile(ctx, owner, 2, []DesiredInput{d2})
	require.ErrorContains(t, err, "vmm still booting")
	require.Equal(t, int64(1), applied)
	require.Equal(t, string(apiv1alpha2.ActionFailed), statuses[0].State)

	failResolve.Store(false)
	statuses, applied, err = mgr.Reconcile(ctx, owner, 2, []DesiredInput{d2})
	require.NoError(t, err)
	require.Equal(t, int64(2), applied)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	reqs = caller.snapshot()
	require.Equal(t, actionapi.OperationLifecycleHook, reqs[len(reqs)-1].request.Operation)
	require.Equal(t, wantNat, reqs[len(reqs)-1].request.Attachment.Native)
}
