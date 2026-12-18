package action

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	actionapi "fast-sandbox/internal/protocol/action"
)

// Signal the exact point where Delete has captured its owner and is waiting
// for an earlier operation. No sleeps or scheduler assumptions are needed.
type operationWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *operationWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestDeleteWaitingForOperationDoesNotPoisonSuccessor(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", fail: make(map[actionapi.Operation]int)}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080)}, caller)
	old := attachment("a")
	old.FastletPodUID = "pod-a"
	_, _, err := manager.Reconcile(context.Background(), old, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	state := manager.getState("a")
	require.True(t, state.lockOperations(context.Background()))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	waiting := &operationWaitContext{Context: ctx, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- manager.Delete(waiting, "a")
	}()
	<-waiting.waiting
	next := old
	next.ID = "attachment-next"
	next.RuntimeInstanceID = "runtime-next"
	next.InstanceGeneration++
	err = manager.registerDesired(state, next, 2, nil, "")
	state.unlockOperations()
	require.NoError(t, err)
	require.ErrorContains(t, <-done, "owner changed")
	state.mu.RLock()
	terminating := state.terminating
	current := state.attachment
	state.mu.RUnlock()
	require.False(t, terminating)
	require.Equal(t, next, current)
	require.NoError(t, manager.registerDesired(state, next, 3, nil, ""))
	for _, r := range caller.snapshot() {
		require.NotEqual(t, actionapi.OperationRemoveBinding, r.request.Operation)
	}
}

func TestHTTPCallerRelayRejectsEmptySandboxUID(t *testing.T) {
	caller := NewHTTPCaller()
	_, _, err := caller.Relay(context.Background(), 18080, "", http.MethodGet, "/policy/a", nil)
	require.ErrorContains(t, err, "requires a Sandbox UID")
}
