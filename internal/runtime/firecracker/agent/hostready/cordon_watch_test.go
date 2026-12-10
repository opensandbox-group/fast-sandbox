package hostready

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

// watchNodeClient is a fakeNodeClient that also serves a single-object
// Node watch, so the event-driven cordon path can be tested without a real
// API server. Every WatchNode call returns a fresh FakeWatcher; the test
// sends events through the latest one.
type watchNodeClient struct {
	*fakeNodeClient
	mu      sync.Mutex
	watches int
	last    *watch.FakeWatcher
}

func (c *watchNodeClient) WatchNode(context.Context, string) (watch.Interface, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watches++
	c.last = watch.NewFake()
	return c.last, nil
}

func (c *watchNodeClient) watcher(t *testing.T) *watch.FakeWatcher {
	t.Helper()
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.last != nil
	}, time.Second, 5*time.Millisecond, "the cordon loop must open the node watch")
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}

func cordonNode(cordoned bool) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
		Spec:       corev1.NodeSpec{Unschedulable: cordoned},
	}
}

// TestReconcilerWatchCordonFollowsNodeEvents pins the event-driven half of
// the #282 chain: the initial GetNode establishes the observation, and a
// watch event flips the reported state in both directions without any
// polling interval.
func TestReconcilerWatchCordonFollowsNodeEvents(t *testing.T) {
	client := &watchNodeClient{fakeNodeClient: &fakeNodeClient{node: cordonNode(false)}}
	reconciler := NewNodeReconciler(client, "node-1")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconciler.WatchCordon(ctx, time.Hour) // the poll fallback must not fire
	}()

	require.Eventually(t, func() bool {
		_, observed := reconciler.Cordoned()
		return observed
	}, time.Second, 5*time.Millisecond, "the initial GetNode must establish the observation")

	client.watcher(t).Add(cordonNode(true))
	require.Eventually(t, func() bool {
		cordoned, observed := reconciler.Cordoned()
		return observed && cordoned
	}, time.Second, 5*time.Millisecond, "an ADDED cordoned node must fence admission")

	client.watcher(t).Modify(cordonNode(false))
	require.Eventually(t, func() bool {
		cordoned, _ := reconciler.Cordoned()
		return !cordoned
	}, time.Second, 5*time.Millisecond, "a MODIFIED uncordoned node must lift the fence")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WatchCordon did not return after the context was canceled")
	}
}

// TestReconcilerWatchCordonReconnectsAfterChannelClose keeps an API-server
// restart from ending the observation: a closed watch is reopened and the
// fresh watch's events keep landing.
func TestReconcilerWatchCordonReconnectsAfterChannelClose(t *testing.T) {
	client := &watchNodeClient{fakeNodeClient: &fakeNodeClient{node: cordonNode(false)}}
	reconciler := NewNodeReconciler(client, "node-1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconciler.WatchCordon(ctx, time.Hour)
	}()

	first := client.watcher(t)
	first.Stop() // simulate the API server closing the watch

	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.watches >= 2
	}, 3*time.Second, 10*time.Millisecond, "a closed watch must be reopened")

	client.watcher(t).Add(cordonNode(true))
	require.Eventually(t, func() bool {
		cordoned, observed := reconciler.Cordoned()
		return observed && cordoned
	}, time.Second, 5*time.Millisecond, "events on the reconnected watch must be observed")

	cancel()
	<-done
}
