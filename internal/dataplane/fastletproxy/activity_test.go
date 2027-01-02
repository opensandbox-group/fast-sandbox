package fastletproxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStoreActivityCoalescingAndWatchOverUDS(t *testing.T) {
	store := NewStore()
	now := time.Unix(1_700_000_000, 0)
	store.activity.now = func() time.Time { return now }

	// No subscribers: RecordActivity must be a silent no-op.
	store.RecordActivity("sb-1")

	socketDir, err := os.MkdirTemp("", "fpact")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socketPath := filepath.Join(socketDir, "control.sock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := &ControlServer{Store: store, SocketPath: socketPath}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(ctx) }()

	client := NewControlClient(socketPath)
	require.Eventually(t, func() bool {
		_, snapErr := client.Snapshot(context.Background())
		return snapErr == nil
	}, 3*time.Second, 20*time.Millisecond)

	received := make(chan ActivityEvent, 4)
	watchCtx, watchCancel := context.WithCancel(context.Background())
	defer watchCancel()
	watchErr := make(chan error, 1)
	go func() {
		watchErr <- client.WatchActivity(watchCtx, func(ev ActivityEvent) error {
			received <- ev
			return nil
		})
	}()

	require.Eventually(t, func() bool {
		return store.activity.watcherCount.Load() == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Burst within 500ms coalesces to one event per sandbox.
	store.RecordActivity("sb-1")
	store.RecordActivity("sb-1")
	store.RecordActivity("sb-2")

	ev1 := <-received
	ev2 := <-received
	require.Equal(t, "sb-1", ev1.SandboxUID)
	require.Equal(t, "sb-2", ev2.SandboxUID)

	// After coalesce window elapses, sb-1 emits again.
	now = now.Add(600 * time.Millisecond)
	store.RecordActivity("sb-1")
	ev3 := <-received
	require.Equal(t, "sb-1", ev3.SandboxUID)

	watchCancel()
	err = <-watchErr
	require.True(t, err == nil || errors.Is(err, context.Canceled))

	cancel()
	require.NoError(t, <-serverDone)
}

func TestControlClientWatchActivityReturns404ControlError(t *testing.T) {
	socketDir, err := os.MkdirTemp("", "fpold")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socketPath := filepath.Join(socketDir, "control.sock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Simulate an older fastlet-proxy without /v1/activity/watch.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	server := &http.Server{Handler: mux}
	require.NoError(t, removeStaleSocket(socketPath))
	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close(); _ = ln.Close() })
	go func() { _ = server.Serve(ln) }()

	client := NewControlClient(socketPath)
	err = client.WatchActivity(ctx, func(ActivityEvent) error { return nil })
	var ctrlErr *ControlError
	require.ErrorAs(t, err, &ctrlErr)
	require.Equal(t, http.StatusNotFound, ctrlErr.StatusCode)
}
