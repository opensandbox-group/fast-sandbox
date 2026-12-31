package fastletproxy

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	dataplane "fast-sandbox/internal/dataplane/contract"
)

func shortControlSocketPath(t *testing.T, name string) string {
	t.Helper()
	base := ""
	if info, err := os.Stat("/tmp"); err == nil && info.IsDir() {
		base = "/tmp"
	}
	dir, err := os.MkdirTemp(base, "fsbsock-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, name)
}

func TestUnixControlApplySnapshotWatchAndDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	socket := shortControlSocketPath(t, "control.sock")
	store := NewStore()
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- (&ControlServer{Store: store, SocketPath: socket}).Serve(ctx) }()
	client := NewControlClient(socket)
	require.Eventually(t, func() bool {
		_, err := client.Snapshot(context.Background())
		return err == nil
	}, time.Second, 10*time.Millisecond)
	route := Route{
		RouteKey: RouteKey{SandboxUID: "uid-a", RouteGeneration: 1},
		RouteSpec: RouteSpec{
			Namespace: "default", FastletPodUID: "pod-a", AssignmentAttempt: 1,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "10.42.0.2"}, State: RouteReady,
		},
	}
	body, err := json.Marshal(route.RouteSpec)
	require.NoError(t, err)
	require.NotContains(t, string(body), "sandboxUid")
	require.NotContains(t, string(body), "routeGeneration")
	require.NoError(t, client.Apply(context.Background(), route))
	snapshot, err := client.Snapshot(context.Background())
	require.NoError(t, err)
	require.Len(t, snapshot.Routes, 1)

	events := make(chan Event, 1)
	watchContext, stopWatch := context.WithCancel(context.Background())
	defer stopWatch()
	go func() {
		_ = client.Watch(watchContext, func(event Event) error {
			events <- event
			return nil
		})
	}()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, client.MarkDraining(context.Background(), route.SandboxUID, route.RouteGeneration))
	select {
	case event := <-events:
		require.Equal(t, EventDraining, event.Type)
		require.Equal(t, route.RouteKey, event.Key)
		require.NotNil(t, event.Spec)
	case <-time.After(time.Second):
		t.Fatal("route watch did not receive draining event")
	}
	require.NoError(t, client.Delete(context.Background(), route.SandboxUID, route.RouteGeneration))
	snapshot, err = client.Snapshot(context.Background())
	require.NoError(t, err)
	require.Empty(t, snapshot.Routes)
	cancel()
	select {
	case err := <-serverErrors:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("control server did not stop")
	}
}

func TestControlClientReusesUDSConnectionsAndAvoidsSnapshotDumps(t *testing.T) {
	socket := shortControlSocketPath(t, "reuse.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	store := NewStore()
	control := &ControlServer{Store: store, SocketPath: socket}
	var snapshots atomic.Int32
	var connections atomic.Int32
	baseHandler := control.Handler()
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/v1/routes" {
				snapshots.Add(1)
			}
			baseHandler.ServeHTTP(w, r)
		}),
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				connections.Add(1)
			}
		},
		ReadHeaderTimeout: time.Second,
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := NewControlClient(socket)
	publisher := NewRoutePublisher(client)
	ctx := context.Background()

	pubs := []dataplane.RoutePublication{
		{
			Namespace: "default", SandboxUID: "uid-1", FastletPodUID: "pod-a",
			AssignmentAttempt: 1, RouteGeneration: 1,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "10.42.0.2"},
		},
		{
			Namespace: "default", SandboxUID: "uid-2", FastletPodUID: "pod-a",
			AssignmentAttempt: 1, RouteGeneration: 1,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "10.42.0.3"},
		},
		{
			Namespace: "default", SandboxUID: "uid-3", FastletPodUID: "pod-a",
			AssignmentAttempt: 1, RouteGeneration: 1, Suspended: true,
		},
	}

	require.NoError(t, publisher.SuspendRoute(ctx, pubs[0]))
	require.NoError(t, publisher.ResumeRoute(ctx, pubs[0]))
	require.NoError(t, publisher.ApplyRoute(ctx, pubs[0]))
	require.Zero(t, snapshots.Load(), "SuspendRoute/ResumeRoute/ApplyRoute must not dump full route snapshots")

	require.NoError(t, publisher.ReconcileRoutes(ctx, pubs))
	require.Equal(t, int32(1), snapshots.Load(), "ReconcileRoutes must fetch Snapshot once rather than per route")
	require.Equal(t, int32(1), connections.Load(), "drained response bodies must reuse a single UDS keep-alive connection")
}

func TestControlClientWatchReturnsControlErrorOnNon200(t *testing.T) {
	socket := shortControlSocketPath(t, "watch-err.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "not supported", http.StatusNotFound)
		}),
		ReadHeaderTimeout: time.Second,
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := NewControlClient(socket)
	err = client.Watch(context.Background(), func(Event) error { return nil })
	var controlErr *ControlError
	require.ErrorAs(t, err, &controlErr)
	require.Equal(t, http.StatusNotFound, controlErr.StatusCode)
}

func TestControlClientRevisionFallsBackOn405FromLegacyMux(t *testing.T) {
	socket := shortControlSocketPath(t, "legacy-405.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	// Legacy fastlet-proxy registered PUT/DELETE /v1/routes/{sandboxUID} without
	// GET /v1/routes/revision, so Go's ServeMux returns 405 Method Not Allowed.
	legacyMux := http.NewServeMux()
	legacyMux.HandleFunc("GET /v1/routes", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"revision":42,"routes":[]}` + "\n"))
	})
	legacyMux.HandleFunc("PUT /v1/routes/{sandboxUID}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	server := &http.Server{Handler: legacyMux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := NewControlClient(socket)
	rev, err := client.Revision(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(42), rev)
}
