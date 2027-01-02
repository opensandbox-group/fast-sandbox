package nodecleanup

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
)

func TestClientServerEnsureAbsent(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "nodecleanup-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(tempDir)) })
	socket := filepath.Join(tempDir, "control.sock")
	cleaner := &recordingCleaner{}
	server, err := NewServer(socket, cleaner)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
		require.NoError(t, server.Close())
	})

	client := NewClient(socket)
	require.Eventually(t, func() bool {
		err = client.EnsureRuntimeProcessesAbsent(context.Background(), runtimecatalog.ResidualProcessFirecracker, "sandbox-a")
		return err == nil
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, runtimecatalog.ResidualProcessFirecracker, cleaner.kind)
	require.Equal(t, "sandbox-a", cleaner.sandboxID)
}

func TestEnsureAbsentHandlerRejectsMalformedRequest(t *testing.T) {
	handler := ensureAbsentHandler(&recordingCleaner{})
	server := &http.Server{Handler: handler}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go server.Serve(listener) //nolint:errcheck
	t.Cleanup(func() { _ = server.Close() })

	resp, err := http.Post("http://"+listener.Addr().String()+EnsureAbsentPath, "application/json", nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

type recordingCleaner struct {
	kind      runtimecatalog.ResidualProcessKind
	sandboxID string
}

func (c *recordingCleaner) EnsureRuntimeProcessesAbsent(_ context.Context, kind runtimecatalog.ResidualProcessKind, sandboxID string) error {
	c.kind = kind
	c.sandboxID = sandboxID
	return nil
}

func TestClientRetriesDialAcrossJanitorRestart(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "nodecleanup-retry-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(tempDir) })
	socket := filepath.Join(tempDir, "control.sock")

	client := NewClient(socket)
	client.dialRetryBudget = 3 * time.Second

	cleaner := &recordingCleaner{}
	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverStarted := make(chan *Server, 1)
	go func() {
		time.Sleep(150 * time.Millisecond)
		srv, srvErr := NewServer(socket, cleaner)
		if srvErr != nil {
			serverStarted <- nil
			return
		}
		serverStarted <- srv
		_ = srv.Serve(serverCtx)
	}()
	t.Cleanup(func() {
		cancelServer()
		if srv := <-serverStarted; srv != nil {
			_ = srv.Close()
		}
	})

	err = client.EnsureRuntimeProcessesAbsent(t.Context(), runtimecatalog.ResidualProcessFirecracker, "sandbox-restart")
	require.NoError(t, err)
	require.Equal(t, runtimecatalog.ResidualProcessFirecracker, cleaner.kind)
	require.Equal(t, "sandbox-restart", cleaner.sandboxID)
}

func TestClientDoesNotRetryServerError(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "nodecleanup-err-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(tempDir) })
	socket := filepath.Join(tempDir, "control.sock")

	var calls atomic.Int32
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	httpSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "cleanup boom", http.StatusInternalServerError)
	})}
	go func() { _ = httpSrv.Serve(listener) }()
	t.Cleanup(func() { _ = httpSrv.Close() })

	client := NewClient(socket)
	client.dialRetryBudget = time.Second
	err = client.EnsureRuntimeProcessesAbsent(t.Context(), runtimecatalog.ResidualProcessFirecracker, "sandbox-err")
	require.Error(t, err)
	require.EqualValues(t, 1, calls.Load())
}

func TestClientDialRetryRespectsContextCancel(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "nodecleanup-cancel-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(tempDir) })
	socket := filepath.Join(tempDir, "missing.sock")

	client := NewClient(socket)
	client.dialRetryBudget = 30 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	err = client.EnsureRuntimeProcessesAbsent(ctx, runtimecatalog.ResidualProcessFirecracker, "sandbox-cancel")
	require.Error(t, err)
	require.True(t, errors.Is(err, context.DeadlineExceeded))
	require.Less(t, time.Since(start), 2*time.Second)
}

type recordingVolumeReconciler struct {
	req ReconcileVolumeRequest
	err error
}

func (r *recordingVolumeReconciler) ReconcileVolume(_ context.Context, req ReconcileVolumeRequest) error {
	r.req = req
	return r.err
}

func TestClientServerReconcileVolume(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "nodecleanup-vol-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(tempDir)) })
	socket := filepath.Join(tempDir, "control.sock")
	volRec := &recordingVolumeReconciler{}
	server, err := NewServer(socket, &recordingCleaner{}, WithVolumeReconciler(volRec))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
		require.NoError(t, server.Close())
	})

	client := NewClient(socket)
	want := ReconcileVolumeRequest{
		Namespace:          "tenant-a",
		ClaimName:          "data-vol",
		ExpectedSandboxUID: "uid-123",
	}
	require.Eventually(t, func() bool {
		return client.ReconcileVolume(context.Background(), want) == nil
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, want, volRec.req)
}

func TestReconcileVolumeHandlerUnavailableAndValidation(t *testing.T) {
	t.Run("nil reconciler returns 503", func(t *testing.T) {
		handler := reconcileVolumeHandler(nil)
		server := &http.Server{Handler: handler}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		go server.Serve(listener) //nolint:errcheck
		t.Cleanup(func() { _ = server.Close() })

		resp, err := http.Post("http://"+listener.Addr().String()+ReconcileVolumePath, "application/json", nil)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	})

	t.Run("missing fields returns 400", func(t *testing.T) {
		handler := reconcileVolumeHandler(&recordingVolumeReconciler{})
		server := &http.Server{Handler: handler}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		go server.Serve(listener) //nolint:errcheck
		t.Cleanup(func() { _ = server.Close() })

		resp, err := http.Post("http://"+listener.Addr().String()+ReconcileVolumePath, "application/json", nil)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})
}
