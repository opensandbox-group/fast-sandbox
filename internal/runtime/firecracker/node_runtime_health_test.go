package firecracker

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

func TestCheckNodeRuntimeHealthDetectsDrainMarkerAgentAndOCISockets(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "fc-node-health-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(tempDir) })

	agentSock := filepath.Join(tempDir, "runtime.sock")
	ociSock := filepath.Join(tempDir, "ublkd.sock")
	drainMarker := filepath.Join(tempDir, agentprotocol.DrainMarkerFileName)

	agentListener, err := net.Listen("unix", agentSock)
	require.NoError(t, err)
	agentSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, agentprotocol.RouteHealth, r.URL.Path)
		_ = json.NewEncoder(w).Encode(agentprotocol.HealthResponse{OK: true})
	})}
	go func() { _ = agentSrv.Serve(agentListener) }()
	t.Cleanup(func() { _ = agentSrv.Close() })

	ociListener, err := net.Listen("unix", ociSock)
	require.NoError(t, err)
	ociSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/ping", r.URL.Path)
		_, _ = w.Write([]byte(`{"ok":true,"version":"1.0","recovery":"auto"}`))
	})}
	go func() { _ = ociSrv.Serve(ociListener) }()
	t.Cleanup(func() { _ = ociSrv.Close() })

	now := time.Now()
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	root := t.TempDir()
	services := newFirecrackerBackendServices(BackendConfig{
		Profile:       testFirecrackerProfile(root, ""),
		AgentSocket:   agentSock,
		OCISocketPath: ociSock,
		Stat:          func(string) (os.FileInfo, error) { return nil, nil },
		Clock:         func() time.Time { return now },
	}, firecrackerConfigForTest(t, root), ociRootForPod(root, "pod-1"))

	require.NoError(t, services.CheckNodeRuntimeHealth(t.Context()))

	// Fresh preStop drain marker fences immediately even while sockets stay live.
	require.NoError(t, os.WriteFile(drainMarker, nil, 0o644))
	require.ErrorContains(t, services.CheckNodeRuntimeHealth(t.Context()), "draining")

	report := services.probe(t.Context())
	require.Equal(t, runtimecatalog.CapabilityDegraded, report.State)
	require.Equal(t, "RuntimeDraining", report.Reason)

	// Stale drain marker past TTL must not wedge a healthy node.
	staleTime := now.Add(-(defaultRuntimeDrainMarkerTTL + 10*time.Second))
	require.NoError(t, os.Chtimes(drainMarker, staleTime, staleTime))
	require.NoError(t, services.CheckNodeRuntimeHealth(t.Context()))
	require.NoError(t, os.Remove(drainMarker))

	// OCI ublkd outage is detected fail-fast.
	require.NoError(t, ociSrv.Close())
	_ = os.Remove(ociSock)
	start := time.Now()
	err = services.CheckNodeRuntimeHealth(t.Context())
	require.ErrorContains(t, err, "ublkd")
	require.Less(t, time.Since(start), time.Second)

	// Native agent outage is detected fail-fast when OCI is disabled.
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	require.NoError(t, services.CheckNodeRuntimeHealth(t.Context()))
	require.NoError(t, agentSrv.Close())
	_ = os.Remove(agentSock)
	start = time.Now()
	err = services.CheckNodeRuntimeHealth(context.Background())
	require.ErrorContains(t, err, "runtime-agent unavailable")
	require.Less(t, time.Since(start), time.Second)
}
