package firecracker

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func newTestBalloonController(t *testing.T, stateRoot string) *balloonController {
	t.Helper()
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: stateRoot})
	require.NoError(t, err)
	return newBalloonController(store, NewClient, nil)
}

func seedRunningSandboxState(t *testing.T, stateRoot, sandboxID, apiSocket string) {
	t.Helper()
	dir, err := ensureSandboxDir(stateRoot, sandboxID)
	require.NoError(t, err)
	state := &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: fastletapi.SandboxIdentity{SandboxUID: sandboxID},
		},
		Phase:      PhaseRunning,
		APIAddress: apiSocket,
		CreatedAt:  1,
	}
	require.NoError(t, saveState(dir, state))
}

func TestDriverBalloonOperations(t *testing.T) {
	stateRoot := t.TempDir()
	var gotAmount int
	var gotInterval int

	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/balloon":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"amount_mib":0,"deflate_on_oom":true,"stats_polling_interval_s":65535,"free_page_reporting":true}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/balloon":
			var req BalloonUpdateRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			gotAmount = req.AmountMiB
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPatch && r.URL.Path == "/balloon/statistics":
			var req BalloonStatsUpdateRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			gotInterval = req.StatsPollingIntervalS
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/balloon/statistics":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"target_pages":65536,"actual_pages":65536,"target_mib":256,"actual_mib":256,"available_memory":1073741824,"free_memory":536870912,"total_memory":2147483648,"disk_caches":536870912,"oom_kill":0,"alloc_stall":1}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	seedRunningSandboxState(t, stateRoot, "sb-balloon", socket)
	driver := newTestBalloonController(t, stateRoot)

	cfg, err := driver.GetBalloonConfig(context.Background(), "sb-balloon")
	require.NoError(t, err)
	require.Equal(t, runtimecontract.BalloonConfig{
		AmountMiB:             0,
		DeflateOnOOM:          true,
		StatsPollingIntervalS: 65535,
		FreePageReporting:     true,
	}, cfg)

	require.NoError(t, driver.UpdateBalloon(context.Background(), "sb-balloon", 256))
	require.Equal(t, 256, gotAmount)

	require.NoError(t, driver.UpdateBalloonStatsInterval(context.Background(), "sb-balloon", 2))
	require.Equal(t, 2, gotInterval)

	stats, err := driver.GetBalloonStats(context.Background(), "sb-balloon")
	require.NoError(t, err)
	require.Equal(t, 256, stats.ActualMiB)
	require.Equal(t, uint64(1073741824), stats.AvailableMemoryBytes)
	require.Equal(t, uint64(536870912), stats.DiskCachesBytes)
	require.Equal(t, uint64(1), stats.AllocStall)
}

func TestDriverBalloonUnsupportedAndDisabledMapping(t *testing.T) {
	stateRoot := t.TempDir()
	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"fault_message":"device not configured or stats disabled"}`))
	})
	seedRunningSandboxState(t, stateRoot, "sb-legacy", socket)
	driver := newTestBalloonController(t, stateRoot)

	_, err := driver.GetBalloonConfig(context.Background(), "sb-legacy")
	require.ErrorIs(t, err, runtimecontract.ErrBalloonUnsupported)

	err = driver.UpdateBalloon(context.Background(), "sb-legacy", 128)
	require.ErrorIs(t, err, runtimecontract.ErrBalloonUnsupported)

	err = driver.UpdateBalloonStatsInterval(context.Background(), "sb-legacy", 2)
	require.ErrorIs(t, err, runtimecontract.ErrBalloonStatsDisabled)

	_, err = driver.GetBalloonStats(context.Background(), "sb-legacy")
	require.ErrorIs(t, err, runtimecontract.ErrBalloonStatsDisabled)

	_, err = driver.GetBalloonConfig(context.Background(), "missing")
	require.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)

	require.ErrorIs(t, driver.UpdateBalloon(context.Background(), "sb-legacy", -1), ErrInvalidConfig)
	require.ErrorIs(t, driver.UpdateBalloonStatsInterval(context.Background(), "sb-legacy", 70000), ErrInvalidConfig)
}

func TestDriverUpdateBalloonValidation400NotMappedToUnsupported(t *testing.T) {
	stateRoot := t.TempDir()
	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"fault_message":"The requested balloon amount is greater than the VM memory"}`))
	})
	seedRunningSandboxState(t, stateRoot, "sb-range", socket)
	driver := newTestBalloonController(t, stateRoot)

	err := driver.UpdateBalloon(context.Background(), "sb-range", 99999)
	require.Error(t, err)
	require.NotErrorIs(t, err, runtimecontract.ErrBalloonUnsupported)
	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
}

func TestDriverBalloonAfterLoadSnapshot(t *testing.T) {
	stateRoot := t.TempDir()
	loaded := false
	intervalS := 65535

	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/snapshot/load":
			var req SnapshotLoadRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			loaded = true
			w.WriteHeader(http.StatusNoContent)
		case !loaded:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"fault_message":"snapshot not loaded"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/balloon":
			w.Header().Set("Content-Type", "application/json")
			require.NoError(t, json.NewEncoder(w).Encode(BalloonConfigResponse{
				AmountMiB:             0,
				DeflateOnOOM:          true,
				StatsPollingIntervalS: intervalS,
				FreePageReporting:     true,
			}))
		case r.Method == http.MethodPatch && r.URL.Path == "/balloon/statistics":
			var req BalloonStatsUpdateRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			if req.StatsPollingIntervalS == 0 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"fault_message":"StatisticsStateChange"}`))
				return
			}
			intervalS = req.StatsPollingIntervalS
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/balloon/statistics":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"target_pages":0,"actual_pages":0,"target_mib":0,"actual_mib":0,"available_memory":1610612736,"free_memory":1073741824,"total_memory":2147483648,"disk_caches":536870912,"oom_kill":0}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	client := NewClient(socket)
	t.Cleanup(client.Close)
	require.NoError(t, client.LoadSnapshot(context.Background(), SnapshotLoadRequest{
		SnapshotPath: "/cache/template/vmstate.snap",
		MemBackend:   SnapshotMemBackend{BackendType: "File", BackendPath: "/cache/template/memory.snap"},
		ResumeVM:     true,
	}))

	seedRunningSandboxState(t, stateRoot, "sb-restored", socket)
	driver := newTestBalloonController(t, stateRoot)

	cfg, err := driver.GetBalloonConfig(context.Background(), "sb-restored")
	require.NoError(t, err)
	require.Equal(t, 65535, cfg.StatsPollingIntervalS)

	require.NoError(t, driver.UpdateBalloonStatsInterval(context.Background(), "sb-restored", 2))
	require.Equal(t, 2, intervalS)

	stats, err := driver.GetBalloonStats(context.Background(), "sb-restored")
	require.NoError(t, err)
	require.Equal(t, uint64(2147483648), stats.TotalMemoryBytes)
	require.Equal(t, uint64(1610612736), stats.AvailableMemoryBytes)

	require.NoError(t, driver.UpdateBalloonStatsInterval(context.Background(), "sb-restored", 65535))
	require.Equal(t, 65535, intervalS)
}

func TestBalloonControllerResolvesJailedSocket(t *testing.T) {
	// Keep StateRoot short so the nested jailer api.sock stays under the 104-byte Unix socket limit on macOS.
	stateRoot, err := os.MkdirTemp("", "fcj-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(stateRoot) })

	sandboxUID := "12345678-1234-1234-1234-1234567890ab"
	jailDir := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), "firecracker", truncatedSandboxID(sandboxUID))
	require.NoError(t, os.MkdirAll(jailDir, 0o750))
	jailedSocket := filepath.Join(jailDir, "api.sock")

	listener, err := net.Listen("unix", jailedSocket)
	require.NoError(t, err)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/balloon":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"amount_mib":128,"deflate_on_oom":true,"stats_polling_interval_s":65535,"free_page_reporting":true}`))
			case r.Method == http.MethodPatch && r.URL.Path == "/balloon":
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}),
	}
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = listener.Close()
	})

	// Persisted ControlEndpoint points to a non-existent sandboxes/<uid>/vmm.sock,
	// while the live Firecracker API socket sits inside the jailer chroot.
	staleSocket := filepath.Join(stateRoot, sandboxStateDir, sandboxUID, "vmm.sock")
	seedRunningSandboxState(t, stateRoot, sandboxUID, staleSocket)

	store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: stateRoot})
	require.NoError(t, err)
	engine := NewVMMEngine(VMMEngineConfig{
		Config: runtimecatalog.FirecrackerConfig{
			StateRoot:  stateRoot,
			BinaryPath: "/usr/bin/firecracker",
			JailerPath: "/usr/bin/jailer",
		},
	})
	controller := newBalloonController(store, NewClient, engine.ResolveControlEndpoint)

	cfg, err := controller.GetBalloonConfig(context.Background(), sandboxUID)
	require.NoError(t, err)
	require.Equal(t, 128, cfg.AmountMiB)
	require.Equal(t, 65535, cfg.StatsPollingIntervalS)
	require.NoError(t, controller.UpdateBalloon(context.Background(), sandboxUID, 0))
}
