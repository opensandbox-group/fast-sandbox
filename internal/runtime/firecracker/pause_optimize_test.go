package firecracker

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

type fakePauseOptimizeGuest struct {
	optResp    guestcontrol.Response
	optErr     error
	onOptimize func(ctx context.Context, req guestcontrol.Request, opts *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error)
	optCalls   int
	lastOpts   *guestcontrol.PauseOptimizeOptions
}

func (f *fakePauseOptimizeGuest) Call(_ context.Context, _ guestcontrol.Request) (guestcontrol.Response, error) {
	return guestcontrol.Response{Protocol: guestcontrol.Protocol, Epoch: "epoch-1"}, nil
}

func (f *fakePauseOptimizeGuest) OptimizePause(ctx context.Context, req guestcontrol.Request, opts *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
	f.optCalls++
	f.lastOpts = opts
	if f.onOptimize != nil {
		return f.onOptimize(ctx, req, opts)
	}
	return f.optResp, f.optErr
}

func TestPauseOptimizeHelpers(t *testing.T) {
	rss, err := parseProcStatmRSSBytes([]byte("1048576 262144 1024 0 0 261120 0\n"), 4096)
	require.NoError(t, err)
	require.Equal(t, uint64(262144*4096), rss)
	_, err = parseProcStatmRSSBytes([]byte("onlyonefield\n"), 4096)
	require.Error(t, err)

	// MemFree delta takes precedence; Cached+SReclaimable acts as fallback.
	require.Equal(t, uint64(2_000_000)*1024, computeGuestFreedBytes(
		&guestcontrol.GuestMemoryStats{MemFreeKiB: 500_000, CachedKiB: 2_000_000},
		&guestcontrol.GuestMemoryStats{MemFreeKiB: 2_500_000, CachedKiB: 30_000},
	))
	require.Equal(t, uint64(1_030_000)*1024, computeGuestFreedBytes(
		&guestcontrol.GuestMemoryStats{CachedKiB: 1_000_000, SReclaimKiB: 100_000},
		&guestcontrol.GuestMemoryStats{CachedKiB: 50_000, SReclaimKiB: 20_000},
	))
}

func newPauseOptimizeTestEngine(t *testing.T, balloon *BalloonConfigResponse, hooks *pauseOptimizeHooks) (*VMMEngine, *vmmFakeServer, *SandboxState) {
	t.Helper()
	server := newVMMFakeServer(t)
	server.state = vmRunning
	server.balloon = balloon
	if hooks.loadManifest == nil {
		hooks.loadManifest = func(_, _ string, _ *SandboxState) (artifacts.VMManifest, bool, error) {
			return artifacts.VMManifest{GuestControl: &artifacts.VMGuestControl{Port: 1234}}, true, nil
		}
	}
	engine := NewVMMEngine(VMMEngineConfig{
		Config:             runtimecatalog.FirecrackerConfig{StateRoot: t.TempDir()},
		NewClient:          NewClient,
		PauseOptimizeHooks: hooks,
	})
	state := &SandboxState{
		Config:     fastletapi.RuntimeSandboxConfig{Identity: testIdentity("sb-opt"), Desired: fastletapi.SandboxDesiredSpec{Image: "app:v1"}},
		PID:        4242,
		APIAddress: server.socket,
	}
	return engine, server, state
}

func TestMaybeOptimizeBeforePauseGatesAndDegradation(t *testing.T) {
	freed2GiB := guestcontrol.Response{
		MemoryBefore: &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 500_000},
		MemoryAfter:  &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 2_548_000},
	}
	lowCache := guestcontrol.Response{
		MemoryBefore: &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_000_000, MemFreeKiB: 1_000_000},
		MemoryAfter:  &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_000_000, MemFreeKiB: 1_016_000}, // 16 MiB < 64 MiB
	}
	fprOn := &BalloonConfigResponse{FreePageReporting: true}

	cases := []struct {
		name        string
		balloon     *BalloonConfigResponse
		rss         func(call int) (uint64, error)
		resolveErr  error
		guest       *fakePauseOptimizeGuest
		rpcTimeout  time.Duration
		wantOutcome string
		wantCalls   int
	}{
		{name: "no_balloon_device", balloon: nil, wantOutcome: pauseOptimizeOutcomeSkippedNoFPR},
		{name: "fpr_disabled", balloon: &BalloonConfigResponse{FreePageReporting: false}, wantOutcome: pauseOptimizeOutcomeSkippedNoFPR},
		{name: "low_rss", balloon: fprOn, rss: func(int) (uint64, error) { return 128 << 20, nil }, wantOutcome: pauseOptimizeOutcomeSkippedLowRSS},
		{name: "no_vsock_sentinel", balloon: fprOn, resolveErr: errGuestControlNoVSock, wantOutcome: pauseOptimizeOutcomeSkippedUnsupported},
		{name: "unsupported_gc_sentinel", balloon: fprOn, resolveErr: errGuestControlUnsupported, wantOutcome: pauseOptimizeOutcomeSkippedUnsupported},
		{name: "legacy_unknown_method", balloon: fprOn, guest: &fakePauseOptimizeGuest{optResp: guestcontrol.Response{Error: "unknown method"}, optErr: errors.New("unknown method")}, wantOutcome: pauseOptimizeOutcomeSkippedUnsupported, wantCalls: 1},
		{name: "legacy_immediate_eof", balloon: fprOn, guest: &fakePauseOptimizeGuest{optErr: io.EOF}, wantOutcome: pauseOptimizeOutcomeSkippedUnsupported, wantCalls: 1},
		{name: "pure_anon_zero_cache_0ms", balloon: fprOn, guest: &fakePauseOptimizeGuest{optResp: lowCache}, wantOutcome: pauseOptimizeOutcomeSkippedLowCache, wantCalls: 1},
		{
			name:       "guest_timeout_with_eof_is_guest_error",
			balloon:    fprOn,
			rpcTimeout: 25 * time.Millisecond,
			guest: &fakePauseOptimizeGuest{onOptimize: func(ctx context.Context, _ guestcontrol.Request, _ *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
				<-ctx.Done()
				return guestcontrol.Response{}, errors.Join(io.EOF, ctx.Err())
			}},
			wantOutcome: pauseOptimizeOutcomeGuestError,
			wantCalls:   1,
		},
		{
			name:    "poll_rss_error_fails_fast",
			balloon: fprOn,
			rss: func(call int) (uint64, error) {
				if call == 1 {
					return 2500 << 20, nil
				}
				return 0, os.ErrNotExist
			},
			guest:       &fakePauseOptimizeGuest{optResp: freed2GiB},
			wantOutcome: pauseOptimizeOutcomeGuestError,
			wantCalls:   1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			guest := tc.guest
			if guest == nil {
				guest = &fakePauseOptimizeGuest{}
			}
			reads, slept := 0, false
			eng, srv, st := newPauseOptimizeTestEngine(t, tc.balloon, &pauseOptimizeHooks{
				guestRPCTimeout: tc.rpcTimeout,
				readVMMRSS: func(int) (uint64, error) {
					reads++
					if tc.rss != nil {
						return tc.rss(reads)
					}
					return 2 << 30, nil
				},
				resolveGuest: func(context.Context, int, *artifacts.VMGuestControl, *Client) (pauseOptimizeGuestCaller, error) {
					if tc.resolveErr != nil {
						return nil, tc.resolveErr
					}
					return guest, nil
				},
				sleep: func(context.Context, time.Duration) error { slept = true; return nil },
			})
			require.Equal(t, tc.wantOutcome, eng.maybeOptimizeBeforePause(t.Context(), "sb-opt", st, st.PID, srv.socket))
			require.Equal(t, tc.wantCalls, guest.optCalls)
			require.Nil(t, guest.lastOpts, "Phase 1 must omit optimize options on wire")
			require.False(t, slept, "gate/error/low-cache paths must not enter FPR sleep")
		})
	}
}

func TestMaybeOptimizeBeforePauseFPRWaitCurves(t *testing.T) {
	freed2GiB := guestcontrol.Response{
		MemoryBefore: &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 500_000},
		MemoryAfter:  &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 2_548_000},
	}

	cases := []struct {
		name        string
		rssAt       func(elapsed time.Duration) uint64
		wantOutcome string
		wantElapsed time.Duration
	}{
		{
			name: "wave2_reaches_80pct_fast_exit",
			rssAt: func(d time.Duration) uint64 {
				switch {
				case d < 200*time.Millisecond:
					return 2500 << 20
				case d < 1900*time.Millisecond:
					return 1500 << 20 // Wave 1: 50%
				default:
					return 800 << 20 // Wave 2: 85% >= 80%
				}
			},
			wantOutcome: pauseOptimizeOutcomeApplied,
			wantElapsed: 1900 * time.Millisecond,
		},
		{
			name: "fragmented_plateau_settles_after_minWaveWait",
			rssAt: func(d time.Duration) uint64 {
				if d < 100*time.Millisecond {
					return 2500 << 20
				}
				return 1200 << 20 // 65% flat plateau
			},
			wantOutcome: pauseOptimizeOutcomeApplied,
			wantElapsed: pauseOptimizeMinWaveWait,
		},
		{
			name: "continuous_drain_hits_3000ms_ceiling",
			rssAt: func(d time.Duration) uint64 {
				// Drops 20 MiB every 100ms, never settling or reaching 80% before 3s.
				steps := uint64(d / (100 * time.Millisecond))
				return (2500 - steps*20) << 20
			},
			wantOutcome: pauseOptimizeOutcomeTimeoutPartial,
			wantElapsed: pauseOptimizeTotalBudget,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1000, 0)
			now := start
			guest := &fakePauseOptimizeGuest{optResp: freed2GiB}
			eng, srv, st := newPauseOptimizeTestEngine(t, &BalloonConfigResponse{FreePageReporting: true}, &pauseOptimizeHooks{
				now:        func() time.Time { return now },
				sleep:      func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil },
				readVMMRSS: func(int) (uint64, error) { return tc.rssAt(now.Sub(start)), nil },
				resolveGuest: func(context.Context, int, *artifacts.VMGuestControl, *Client) (pauseOptimizeGuestCaller, error) {
					return guest, nil
				},
			})
			require.Equal(t, tc.wantOutcome, eng.maybeOptimizeBeforePause(t.Context(), "sb-opt", st, st.PID, srv.socket))
			require.Equal(t, tc.wantElapsed, now.Sub(start))
		})
	}
}

func TestVMMEngineCapturePauseOptimizeOrderingAndGates(t *testing.T) {
	runCapture := func(
		t *testing.T,
		uid string,
		kind fastletapi.SnapshotKind,
		freeBytes int64,
		optErr error,
	) (*vmmFakeServer, *fakePauseOptimizeGuest, int, error) {
		t.Helper()
		stateRoot := t.TempDir()
		manifest := testBootManifestDoc(t, false, nil)
		manifest["guestControl"] = map[string]any{"protocol": guestcontrol.Protocol, "transport": "vsock", "port": 1234, "helperVersion": "sha256:test"}
		seedNativeCacheEntry(t, stateRoot, "app:v1", manifest, false, true)

		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		disk := filepath.Join(dir, instanceRootfsName)
		require.NoError(t, os.WriteFile(disk, []byte("live-rootfs-data"), 0o640))

		server := newVMMFakeServer(t)
		server.state = vmRunning
		server.balloon = &BalloonConfigResponse{FreePageReporting: true}
		guest := &fakePauseOptimizeGuest{
			onOptimize: func(context.Context, guestcontrol.Request, *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
				require.Equal(t, vmRunning, server.currentState(), "optimize_pause must run before PauseVM")
				if optErr != nil {
					return guestcontrol.Response{}, optErr
				}
				return guestcontrol.Response{
					MemoryBefore: &guestcontrol.GuestMemoryStats{MemTotalKiB: 512_000, MemFreeKiB: 100_000},
					MemoryAfter:  &guestcontrol.GuestMemoryStats{MemTotalKiB: 512_000, MemFreeKiB: 100_000},
				}, nil
			},
		}

		cloneCalls := 0
		localStorage := &LocalFileStorage{
			clone: func(source, target string) error {
				cloneCalls++
				require.Equal(t, vmPaused, server.currentState(), "native rootfs reflink must run after PauseVM")
				data, err := os.ReadFile(source)
				if err != nil {
					return err
				}
				return os.WriteFile(target, data, 0o600)
			},
		}

		id := testIdentity(uid)
		require.NoError(t, saveState(dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: id, Desired: fastletapi.SandboxDesiredSpec{Image: "app:v1"},
				Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
			},
			Phase: PhaseRunning, PID: 4201, APIAddress: server.socket,
		}))

		engine := NewVMMEngine(VMMEngineConfig{
			Config:               runtimecatalog.FirecrackerConfig{StateRoot: stateRoot},
			NewClient:            NewClient,
			LocalStorage:         localStorage,
			SnapshotFree:         func(string) int64 { return freeBytes },
			SnapshotCapacityWait: 10 * time.Millisecond,
			PauseOptimizeHooks: &pauseOptimizeHooks{
				readVMMRSS: func(int) (uint64, error) { return 400 << 20, nil },
				resolveGuest: func(context.Context, int, *artifacts.VMGuestControl, *Client) (pauseOptimizeGuestCaller, error) {
					return guest, nil
				},
			},
		})
		spec := directvm.CaptureSpec{
			VM: directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: server.socket}, SnapshotID: "snap-opt-1",
			Mode: fastletapi.SnapshotModeFull, Kind: kind, KeepPaused: kind == fastletapi.SnapshotKindCheckpoint, Optimize: true,
			Disk:       directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: disk, Provider: ArtifactProviderNative}, Path: disk},
			StagingDir: filepath.Join(stateRoot, snapshotStagingDir, "snap-opt-1"),
		}
		if kind == fastletapi.SnapshotKindTemplate {
			spec.TemplateName = "tmpl-opt"
		}
		_, err := engine.Capture(t.Context(), spec)
		return server, guest, cloneCalls, err
	}

	t.Run("checkpoint_runs_optimize_before_pause_vm", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-opt", fastletapi.SnapshotKindCheckpoint, 10<<30, nil)
		require.NoError(t, err)
		require.Equal(t, 1, guest.optCalls)
		require.Equal(t, 1, cloneCalls)
		require.Equal(t, vmPaused, server.currentState())
	})
	t.Run("timed_out_optimize_reflinks_only_after_pause_vm", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-timeout", fastletapi.SnapshotKindCheckpoint, 10<<30, context.DeadlineExceeded)
		require.NoError(t, err)
		require.Equal(t, 1, guest.optCalls)
		require.Equal(t, 1, cloneCalls)
		require.Equal(t, vmPaused, server.currentState())
	})
	t.Run("template_never_runs_optimize", func(t *testing.T) {
		_, guest, cloneCalls, err := runCapture(t, "sb-cap-tpl", fastletapi.SnapshotKindTemplate, 10<<30, nil)
		require.NoError(t, err)
		require.Zero(t, guest.optCalls)
		require.Equal(t, 1, cloneCalls)
	})
	t.Run("insufficient_storage_rejects_before_optimize", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-nospace", fastletapi.SnapshotKindCheckpoint, 1024, nil)
		require.Error(t, err)
		require.Zero(t, guest.optCalls)
		require.Zero(t, cloneCalls)
		require.Equal(t, vmRunning, server.currentState())
	})
}
