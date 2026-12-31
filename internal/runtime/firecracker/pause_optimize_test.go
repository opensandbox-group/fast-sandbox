package firecracker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

type fakePauseOptimizeGuest struct {
	supportedMethods []string
	capsErr          error
	optResp          guestcontrol.Response
	optErr           error
	onOptimize       func(ctx context.Context, req guestcontrol.Request, opts *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error)
	unfreezeErrs     []error
	onUnfreeze       func(ctx context.Context, req guestcontrol.Request) (guestcontrol.Response, error)
	optCalls         int
	unfreezeCalls    int
	lastOpts         *guestcontrol.PauseOptimizeOptions
	lastOptOpID      string
	lastUnfreezeOpID string
}

func (f *fakePauseOptimizeGuest) Call(_ context.Context, _ guestcontrol.Request) (guestcontrol.Response, error) {
	if f.capsErr != nil {
		return guestcontrol.Response{}, f.capsErr
	}
	methods := f.supportedMethods
	if methods == nil {
		methods = []string{guestcontrol.MethodOptimizePause, guestcontrol.MethodUnfreezeWorkloads}
	}
	return guestcontrol.Response{
		Protocol:         guestcontrol.Protocol,
		Epoch:            "epoch-1",
		SupportedMethods: methods,
	}, nil
}

func (f *fakePauseOptimizeGuest) OptimizePause(ctx context.Context, req guestcontrol.Request, opts *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
	f.optCalls++
	f.lastOptOpID = req.OperationID
	if opts != nil {
		cp := *opts
		f.lastOpts = &cp
	}
	if f.onOptimize != nil {
		return f.onOptimize(ctx, req, opts)
	}
	return f.optResp, f.optErr
}

func (f *fakePauseOptimizeGuest) UnfreezeWorkloads(ctx context.Context, req guestcontrol.Request) (guestcontrol.Response, error) {
	f.unfreezeCalls++
	f.lastUnfreezeOpID = req.OperationID
	if f.onUnfreeze != nil {
		return f.onUnfreeze(ctx, req)
	}
	if idx := f.unfreezeCalls - 1; idx < len(f.unfreezeErrs) && f.unfreezeErrs[idx] != nil {
		return guestcontrol.Response{}, f.unfreezeErrs[idx]
	}
	return guestcontrol.Response{Protocol: guestcontrol.Protocol, Epoch: req.Epoch}, nil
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

	fullOpts := buildPauseOptimizeOptions(false)
	require.Equal(t, int64(500), fullOpts.CompactMemoryMs)
	require.False(t, fullOpts.IsDiffSnapshot)
	diffOpts := buildPauseOptimizeOptions(true)
	require.Equal(t, int64(0), diffOpts.CompactMemoryMs)
	require.True(t, diffOpts.IsDiffSnapshot)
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
		MemoryBefore:    &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 500_000},
		MemoryAfter:     &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 2_548_000},
		WorkloadsFrozen: true,
		FrozenCgroup:    "/sys/fs/cgroup/fsb-workload",
		OptimizeSteps:   []guestcontrol.OptimizeStepResult{{Step: guestcontrol.OptimizeStepFreezeWorkloads, Outcome: guestcontrol.OptimizeOutcomeOK, DurationMs: 5}},
	}
	lowCache := guestcontrol.Response{
		MemoryBefore:    &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_000_000, MemFreeKiB: 1_000_000},
		MemoryAfter:     &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_000_000, MemFreeKiB: 1_016_000}, // 16 MiB < 64 MiB
		WorkloadsFrozen: true,
	}
	fprFlushed := guestcontrol.Response{
		MemoryBefore:    &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 500_000},
		MemoryAfter:     &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 2_548_000},
		WorkloadsFrozen: true,
		FPRFlushed:      true,
	}
	fprOn := &BalloonConfigResponse{FreePageReporting: true}

	cases := []struct {
		name         string
		isDiff       bool
		balloon      *BalloonConfigResponse
		rss          func(call int) (uint64, error)
		resolveErr   error
		guest        *fakePauseOptimizeGuest
		rpcTimeout   time.Duration
		wantOutcome  string
		wantCalls    int
		wantUnfreeze int
		wantCompact  int64
	}{
		{name: "no_balloon_device", balloon: nil, wantOutcome: pauseOptimizeOutcomeSkippedNoFPR},
		{name: "fpr_disabled", balloon: &BalloonConfigResponse{FreePageReporting: false}, wantOutcome: pauseOptimizeOutcomeSkippedNoFPR},
		{name: "low_rss", balloon: fprOn, rss: func(int) (uint64, error) { return 128 << 20, nil }, wantOutcome: pauseOptimizeOutcomeSkippedLowRSS},
		{name: "no_vsock_sentinel", balloon: fprOn, resolveErr: errGuestControlNoVSock, wantOutcome: pauseOptimizeOutcomeSkippedUnsupported},
		{name: "unsupported_gc_sentinel", balloon: fprOn, resolveErr: errGuestControlUnsupported, wantOutcome: pauseOptimizeOutcomeSkippedUnsupported},
		{
			name:        "legacy_helper_missing_supported_methods_sends_zero_optimize_rpcs",
			balloon:     fprOn,
			guest:       &fakePauseOptimizeGuest{supportedMethods: []string{}},
			wantOutcome: pauseOptimizeOutcomeSkippedUnsupported,
		},
		{
			name:        "diff_unsafe_kernel_clears_thaw_barrier_and_skips_fpr",
			isDiff:      true,
			balloon:     fprOn,
			guest:       &fakePauseOptimizeGuest{optResp: guestcontrol.Response{Error: guestcontrol.OptimizeErrorUnsafeKernel}, optErr: errors.New("guest control: skipped_unsafe_kernel")},
			wantOutcome: guestcontrol.OptimizeErrorUnsafeKernel,
			wantCalls:   1,
			wantCompact: 0,
		},
		{
			name:         "fpr_flushed_fast_path_skips_host_polling_and_thaws",
			balloon:      fprOn,
			guest:        &fakePauseOptimizeGuest{optResp: fprFlushed},
			wantOutcome:  pauseOptimizeOutcomeApplied,
			wantCalls:    1,
			wantUnfreeze: 1,
			wantCompact:  500,
		},
		{
			name:         "pure_anon_zero_cache_0ms_still_thaws_frozen_workloads",
			balloon:      fprOn,
			guest:        &fakePauseOptimizeGuest{optResp: lowCache},
			wantOutcome:  pauseOptimizeOutcomeSkippedLowCache,
			wantCalls:    1,
			wantUnfreeze: 1,
			wantCompact:  500,
		},
		{
			name:    "legacy_init_not_frozen_skips_redundant_unfreeze",
			isDiff:  true,
			balloon: fprOn,
			guest: &fakePauseOptimizeGuest{optResp: guestcontrol.Response{
				MemoryBefore:    lowCache.MemoryBefore,
				MemoryAfter:     lowCache.MemoryAfter,
				WorkloadsFrozen: false,
				OptimizeSteps:   []guestcontrol.OptimizeStepResult{{Step: guestcontrol.OptimizeStepFreezeWorkloads, Outcome: guestcontrol.OptimizeOutcomeSkippedNoCgroup}},
			}},
			wantOutcome:  pauseOptimizeOutcomeSkippedLowCache,
			wantCalls:    1,
			wantUnfreeze: 0,
			wantCompact:  0,
		},
		{
			name:       "guest_timeout_skips_fpr_and_triggers_thaw_barrier",
			balloon:    fprOn,
			rpcTimeout: 25 * time.Millisecond,
			guest: &fakePauseOptimizeGuest{onOptimize: func(ctx context.Context, _ guestcontrol.Request, _ *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
				<-ctx.Done()
				return guestcontrol.Response{}, ctx.Err()
			}},
			wantOutcome:  pauseOptimizeOutcomeGuestError,
			wantCalls:    1,
			wantUnfreeze: 1,
			wantCompact:  500,
		},
		{
			name:    "poll_rss_error_fails_fast_and_thaws",
			balloon: fprOn,
			rss: func(call int) (uint64, error) {
				if call == 1 {
					return 2500 << 20, nil
				}
				return 0, os.ErrNotExist
			},
			guest:        &fakePauseOptimizeGuest{optResp: freed2GiB},
			wantOutcome:  pauseOptimizeOutcomeGuestError,
			wantCalls:    1,
			wantUnfreeze: 1,
			wantCompact:  500,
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
			gotOutcome, _, gotErr := eng.maybeOptimizeBeforePause(t.Context(), "sb-opt", st, st.PID, srv.socket, tc.isDiff)
			require.NoError(t, gotErr)
			require.Equal(t, tc.wantOutcome, gotOutcome)
			require.Equal(t, tc.wantCalls, guest.optCalls)
			require.Equal(t, tc.wantUnfreeze, guest.unfreezeCalls)
			if tc.wantCalls > 0 {
				require.NotNil(t, guest.lastOpts)
				require.Equal(t, tc.wantCompact, guest.lastOpts.CompactMemoryMs)
				require.Equal(t, tc.isDiff, guest.lastOpts.IsDiffSnapshot)
			}
			require.False(t, slept, "gate/error/fast-path cases must not enter FPR sleep")
		})
	}
}

func TestMandatoryThawBarrierRetryCancelAndLeaseWait(t *testing.T) {
	freed2GiB := guestcontrol.Response{
		MemoryBefore:    &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 500_000},
		MemoryAfter:     &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 2_548_000},
		WorkloadsFrozen: true,
		FPRFlushed:      true,
	}
	runThaw := func(t *testing.T, ctx context.Context, guest *fakePauseOptimizeGuest) (string, error, time.Duration) {
		t.Helper()
		now := time.Unix(2000, 0)
		var sleptDur time.Duration
		eng, srv, st := newPauseOptimizeTestEngine(t, &BalloonConfigResponse{FreePageReporting: true}, &pauseOptimizeHooks{
			now:        func() time.Time { return now },
			sleep:      func(_ context.Context, d time.Duration) error { sleptDur += d; now = now.Add(d); return nil },
			readVMMRSS: func(int) (uint64, error) { return 2 << 30, nil },
			resolveGuest: func(context.Context, int, *artifacts.VMGuestControl, *Client) (pauseOptimizeGuestCaller, error) {
				return guest, nil
			},
		})
		outcome, _, err := eng.maybeOptimizeBeforePause(ctx, "sb-opt", st, st.PID, srv.socket, false)
		return outcome, err, sleptDur
	}

	t.Run("transient_unfreeze_error_retries_once_without_lease_wait", func(t *testing.T) {
		guest := &fakePauseOptimizeGuest{optResp: freed2GiB, unfreezeErrs: []error{errors.New("transient vsock reset"), nil}}
		outcome, err, sleptDur := runThaw(t, t.Context(), guest)
		require.NoError(t, err)
		require.Equal(t, pauseOptimizeOutcomeApplied, outcome)
		require.Equal(t, 2, guest.unfreezeCalls)
		require.Zero(t, sleptDur)
	})

	t.Run("unconfirmed_thaw_waits_out_freeze_lease_and_succeeds_when_reprobe_acks", func(t *testing.T) {
		guest := &fakePauseOptimizeGuest{optResp: freed2GiB, unfreezeErrs: []error{errors.New("timeout 1"), errors.New("timeout 2"), nil}}
		outcome, err, sleptDur := runThaw(t, t.Context(), guest)
		require.NoError(t, err)
		require.Equal(t, pauseOptimizeOutcomeApplied, outcome)
		require.Equal(t, 3, guest.unfreezeCalls)
		require.Equal(t, time.Duration(pauseOptimizeFreezeLeaseMs)*time.Millisecond+pauseOptimizeThawSafetyMargin, sleptDur)
	})

	t.Run("dead_guest_fails_live_thaw_barrier_after_lease_wait", func(t *testing.T) {
		guest := &fakePauseOptimizeGuest{
			optResp: freed2GiB,
			onUnfreeze: func(context.Context, guestcontrol.Request) (guestcontrol.Response, error) {
				return guestcontrol.Response{}, errors.New("vsock connection refused: guest helper exited")
			},
		}
		outcome, err, sleptDur := runThaw(t, t.Context(), guest)
		require.Error(t, err)
		require.Contains(t, err.Error(), "thaw unconfirmed after lease expiry")
		require.Equal(t, pauseOptimizeOutcomeGuestError, outcome)
		require.Equal(t, 3, guest.unfreezeCalls)
		require.Equal(t, time.Duration(pauseOptimizeFreezeLeaseMs)*time.Millisecond+pauseOptimizeThawSafetyMargin, sleptDur)
	})

	t.Run("agent_epoch_mismatch_aborts_immediately_without_lease_wait", func(t *testing.T) {
		guest := &fakePauseOptimizeGuest{
			optResp: freed2GiB,
			onUnfreeze: func(context.Context, guestcontrol.Request) (guestcontrol.Response, error) {
				return guestcontrol.Response{Error: "agent epoch mismatch"}, errors.New("agent epoch mismatch")
			},
		}
		outcome, err, sleptDur := runThaw(t, t.Context(), guest)
		require.Error(t, err)
		require.Contains(t, err.Error(), "agent epoch mismatch")
		require.Equal(t, pauseOptimizeOutcomeGuestError, outcome)
		require.Equal(t, 1, guest.unfreezeCalls)
		require.Zero(t, sleptDur)
	})

	t.Run("cancelled_caller_still_runs_unfreeze_with_detached_ctx_and_returns_error_without_lease_wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		var thawCtxErr error
		guest := &fakePauseOptimizeGuest{
			onOptimize: func(context.Context, guestcontrol.Request, *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
				cancel()
				return freed2GiB, nil
			},
			onUnfreeze: func(uCtx context.Context, _ guestcontrol.Request) (guestcontrol.Response, error) {
				thawCtxErr = uCtx.Err()
				return guestcontrol.Response{}, errors.New("vsock down")
			},
		}
		_, err, sleptDur := runThaw(t, ctx, guest)
		require.Error(t, err)
		require.Equal(t, 2, guest.unfreezeCalls)
		require.NoError(t, thawCtxErr, "unfreeze_workloads must use context.WithoutCancel(ctx)")
		require.Zero(t, sleptDur, "cancelled capture must not block waiting out guest lease")
	})
}

func TestMaybeOptimizeBeforePauseFPRWaitCurves(t *testing.T) {
	freed2GiB := guestcontrol.Response{
		MemoryBefore:    &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 500_000},
		MemoryAfter:     &guestcontrol.GuestMemoryStats{MemTotalKiB: 4_096_000, MemFreeKiB: 2_548_000},
		WorkloadsFrozen: true,
	}

	cases := []struct {
		name        string
		guestDur    time.Duration
		rssAt       func(waitElapsed time.Duration) uint64
		wantOutcome string
		wantWait    time.Duration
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
			wantWait:    1900 * time.Millisecond,
		},
		{
			name:     "slow_guest_rpc_keeps_independent_3s_fpr_budget_for_wave2_settle",
			guestDur: 1200 * time.Millisecond,
			rssAt: func(d time.Duration) uint64 {
				if d < 100*time.Millisecond {
					return 2500 << 20
				}
				return 1200 << 20 // 65% flat plateau settles after full 2.2s inter-wave quiet window
			},
			wantOutcome: pauseOptimizeOutcomeApplied,
			wantWait:    100*time.Millisecond + pauseOptimizeMinWaveWait,
		},
		{
			name: "wave1_at_1000ms_waits_for_wave2_at_2900ms_instead_of_premature_2200ms_exit",
			rssAt: func(d time.Duration) uint64 {
				switch {
				case d < 1000*time.Millisecond:
					return 2500 << 20
				case d < 2900*time.Millisecond:
					return 1500 << 20 // Wave 1: 50% (must not exit early at 2200ms)
				default:
					return 700 << 20 // Wave 2 (+1.9s later): 90% >= 80% targetDrop
				}
			},
			wantOutcome: pauseOptimizeOutcomeApplied,
			wantWait:    2900 * time.Millisecond,
		},
		{
			name: "two_waves_below_80pct_settle_after_400ms",
			rssAt: func(d time.Duration) uint64 {
				switch {
				case d < 200*time.Millisecond:
					return 2500 << 20
				case d < 2100*time.Millisecond:
					return 1700 << 20 // Wave 1: 40%
				default:
					return 1100 << 20 // Wave 2: 70%, settles 400ms later at 2500ms
				}
			},
			wantOutcome: pauseOptimizeOutcomeApplied,
			wantWait:    2100*time.Millisecond + pauseOptimizeSettleWindow,
		},
		{
			name: "continuous_drain_hits_3000ms_ceiling",
			rssAt: func(d time.Duration) uint64 {
				steps := uint64(d / (100 * time.Millisecond))
				return (2500 - steps*20) << 20
			},
			wantOutcome: pauseOptimizeOutcomeTimeoutPartial,
			wantWait:    pauseOptimizeTotalFPRBudget,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1000, 0)
			now := start
			guestDoneAt := start
			guest := &fakePauseOptimizeGuest{
				onOptimize: func(context.Context, guestcontrol.Request, *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error) {
					now = now.Add(tc.guestDur)
					guestDoneAt = now
					return freed2GiB, nil
				},
			}
			eng, srv, st := newPauseOptimizeTestEngine(t, &BalloonConfigResponse{FreePageReporting: true}, &pauseOptimizeHooks{
				now:        func() time.Time { return now },
				sleep:      func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil },
				readVMMRSS: func(int) (uint64, error) { return tc.rssAt(now.Sub(guestDoneAt)), nil },
				resolveGuest: func(context.Context, int, *artifacts.VMGuestControl, *Client) (pauseOptimizeGuestCaller, error) {
					return guest, nil
				},
			})
			gotOutcome, _, gotErr := eng.maybeOptimizeBeforePause(t.Context(), "sb-opt", st, st.PID, srv.socket, false)
			require.NoError(t, gotErr)
			require.Equal(t, tc.wantOutcome, gotOutcome)
			require.Equal(t, tc.wantWait, now.Sub(guestDoneAt))
			require.Equal(t, 1, guest.unfreezeCalls)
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
		unfreezeErr error,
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
					MemoryBefore:    &guestcontrol.GuestMemoryStats{MemTotalKiB: 512_000, MemFreeKiB: 100_000},
					MemoryAfter:     &guestcontrol.GuestMemoryStats{MemTotalKiB: 512_000, MemFreeKiB: 100_000},
					WorkloadsFrozen: true,
				}, nil
			},
			onUnfreeze: func(context.Context, guestcontrol.Request) (guestcontrol.Response, error) {
				require.Equal(t, vmRunning, server.currentState(), "unfreeze_workloads must complete before PauseVM")
				if unfreezeErr != nil {
					return guestcontrol.Response{}, unfreezeErr
				}
				return guestcontrol.Response{Protocol: guestcontrol.Protocol, Epoch: "epoch-1"}, nil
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

		now := time.Unix(3000, 0)
		engine := NewVMMEngine(VMMEngineConfig{
			Config:               runtimecatalog.FirecrackerConfig{StateRoot: stateRoot},
			NewClient:            NewClient,
			LocalStorage:         localStorage,
			SnapshotFree:         func(string) int64 { return freeBytes },
			SnapshotCapacityWait: 10 * time.Millisecond,
			PauseOptimizeHooks: &pauseOptimizeHooks{
				now:        func() time.Time { return now },
				sleep:      func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil },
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

	t.Run("checkpoint_runs_optimize_and_unfreeze_before_pause_vm", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-opt", fastletapi.SnapshotKindCheckpoint, 10<<30, nil, nil)
		require.NoError(t, err)
		require.Equal(t, 1, guest.optCalls)
		require.Equal(t, 1, guest.unfreezeCalls)
		require.Equal(t, 1, cloneCalls)
		require.Equal(t, vmPaused, server.currentState())
	})
	t.Run("timed_out_optimize_thaws_before_pause_vm_and_reflinks_after", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-timeout", fastletapi.SnapshotKindCheckpoint, 10<<30, context.DeadlineExceeded, nil)
		require.NoError(t, err)
		require.Equal(t, 1, guest.optCalls)
		require.Equal(t, 1, guest.unfreezeCalls)
		require.Equal(t, 1, cloneCalls)
		require.Equal(t, vmPaused, server.currentState())
	})
	t.Run("unconfirmed_thaw_aborts_capture_before_pause_vm", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-dead-thaw", fastletapi.SnapshotKindCheckpoint, 10<<30, nil, errors.New("guest helper exited"))
		require.Error(t, err)
		require.Contains(t, err.Error(), "thaw unconfirmed")
		require.Equal(t, 1, guest.optCalls)
		require.Equal(t, 3, guest.unfreezeCalls)
		require.Zero(t, cloneCalls)
		require.Equal(t, vmRunning, server.currentState(), "capture must abort before PauseVM when thaw cannot be confirmed")
	})
	t.Run("template_never_runs_optimize", func(t *testing.T) {
		_, guest, cloneCalls, err := runCapture(t, "sb-cap-tpl", fastletapi.SnapshotKindTemplate, 10<<30, nil, nil)
		require.NoError(t, err)
		require.Zero(t, guest.optCalls)
		require.Zero(t, guest.unfreezeCalls)
		require.Equal(t, 1, cloneCalls)
	})
	t.Run("insufficient_storage_rejects_before_optimize", func(t *testing.T) {
		server, guest, cloneCalls, err := runCapture(t, "sb-cap-nospace", fastletapi.SnapshotKindCheckpoint, 1024, nil, nil)
		require.Error(t, err)
		require.Zero(t, guest.optCalls)
		require.Zero(t, guest.unfreezeCalls)
		require.Zero(t, cloneCalls)
		require.Equal(t, vmRunning, server.currentState())
	})
}

func TestPauseOptimizeDefaultResolveGuestUsesGuestRPCTimeout(t *testing.T) {
	sock := filepath.Join(shortSocketTempDir(t, "fc-*"), "fc-api.sock")
	ln, err := net.Listen("unix", sock)
	require.NoError(t, err)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/vm/config" {
				_, _ = w.Write([]byte(`{"vsock":{"uds_path":"/run/vsock.sock"}}`))
				return
			}
			http.NotFound(w, r)
		}),
		ReadHeaderTimeout: time.Second,
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	client := NewClient(sock)
	defer client.Close()
	gc := &artifacts.VMGuestControl{Port: 1234}

	eng := NewVMMEngine(VMMEngineConfig{Config: runtimecatalog.FirecrackerConfig{StateRoot: t.TempDir()}})
	caller, err := eng.pauseOptimizeOps().resolveGuest(t.Context(), 4242, gc, client)
	require.NoError(t, err)
	gcClient, ok := caller.(guestcontrol.Client)
	require.True(t, ok)
	require.Equal(t, pauseOptimizeGuestRPCTimeout, gcClient.Timeout, "default resolveGuest must not truncate to resolveCaptureGuestByPID's 2s timeout")

	customTimeout := 3200 * time.Millisecond
	engCustom := NewVMMEngine(VMMEngineConfig{
		Config:             runtimecatalog.FirecrackerConfig{StateRoot: t.TempDir()},
		PauseOptimizeHooks: &pauseOptimizeHooks{guestRPCTimeout: customTimeout},
	})
	caller, err = engCustom.pauseOptimizeOps().resolveGuest(t.Context(), 4242, gc, client)
	require.NoError(t, err)
	gcClient, ok = caller.(guestcontrol.Client)
	require.True(t, ok)
	require.Equal(t, customTimeout, gcClient.Timeout)
}

func TestPauseOptimizeSanitizesUntrustedGuestStepsAndBucketsCoverTail(t *testing.T) {
	malicious := make([]guestcontrol.OptimizeStepResult, 0, 64)
	for i := range 50 {
		malicious = append(malicious, guestcontrol.OptimizeStepResult{
			Step:       fmt.Sprintf("evil_step_%d", i),
			Outcome:    fmt.Sprintf("evil_outcome_%d", i),
			DurationMs: 10,
		})
	}
	malicious = append(malicious,
		guestcontrol.OptimizeStepResult{Step: guestcontrol.OptimizeStepFreezeWorkloads, Outcome: "forged_outcome", DurationMs: -5},
		guestcontrol.OptimizeStepResult{Step: guestcontrol.OptimizeStepFreezeWorkloads, Outcome: guestcontrol.OptimizeOutcomeOK, DurationMs: 99},
		guestcontrol.OptimizeStepResult{Step: guestcontrol.OptimizeStepDropCaches, Outcome: guestcontrol.OptimizeOutcomeOK, DurationMs: 42},
	)

	sanitized := sanitizeOptimizeSteps(malicious)
	require.Len(t, sanitized, 2, "unknown steps and duplicate steps must be dropped")
	require.Equal(t, guestcontrol.OptimizeStepFreezeWorkloads, sanitized[0].Step)
	require.Equal(t, pauseOptimizeLabelOther, sanitized[0].Outcome)
	require.Equal(t, int64(0), sanitized[0].DurationMs)
	require.Equal(t, guestcontrol.OptimizeStepDropCaches, sanitized[1].Step)
	require.Equal(t, guestcontrol.OptimizeOutcomeOK, sanitized[1].Outcome)

	require.Equal(t, "/sys/fs/cgroup/fsb-workload", sanitizeFrozenCgroup("/sys/fs/cgroup/fsb-workload"))
	require.Equal(t, "", sanitizeFrozenCgroup(""))
	require.Equal(t, pauseOptimizeLabelOther, sanitizeFrozenCgroup("/sys/fs/cgroup/attacker-random-uuid"))

	// Record sanitized steps and verify Prometheus registry rejects attacker labels
	// and pauseOptimizeDurationSeconds finite buckets cover > 7.25s tail latency.
	recordPauseOptimizeStepMetrics(sanitized, true)
	pauseOptimizeDurationSeconds.WithLabelValues("total").Observe(7.5)

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var maxFiniteBucket float64
	for _, mf := range families {
		switch mf.GetName() {
		case "fast_sandbox_pause_optimize_step_duration_seconds":
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					require.NotContains(t, lp.GetValue(), "evil_")
					require.NotEqual(t, "forged_outcome", lp.GetValue())
				}
			}
		case "fast_sandbox_pause_optimize_duration_seconds":
			for _, m := range mf.GetMetric() {
				for _, b := range m.GetHistogram().GetBucket() {
					if ub := b.GetUpperBound(); ub < 1e9 && ub > maxFiniteBucket {
						maxFiniteBucket = ub
					}
				}
			}
		}
	}
	require.GreaterOrEqual(t, maxFiniteBucket, 10.0, "duration histogram must cover ~6s total and ~7.25s thaw lease tail")
}

func TestPauseOptimizeCorrelatesOperationIDAcrossOptimizeAndUnfreeze(t *testing.T) {
	guest := &fakePauseOptimizeGuest{
		optErr: context.DeadlineExceeded,
	}
	e, server, state := newPauseOptimizeTestEngine(t, &BalloonConfigResponse{FreePageReporting: true}, &pauseOptimizeHooks{
		readVMMRSS: func(int) (uint64, error) { return 512 << 20, nil },
		resolveGuest: func(context.Context, int, *artifacts.VMGuestControl, *Client) (pauseOptimizeGuestCaller, error) {
			return guest, nil
		},
	})
	got, _, err := e.maybeOptimizeBeforePause(t.Context(), "sb-opid", state, state.PID, server.socket, false)
	require.NoError(t, err)
	require.Equal(t, pauseOptimizeOutcomeGuestError, got)
	require.Equal(t, 1, guest.optCalls)
	require.Equal(t, 1, guest.unfreezeCalls)
	require.NotEmpty(t, guest.lastOptOpID)
	require.Equal(t, guest.lastOptOpID, guest.lastUnfreezeOpID, "unfreeze_workloads must carry the same OperationID as optimize_pause")
}

func TestRecoverPublishingTasksPreservesOptimizeOption(t *testing.T) {
	stateRoot := t.TempDir()
	podUID := "pod-opt-recover"
	store := NewArtifactStore(ArtifactStoreConfig{
		Config: runtimecatalog.FirecrackerConfig{StateRoot: stateRoot},
		PodUID: podUID,
	})

	writeNativeTask := func(snapshotID string, opt *bool) {
		t.Helper()
		staging := filepath.Join(stateRoot, snapshotStagingDir, podUID, snapshotID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), []byte(`{"version":1}`), 0o600))
		require.NoError(t, writePublishTaskAtomic(staging, persistedPublishTask{
			Provider:       ArtifactProviderNative,
			Identity:       fastletapi.SnapshotIdentity{SnapshotUID: "uid-" + snapshotID, Sandbox: testIdentity("sb-" + snapshotID)},
			SnapshotID:     snapshotID,
			Kind:           fastletapi.SnapshotKindCheckpoint,
			Mode:           fastletapi.SnapshotModeFull,
			Optimize:       opt,
			ProducerPodUID: podUID,
			ManifestRef:    "s3://bucket/" + snapshotID + "/manifest.json",
			ArtifactDigest: "sha256:" + snapshotID,
		}))
	}

	writeNativeTask("snap-opt-true", boolPtr(true))
	writeNativeTask("snap-opt-false", boolPtr(false))
	writeNativeTask("snap-opt-legacy", nil)

	// Also cover the OCI recovery path (NonLocal PublishedRemotely checkpoint).
	ociSB := testIdentity("sb-oci-opt")
	ociStaging := filepath.Join(stateRoot, snapshotStagingDir, podUID, "snap-oci-opt-true")
	require.NoError(t, os.MkdirAll(ociStaging, 0o700))
	require.NoError(t, writePublishTaskAtomic(ociStaging, persistedPublishTask{
		Identity:          fastletapi.SnapshotIdentity{SnapshotUID: "uid-snap-oci-opt-true", Sandbox: ociSB},
		SnapshotID:        "snap-oci-opt-true",
		Kind:              fastletapi.SnapshotKindCheckpoint,
		Mode:              fastletapi.SnapshotModeFull,
		Optimize:          boolPtr(true),
		ProducerPodUID:    podUID,
		ManifestRef:       "oci://registry.example/ckpt@sha256:abc",
		ArtifactDigest:    "sha256:abc",
		NonLocal:          true,
		PublishedRemotely: true,
	}))

	recovered, err := store.RecoverPublishingTasks(t.Context())
	require.NoError(t, err)
	byID := make(map[string]*bool, len(recovered))
	for _, task := range recovered {
		byID[task.SnapshotID] = task.Optimize
	}
	require.Contains(t, byID, "snap-opt-true")
	require.NotNil(t, byID["snap-opt-true"])
	require.True(t, *byID["snap-opt-true"])

	require.Contains(t, byID, "snap-opt-false")
	require.NotNil(t, byID["snap-opt-false"])
	require.False(t, *byID["snap-opt-false"])

	require.Contains(t, byID, "snap-opt-legacy")
	require.Nil(t, byID["snap-opt-legacy"])

	require.Contains(t, byID, "snap-oci-opt-true")
	require.NotNil(t, byID["snap-oci-opt-true"])
	require.True(t, *byID["snap-oci-opt-true"])
}
