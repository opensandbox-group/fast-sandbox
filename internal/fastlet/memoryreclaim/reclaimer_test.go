package memoryreclaim

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestConfigFromEnv(t *testing.T) {
	t.Setenv(EnvEnabled, "")
	cfg, err := ConfigFromEnv()
	require.NoError(t, err)
	require.False(t, cfg.Enabled)

	t.Setenv(EnvEnabled, "false")
	cfg, err = ConfigFromEnv()
	require.NoError(t, err)
	require.False(t, cfg.Enabled)

	t.Setenv(EnvEnabled, "true")
	cfg, err = ConfigFromEnv()
	require.NoError(t, err)
	require.True(t, cfg.Enabled)
	require.Equal(t, DefaultConfig().SoftWatermark, cfg.SoftWatermark)
	require.Equal(t, DefaultConfig().TargetWatermark, cfg.TargetWatermark)

	t.Setenv(EnvEnabled, "not-a-bool")
	_, err = ConfigFromEnv()
	require.Error(t, err)

	invalid := DefaultConfig()
	invalid.SoftWatermark = math.NaN()
	require.Error(t, invalid.Validate())
}

func TestConfigWithObserverLowWatermark(t *testing.T) {
	base := DefaultConfig()

	cases := []struct {
		name       string
		low        float64
		wantSoft   float64
		wantTarget float64
	}{
		{name: "default observer low watermark", low: 0.80, wantSoft: 0.75, wantTarget: 0.72},
		{name: "higher observer low watermark", low: 0.90, wantSoft: 0.85, wantTarget: 0.82},
		{name: "mid observer low watermark", low: 0.50, wantSoft: 0.45, wantTarget: 0.42},
		{name: "low observer watermark scales proportionally", low: 0.08, wantSoft: 0.072, wantTarget: 0.0648},
		{name: "very low observer watermark stays valid", low: 0.01, wantSoft: 0.009, wantTarget: 0.0081},
		{name: "zero falls back to defaults", low: 0, wantSoft: base.SoftWatermark, wantTarget: base.TargetWatermark},
		{name: "one falls back to defaults", low: 1, wantSoft: base.SoftWatermark, wantTarget: base.TargetWatermark},
		{name: "negative falls back to defaults", low: -0.2, wantSoft: base.SoftWatermark, wantTarget: base.TargetWatermark},
		{name: "NaN falls back to defaults", low: math.NaN(), wantSoft: base.SoftWatermark, wantTarget: base.TargetWatermark},
		{name: "Inf falls back to defaults", low: math.Inf(1), wantSoft: base.SoftWatermark, wantTarget: base.TargetWatermark},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			derived := base.WithObserverLowWatermark(tc.low)
			require.NoError(t, derived.Validate())
			require.InDelta(t, tc.wantSoft, derived.SoftWatermark, 1e-9)
			require.InDelta(t, tc.wantTarget, derived.TargetWatermark, 1e-9)
			if tc.low > 0 && tc.low < 1 && !math.IsNaN(tc.low) && !math.IsInf(tc.low, 0) {
				require.Less(t, derived.SoftWatermark, tc.low)
				require.Less(t, derived.TargetWatermark, derived.SoftWatermark)
			}
		})
	}
}

func TestReclaimerCoreLifecycleAndHysteresis(t *testing.T) {
	// Below watermark: zero leaf reads and no zombie entries on untracked activity.
	h := newTestHarness(t, 700, 1000)
	h.addSandbox("sb-idle", 4096, 3000, 300)
	h.stepAfter(0)
	h.stepAfter(5 * time.Second)
	require.Zero(t, h.leaves.cpuReads)
	h.rec.ForgetSandbox("sb-gone")
	h.rec.MarkActive("sb-gone", "fastlet_proxy")
	h.rec.mu.Lock()
	require.Empty(t, h.rec.sandboxes)
	h.rec.mu.Unlock()

	// Cross soft watermark (0.76): idle 4s >= 3s activates 2s stats + 64 MiB memory.reclaim.
	h.agg.setUsage(760, 1000)
	h.stepAfter(0)
	h.addCPU("sb-idle", 5_000)
	h.stepAfter(2 * time.Second)
	require.Empty(t, h.balloon.updateCalls["sb-idle"])
	h.addCPU("sb-idle", 5_000)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-idle"])
	require.Equal(t, []uint64{64 * mibBytes}, h.leaves.reclaimCalls["sb-idle"])

	// Tick 4 inflates 512 MiB; Tick 5 waits 2*StatsActiveIntervalS; Tick 6 converges to 1024 MiB.
	for _, want := range [][]int{{512}, {512}, {512, 1024}} {
		h.addCPU("sb-idle", 2_000)
		h.stepAfter(2 * time.Second)
		require.Equal(t, want, h.balloon.updateCalls["sb-idle"])
	}

	// Usage <= 0.72 exits reclaim mode and parks stats; CPU rebound > 10% deflates below watermark.
	h.agg.setUsage(710, 1000)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-idle"])
	h.addCPU("sb-idle", 500_000)
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	require.Equal(t, []int{512, 1024, 0}, h.balloon.updateCalls["sb-idle"])
}

func TestReclaimerAsyncStatsWaitAvoidsDoubleCount(t *testing.T) {
	h := newTestHarness(t, 850, 1000, func(_ *Config, h *reclaimHarness) { h.balloon.asyncMode = true })
	h.addSandbox("sb-async", 2048, 1000, 0)

	h.activateStats()
	h.stepAfter(1 * time.Second)
	require.Empty(t, h.balloon.updateCalls["sb-async"])
	h.stepAfter(1 * time.Second)
	require.Equal(t, []int{483}, h.balloon.updateCalls["sb-async"])

	// Must wait full 2*StatsActiveIntervalS (4s) after UpdateBalloon before computing step 2.
	h.balloon.converge("sb-async", 483)
	h.stepAfter(3 * time.Second)
	require.Equal(t, []int{483}, h.balloon.updateCalls["sb-async"])
	h.stepAfter(1 * time.Second)
	require.Equal(t, []int{483, 652}, h.balloon.updateCalls["sb-async"])
}

func TestReclaimerBeginSnapshot(t *testing.T) {
	t.Run("deflates_fences_and_waits_for_async_convergence", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(_ *Config, h *reclaimHarness) { h.balloon.asyncMode = true })
		h.addSandbox("sb-snap", 2048, 1500, 0)
		h.inflateOnce()
		h.balloon.converge("sb-snap", 512)

		// Wake issues async deflate while guest actual_mib is still 512.
		h.rec.MarkActive("sb-snap", "fastlet_proxy")
		h.rec.wakeWG.Wait()
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-snap"])

		done := make(chan error, 1)
		var release func()
		go func() {
			var err error
			release, err = h.rec.BeginSnapshot(context.Background(), "sb-snap")
			done <- err
		}()
		require.Eventually(t, func() bool {
			h.balloon.mu.Lock()
			defer h.balloon.mu.Unlock()
			return h.balloon.statsCalls["sb-snap"] > 1
		}, time.Second, 5*time.Millisecond)
		h.balloon.converge("sb-snap", 0)
		require.NoError(t, <-done)
		h.stepAfter(4 * time.Second)
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-snap"])
		release()
	})

	t.Run("probes_untracked_and_handles_timeout", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000, func(cfg *Config, _ *reclaimHarness) {
			cfg.SnapshotDeflateTimeout = 40 * time.Millisecond
		})
		h.seedBalloon("sb-rec", 512, 5, 1024)
		release, err := h.rec.BeginSnapshot(context.Background(), "sb-rec")
		require.NoError(t, err)
		release()
		h.assertDeflatedParked("sb-rec")

		h.balloon.asyncMode = true
		h.seedBalloon("sb-slow", 256, 2, 1024)
		release, err = h.rec.BeginSnapshot(context.Background(), "sb-slow")
		require.ErrorContains(t, err, "timed out")
		release()
	})

	t.Run("fails_closed_on_probe_and_park_errors", func(t *testing.T) {
		h := newTestHarness(t, 820, 1000)
		h.seedBalloon("sb-probe", 512, 2, 1024)
		h.balloon.configErr["sb-probe"] = context.DeadlineExceeded
		release, err := h.rec.BeginSnapshot(context.Background(), "sb-probe")
		require.ErrorContains(t, err, "probe balloon config")
		release()

		h.addSandbox("sb-park", 2048, 1500, 0)
		h.inflateOnce()
		h.balloon.intervalErr["sb-park"] = context.DeadlineExceeded
		release, err = h.rec.BeginSnapshot(context.Background(), "sb-park")
		require.ErrorContains(t, err, "park balloon stats interval")
		release()
	})

	t.Run("waits_after_recovered_target_zero_and_activate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(cfg *Config, h *reclaimHarness) {
			cfg.SnapshotDeflateTimeout = 500 * time.Millisecond
			h.balloon.asyncMode = true
		})
		// Simulate pre-restart wake that PATCHed target=0 while guest actual_mib is still 512.
		h.addSandbox("sb-rec-deflate", 2048, 1500, 0)
		h.balloon.converge("sb-rec-deflate", 512)
		h.balloon.configs["sb-rec-deflate"] = runtimecontract.BalloonConfig{
			AmountMiB: 0, DeflateOnOOM: true, StatsPollingIntervalS: 65535, FreePageReporting: true,
		}

		h.rec.ReconcileRecovered(context.Background(), []string{"sb-rec-deflate"})
		h.activateStats() // marks balloonChecked=true via GET /balloon without reading GetBalloonStats

		done := make(chan error, 1)
		var release func()
		go func() {
			var err error
			release, err = h.rec.BeginSnapshot(context.Background(), "sb-rec-deflate")
			done <- err
		}()
		require.Eventually(t, func() bool {
			h.balloon.mu.Lock()
			defer h.balloon.mu.Unlock()
			return h.balloon.statsCalls["sb-rec-deflate"] > 0
		}, time.Second, 5*time.Millisecond)
		h.balloon.converge("sb-rec-deflate", 0)
		require.NoError(t, <-done)
		release()
		h.assertDeflatedParked("sb-rec-deflate")
	})
}

func TestReclaimerFallbacksAndGuestOOM(t *testing.T) {
	h := newTestHarness(t, 850, 1000)
	h.addSandbox("sb-old", 2048, 0, 256)
	h.balloon.configs["sb-old"] = runtimecontract.BalloonConfig{DeflateOnOOM: true, FreePageReporting: true}
	h.addSandbox("sb-oom", 2048, 1500, 0)
	h.addSandbox("sb-deflate-oom", 2048, 1500, 0)

	h.inflateOnce()
	require.Empty(t, h.balloon.updateCalls["sb-old"])
	require.Equal(t, []uint64{64 * mibBytes, 64 * mibBytes}, h.leaves.reclaimCalls["sb-old"])
	require.Equal(t, []int{512}, h.balloon.updateCalls["sb-oom"])
	require.Equal(t, []int{512}, h.balloon.updateCalls["sb-deflate-oom"])

	// Guest oom_kill aborts immediately; partial convergence (0 -> 256 < 512) defers once
	// without false positive, then a subsequent drop/stall (< target_mib) triggers deflate_on_oom abort.
	h.setGuestOOM("sb-oom", 2)
	h.balloon.converge("sb-deflate-oom", 256)
	h.stepN(2, 2*time.Second)
	require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-oom"])
	require.Equal(t, []int{512}, h.balloon.updateCalls["sb-deflate-oom"])

	h.balloon.converge("sb-deflate-oom", 128)
	h.stepN(2, 2*time.Second)
	for _, id := range []string{"sb-oom", "sb-deflate-oom"} {
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls[id])
		require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls[id])
		require.True(t, h.entryView(id).cooldownUntil.After(h.currentTime().Add(45*time.Second)))
	}
}

func TestRunActivityWatcher(t *testing.T) {
	h := newTestHarness(t, 500, 1000)
	notFoundErr := errors.New("404")
	calls := 0
	h.rec.RunActivityWatcher(
		context.Background(),
		func(_ context.Context, _ func(string) error) error { calls++; return notFoundErr },
		func(err error) bool { return errors.Is(err, notFoundErr) },
	)
	require.Equal(t, 1, calls)

	h.rec.activityRetryMin = 40 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var timestamps []time.Time
	attempt := 0
	h.rec.RunActivityWatcher(ctx, func(_ context.Context, onSandbox func(string) error) error {
		attempt++
		timestamps = append(timestamps, time.Now())
		switch attempt {
		case 1:
			return errors.New("eof 1")
		case 2:
			_ = onSandbox("sb-1")
			return errors.New("eof 2")
		default:
			cancel()
			return context.Canceled
		}
	}, nil)
	require.Len(t, timestamps, 3)
	require.Less(t, timestamps[2].Sub(timestamps[1]), 80*time.Millisecond)
}

func TestReclaimerReconcileRecovered(t *testing.T) {
	h := newTestHarness(t, 500, 1000)
	h.seedBalloon("sb-both", 256, 2, 1024)
	h.seedBalloon("sb-clean", 0, 65535, 1500)
	h.seedBalloon("sb-retry-active", 512, 2, 1024)
	h.seedBalloon("sb-retry-step", 256, 2, 1024)
	h.balloon.configErr["sb-retry-active"] = context.DeadlineExceeded
	h.balloon.updateErr["sb-retry-step"] = context.DeadlineExceeded

	h.rec.ReconcileRecovered(context.Background(), []string{"sb-both", "sb-clean", "sb-retry-active", "sb-retry-step"})
	h.assertDeflatedParked("sb-both")
	require.Empty(t, h.balloon.updateCalls["sb-clean"])
	h.rec.mu.Lock()
	require.Empty(t, h.rec.sandboxes)
	require.Len(t, h.rec.pendingRecoveryReset, 2)
	h.rec.mu.Unlock()

	delete(h.balloon.configErr, "sb-retry-active")
	h.rec.MarkActive("sb-retry-active", "fastlet_proxy")
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-retry-active")

	delete(h.balloon.updateErr, "sb-retry-step")
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-retry-step")
	h.rec.mu.Lock()
	require.Empty(t, h.rec.pendingRecoveryReset)
	h.rec.mu.Unlock()

	// ScheduleRecoveredReset synchronously queues the marker and resets under the shared cap.
	h.seedBalloon("sb-live-rec", 256, 2, 1024)
	h.balloon.configErr["sb-live-rec"] = context.DeadlineExceeded
	h.rec.ScheduleRecoveredReset("sb-live-rec")
	h.rec.wakeWG.Wait()
	h.rec.mu.Lock()
	_, queued := h.rec.pendingRecoveryReset["sb-live-rec"]
	h.rec.mu.Unlock()
	require.True(t, queued)
	delete(h.balloon.configErr, "sb-live-rec")
	h.rec.MarkActive("sb-live-rec", "fastlet_proxy")
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-live-rec")
}

func TestReclaimerTerminalBalloonErrors(t *testing.T) {
	cases := []struct {
		name            string
		setup           func(h *reclaimHarness)
		wantCgroupCalls int
	}{
		{
			name: "unsupported_on_get_config_falls_back_to_cgroup",
			setup: func(h *reclaimHarness) {
				h.addSandbox("sb-term", 2048, 1500, 128)
				h.balloon.configErr["sb-term"] = runtimecontract.ErrBalloonUnsupported
			},
			wantCgroupCalls: 1,
		},
		{
			name: "stats_disabled_on_interval_falls_back_to_cgroup",
			setup: func(h *reclaimHarness) {
				h.addSandbox("sb-term", 2048, 1500, 128)
				h.balloon.intervalErr["sb-term"] = runtimecontract.ErrBalloonStatsDisabled
			},
			wantCgroupCalls: 1,
		},
		{
			name: "sandbox_not_found_clears_inflated_state",
			setup: func(h *reclaimHarness) {
				h.addSandbox("sb-term", 2048, 1500, 0)
				h.inflateOnce()
				h.balloon.statsErr["sb-term"] = runtimecontract.ErrSandboxNotFound
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, 850, 1000)
			tc.setup(h)
			if tc.wantCgroupCalls > 0 {
				h.activateStats()
				require.Len(t, h.leaves.reclaimCalls["sb-term"], tc.wantCgroupCalls)
			} else {
				h.stepN(2, 2*time.Second)
			}
			v := h.entryView("sb-term")
			require.True(t, v.balloonUnsupported)
			require.Zero(t, v.inflatedMiB)
		})
	}
}
