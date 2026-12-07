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

func TestConfigFromEnvDisabledByDefault(t *testing.T) {
	t.Setenv(EnvEnabled, "")
	cfg, err := ConfigFromEnv()
	require.NoError(t, err)
	require.False(t, cfg.Enabled)

	t.Setenv(EnvEnabled, "true")
	t.Setenv(EnvSoftWatermark, "0.78")
	t.Setenv(EnvTargetWatermark, "0.70")
	cfg, err = ConfigFromEnv()
	require.NoError(t, err)
	require.True(t, cfg.Enabled)
	require.InDelta(t, 0.78, cfg.SoftWatermark, 1e-9)
	require.InDelta(t, 0.70, cfg.TargetWatermark, 1e-9)

	t.Setenv(EnvTargetWatermark, "0.80")
	_, err = ConfigFromEnv()
	require.Error(t, err)

	for _, bad := range []string{"NaN", "Inf", "-Inf"} {
		t.Setenv(EnvSoftWatermark, "0.78")
		t.Setenv(EnvTargetWatermark, bad)
		_, err = ConfigFromEnv()
		require.Error(t, err)

		t.Setenv(EnvSoftWatermark, bad)
		t.Setenv(EnvTargetWatermark, "0.70")
		_, err = ConfigFromEnv()
		require.Error(t, err)
	}

	for _, mutate := range []func(*Config){
		func(c *Config) { c.SoftWatermark = math.NaN() },
		func(c *Config) { c.TargetWatermark = math.NaN() },
		func(c *Config) { c.SoftWatermark = math.Inf(1) },
		func(c *Config) { c.IdleCPUThreshold = math.NaN() },
		func(c *Config) { c.ActiveCPUThreshold = math.NaN() },
		func(c *Config) { c.BalloonInflateRatio = math.NaN() },
	} {
		invalid := DefaultConfig()
		mutate(&invalid)
		require.Error(t, invalid.Validate())
	}
}

func TestReclaimerBelowWatermarkAndDeletedSandboxNoSideEffects(t *testing.T) {
	h := newTestHarness(t, 700, 1000)
	h.addSandbox("sb-1", 2048, 1500, 128)

	h.stepAfter(0)
	h.stepAfter(5 * time.Second)
	require.Zero(t, h.leaves.cpuReads, "below soft watermark with no inflated VMs must perform zero leaf reads")
	require.Empty(t, h.balloon.updateCalls)
	require.Empty(t, h.leaves.reclaimCalls)

	// Late asynchronous fastlet-proxy events for deleted or untracked sandboxes
	// must never revive zombie entries in r.sandboxes.
	h.rec.ForgetSandbox("sb-gone")
	h.rec.MarkActive("sb-gone", "fastlet_proxy")
	h.rec.MarkActive("sb-never-tracked", "fastlet_proxy")
	h.rec.mu.Lock()
	require.Empty(t, h.rec.sandboxes)
	h.rec.mu.Unlock()
}

func TestReclaimerIterativeInflationWakeAndHysteresis(t *testing.T) {
	h := newTestHarness(t, 760, 1000)
	h.addSandbox("sb-idle", 4096, 3000, 300)

	// Tick 1: baseline CPU; Tick 2 (+2s, <2%): elapsed 2s < 3s.
	h.stepAfter(0)
	h.addCPU("sb-idle", 5_000)
	h.stepAfter(2 * time.Second)
	require.Empty(t, h.balloon.updateCalls["sb-idle"])

	// Tick 3 (+2s, idle 4s >= 3s): activates 2s stats (waits for fresh sample) + 64 MiB memory.reclaim.
	h.addCPU("sb-idle", 5_000)
	h.stepAfter(2 * time.Second)
	require.Empty(t, h.balloon.updateCalls["sb-idle"])
	require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-idle"])
	require.Equal(t, []uint64{64 * mibBytes}, h.leaves.reclaimCalls["sb-idle"])

	// Tick 4: fresh stats ready -> first inflation step (512 MiB).
	// Tick 5 (+2s) waits for post-inflate stats phase refresh (2 * StatsActiveIntervalS);
	// Tick 6 (+2s, total +4s) converges iteratively to 1024 MiB.
	h.addCPU("sb-idle", 2_000)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{512}, h.balloon.updateCalls["sb-idle"])
	h.addCPU("sb-idle", 2_000)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{512}, h.balloon.updateCalls["sb-idle"])
	h.addCPU("sb-idle", 2_000)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{512, 1024}, h.balloon.updateCalls["sb-idle"])

	// Usage drops <= 0.72 -> exits reclaim mode and parks stats back to 65535s.
	h.agg.setUsage(710, 1000)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-idle"])

	// Outbound LLM wake-up below watermark (CPU > 10%) immediately deflates to 0.
	h.addCPU("sb-idle", 500_000)
	h.stepAfter(2 * time.Second)
	require.Eventually(t, func() bool {
		h.balloon.mu.Lock()
		defer h.balloon.mu.Unlock()
		calls := h.balloon.updateCalls["sb-idle"]
		return len(calls) == 3 && calls[2] == 0
	}, 2*time.Second, 10*time.Millisecond)
	h.rec.wakeWG.Wait()
}

func TestReclaimerWaitsForFreshStatsAndAvoidsInFlightDoubleCount(t *testing.T) {
	h := newTestHarness(t, 850, 1000)
	h.balloon.asyncMode = true
	// Pre-populate non-zero cached stats to verify 65535->2 does not inflate on stale data.
	h.addSandbox("sb-async", 2048, 1000, 0)

	h.activateStats()
	require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-async"])
	require.Empty(t, h.balloon.updateCalls["sb-async"])

	// < 2s after activation: still waits; at 2s: 1000 MiB avail -> headroom 744 -> 65% = 483 MiB.
	h.stepAfter(1 * time.Second)
	require.Empty(t, h.balloon.updateCalls["sb-async"])
	h.stepAfter(1 * time.Second)
	require.Equal(t, []int{483}, h.balloon.updateCalls["sb-async"])

	// Wait full 2*StatsActiveIntervalS (4s) after UpdateBalloon even once actual_mib converges.
	h.balloon.converge("sb-async", 200)
	h.stepAfter(2 * time.Second)
	require.Equal(t, []int{483}, h.balloon.updateCalls["sb-async"])
	h.balloon.converge("sb-async", 483)
	h.stepAfter(1 * time.Second)
	require.Equal(t, []int{483}, h.balloon.updateCalls["sb-async"])

	// At 4s with actual_mib == 483 (avail 517): headroom 261 -> step 169 -> target 652 MiB.
	h.stepAfter(1 * time.Second)
	require.Equal(t, []int{483, 652}, h.balloon.updateCalls["sb-async"])
}

func TestReclaimerBeginSnapshot(t *testing.T) {
	t.Run("deflates_and_fences", func(t *testing.T) {
		h := newTestHarness(t, 820, 1000)
		h.addSandbox("sb-snap", 2048, 1500, 256)
		h.inflateOnce()
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-snap"])

		release, err := h.rec.BeginSnapshot(context.Background(), "sb-snap")
		require.NoError(t, err)
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-snap"])
		require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-snap"])

		h.stepAfter(4 * time.Second)
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-snap"])
		release()
	})

	t.Run("probes_after_restart_recovery", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000)
		// Also verifies parking a legacy active interval (5s) after config change to 2s.
		h.seedBalloon("sb-rec", 512, 5, 1024)
		release, err := h.rec.BeginSnapshot(context.Background(), "sb-rec")
		require.NoError(t, err)
		defer release()

		require.Equal(t, []int{0}, h.balloon.updateCalls["sb-rec"])
		require.Equal(t, []int{65535}, h.balloon.intervalCalls["sb-rec"])
		h.assertDeflatedParked("sb-rec")
	})

	t.Run("deflate_wait_timeout", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000, func(cfg *Config, h *reclaimHarness) {
			cfg.SnapshotDeflateTimeout = 40 * time.Millisecond
			h.balloon.asyncMode = true
		})
		h.seedBalloon("sb-slow", 256, 2, 1024)
		err := h.rec.deflateForSnapshot(context.Background(), &sandboxEntry{uid: "sb-slow"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "timed out")
	})

	t.Run("waits_for_in_flight_async_deflate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(_ *Config, h *reclaimHarness) {
			h.balloon.asyncMode = true
		})
		h.addSandbox("sb-async-snap", 2048, 1500, 0)
		h.inflateOnce()
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-async-snap"])
		h.balloon.converge("sb-async-snap", 512)

		// Wake sends PATCH /balloon 0 and parks stats=65535 while guest actual_mib
		// is still converging from 512 -> 0.
		h.rec.MarkActive("sb-async-snap", "fastlet_proxy")
		h.rec.wakeWG.Wait()
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-async-snap"])
		require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-async-snap"])
		require.Zero(t, h.entryView("sb-async-snap").inflatedMiB)

		h.balloon.mu.Lock()
		statsBefore := h.balloon.statsCalls["sb-async-snap"]
		h.balloon.mu.Unlock()

		snapDone := make(chan struct{})
		var release func()
		var snapErr error
		go func() {
			release, snapErr = h.rec.BeginSnapshot(context.Background(), "sb-async-snap")
			close(snapDone)
		}()

		require.Eventually(t, func() bool {
			h.balloon.mu.Lock()
			defer h.balloon.mu.Unlock()
			return h.balloon.statsCalls["sb-async-snap"] > statsBefore
		}, time.Second, 5*time.Millisecond)
		select {
		case <-snapDone:
			t.Fatal("BeginSnapshot returned before in-flight async deflation converged")
		default:
		}

		h.balloon.converge("sb-async-snap", 0)
		<-snapDone
		require.NoError(t, snapErr)
		release()
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-async-snap"])

		// Once actual_mib == 0 is confirmed, a subsequent snapshot skips stats polling.
		h.balloon.mu.Lock()
		statsAfterFirst := h.balloon.statsCalls["sb-async-snap"]
		h.balloon.mu.Unlock()
		release2, err := h.rec.BeginSnapshot(context.Background(), "sb-async-snap")
		require.NoError(t, err)
		release2()
		h.balloon.mu.Lock()
		require.Equal(t, statsAfterFirst, h.balloon.statsCalls["sb-async-snap"])
		h.balloon.mu.Unlock()
	})

	t.Run("probes_after_restart_in_flight_deflate", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000, func(_ *Config, h *reclaimHarness) {
			h.balloon.asyncMode = true
		})
		// Simulate Fastlet restart after PATCH /balloon 0 while guest actual_mib is still 256.
		h.seedBalloon("sb-rec-inflight", 0, 65535, 1024)
		h.balloon.converge("sb-rec-inflight", 256)

		snapDone := make(chan struct{})
		var release func()
		var snapErr error
		go func() {
			release, snapErr = h.rec.BeginSnapshot(context.Background(), "sb-rec-inflight")
			close(snapDone)
		}()

		require.Eventually(t, func() bool {
			h.balloon.mu.Lock()
			defer h.balloon.mu.Unlock()
			return h.balloon.statsCalls["sb-rec-inflight"] > 0
		}, time.Second, 5*time.Millisecond)
		h.balloon.converge("sb-rec-inflight", 0)
		<-snapDone
		require.NoError(t, snapErr)
		release()
		require.Empty(t, h.balloon.updateCalls["sb-rec-inflight"])
		h.assertDeflatedParked("sb-rec-inflight")
	})
}

func TestReclaimerFallbacksAndGuestOOM(t *testing.T) {
	t.Run("legacy_zero_stats_template", func(t *testing.T) {
		h := newTestHarness(t, 800, 1000)
		h.addSandbox("sb-old", 2048, 0, 256)
		h.balloon.configs["sb-old"] = runtimecontract.BalloonConfig{
			AmountMiB: 0, DeflateOnOOM: true, StatsPollingIntervalS: 0, FreePageReporting: true,
		}
		h.activateStats()
		require.Empty(t, h.balloon.updateCalls["sb-old"])
		require.Empty(t, h.balloon.intervalCalls["sb-old"])
		require.Equal(t, []uint64{64 * mibBytes}, h.leaves.reclaimCalls["sb-old"])
	})

	t.Run("guest_oom_cooldown_and_deflate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-oom", 2048, 1500, 0)
		h.inflateOnce()
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-oom"])

		h.setGuestOOM("sb-oom", 2)
		h.stepN(2, 2*time.Second)
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-oom"])
		require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-oom"])
		require.True(t, h.entryView("sb-oom").cooldownUntil.After(h.currentTime().Add(50*time.Second)))
	})
}

func TestRunActivityWatcher(t *testing.T) {
	t.Run("stops_on_404", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000)
		notFoundErr := errors.New("404")
		calls := 0
		h.rec.RunActivityWatcher(
			context.Background(),
			func(_ context.Context, _ func(string) error) error {
				calls++
				return notFoundErr
			},
			func(err error) bool { return errors.Is(err, notFoundErr) },
		)
		require.Equal(t, 1, calls)
	})

	t.Run("resets_backoff_after_event", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000)
		h.rec.activityRetryMin = 50 * time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var timestamps []time.Time
		attempt := 0
		h.rec.RunActivityWatcher(
			ctx,
			func(_ context.Context, onSandbox func(string) error) error {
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
			},
			nil,
		)
		require.Len(t, timestamps, 3)
		// First retry waits ~50ms (doubling next backoff to 100ms); after event on
		// attempt 2, backoff resets back to ~50ms rather than 100ms.
		require.Less(t, timestamps[2].Sub(timestamps[1]), 90*time.Millisecond)
	})
}

func TestReclaimerReconcileRecovered(t *testing.T) {
	h := newTestHarness(t, 500, 1000)
	h.seedBalloon("sb-proxy", 512, 65535, 1024)
	h.seedBalloon("sb-cpu", 512, 2, 1024)
	h.seedBalloon("sb-clean", 0, 65535, 1500)
	h.leaves.cpuUsec["sb-proxy"], h.leaves.cpuUsec["sb-cpu"] = 1_000, 1_000

	h.rec.ReconcileRecovered(context.Background(), []string{"sb-proxy", "sb-cpu", "sb-clean"})
	require.Equal(t, 512, h.entryView("sb-proxy").inflatedMiB)
	require.Equal(t, 512, h.entryView("sb-cpu").inflatedMiB)
	require.False(t, h.entryView("sb-clean").exists)

	// Below-watermark MarkActive immediately deflates the recovered VM.
	h.rec.MarkActive("sb-proxy", "fastlet_proxy")
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-proxy")
	require.Equal(t, []int{0}, h.balloon.updateCalls["sb-proxy"])

	// Above watermark before entering lister (infra-pending): entry is preserved and CPU rebound deflates.
	h.agg.setUsage(850, 1000)
	h.stepAfter(2 * time.Second)
	require.True(t, h.entryView("sb-cpu").exists)
	h.agg.setUsage(500, 1000)
	h.addCPU("sb-cpu", 500_000)
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-cpu")
	require.Equal(t, []int{65535}, h.balloon.intervalCalls["sb-cpu"])
	require.Equal(t, []int{0}, h.balloon.updateCalls["sb-cpu"])
}
