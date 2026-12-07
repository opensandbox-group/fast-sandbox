package memoryreclaim

import (
	"context"
	"errors"
	"math"
	"sync"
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

	// Tick 3 (+2s, idle 4s >= 3s): activates 2s stats + 64 MiB memory.reclaim.
	h.addCPU("sb-idle", 5_000)
	h.stepAfter(2 * time.Second)
	require.Empty(t, h.balloon.updateCalls["sb-idle"])
	require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-idle"])
	require.Equal(t, []uint64{64 * mibBytes}, h.leaves.reclaimCalls["sb-idle"])

	// Tick 4: first inflation (512 MiB); Tick 5 waits 2*StatsActiveIntervalS; Tick 6 converges to 1024 MiB.
	for _, want := range [][]int{{512}, {512}, {512, 1024}} {
		h.addCPU("sb-idle", 2_000)
		h.stepAfter(2 * time.Second)
		require.Equal(t, want, h.balloon.updateCalls["sb-idle"])
	}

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
		require.ErrorContains(t, err, "timed out")
	})

	t.Run("waits_for_in_flight_async_deflate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(_ *Config, h *reclaimHarness) { h.balloon.asyncMode = true })
		h.addSandbox("sb-async-snap", 2048, 1500, 0)
		h.inflateOnce()
		h.balloon.converge("sb-async-snap", 512)

		h.rec.MarkActive("sb-async-snap", "fastlet_proxy")
		h.rec.wakeWG.Wait()
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-async-snap"])
		require.Zero(t, h.entryView("sb-async-snap").inflatedMiB)

		h.awaitSnapshotConverge("sb-async-snap")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-async-snap"])

		// Once actual_mib == 0 is confirmed, a subsequent snapshot skips stats polling.
		statsAfterFirst := h.balloon.statsCallCount("sb-async-snap")
		release2, err := h.rec.BeginSnapshot(context.Background(), "sb-async-snap")
		require.NoError(t, err)
		release2()
		require.Equal(t, statsAfterFirst, h.balloon.statsCallCount("sb-async-snap"))
	})

	t.Run("probes_after_restart_in_flight_deflate", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000, func(_ *Config, h *reclaimHarness) { h.balloon.asyncMode = true })
		h.seedBalloon("sb-rec-inflight", 0, 65535, 1024)
		h.balloon.converge("sb-rec-inflight", 256)

		h.awaitSnapshotConverge("sb-rec-inflight")
		require.Empty(t, h.balloon.updateCalls["sb-rec-inflight"])
		h.assertDeflatedParked("sb-rec-inflight")
	})

	t.Run("fails_closed_on_transient_probe_and_park_errors", func(t *testing.T) {
		h := newTestHarness(t, 820, 1000)
		h.seedBalloon("sb-probe-fail", 512, 2, 1024)
		h.balloon.configErr["sb-probe-fail"] = context.DeadlineExceeded
		release, err := h.rec.BeginSnapshot(context.Background(), "sb-probe-fail")
		require.ErrorContains(t, err, "probe balloon config")
		release()
		delete(h.balloon.configErr, "sb-probe-fail")
		release, err = h.rec.BeginSnapshot(context.Background(), "sb-probe-fail")
		require.NoError(t, err)
		release()
		h.assertDeflatedParked("sb-probe-fail")

		h.addSandbox("sb-park-fail", 2048, 1500, 0)
		h.inflateOnce()
		h.balloon.intervalErr["sb-park-fail"] = context.DeadlineExceeded
		release, err = h.rec.BeginSnapshot(context.Background(), "sb-park-fail")
		require.ErrorContains(t, err, "park balloon stats interval")
		release()
		delete(h.balloon.intervalErr, "sb-park-fail")
		release, err = h.rec.BeginSnapshot(context.Background(), "sb-park-fail")
		require.NoError(t, err)
		release()
		h.assertDeflatedParked("sb-park-fail")

		// Single transient deflate failure retries once and succeeds.
		h.seedBalloon("sb-deflate-retry", 512, 2, 1024)
		h.balloon.updateFailOnce["sb-deflate-retry"] = context.DeadlineExceeded
		release, err = h.rec.BeginSnapshot(context.Background(), "sb-deflate-retry")
		require.NoError(t, err)
		release()
		h.assertDeflatedParked("sb-deflate-retry")
	})

	t.Run("wait_deflate_clears_gone_sandbox", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000, func(_ *Config, h *reclaimHarness) { h.balloon.asyncMode = true })
		h.seedBalloon("sb-gone-wait", 256, 2, 1024)
		h.balloon.statsErr["sb-gone-wait"] = runtimecontract.ErrSandboxNotFound
		release, err := h.rec.BeginSnapshot(context.Background(), "sb-gone-wait")
		require.NoError(t, err)
		release()
		require.True(t, h.entryView("sb-gone-wait").balloonUnsupported)
		require.Zero(t, h.entryView("sb-gone-wait").inflatedMiB)
	})
}

func TestReclaimerFallbacksAndGuestOOM(t *testing.T) {
	t.Run("legacy_zero_stats_template", func(t *testing.T) {
		h := newTestHarness(t, 800, 1000)
		h.addSandbox("sb-old", 2048, 0, 256)
		h.balloon.configs["sb-old"] = runtimecontract.BalloonConfig{DeflateOnOOM: true, FreePageReporting: true}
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

	t.Run("gone_sandbox_on_stats_and_interval_clears_balloon", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandboxes([]string{"sb-gone-stats", "sb-gone-park"}, 2048, 1500, 0)
		h.inflateOnce()

		h.balloon.statsErr["sb-gone-stats"] = runtimecontract.ErrSandboxNotFound
		h.balloon.intervalErr["sb-gone-park"] = runtimecontract.ErrSandboxNotFound
		h.stepN(2, 2*time.Second)
		require.Zero(t, h.entryView("sb-gone-stats").inflatedMiB)
		require.True(t, h.entryView("sb-gone-stats").balloonUnsupported)

		h.agg.setUsage(600, 1000)
		h.stepAfter(2 * time.Second)
		require.Zero(t, h.entryView("sb-gone-park").inflatedMiB)
		require.True(t, h.entryView("sb-gone-park").balloonUnsupported)
	})
}

func TestRunActivityWatcher(t *testing.T) {
	t.Run("stops_on_404", func(t *testing.T) {
		h := newTestHarness(t, 500, 1000)
		notFoundErr := errors.New("404")
		calls := 0
		h.rec.RunActivityWatcher(
			context.Background(),
			func(_ context.Context, _ func(string) error) error { calls++; return notFoundErr },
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
		require.Less(t, timestamps[2].Sub(timestamps[1]), 90*time.Millisecond)
	})
}

func TestReclaimerReconcileRecovered(t *testing.T) {
	h := newTestHarness(t, 500, 1000)
	h.seedBalloon("sb-inflated", 512, 65535, 1024)
	h.seedBalloon("sb-both", 256, 2, 1024)
	h.seedBalloon("sb-clean", 0, 65535, 1500)
	h.seedBalloon("sb-retry-active", 512, 2, 1024)
	h.seedBalloon("sb-retry-step", 256, 2, 1024)
	h.balloon.configs["sb-legacy"] = runtimecontract.BalloonConfig{DeflateOnOOM: true}
	h.balloon.configErr["sb-retry-active"] = context.DeadlineExceeded
	h.balloon.updateErr["sb-retry-step"] = context.DeadlineExceeded

	h.rec.ReconcileRecovered(context.Background(), []string{
		"sb-inflated", "sb-both", "sb-clean", "sb-legacy", "sb-retry-active", "sb-retry-step",
	})

	h.assertDeflatedParked("sb-inflated")
	h.assertDeflatedParked("sb-both")
	require.Equal(t, []int{0}, h.balloon.updateCalls["sb-inflated"])
	require.Empty(t, h.balloon.intervalCalls["sb-inflated"])
	require.Equal(t, []int{0}, h.balloon.updateCalls["sb-both"])
	require.Equal(t, []int{65535}, h.balloon.intervalCalls["sb-both"])
	require.Empty(t, h.balloon.updateCalls["sb-clean"])
	require.Empty(t, h.balloon.updateCalls["sb-legacy"])
	h.rec.mu.Lock()
	require.Empty(t, h.rec.sandboxes, "direct recovery reset must not retain tracking entries")
	require.Contains(t, h.rec.pendingRecoveryReset, "sb-retry-active")
	require.Contains(t, h.rec.pendingRecoveryReset, "sb-retry-step")
	h.rec.mu.Unlock()

	// Below-watermark MarkActive retries pending recovery reset even after a failed BeginSnapshot created an unchecked entry.
	release, err := h.rec.BeginSnapshot(context.Background(), "sb-retry-active")
	require.ErrorContains(t, err, "probe balloon config")
	release()
	delete(h.balloon.configErr, "sb-retry-active")
	h.rec.MarkActive("sb-retry-active", "fastlet_proxy")
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-retry-active")

	// BeginSnapshot waits for an in-flight async recovery reset to finish before entering the pause window.
	h.seedBalloon("sb-inflight-rec", 512, 2, 1024)
	h.balloon.configErr["sb-inflight-rec"] = context.DeadlineExceeded
	h.rec.ReconcileRecovered(context.Background(), []string{"sb-inflight-rec"})
	delete(h.balloon.configErr, "sb-inflight-rec")
	enteredReset := make(chan struct{})
	releaseReset := make(chan struct{})
	var blockOnce sync.Once
	h.balloon.mu.Lock()
	h.balloon.onGetBalloonConfig = func(id string) {
		if id == "sb-inflight-rec" {
			blockOnce.Do(func() {
				close(enteredReset)
				<-releaseReset
			})
		}
	}
	h.balloon.mu.Unlock()
	h.rec.MarkActive("sb-inflight-rec", "fastlet_proxy")
	<-enteredReset
	snapDone := make(chan error, 1)
	var snapRelease func()
	go func() {
		var snapErr error
		snapRelease, snapErr = h.rec.BeginSnapshot(context.Background(), "sb-inflight-rec")
		snapDone <- snapErr
	}()
	require.Eventually(t, func() bool { return h.entryView("sb-inflight-rec").snapshotting }, time.Second, time.Millisecond)
	select {
	case <-snapDone:
		t.Fatal("BeginSnapshot returned while async recovery reset was still in flight")
	default:
	}
	close(releaseReset)
	require.NoError(t, <-snapDone)
	snapRelease()
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-inflight-rec")

	// Subsequent Step drains remaining pending recovery resets even below watermark.
	delete(h.balloon.updateErr, "sb-retry-step")
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-retry-step")
	h.rec.mu.Lock()
	require.Empty(t, h.rec.pendingRecoveryReset)
	h.rec.mu.Unlock()
}

func TestReclaimerPendingRecoveryResetBoundedAndFair(t *testing.T) {
	h := newTestHarness(t, 500, 1000)
	ids := []string{
		"sb-01", "sb-02", "sb-03", "sb-04", "sb-05", "sb-06",
		"sb-07", "sb-08", "sb-09", "sb-10", "sb-11", "sb-12",
	}
	for _, id := range ids {
		h.seedBalloon(id, 256, 2, 1024)
		h.balloon.configErr[id] = context.DeadlineExceeded
	}
	h.rec.ReconcileRecovered(context.Background(), ids)
	h.rec.mu.Lock()
	require.Len(t, h.rec.pendingRecoveryReset, 12)
	h.rec.mu.Unlock()

	// Keep the first 8 failing transiently while the tail 4 recover, and block
	// the first drain wave to verify concurrency never exceeds recoveryResetConcurrency.
	for _, id := range ids[8:] {
		delete(h.balloon.configErr, id)
	}
	gate := make(chan struct{})
	var mu sync.Mutex
	inFlight, maxConcurrent, totalStarted := 0, 0, 0
	allEightEntered := make(chan struct{})
	var eightOnce sync.Once
	h.balloon.mu.Lock()
	h.balloon.onGetBalloonConfig = func(_ string) {
		mu.Lock()
		inFlight++
		totalStarted++
		if inFlight > maxConcurrent {
			maxConcurrent = inFlight
		}
		if totalStarted == recoveryResetConcurrency {
			eightOnce.Do(func() { close(allEightEntered) })
		}
		mu.Unlock()
		<-gate
		mu.Lock()
		inFlight--
		mu.Unlock()
	}
	h.balloon.mu.Unlock()

	h.stepAfter(2 * time.Second)
	<-allEightEntered
	// A second tick while all 8 slots are occupied must not launch extra goroutines.
	h.stepAfter(2 * time.Second)
	mu.Lock()
	require.Equal(t, recoveryResetConcurrency, totalStarted)
	require.LessOrEqual(t, maxConcurrent, recoveryResetConcurrency)
	mu.Unlock()

	close(gate)
	h.rec.wakeWG.Wait()

	// Next tick rotates fairly to the tail 4 even though the first 8 keep failing.
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	for _, id := range ids[8:] {
		h.assertDeflatedParked(id)
	}
	h.rec.mu.Lock()
	require.Len(t, h.rec.pendingRecoveryReset, 8)
	require.Zero(t, h.rec.recoveryResetInFlight)
	h.rec.mu.Unlock()
}
