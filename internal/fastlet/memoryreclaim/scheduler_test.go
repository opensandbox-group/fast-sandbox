package memoryreclaim

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/fastlet/podcgroup"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestReclaimerInflateRaceRollback(t *testing.T) {
	t.Run("mark_active_during_inflate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-race-wake", 2048, 1500, 0)
		h.activateStats()

		raced := false
		h.balloon.onUpdateBalloon = func(id string, amountMiB int) {
			if id == "sb-race-wake" && amountMiB > 0 && !raced {
				raced = true
				h.rec.MarkActive("sb-race-wake", "fastlet_proxy")
			}
		}
		h.stepAfter(2 * time.Second)
		h.rec.wakeWG.Wait()
		require.True(t, raced)
		h.assertDeflatedParked("sb-race-wake")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-race-wake"])
	})

	t.Run("begin_snapshot_during_inflate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-race-snap", 2048, 1500, 0)
		h.activateStats()

		snapDone := make(chan struct{})
		var release func()
		var snapErr error
		raced := false
		h.balloon.onUpdateBalloon = func(id string, amountMiB int) {
			if id == "sb-race-snap" && amountMiB > 0 && !raced {
				raced = true
				go func() {
					release, snapErr = h.rec.BeginSnapshot(context.Background(), "sb-race-snap")
					close(snapDone)
				}()
				require.Eventually(t, func() bool { return h.entryView("sb-race-snap").snapshotting }, time.Second, time.Millisecond)
			}
		}
		h.stepAfter(2 * time.Second)
		<-snapDone
		require.NoError(t, snapErr)
		defer release()
		h.assertDeflatedParked("sb-race-snap")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-race-snap"])
	})
}

func TestReclaimerWakeDeduplicationStopAndErrorRetention(t *testing.T) {
	h := newTestHarness(t, 850, 1000)
	h.addSandbox("sb-wake", 2048, 1500, 128)
	h.inflateOnce()
	require.Equal(t, []int{512}, h.balloon.updateCalls["sb-wake"])

	// A 400-style error after GET /balloon succeeded must retain inflatedMiB and keep balloon supported.
	h.balloon.updateErr["sb-wake"] = runtimecontract.ErrBalloonUnsupported
	h.rec.MarkActive("sb-wake", "invoke_handler")
	h.rec.wakeWG.Wait()
	view := h.entryView("sb-wake")
	require.Equal(t, 512, view.inflatedMiB)
	require.False(t, view.balloonUnsupported)
	delete(h.balloon.updateErr, "sb-wake")

	// Hold opMu while bursting 50 concurrent MarkActive calls: must coalesce to 1 deflate.
	h.rec.mu.Lock()
	entry := h.rec.sandboxes["sb-wake"]
	h.rec.mu.Unlock()
	entry.opMu.Lock()
	for range 50 {
		h.rec.MarkActive("sb-wake", "invoke_handler")
	}
	entry.opMu.Unlock()
	h.rec.wakeWG.Wait()
	require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-wake"])
	require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-wake"])

	// Concurrent Run shutdown + MarkActive storm must never panic on WaitGroup.
	h.rec.config.Interval = 5 * time.Millisecond
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { h.rec.Run(runCtx); close(done) }()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 200 {
			h.rec.mu.Lock()
			entry.inflatedMiB = 128
			h.rec.mu.Unlock()
			h.rec.MarkActive("sb-wake", "invoke_handler")
		}
	}()
	time.Sleep(15 * time.Millisecond)
	cancel()
	<-done
	wg.Wait()
}

func TestReclaimerRetriesFailedActivityDeflateWithoutCPURebound(t *testing.T) {
	h := newTestHarness(t, 850, 1000)
	h.addSandboxes([]string{"sb-high", "sb-low"}, 2048, 1500, 0)
	h.inflateOnce()

	h.balloon.updateErr["sb-high"] = context.DeadlineExceeded
	h.balloon.updateErr["sb-low"] = context.DeadlineExceeded
	h.rec.MarkActive("sb-high", "fastlet_proxy")
	h.rec.MarkActive("sb-low", "invoke_handler")
	h.rec.wakeWG.Wait()
	require.Equal(t, 512, h.entryView("sb-high").inflatedMiB)
	require.Equal(t, 512, h.entryView("sb-low").inflatedMiB)

	// Above watermark: Step retries active inflated VM even with zero CPU rebound.
	delete(h.balloon.updateErr, "sb-high")
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-high")
	require.Zero(t, h.entryView("sb-high").inflatedMiB)

	// Below watermark: Step retries remaining active inflated VM without CPU rebound or duplicate sync park.
	delete(h.balloon.updateErr, "sb-low")
	h.agg.setUsage(500, 1000)
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-low")
	require.Zero(t, h.entryView("sb-low").inflatedMiB)
	require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-low"])
}

func TestReclaimerEarlyTargetExitAndIdleCPUGuards(t *testing.T) {
	t.Run("early_mid_cycle_exit_parks_stats", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandboxes([]string{"sb-a", "sb-b"}, 2048, 1500, 0)
		h.stepAfter(0)
		h.stepAfter(2 * time.Second)

		reads := 0
		h.agg.onRead = func() {
			reads++
			if reads >= 2 {
				h.agg.setUsage(700, 1000)
			}
		}
		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-a"])
		require.Empty(t, h.balloon.intervalCalls["sb-b"])
	})

	t.Run("exact_idle_duration_and_stale_cpu_reset", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(_ *Config, h *reclaimHarness) { h.balloon = nil })
		h.addSandbox("sb-cpu", 2048, 0, 256)

		h.stepAfter(0)
		h.rec.MarkActive("sb-cpu", "fastlet_proxy")
		h.stepAfter(2 * time.Second)
		require.Empty(t, h.leaves.reclaimCalls["sb-cpu"])
		h.stepAfter(2 * time.Second)
		require.Len(t, h.leaves.reclaimCalls["sb-cpu"], 1, "must reclaim after 1x IdleDuration, not 2x")

		// Long below-watermark gap must reset stale CPU baseline instead of diluting a 100% burst.
		h.agg.setUsage(500, 1000)
		h.stepAfter(2 * time.Second)
		h.addCPU("sb-cpu", 1_000_000)
		h.agg.setUsage(850, 1000)
		h.stepAfter(5 * time.Minute)
		require.Len(t, h.leaves.reclaimCalls["sb-cpu"], 1)
	})
}

func TestReclaimerConcurrentWakeAndSnapshotRaceSafety(t *testing.T) {
	h := newTestHarness(t, 850, 1000, func(cfg *Config, _ *reclaimHarness) {
		cfg.StatsActiveIntervalS = 1
		cfg.SnapshotDeflateTimeout = 50 * time.Millisecond
	})
	h.addSandbox("sb-race", 2048, 1500, 512)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 40 {
			h.advance(2 * time.Second)
			h.rec.Step(ctx)
		}
	}()
	go func() {
		defer wg.Done()
		for range 40 {
			h.rec.MarkActive("sb-race", "invoke_handler")
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			release, err := h.rec.BeginSnapshot(ctx, "sb-race")
			require.NoError(t, err)
			h.assertDeflatedParked("sb-race")
			release()
		}
	}()
	wg.Wait()

	release, err := h.rec.BeginSnapshot(ctx, "sb-race")
	require.NoError(t, err)
	h.assertDeflatedParked("sb-race")
	release()
	cancel()
	h.rec.asyncDeflateCancel()
	h.rec.wakeWG.Wait()
}

func TestReclaimerNoStarvationAndExponentialBackoff(t *testing.T) {
	t.Run("saturated_head_does_not_starve_tail_and_uses_exponential_backoff", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		head := []string{"sb-1", "sb-2", "sb-3", "sb-4"}
		h.addSandboxes(head, 2048, 256, 0)
		h.addSandboxes([]string{"sb-5", "sb-6"}, 2048, 1500, 0)

		h.activateStats()
		require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-1"])
		require.Empty(t, h.balloon.intervalCalls["sb-5"])

		// Saturated head parks to 65535 + enters 30s backoff; tail activates in the same tick.
		h.stepAfter(2 * time.Second)
		for _, id := range head {
			require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls[id])
			require.Empty(t, h.balloon.updateCalls[id])
		}
		require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-5"])
		require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-6"])

		// Tail inflates while saturated head stays silent across 30s -> 60s -> 120s backoff.
		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-5"])
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-6"])
		require.Equal(t, 1, h.balloon.statsCalls["sb-1"])

		for _, tc := range []struct {
			quietTicks int
			want       []int
		}{
			{13, []int{2, 65535}},
			{29, []int{2, 65535, 2, 65535}},
			{59, []int{2, 65535, 2, 65535, 2, 65535}},
		} {
			h.stepN(tc.quietTicks, 2*time.Second)
			require.Equal(t, tc.want, h.balloon.intervalCalls["sb-1"])
			h.stepN(2, 2*time.Second)
		}
	})

	t.Run("ready_to_advance_priority_prevents_wide_polling_fanout", func(t *testing.T) {
		h := newTestHarness(t, 780, 1000)
		ids := []string{"sb-01", "sb-02", "sb-03", "sb-04", "sb-05", "sb-06", "sb-07", "sb-08", "sb-09", "sb-10", "sb-11", "sb-12"}
		h.addSandboxes(ids, 2048, 1500, 0)
		inflatedCount := 0
		h.balloon.onUpdateBalloon = func(_ string, amountMiB int) {
			if amountMiB > 0 {
				inflatedCount++
				if inflatedCount >= 4 {
					h.agg.setUsage(700, 1000)
				}
			}
		}
		h.activateStats()
		h.stepAfter(2 * time.Second)
		for _, id := range ids[:4] {
			require.Equal(t, []int{2}, h.balloon.intervalCalls[id])
			require.Equal(t, []int{512}, h.balloon.updateCalls[id])
		}
		for _, id := range ids[4:] {
			require.Empty(t, h.balloon.intervalCalls[id])
			require.Empty(t, h.balloon.updateCalls[id])
		}
	})

	t.Run("hot_file_mapped_zero_progress_enters_backoff", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		head := []string{"sb-1", "sb-2", "sb-3", "sb-4"}
		h.addSandboxes(head, 2048, 256, 80)
		for _, id := range head {
			h.leaves.noEvict[id] = true
		}
		h.addSandbox("sb-5", 2048, 1500, 0)

		h.activateStats()
		h.stepAfter(2 * time.Second)
		for _, id := range head {
			require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls[id])
			require.NotEmpty(t, h.leaves.reclaimCalls[id])
		}
		require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-5"])
		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-5"])
	})

	t.Run("waiting_no_ipc_hot_file_mapped_respects_inspected_cap", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(cfg *Config, _ *reclaimHarness) {
			cfg.MaxSandboxesPerTick, cfg.StatsActiveIntervalS = 2, 10
		})
		ids := []string{"sb-01", "sb-02", "sb-03", "sb-04", "sb-05", "sb-06", "sb-07", "sb-08", "sb-09", "sb-10"}
		h.addSandboxes(ids, 2048, 1500, 0)

		h.stepAfter(0)
		h.stepAfter(2 * time.Second)
		h.stepN(5, 1*time.Second)
		for _, id := range ids {
			require.Equal(t, []int{10}, h.balloon.intervalCalls[id])
		}
		for _, id := range ids {
			st := h.leaves.memStats[id]
			st.FileMappedBytes = 80 * mibBytes
			h.leaves.memStats[id] = st
			h.leaves.noEvict[id] = true
		}
		h.stepAfter(1 * time.Second)
		totalReclaimWrites := 0
		for _, id := range ids {
			totalReclaimWrites += len(h.leaves.reclaimCalls[id])
		}
		require.Equal(t, 8, totalReclaimWrites)

		// On the next wait tick, the first 8 hot leaves stay in cgroup backoff (no
		// repeat writes or inspected burn), allowing sb-09 and sb-10 to be scanned once.
		h.stepAfter(1 * time.Second)
		totalReclaimWrites = 0
		for _, id := range ids {
			require.Equal(t, 1, len(h.leaves.reclaimCalls[id]))
			totalReclaimWrites += len(h.leaves.reclaimCalls[id])
		}
		require.Equal(t, 10, totalReclaimWrites)
	})

	t.Run("unconverged_and_transient_error_defer_without_starvation", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.balloon.asyncMode = true
		h.addSandboxes([]string{"sb-1", "sb-2", "sb-3", "sb-4", "sb-5"}, 2048, 1500, 0)
		h.balloon.statsErr["sb-1"] = errors.New("transient uds timeout")
		h.balloon.stats["sb-2"] = runtimecontract.BalloonStats{}

		h.activateStats()
		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-3"])
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-4"])
		require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-5"])

		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-5"])
		h.stepAfter(2 * time.Second)
		for _, id := range []string{"sb-1", "sb-2", "sb-3", "sb-4"} {
			v := h.entryView(id)
			require.Zero(t, v.backoffStep)
			require.Equal(t, 2, v.statsInterval)
		}

		// After the 4th consecutive defer, permanently errored/zero-frame guests
		// escalate to 30s backoff and park stats polling back to 65535.
		h.stepAfter(2 * time.Second)
		for _, id := range []string{"sb-1", "sb-2"} {
			v := h.entryView(id)
			require.Equal(t, 1, v.backoffStep)
			require.Equal(t, 65535, v.statsInterval)
		}
	})

	t.Run("moderate_cpu_parks_stats_and_resets_idle_state", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-mod", 2048, 1500, 0)
		h.activateStats()
		require.Equal(t, stateIdle, h.entryView("sb-mod").state)
		require.Equal(t, 2, h.entryView("sb-mod").statsInterval)

		// 5% CPU (100_000 usec / 2s): between IdleCPUThreshold (2%) and ActiveCPUThreshold (10%).
		h.addCPU("sb-mod", 100_000)
		h.stepAfter(2 * time.Second)
		v := h.entryView("sb-mod")
		require.Equal(t, stateActive, v.state)
		require.Equal(t, 65535, v.statsInterval)
		require.Empty(t, h.balloon.updateCalls["sb-mod"])
	})

	t.Run("post_exhaustion_wake_clears_backoff_for_s3_s6_and_skips_permanently_unsupported", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-legacy", 2048, 0, 128)
		h.balloon.configs["sb-legacy"] = runtimecontract.BalloonConfig{DeflateOnOOM: true, FreePageReporting: true}
		h.leaves.reclaimErr = podcgroup.ErrMemoryReclaimUnsupported
		h.addSandboxes([]string{"sb-s3", "sb-s6"}, 2048, 360, 0)

		h.inflateOnce()
		h.stepAfter(4 * time.Second) // step 2: inflate 99 MiB (avail 261)
		h.stepAfter(4 * time.Second) // floor reached -> parked 65535 + 30s backoff
		require.True(t, h.rec.cgroupReclaimUnsupported.Load())
		require.Equal(t, 1, h.leaves.memStatReads["sb-legacy"])
		for _, id := range []string{"sb-s3", "sb-s6"} {
			v := h.entryView(id)
			require.Equal(t, 1, v.backoffStep)
			require.Equal(t, 65535, v.statsInterval)
		}

		// S6: CPU burst during 30s backoff clears backoff & deflates; next idle immediately observes Guest OOM.
		h.addCPU("sb-s6", 500_000)
		h.setGuestOOM("sb-s6", 1)
		h.stepAfter(2 * time.Second)
		h.rec.wakeWG.Wait()
		require.Equal(t, []int{67, 99, 0}, h.balloon.updateCalls["sb-s6"])
		h.stepN(3, 2*time.Second)
		s6 := h.entryView("sb-s6")
		require.True(t, s6.cooldownUntil.After(h.currentTime().Add(50*time.Second)))
		require.Equal(t, 65535, s6.statsInterval)

		// S3: below-watermark CPU spike during 30s backoff clears backoff & deflates.
		h.agg.setUsage(600, 1000)
		h.stepAfter(2 * time.Second)
		h.addCPU("sb-s3", 500_000)
		h.stepAfter(2 * time.Second)
		h.rec.wakeWG.Wait()
		require.Equal(t, []int{67, 99, 0}, h.balloon.updateCalls["sb-s3"])
		s3 := h.entryView("sb-s3")
		require.True(t, s3.backoffUntil.IsZero())
		require.Zero(t, s3.backoffStep)
	})
}

func TestReclaimerAmbiguousInflateErrorReconciliation(t *testing.T) {
	t.Run("reconciles_applied_target_and_advances", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-ambig", 4096, 3000, 0)
		h.activateStats()

		h.balloon.updateApplyThenErr["sb-ambig"] = context.DeadlineExceeded
		h.stepAfter(2 * time.Second)
		require.Equal(t, 512, h.entryView("sb-ambig").inflatedMiB)

		h.stepN(2, 2*time.Second)
		require.Equal(t, []int{512, 1024}, h.balloon.updateCalls["sb-ambig"])
		h.rec.MarkActive("sb-ambig", "fastlet_proxy")
		h.rec.wakeWG.Wait()
		h.assertDeflatedParked("sb-ambig")
	})

	t.Run("rolls_back_racing_mark_active", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-race", 2048, 1500, 0)
		h.activateStats()

		h.balloon.updateApplyThenErr["sb-race"] = context.DeadlineExceeded
		h.balloon.onUpdateBalloon = func(id string, amountMiB int) {
			if id == "sb-race" && amountMiB > 0 {
				h.rec.MarkActive(id, "fastlet_proxy")
			}
		}
		h.stepAfter(2 * time.Second)
		h.rec.wakeWG.Wait()
		h.assertDeflatedParked("sb-race")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-race"])
	})

	t.Run("double_failure_conservatively_tracks_and_deflates", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-dbl", 2048, 1500, 0)
		h.activateStats()

		h.balloon.updateApplyThenErr["sb-dbl"] = context.DeadlineExceeded
		h.balloon.configErr["sb-dbl"] = context.DeadlineExceeded
		h.stepAfter(2 * time.Second)
		require.Equal(t, 512, h.entryView("sb-dbl").inflatedMiB)

		h.rec.MarkActive("sb-dbl", "invoke_handler")
		h.rec.wakeWG.Wait()
		h.assertDeflatedParked("sb-dbl")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-dbl"])
	})
}
