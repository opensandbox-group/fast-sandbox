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
		h.addSandbox("sb-wake", 2048, 1500, 0)
		h.activateStats()
		raced := false
		h.balloon.onUpdateBalloon = func(id string, amountMiB int) {
			if id == "sb-wake" && amountMiB > 0 && !raced {
				raced = true
				h.rec.MarkActive(id, "fastlet_proxy")
			}
		}
		h.stepAfter(2 * time.Second)
		h.rec.wakeWG.Wait()
		require.True(t, raced)
		h.assertDeflatedParked("sb-wake")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-wake"])
	})

	t.Run("begin_snapshot_during_inflate", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandbox("sb-snap", 2048, 1500, 0)
		h.activateStats()
		snapDone := make(chan error, 1)
		var release func()
		raced := false
		h.balloon.onUpdateBalloon = func(id string, amountMiB int) {
			if id == "sb-snap" && amountMiB > 0 && !raced {
				raced = true
				go func() {
					var err error
					release, err = h.rec.BeginSnapshot(context.Background(), id)
					snapDone <- err
				}()
				require.Eventually(t, func() bool { return h.entryView(id).snapshotting }, time.Second, time.Millisecond)
			}
		}
		h.stepAfter(2 * time.Second)
		require.NoError(t, <-snapDone)
		defer release()
		h.assertDeflatedParked("sb-snap")
		require.Equal(t, []int{512, 0}, h.balloon.updateCalls["sb-snap"])
	})
}

func TestReclaimerWakeCoalescingRetryAndShutdown(t *testing.T) {
	h := newTestHarness(t, 850, 1000)
	h.addSandboxes([]string{"sb-wake", "sb-low"}, 2048, 1500, 128)
	h.inflateOnce()

	// Failed wake deflate retains inflatedMiB and retries on subsequent Step without CPU rebound.
	h.balloon.updateErr["sb-wake"] = runtimecontract.ErrBalloonUnsupported
	h.balloon.updateErr["sb-low"] = context.DeadlineExceeded
	h.rec.MarkActive("sb-wake", "invoke_handler")
	h.rec.MarkActive("sb-low", "fastlet_proxy")
	h.rec.wakeWG.Wait()
	require.Equal(t, 512, h.entryView("sb-wake").inflatedMiB)
	require.False(t, h.entryView("sb-wake").balloonUnsupported)

	// Bursting 50 MarkActive calls while opMu is held coalesces to 1 deflate.
	delete(h.balloon.updateErr, "sb-wake")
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

	// Below watermark: Step retries sb-low without CPU rebound or duplicate park.
	delete(h.balloon.updateErr, "sb-low")
	h.agg.setUsage(500, 1000)
	h.stepAfter(2 * time.Second)
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-low")
	require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-low"])

	// Concurrent Run shutdown + MarkActive storm must not race or panic on WaitGroup.
	h.rec.config.Interval = 5 * time.Millisecond
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { h.rec.Run(runCtx); close(done) }()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 100 {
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

func TestReclaimerSchedulingGuardsAndRaceSafety(t *testing.T) {
	t.Run("mid_cycle_exit_and_moderate_cpu_park", func(t *testing.T) {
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

		// 5% CPU (between Idle 2% and Active 10%) parks stats and resets stateIdle.
		h.agg.onRead = nil
		h.agg.setUsage(850, 1000)
		h.activateStats()
		h.addCPU("sb-b", 100_000)
		h.stepAfter(2 * time.Second)
		require.Equal(t, stateActive, h.entryView("sb-b").state)
		require.Equal(t, 65535, h.entryView("sb-b").statsInterval)
	})

	t.Run("concurrent_step_wake_snapshot_race", func(t *testing.T) {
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
			for range 30 {
				h.advance(2 * time.Second)
				h.rec.Step(ctx)
			}
		}()
		go func() {
			defer wg.Done()
			for range 30 {
				h.rec.MarkActive("sb-race", "invoke_handler")
			}
		}()
		go func() {
			defer wg.Done()
			for range 15 {
				release, err := h.rec.BeginSnapshot(ctx, "sb-race")
				require.NoError(t, err)
				h.assertDeflatedParked("sb-race")
				release()
			}
		}()
		wg.Wait()
		cancel()
		h.rec.asyncDeflateCancel()
		h.rec.wakeWG.Wait()
	})
}

func TestReclaimerBackoffAndNoStarvation(t *testing.T) {
	t.Run("saturated_head_exponential_backoff_and_tail_progress", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		head := []string{"sb-1", "sb-2", "sb-3", "sb-4"}
		h.addSandboxes(head, 2048, 256, 0)
		h.addSandbox("sb-5", 2048, 1500, 0)
		h.leaves.reclaimErr = podcgroup.ErrMemoryReclaimUnsupported

		h.activateStats()
		h.stepAfter(2 * time.Second)
		for _, id := range head {
			require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls[id])
		}
		require.Equal(t, []int{2}, h.balloon.intervalCalls["sb-5"])

		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-5"])
		require.Equal(t, 1, h.entryView("sb-1").backoffStep)

		// Quiet across 30s backoff, then re-probes to 60s backoff.
		h.stepN(13, 2*time.Second)
		require.Equal(t, []int{2, 65535}, h.balloon.intervalCalls["sb-1"])
		h.stepN(2, 2*time.Second)
		require.Equal(t, 2, h.entryView("sb-1").backoffStep)
	})

	t.Run("hot_file_mapped_inspected_cap_and_cgroup_backoff", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000, func(cfg *Config, _ *reclaimHarness) {
			cfg.MaxSandboxesPerTick, cfg.StatsActiveIntervalS = 2, 10
		})
		ids := []string{"sb-01", "sb-02", "sb-03", "sb-04", "sb-05", "sb-06", "sb-07", "sb-08", "sb-09", "sb-10"}
		h.addSandboxes(ids, 2048, 1500, 0)
		h.stepAfter(0)
		h.stepAfter(2 * time.Second)
		h.stepN(5, 1*time.Second)
		for _, id := range ids {
			st := h.leaves.memStats[id]
			st.FileMappedBytes = 80 * mibBytes
			h.leaves.memStats[id] = st
			h.leaves.noEvict[id] = true
		}

		h.stepAfter(1 * time.Second)
		writes := 0
		for _, id := range ids {
			writes += len(h.leaves.reclaimCalls[id])
		}
		require.Equal(t, 8, writes)

		// Hot leaves enter cgroup backoff so the next wait tick scans only the remaining 2.
		h.stepAfter(1 * time.Second)
		for _, id := range ids {
			require.Len(t, h.leaves.reclaimCalls[id], 1)
		}
	})

	t.Run("repeated_defer_escalates_and_parks", func(t *testing.T) {
		h := newTestHarness(t, 850, 1000)
		h.addSandboxes([]string{"sb-err", "sb-zero", "sb-ok"}, 2048, 1500, 0)
		h.balloon.statsErr["sb-err"] = errors.New("uds timeout")
		h.balloon.stats["sb-zero"] = runtimecontract.BalloonStats{}

		h.activateStats()
		h.stepAfter(2 * time.Second)
		require.Equal(t, []int{512}, h.balloon.updateCalls["sb-ok"])
		h.stepN(3, 2*time.Second)
		for _, id := range []string{"sb-err", "sb-zero"} {
			v := h.entryView(id)
			require.Equal(t, 1, v.backoffStep)
			require.Equal(t, 65535, v.statsInterval)
		}
	})
}

func TestReclaimerAmbiguousInflateErrorReconciliation(t *testing.T) {
	h := newTestHarness(t, 850, 1000)
	h.addSandboxes([]string{"sb-ambig", "sb-dbl"}, 4096, 3000, 0)
	h.activateStats()

	h.balloon.updateApplyThenErr["sb-ambig"] = context.DeadlineExceeded
	h.balloon.updateApplyThenErr["sb-dbl"] = context.DeadlineExceeded
	h.balloon.configErr["sb-dbl"] = context.DeadlineExceeded
	h.stepAfter(2 * time.Second)
	require.Equal(t, 512, h.entryView("sb-ambig").inflatedMiB)
	require.Equal(t, 512, h.entryView("sb-dbl").inflatedMiB)

	h.rec.MarkActive("sb-ambig", "fastlet_proxy")
	h.rec.MarkActive("sb-dbl", "invoke_handler")
	h.rec.wakeWG.Wait()
	h.assertDeflatedParked("sb-ambig")
	h.assertDeflatedParked("sb-dbl")

	// Ambiguous stats activation error (timeout after PATCH 2s) still parks on wake/low watermark.
	h.addSandbox("sb-stats-ambig", 2048, 1500, 0)
	h.balloon.intervalErr["sb-stats-ambig"] = context.DeadlineExceeded
	h.activateStats()
	delete(h.balloon.intervalErr, "sb-stats-ambig")
	h.agg.setUsage(500, 1000)
	h.stepAfter(2 * time.Second)
	h.assertDeflatedParked("sb-stats-ambig")
}
