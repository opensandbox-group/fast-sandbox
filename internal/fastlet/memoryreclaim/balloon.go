package memoryreclaim

import (
	"context"
	"errors"
	"time"

	"k8s.io/klog/v2"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func (r *Reclaimer) ensureBalloonStatsReadyLocked(
	ctx context.Context,
	entry *sandboxEntry,
	expectedEpoch uint64,
) (int, int, pathOutcome, bool) {
	r.mu.Lock()
	checked := entry.balloonChecked
	unsupported := entry.balloonUnsupported
	statsInterval := entry.statsInterval
	statsActivatedAt := entry.statsActivatedAt
	lastBalloonUpdate := entry.lastBalloonUpdate
	inflated := entry.inflatedMiB
	memMiB := entry.memoryMiB
	r.mu.Unlock()

	if unsupported {
		return 0, 0, pathOutcomeExhausted, false
	}
	probed := false
	if !checked {
		probed = true
		if ok, _ := r.probeBalloonCapabilityLocked(ctx, entry); !ok {
			r.mu.Lock()
			unsupported = entry.balloonUnsupported
			r.mu.Unlock()
			if unsupported {
				return 0, 0, pathOutcomeExhausted, false
			}
			r.deferSandbox(ctx, entry, expectedEpoch, time.Duration(r.config.StatsActiveIntervalS)*time.Second)
			return 0, 0, pathOutcomeWaitingIPC, false
		}
		r.mu.Lock()
		statsInterval = entry.statsInterval
		statsActivatedAt = entry.statsActivatedAt
		lastBalloonUpdate = entry.lastBalloonUpdate
		inflated = entry.inflatedMiB
		r.mu.Unlock()
	}

	if statsInterval != r.config.StatsActiveIntervalS {
		if !r.entryEligible(entry, expectedEpoch) {
			return 0, 0, pathOutcomeWaitingIPC, false
		}
		if err := r.setStatsIntervalLocked(ctx, entry, r.config.StatsActiveIntervalS); err != nil {
			r.mu.Lock()
			unsupported = entry.balloonUnsupported
			r.mu.Unlock()
			if unsupported {
				return 0, 0, pathOutcomeExhausted, false
			}
			r.deferSandbox(ctx, entry, expectedEpoch, time.Duration(r.config.StatsActiveIntervalS)*time.Second)
			return 0, 0, pathOutcomeWaitingIPC, false
		}
		// If MarkActive raced while switching to active polling, park back
		// immediately while still holding opMu so short polling cannot leak.
		r.mu.Lock()
		eligible := r.isEntryEligibleLocked(entry, expectedEpoch)
		snapshotting := entry.snapshotting
		r.mu.Unlock()
		if !eligible && !snapshotting {
			rollbackCtx, rollbackCancel := context.WithTimeout(context.WithoutCancel(ctx), balloonCallTimeout)
			_ = r.setStatsIntervalLocked(rollbackCtx, entry, r.config.StatsIdleIntervalS)
			rollbackCancel()
			return 0, 0, pathOutcomeWaitingIPC, false
		}
		// Wait at least one active stats polling interval before reading stats
		// so we never inflate on stale pre-activation Firecracker latest_stats.
		return 0, 0, pathOutcomeActivated, false
	}

	if !r.balloonWaitElapsed(statsActivatedAt, lastBalloonUpdate, r.now()) {
		if probed {
			return 0, 0, pathOutcomeWaitingIPC, false
		}
		return 0, 0, pathOutcomeWaitingNoIPC, false
	}
	return inflated, memMiB, 0, true
}

// balloonWaitElapsed reports whether both the initial post-activation warmup
// (1 * StatsActiveIntervalS) and post-inflation phase margin
// (2 * StatsActiveIntervalS) have elapsed so available_memory is fresh.
func (r *Reclaimer) balloonWaitElapsed(statsActivatedAt, lastBalloonUpdate, now time.Time) bool {
	minWait := time.Duration(r.config.StatsActiveIntervalS) * time.Second
	if !statsActivatedAt.IsZero() && now.Sub(statsActivatedAt) < minWait {
		return false
	}
	if !lastBalloonUpdate.IsZero() && now.Sub(lastBalloonUpdate) < 2*minWait {
		return false
	}
	return true
}

func (r *Reclaimer) reclaimViaBalloonLocked(ctx context.Context, entry *sandboxEntry, expectedEpoch uint64) pathOutcome {
	inflated, memMiB, waitOutcome, ready := r.ensureBalloonStatsReadyLocked(ctx, entry, expectedEpoch)
	if !ready {
		return waitOutcome
	}

	minWait := time.Duration(r.config.StatsActiveIntervalS) * time.Second
	callCtx, cancel := context.WithTimeout(ctx, balloonCallTimeout)
	started := time.Now()
	stats, err := r.balloon.GetBalloonStats(callCtx, entry.uid)
	cancel()
	if err != nil {
		if r.classifyBalloonError("get_stats", entry, err, started, true) {
			return pathOutcomeExhausted
		}
		r.deferSandbox(ctx, entry, expectedEpoch, minWait)
		return pathOutcomeWaitingIPC
	}
	observeBalloonCall("get_stats", metricResultSuccess, started)

	// Guest has not populated the first stats sample yet; defer briefly rather
	// than treating an empty startup sample as exhausted.
	if stats.TotalMemoryBytes == 0 && stats.AvailableMemoryBytes == 0 {
		r.deferSandbox(ctx, entry, expectedEpoch, minWait)
		return pathOutcomeWaitingIPC
	}
	prevActualMiB := r.recordBalloonActualProgress(entry, stats.ActualMiB)

	if r.detectGuestOOMAndAbortLocked(ctx, entry, stats, inflated, prevActualMiB) {
		return pathOutcomeWaitingIPC
	}

	if !r.entryEligible(entry, expectedEpoch) {
		return pathOutcomeWaitingIPC
	}

	// Wait until the previous asynchronous PATCH /balloon (inflate or deflate)
	// converges in the guest before computing another step; defer briefly so a
	// slow or wedged guest cannot starve healthy sandboxes behind it.
	if stats.ActualMiB != inflated {
		r.deferSandbox(ctx, entry, expectedEpoch, 2*minWait)
		return pathOutcomeWaitingIPC
	}

	nextTarget, ok := r.computeNextBalloonTarget(stats, inflated, memMiB)
	if !ok {
		return pathOutcomeExhausted
	}

	inflateCtx, inflateCancel := context.WithTimeout(ctx, balloonCallTimeout)
	inflateStart := time.Now()
	err = r.balloon.UpdateBalloon(inflateCtx, entry.uid, nextTarget)
	inflateCancel()
	if err != nil {
		if r.classifyBalloonError("inflate", entry, err, inflateStart, false) {
			return pathOutcomeExhausted
		}
		return r.reconcileInflateErrorLocked(ctx, entry, expectedEpoch, inflated, nextTarget)
	}
	observeBalloonCall("inflate", metricResultSuccess, inflateStart)

	now := r.now()
	r.mu.Lock()
	// Always record the live Firecracker balloon target once UpdateBalloon
	// succeeds so a racing MarkActive or BeginSnapshot cannot observe
	// inflatedMiB == 0 and leave the balloon stuck inflated.
	entry.inflatedMiB = nextTarget
	entry.deflateUnconfirmed = false
	entry.lastBalloonUpdate = now
	eligible := r.isEntryEligibleLocked(entry, expectedEpoch)
	snapshotting := entry.snapshotting
	if eligible {
		entry.state = stateReclaiming
	}
	r.updateGaugesLocked()
	r.mu.Unlock()

	if !eligible && !snapshotting {
		// MarkActive or ForgetSandbox raced while UpdateBalloon was in flight;
		// roll back synchronously while we still hold opMu. When snapshotting
		// is true, deflateForSnapshot is waiting on opMu and will perform the
		// synchronous deflate + ActualMiB == 0 wait + stats park itself.
		rollbackCtx, rollbackCancel := context.WithTimeout(context.WithoutCancel(ctx), wakeDeflateTimeout)
		r.deflateAndParkLocked(rollbackCtx, entry)
		rollbackCancel()
		return pathOutcomeWaitingIPC
	}
	return pathOutcomeReclaimed
}

// reconcileInflateErrorLocked resolves ambiguous UpdateBalloon errors by
// re-reading GET /balloon under opMu. If the probe also fails transiently, it
// clears balloonChecked and conservatively raises inflatedMiB so subsequent
// wakes, snapshots, and reclaim cycles re-probe or issue an idempotent deflate.
func (r *Reclaimer) reconcileInflateErrorLocked(
	ctx context.Context,
	entry *sandboxEntry,
	expectedEpoch uint64,
	prevInflated, attemptedTarget int,
) pathOutcome {
	reconcileCtx := context.WithoutCancel(ctx)
	probed, _ := r.probeBalloonCapabilityLocked(reconcileCtx, entry)

	now := r.now()
	r.mu.Lock()
	unsupported := entry.balloonUnsupported
	if probed {
		if entry.inflatedMiB > prevInflated {
			entry.deflateUnconfirmed = false
			entry.lastBalloonUpdate = now
			entry.consecutiveDefers = 0
		}
	} else if !unsupported {
		entry.balloonChecked = false
		if attemptedTarget > entry.inflatedMiB {
			entry.inflatedMiB = attemptedTarget
			entry.deflateUnconfirmed = false
			entry.lastBalloonUpdate = now
			r.updateGaugesLocked()
		}
	}
	reconciledInflated := entry.inflatedMiB
	eligible := r.isEntryEligibleLocked(entry, expectedEpoch)
	snapshotting := entry.snapshotting
	if eligible && reconciledInflated > prevInflated && entry.state != stateReclaiming {
		entry.state = stateReclaiming
		r.updateGaugesLocked()
	}
	r.mu.Unlock()

	if !eligible && !snapshotting {
		rollbackCtx, rollbackCancel := context.WithTimeout(reconcileCtx, wakeDeflateTimeout)
		r.deflateAndParkLocked(rollbackCtx, entry)
		rollbackCancel()
		return pathOutcomeWaitingIPC
	}
	if unsupported && reconciledInflated == 0 {
		return pathOutcomeExhausted
	}
	if probed && reconciledInflated > prevInflated {
		return pathOutcomeWaitingIPC
	}
	r.deferSandbox(ctx, entry, expectedEpoch, time.Duration(r.config.StatsActiveIntervalS)*time.Second)
	return pathOutcomeWaitingIPC
}

func (r *Reclaimer) recordBalloonActualProgress(entry *sandboxEntry, actualMiB int) int {
	r.mu.Lock()
	prevActualMiB := entry.lastObservedActualMiB
	if actualMiB > prevActualMiB {
		deltaBytes := uint64(actualMiB-prevActualMiB) * mibBytes
		reclaimedBytesTotal.WithLabelValues("balloon").Add(float64(deltaBytes))
		entry.consecutiveDefers = 0
	}
	entry.lastObservedActualMiB = actualMiB
	if actualMiB == 0 && entry.inflatedMiB == 0 {
		entry.deflateUnconfirmed = false
	}
	r.mu.Unlock()
	return prevActualMiB
}

// classifyBalloonError classifies a failed balloon IPC, records its metric,
// and updates entry state when entry is non-nil. terminal is true when the
// sandbox is gone or the balloon feature is permanently unsupported.
func (r *Reclaimer) classifyBalloonError(
	op string,
	entry *sandboxEntry,
	err error,
	started time.Time,
	allowUnsupported bool,
) (terminal bool) {
	result := metricResultError
	switch {
	case errors.Is(err, runtimecontract.ErrSandboxNotFound):
		result = metricResultUnsupported
		if entry != nil {
			r.clearGoneSandboxBalloon(entry)
		}
		terminal = true
	case allowUnsupported && (errors.Is(err, runtimecontract.ErrBalloonUnsupported) || errors.Is(err, runtimecontract.ErrBalloonStatsDisabled)):
		result = metricResultUnsupported
		if entry != nil {
			r.markBalloonUnsupported(entry)
		}
		terminal = true
	}
	observeBalloonCall(op, result, started)
	return terminal
}

func (r *Reclaimer) probeBalloonCapabilityLocked(ctx context.Context, entry *sandboxEntry) (bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, balloonCallTimeout)
	started := time.Now()
	cfg, err := r.balloon.GetBalloonConfig(callCtx, entry.uid)
	cancel()
	if err != nil {
		r.classifyBalloonError("get_config", entry, err, started, true)
		return false, err
	}
	observeBalloonCall("get_config", metricResultSuccess, started)

	// Legacy templates built with stats_polling_interval_s=0 cannot toggle
	// VIRTIO_BALLOON_F_STATS_VQ post-boot; skip blind inflation to preserve 0 OOM.
	if !cfg.DeflateOnOOM || cfg.StatsPollingIntervalS == 0 {
		klog.V(1).InfoS("sandbox balloon lacks deflate_on_oom or pre-boot stats queue; falling back to cgroup memory.reclaim only",
			"sandboxUID", entry.uid, "deflateOnOOM", cfg.DeflateOnOOM, "statsIntervalS", cfg.StatsPollingIntervalS)
		r.mu.Lock()
		entry.inflatedMiB = cfg.AmountMiB
		entry.lastObservedActualMiB = cfg.AmountMiB
		entry.balloonChecked = true
		entry.balloonUnsupported = true
		r.updateGaugesLocked()
		r.mu.Unlock()
		return false, nil
	}

	now := r.now()
	r.mu.Lock()
	wasChecked := entry.balloonChecked
	prevInflated := entry.inflatedMiB
	entry.balloonChecked = true
	entry.statsInterval = cfg.StatsPollingIntervalS
	if cfg.StatsPollingIntervalS == r.config.StatsActiveIntervalS {
		entry.statsActivatedAt = now
	} else {
		entry.statsActivatedAt = time.Time{}
	}
	entry.inflatedMiB = cfg.AmountMiB
	if !wasChecked && cfg.AmountMiB == 0 {
		// Target is 0 on first observation, but an earlier in-flight deflation
		// (e.g. pre-restart wake or ReconcileRecovered) may still be converging
		// in the guest; keep deflateUnconfirmed until GetBalloonStats confirms
		// actual_mib == 0 so BeginSnapshot still waits before pausing the VM.
		entry.deflateUnconfirmed = true
	}
	if !wasChecked || cfg.AmountMiB < entry.lastObservedActualMiB {
		entry.lastObservedActualMiB = cfg.AmountMiB
	}
	if cfg.AmountMiB != prevInflated {
		r.updateGaugesLocked()
	}
	r.mu.Unlock()
	return true, nil
}

func (r *Reclaimer) setStatsIntervalLocked(ctx context.Context, entry *sandboxEntry, intervalS int) error {
	callCtx, cancel := context.WithTimeout(ctx, balloonCallTimeout)
	started := time.Now()
	err := r.balloon.UpdateBalloonStatsInterval(callCtx, entry.uid, intervalS)
	cancel()
	if err != nil {
		terminal := r.classifyBalloonError("stats_interval", entry, err, started, true)
		if !terminal && intervalS != r.config.StatsIdleIntervalS {
			// Ambiguous activation write (e.g. client timeout after Firecracker
			// applied 2s): conservatively mark stats active so wakes, below-watermark
			// sweeps, and snapshots park it, while forcing a re-probe on next reclaim.
			r.mu.Lock()
			entry.statsInterval = intervalS
			entry.statsActivatedAt = r.now()
			entry.balloonChecked = false
			r.mu.Unlock()
		}
		return err
	}
	observeBalloonCall("stats_interval", metricResultSuccess, started)
	now := r.now()
	r.mu.Lock()
	entry.statsInterval = intervalS
	if intervalS == r.config.StatsActiveIntervalS {
		entry.statsActivatedAt = now
	} else {
		entry.statsActivatedAt = time.Time{}
	}
	r.mu.Unlock()
	return nil
}

func (r *Reclaimer) detectGuestOOMAndAbortLocked(
	ctx context.Context,
	entry *sandboxEntry,
	stats runtimecontract.BalloonStats,
	inflatedMiB, prevActualMiB int,
) bool {
	// Treat actual_mib dropping below target_mib without forward progress after
	// the post-inflation wait window as a host-side deflate_on_oom signal (covers
	// guest kernels that reclaim pages before oom_kill or omit oom_kill stats).
	deflateOnOOM := inflatedMiB > 0 && stats.ActualMiB < inflatedMiB && stats.ActualMiB <= prevActualMiB

	var delta uint64
	r.mu.Lock()
	if entry.hasGuestOOM && stats.OOMKill > entry.lastGuestOOM {
		delta = stats.OOMKill - entry.lastGuestOOM
	}
	entry.lastGuestOOM = stats.OOMKill
	entry.hasGuestOOM = true
	if delta > 0 || deflateOnOOM {
		entry.cooldownUntil = r.now().Add(r.config.OOMCooldown)
		entry.state = stateActive
		entry.idleSince = time.Time{}
		entry.epoch++
		resetBackoffLocked(entry)
		r.updateGaugesLocked()
	}
	r.mu.Unlock()

	if delta == 0 && !deflateOnOOM {
		return false
	}
	if delta > 0 {
		reclaimOOMEventsTotal.WithLabelValues("guest", "reclaimed_sandbox").Add(float64(delta))
		klog.InfoS("guest OOM observed in balloon stats; deflating sandbox immediately", "sandboxUID", entry.uid, "guestOOMKills", stats.OOMKill, "delta", delta)
	} else {
		klog.InfoS("guest balloon actual_mib below target without forward progress (deflate_on_oom); deflating sandbox immediately",
			"sandboxUID", entry.uid, "targetMiB", inflatedMiB, "actualMiB", stats.ActualMiB, "prevActualMiB", prevActualMiB)
	}
	r.deflateAndParkLocked(ctx, entry)
	return true
}

// computeNextBalloonTarget steps target_mib iteratively relative to live
// actual_mib so large free_memory pools are crossed cleanly before reclaiming
// Guest Page Cache, while never encroaching on BalloonSafetyFloorMiB.
func (r *Reclaimer) computeNextBalloonTarget(stats runtimecontract.BalloonStats, currentTargetMiB, configuredMemMiB int) (int, bool) {
	availableBytes := stats.AvailableMemoryBytes
	if availableBytes == 0 {
		availableBytes = stats.FreeMemoryBytes + stats.DiskCachesBytes
	}
	availableMiB := int(availableBytes / mibBytes)
	headroomMiB := availableMiB - r.config.BalloonSafetyFloorMiB
	if headroomMiB < r.config.BalloonMinStepMiB {
		return 0, false
	}

	stepMiB := int(float64(headroomMiB) * r.config.BalloonInflateRatio)
	if stepMiB < r.config.BalloonMinStepMiB {
		stepMiB = r.config.BalloonMinStepMiB
	}
	if stepMiB > r.config.BalloonMaxStepMiB {
		stepMiB = r.config.BalloonMaxStepMiB
	}

	nextTarget := stats.ActualMiB + stepMiB

	totalMiB := configuredMemMiB
	if stats.TotalMemoryBytes > 0 {
		guestTotalMiB := int(stats.TotalMemoryBytes/mibBytes) + stats.ActualMiB
		if totalMiB <= 0 || guestTotalMiB < totalMiB {
			totalMiB = guestTotalMiB
		}
	}
	if totalMiB > 0 {
		maxAllowed := totalMiB - r.config.BalloonSafetyFloorMiB
		if maxAllowed <= 0 {
			return 0, false
		}
		if nextTarget > maxAllowed {
			nextTarget = maxAllowed
		}
	}
	if nextTarget < currentTargetMiB+r.config.BalloonMinStepMiB {
		return 0, false
	}
	return nextTarget, true
}
