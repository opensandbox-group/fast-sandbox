package memoryreclaim

import (
	"context"
	"fmt"
	"time"

	"k8s.io/klog/v2"
)

func (r *Reclaimer) launchAsyncDeflate(entry *sandboxEntry, source string) {
	if r.balloon == nil {
		return
	}
	r.mu.Lock()
	if r.stopped || entry.deflatePending {
		r.mu.Unlock()
		return
	}
	entry.deflatePending = true
	r.wakeWG.Add(1)
	r.mu.Unlock()

	go func() {
		defer r.wakeWG.Done()
		entry.opMu.Lock()
		defer entry.opMu.Unlock()
		r.mu.Lock()
		entry.deflatePending = false
		skip := r.stopped || entry.snapshotting
		r.mu.Unlock()
		if skip || r.asyncDeflateCtx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(r.asyncDeflateCtx, wakeDeflateTimeout)
		defer cancel()
		r.deflateAndParkLocked(ctx, entry)
		klog.V(3).InfoS("soft memory reclaimer woke sandbox", "sandboxUID", entry.uid, "source", source)
	}()
}

// deflateBalloonLocked sends PATCH /balloon {"amount_mib": 0}, classifies
// terminal not-found/unsupported responses, and clears tracked inflation on
// success. terminal reports that the sandbox or balloon device is gone so
// callers should skip follow-up wait/park calls.
func (r *Reclaimer) deflateBalloonLocked(ctx context.Context, entry *sandboxEntry, checked bool) (terminal bool, err error) {
	started := time.Now()
	err = r.balloon.UpdateBalloon(ctx, entry.uid, 0)
	if err != nil {
		return r.classifyBalloonError("deflate", entry, err, started, !checked), err
	}
	observeBalloonCall("deflate", metricResultSuccess, started)
	r.mu.Lock()
	entry.inflatedMiB = 0
	entry.lastObservedActualMiB = 0
	entry.deflateUnconfirmed = true
	entry.lastBalloonUpdate = time.Time{}
	r.updateGaugesLocked()
	r.mu.Unlock()
	return false, nil
}

func (r *Reclaimer) deflateAndParkLocked(ctx context.Context, entry *sandboxEntry) {
	if r.balloon == nil {
		return
	}
	r.mu.Lock()
	checked := entry.balloonChecked
	unsupported := entry.balloonUnsupported
	inflated := entry.inflatedMiB
	statsInterval := entry.statsInterval
	r.mu.Unlock()

	if unsupported && inflated == 0 {
		return
	}
	if inflated > 0 {
		if terminal, _ := r.deflateBalloonLocked(ctx, entry, checked); terminal {
			return
		}
	}
	if !unsupported && r.needsStatsPark(statsInterval) {
		_ = r.setStatsIntervalLocked(ctx, entry, r.config.StatsIdleIntervalS)
	}
}

func (r *Reclaimer) parkStatsInterval(ctx context.Context, entry *sandboxEntry) {
	if r.balloon == nil {
		return
	}
	entry.opMu.Lock()
	defer entry.opMu.Unlock()
	r.mu.Lock()
	needsPark := !entry.balloonUnsupported && r.needsStatsPark(entry.statsInterval)
	r.mu.Unlock()
	if needsPark {
		_ = r.setStatsIntervalLocked(ctx, entry, r.config.StatsIdleIntervalS)
	}
}

func (r *Reclaimer) needsStatsPark(interval int) bool {
	return interval > 0 && interval != r.config.StatsIdleIntervalS
}

func (r *Reclaimer) deflateForSnapshot(ctx context.Context, entry *sandboxEntry) error {
	if r.balloon == nil {
		return nil
	}
	entry.opMu.Lock()
	defer entry.opMu.Unlock()

	r.mu.Lock()
	checked := entry.balloonChecked
	unsupported := entry.balloonUnsupported
	inflated := entry.inflatedMiB
	deflateUnconfirmed := entry.deflateUnconfirmed
	statsInterval := entry.statsInterval
	r.mu.Unlock()

	probed := false
	if !checked && !unsupported {
		var probeErr error
		probed, probeErr = r.probeForSnapshotLocked(ctx, entry)
		r.mu.Lock()
		checked = entry.balloonChecked
		unsupported = entry.balloonUnsupported
		inflated = entry.inflatedMiB
		deflateUnconfirmed = entry.deflateUnconfirmed
		statsInterval = entry.statsInterval
		r.mu.Unlock()
		if probeErr != nil {
			return probeErr
		}
	}

	if unsupported && inflated == 0 {
		return nil
	}
	needsWait := !unsupported && (inflated > 0 || deflateUnconfirmed || probed)
	if inflated == 0 && !needsWait && !r.needsStatsPark(statsInterval) {
		return nil
	}

	var firstErr error
	if inflated > 0 {
		terminal, err := r.deflateStepForSnapshotLocked(ctx, entry, checked)
		if terminal {
			return nil
		}
		if err != nil {
			firstErr = err
			needsWait = false
		}
	}
	if needsWait {
		if waitErr := r.waitBalloonDeflatedLocked(ctx, entry); waitErr != nil && firstErr == nil {
			firstErr = waitErr
		}
	}
	if parkErr := r.parkForSnapshotLocked(ctx, entry); parkErr != nil && firstErr == nil {
		firstErr = parkErr
	}
	return firstErr
}

// probeForSnapshotLocked probes an untracked sandbox (e.g. post-restart) with
// one retry on transient error so unknown live balloon state is never treated as 0.
func (r *Reclaimer) probeForSnapshotLocked(ctx context.Context, entry *sandboxEntry) (bool, error) {
	var lastErr error
	for attempt := range 2 {
		probed, err := r.probeBalloonCapabilityLocked(ctx, entry)
		r.mu.Lock()
		unsupported := entry.balloonUnsupported
		r.mu.Unlock()
		if probed || unsupported || err == nil {
			return probed, nil
		}
		lastErr = err
		if attempt == 1 || !sleepWithContext(ctx, snapshotRetryBackoff) {
			break
		}
	}
	return false, fmt.Errorf("probe balloon config before snapshot: %w", lastErr)
}

func (r *Reclaimer) deflateStepForSnapshotLocked(ctx context.Context, entry *sandboxEntry, checked bool) (bool, error) {
	var lastErr error
	for attempt := range 2 {
		terminal, err := r.deflateBalloonLocked(ctx, entry, checked)
		if terminal || err == nil {
			return terminal, nil
		}
		lastErr = err
		if attempt == 1 || !sleepWithContext(ctx, snapshotRetryBackoff) {
			break
		}
	}
	return false, lastErr
}

func (r *Reclaimer) parkForSnapshotLocked(ctx context.Context, entry *sandboxEntry) error {
	r.mu.Lock()
	needsPark := !entry.balloonUnsupported && r.needsStatsPark(entry.statsInterval)
	r.mu.Unlock()
	if !needsPark {
		return nil
	}
	var lastErr error
	for attempt := range 2 {
		err := r.setStatsIntervalLocked(ctx, entry, r.config.StatsIdleIntervalS)
		r.mu.Lock()
		unsupported := entry.balloonUnsupported
		r.mu.Unlock()
		if err == nil || unsupported {
			return nil
		}
		lastErr = err
		if attempt == 1 || !sleepWithContext(ctx, snapshotRetryBackoff) {
			break
		}
	}
	return fmt.Errorf("park balloon stats interval before snapshot: %w", lastErr)
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// waitBalloonDeflatedLocked polls GET /balloon/statistics until actual_mib == 0.
// Firecracker reads actual_pages live from VirtIO config_space whenever
// stats_polling_interval_s > 0, so waiting does not require shortening a parked
// 65535s stats interval.
func (r *Reclaimer) waitBalloonDeflatedLocked(ctx context.Context, entry *sandboxEntry) error {
	if r.config.SnapshotDeflateTimeout <= 0 {
		return nil
	}
	started := time.Now()
	deadlineCtx, cancel := context.WithTimeout(ctx, r.config.SnapshotDeflateTimeout)
	defer cancel()
	lastActual := -1
	for {
		stats, err := r.balloon.GetBalloonStats(deadlineCtx, entry.uid)
		if err != nil {
			if deadlineCtx.Err() != nil {
				observeBalloonCall("wait_deflate", metricResultTimeout, started)
				return fmt.Errorf("balloon deflate wait timed out after %s (last actual_mib=%d): %w",
					r.config.SnapshotDeflateTimeout, lastActual, deadlineCtx.Err())
			}
			if r.classifyBalloonError("wait_deflate", entry, err, started, true) {
				return nil
			}
			return err
		}
		if stats.ActualMiB == 0 {
			r.mu.Lock()
			entry.lastObservedActualMiB = 0
			entry.deflateUnconfirmed = false
			r.mu.Unlock()
			observeBalloonCall("wait_deflate", metricResultSuccess, started)
			return nil
		}
		lastActual = stats.ActualMiB
		timer := time.NewTimer(snapshotPollStep)
		select {
		case <-deadlineCtx.Done():
			timer.Stop()
			observeBalloonCall("wait_deflate", metricResultTimeout, started)
			return fmt.Errorf("balloon deflate wait timed out after %s (last actual_mib=%d): %w",
				r.config.SnapshotDeflateTimeout, lastActual, deadlineCtx.Err())
		case <-timer.C:
		}
	}
}
