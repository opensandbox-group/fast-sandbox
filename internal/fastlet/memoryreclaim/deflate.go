package memoryreclaim

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/klog/v2"

	runtimecontract "fast-sandbox/internal/runtime/contract"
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
		ctx, cancel := context.WithTimeout(r.asyncDeflateCtx, wakeDeflateTimeout)
		defer cancel()
		entry.opMu.Lock()
		defer entry.opMu.Unlock()
		r.mu.Lock()
		entry.deflatePending = false
		r.mu.Unlock()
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
		result := metricResultError
		if errors.Is(err, runtimecontract.ErrSandboxNotFound) {
			result = metricResultUnsupported
			r.clearGoneSandboxBalloon(entry)
			terminal = true
		} else if !checked && errors.Is(err, runtimecontract.ErrBalloonUnsupported) {
			result = metricResultUnsupported
			r.markBalloonUnsupported(entry)
			terminal = true
		}
		observeBalloonCall("deflate", result, started)
		return terminal, err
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
		r.setStatsIntervalLocked(ctx, entry, r.config.StatsIdleIntervalS)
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
		r.setStatsIntervalLocked(ctx, entry, r.config.StatsIdleIntervalS)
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

	// Probe untracked sandboxes (e.g. after Fastlet restart recovery) so an
	// already-inflated, still-deflating, or actively-polling VM is never
	// snapshotted dirty.
	probed := false
	if !checked && !unsupported {
		probed = r.probeBalloonCapabilityLocked(ctx, entry)
		r.mu.Lock()
		checked = entry.balloonChecked
		unsupported = entry.balloonUnsupported
		inflated = entry.inflatedMiB
		deflateUnconfirmed = entry.deflateUnconfirmed
		statsInterval = entry.statsInterval
		r.mu.Unlock()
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
		terminal, err := r.deflateBalloonLocked(ctx, entry, checked)
		if terminal {
			return nil
		}
		if err != nil {
			firstErr = err
			needsWait = false
		}
	}
	if needsWait {
		if waitErr := r.waitBalloonDeflatedLocked(ctx, entry); waitErr != nil {
			firstErr = waitErr
		}
	}
	if !unsupported && r.needsStatsPark(statsInterval) {
		r.setStatsIntervalLocked(ctx, entry, r.config.StatsIdleIntervalS)
	}
	return firstErr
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
			observeBalloonCall("wait_deflate", metricResultError, started)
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
