package memoryreclaim

import (
	"context"
	"sort"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"fast-sandbox/internal/observability"
)

const (
	reclaimExhaustedBackoffMin = 30 * time.Second
	reclaimExhaustedBackoffMax = 120 * time.Second
	maxConsecutiveDefers       = 4
)

type reclaimCandidate struct {
	entry          *sandboxEntry
	epoch          uint64
	idleSince      time.Time
	readyToAdvance bool
}

type pathOutcome int

const (
	pathOutcomeExhausted pathOutcome = iota
	pathOutcomeWaitingNoIPC
	pathOutcomeWaitingIPC
	pathOutcomeActivated
	pathOutcomeReclaimed
)

type sandboxReclaimOutcome int

const (
	sandboxOutcomeWaitingNoIPC sandboxReclaimOutcome = iota
	sandboxOutcomeInspected
	sandboxOutcomeProgressed
)

func (r *Reclaimer) runActiveReclaimCycle(ctx context.Context, initialUsage float64) {
	running := r.lister.ListRunningSandboxesForReclaim()
	candidates := r.sampleAndRankCandidates(ctx, running)
	if len(candidates) == 0 {
		return
	}

	cycleCtx, span := observability.Start(ctx, "fastlet.memory_reclaim.cycle",
		attribute.Float64("fast_sandbox.memory_usage_ratio", initialUsage),
		attribute.Int("fast_sandbox.reclaim_candidates", len(candidates)),
	)
	var cycleErr error
	var processed, inspected int
	defer func() {
		span.SetAttributes(
			attribute.Int("fast_sandbox.reclaim_progressed", processed),
			attribute.Int("fast_sandbox.reclaim_inspected", inspected),
		)
		observability.End(span, cycleErr)
	}()

	var parkAfterExit, retryDeflateAfterExit []*sandboxEntry
	maxInspected := r.config.MaxSandboxesPerTick * 4
	recheckAggregate := false
	for _, cand := range candidates {
		if cycleCtx.Err() != nil || processed >= r.config.MaxSandboxesPerTick || inspected >= maxInspected {
			break
		}
		if recheckAggregate {
			recheckAggregate = false
			sample, err := r.agg.Read()
			if err == nil && sample.MemoryLimitBytes > 0 {
				ratio := float64(sample.MemoryCurrentBytes) / float64(sample.MemoryLimitBytes)
				if ratio <= r.config.TargetWatermark {
					r.mu.Lock()
					r.reclaimActive = false
					_, retryDeflateAfterExit, parkAfterExit = r.collectBelowWatermarkWorkLocked()
					r.mu.Unlock()
					break
				}
			}
		}
		switch r.reclaimOneSandbox(cycleCtx, cand.entry, cand.epoch) {
		case sandboxOutcomeProgressed:
			processed++
			inspected++
			recheckAggregate = true
		case sandboxOutcomeInspected:
			inspected++
		case sandboxOutcomeWaitingNoIPC:
			// Pure wait-window skip (zero balloon IPC and zero cgroup reclaim write):
			// do not consume per-tick budget.
		}
	}
	for _, entry := range retryDeflateAfterExit {
		r.launchAsyncDeflate(entry, "deflate_retry")
	}
	for _, entry := range parkAfterExit {
		r.parkStatsInterval(cycleCtx, entry)
	}
}

func (r *Reclaimer) sampleAndRankCandidates(ctx context.Context, running []ManagedSandbox) []reclaimCandidate {
	now := r.now()
	liveSet := make(map[string]struct{}, len(running))
	for _, sb := range running {
		liveSet[sb.SandboxUID] = struct{}{}
	}

	// Read CPU usage outside r.mu to keep critical sections tiny.
	cpuReadings := make(map[string]uint64, len(running))
	for _, sb := range running {
		if ctx.Err() != nil {
			break
		}
		if usec, err := r.leaves.ReadSandboxCPUUsageUsec(sb.SandboxUID); err == nil {
			cpuReadings[sb.SandboxUID] = usec
		}
	}

	var candidates []reclaimCandidate
	var toWake []*sandboxEntry
	var toPark []*sandboxEntry

	r.mu.Lock()
	for uid, entry := range r.sandboxes {
		if _, alive := liveSet[uid]; !alive && !entry.snapshotting {
			delete(r.sandboxes, uid)
		}
	}

	for _, sb := range running {
		cand, wakeEntry, parkEntry := r.classifySandboxLocked(sb, cpuReadings, now)
		if wakeEntry != nil {
			toWake = append(toWake, wakeEntry)
		}
		if parkEntry != nil {
			toPark = append(toPark, parkEntry)
		}
		if cand != nil {
			candidates = append(candidates, *cand)
		}
	}
	r.updateGaugesLocked()
	r.mu.Unlock()

	for _, entry := range toWake {
		r.launchAsyncDeflate(entry, "cpu_rebound")
	}
	for _, entry := range toPark {
		r.parkStatsInterval(ctx, entry)
	}

	// Prefer already-activated sandboxes whose stats wait window has elapsed so
	// we complete reclamation on active VMs before widening stats polling to
	// additional idle VMs; within each tier, prefer longest-idle first.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].readyToAdvance != candidates[j].readyToAdvance {
			return candidates[i].readyToAdvance
		}
		if candidates[i].idleSince.Equal(candidates[j].idleSince) {
			return candidates[i].entry.uid < candidates[j].entry.uid
		}
		return candidates[i].idleSince.Before(candidates[j].idleSince)
	})
	return candidates
}

func (r *Reclaimer) classifySandboxLocked(
	sb ManagedSandbox,
	cpuReadings map[string]uint64,
	now time.Time,
) (*reclaimCandidate, *sandboxEntry, *sandboxEntry) {
	if _, pendingReset := r.pendingRecoveryReset[sb.SandboxUID]; pendingReset {
		return nil, nil, nil
	}
	entry := r.getOrCreateEntryLocked(sb.SandboxUID, sb.MemoryMiB)
	if sb.MemoryMiB > 0 {
		entry.memoryMiB = sb.MemoryMiB
	}
	if entry.snapshotting {
		return nil, nil, nil
	}
	usec, hasCPU := cpuReadings[sb.SandboxUID]
	if entry.state == stateActive && entry.inflatedMiB > 0 {
		if hasCPU {
			sampleCPUUtilLocked(entry, usec, now, 3*r.config.Interval)
		}
		return nil, entry, nil
	}
	if !hasCPU {
		return nil, nil, nil
	}
	cpuUtil, prevSample, valid := sampleCPUUtilLocked(entry, usec, now, 3*r.config.Interval)
	if !valid {
		return nil, nil, nil
	}
	// Active/moderate CPU detection MUST run before backoff/unsupported skips so
	// self-waking inflated VMs always clear backoff and deflate immediately.
	if cpuUtil > r.config.ActiveCPUThreshold {
		entry.lastActivity = now
		entry.idleSince = time.Time{}
		entry.state = stateActive
		entry.epoch++
		resetBackoffLocked(entry)
		if entry.inflatedMiB > 0 || r.needsStatsPark(entry.statsInterval) {
			return nil, entry, nil
		}
		return nil, nil, nil
	}
	if cpuUtil >= r.config.IdleCPUThreshold {
		entry.idleSince = time.Time{}
		resetBackoffLocked(entry)
		if entry.state == stateIdle {
			entry.state = stateActive
		}
		if !entry.balloonUnsupported && r.needsStatsPark(entry.statsInterval) {
			return nil, nil, entry
		}
		return nil, nil, nil
	}
	r.recordIdleStartLocked(entry, prevSample, now)
	if !r.isIdleCandidateReadyLocked(entry, now) {
		return nil, nil, nil
	}
	if entry.state == stateActive {
		entry.state = stateIdle
	}
	readyToAdvance := r.balloon != nil && entry.balloonChecked && !entry.balloonUnsupported &&
		entry.statsInterval == r.config.StatsActiveIntervalS &&
		r.balloonWaitElapsed(entry.statsActivatedAt, entry.lastBalloonUpdate, now)
	return &reclaimCandidate{
		entry:          entry,
		epoch:          entry.epoch,
		idleSince:      entry.idleSince,
		readyToAdvance: readyToAdvance,
	}, nil, nil
}

func (r *Reclaimer) recordIdleStartLocked(entry *sandboxEntry, prevSample, now time.Time) {
	if !entry.idleSince.IsZero() {
		return
	}
	idleStart := prevSample
	if idleStart.IsZero() {
		idleStart = now
	}
	if !entry.lastActivity.IsZero() && entry.lastActivity.After(idleStart) {
		idleStart = entry.lastActivity
	}
	entry.idleSince = idleStart
}

func (r *Reclaimer) isIdleCandidateReadyLocked(entry *sandboxEntry, now time.Time) bool {
	if now.Sub(entry.idleSince) < r.config.IdleDuration ||
		(!entry.lastActivity.IsZero() && now.Sub(entry.lastActivity) < r.config.IdleDuration) ||
		!now.After(entry.cooldownUntil) ||
		(!entry.reclaimBackoffUntil.IsZero() && now.Before(entry.reclaimBackoffUntil)) {
		return false
	}
	balloonUnavailable := r.balloon == nil || (entry.balloonChecked && entry.balloonUnsupported)
	return !(balloonUnavailable && r.cgroupReclaimUnsupported.Load())
}

func sampleCPUUtilLocked(entry *sandboxEntry, currentUsec uint64, now time.Time, maxAge time.Duration) (float64, time.Time, bool) {
	if !entry.hasCPUSample {
		entry.lastCPUUsec = currentUsec
		entry.lastCPUSample = now
		entry.hasCPUSample = true
		return 0, time.Time{}, false
	}
	prevSample := entry.lastCPUSample
	elapsed := now.Sub(prevSample)
	if elapsed <= 0 || (maxAge > 0 && elapsed > maxAge) || currentUsec < entry.lastCPUUsec {
		entry.lastCPUUsec = currentUsec
		entry.lastCPUSample = now
		entry.idleSince = time.Time{}
		return 0, time.Time{}, false
	}
	deltaUsec := currentUsec - entry.lastCPUUsec
	entry.lastCPUUsec = currentUsec
	entry.lastCPUSample = now
	return float64(deltaUsec) / float64(elapsed.Microseconds()), prevSample, true
}

func (r *Reclaimer) reclaimOneSandbox(ctx context.Context, entry *sandboxEntry, expectedEpoch uint64) sandboxReclaimOutcome {
	entry.opMu.Lock()
	defer entry.opMu.Unlock()

	if !r.entryEligible(entry, expectedEpoch) {
		return sandboxOutcomeWaitingNoIPC
	}

	beforeStat, beforeErr := r.leaves.ReadSandboxMemoryStat(entry.uid)
	if beforeErr == nil {
		r.recordLeafOOM(entry, beforeStat.OOMKills)
	}

	// Step 1: bounded virtio-balloon inflation to reclaim host anon (Guest Page Cache/slabs).
	balloonOutcome := pathOutcomeExhausted
	if r.balloon != nil {
		balloonOutcome = r.reclaimViaBalloonLocked(ctx, entry, expectedEpoch)
	}

	if !r.entryEligible(entry, expectedEpoch) {
		if balloonOutcome == pathOutcomeActivated || balloonOutcome == pathOutcomeReclaimed {
			return sandboxOutcomeProgressed
		}
		return sandboxOutcomeInspected
	}

	// Step 2: bounded <leaf>/memory.reclaim to evict cold unmodified file_mapped pages.
	cgroupOutcome, cgroupDidWrite := r.reclaimViaCgroupLocked(ctx, entry, expectedEpoch, beforeStat, beforeErr)

	if balloonOutcome == pathOutcomeReclaimed || cgroupOutcome == pathOutcomeReclaimed {
		r.mu.Lock()
		if r.isEntryEligibleLocked(entry, expectedEpoch) {
			entry.reclaimBackoffUntil = time.Time{}
			entry.reclaimBackoffStep = 0
			entry.consecutiveDefers = 0
			if cgroupOutcome == pathOutcomeReclaimed {
				entry.cgroupBackoffUntil = time.Time{}
			}
		}
		r.mu.Unlock()
		return sandboxOutcomeProgressed
	}
	if balloonOutcome == pathOutcomeActivated {
		r.mu.Lock()
		if r.isEntryEligibleLocked(entry, expectedEpoch) {
			entry.consecutiveDefers = 0
		}
		r.mu.Unlock()
		return sandboxOutcomeProgressed
	}
	if balloonOutcome == pathOutcomeExhausted && cgroupOutcome == pathOutcomeExhausted {
		r.applyExhaustedBackoffAndParkLocked(ctx, entry, expectedEpoch)
		return sandboxOutcomeInspected
	}
	if balloonOutcome == pathOutcomeWaitingNoIPC && cgroupOutcome == pathOutcomeExhausted && !cgroupDidWrite {
		return sandboxOutcomeWaitingNoIPC
	}
	return sandboxOutcomeInspected
}

func (r *Reclaimer) applyExhaustedBackoffAndParkLocked(ctx context.Context, entry *sandboxEntry, expectedEpoch uint64) {
	now := r.now()
	var shouldPark bool
	r.mu.Lock()
	if r.isEntryEligibleLocked(entry, expectedEpoch) {
		delay := exhaustedBackoffDuration(entry.reclaimBackoffStep)
		entry.reclaimBackoffUntil = now.Add(delay)
		if entry.reclaimBackoffStep < 2 {
			entry.reclaimBackoffStep++
		}
		entry.consecutiveDefers = 0
		shouldPark = r.balloon != nil && !entry.balloonUnsupported && r.needsStatsPark(entry.statsInterval)
	}
	r.mu.Unlock()

	if shouldPark {
		parkCtx, parkCancel := context.WithTimeout(ctx, balloonCallTimeout)
		_ = r.setStatsIntervalLocked(parkCtx, entry, r.config.StatsIdleIntervalS)
		parkCancel()
	}
}

func (r *Reclaimer) deferSandbox(ctx context.Context, entry *sandboxEntry, expectedEpoch uint64, delay time.Duration) {
	if delay <= 0 {
		return
	}
	until := r.now().Add(delay)
	escalate := false
	r.mu.Lock()
	if r.isEntryEligibleLocked(entry, expectedEpoch) {
		entry.consecutiveDefers++
		if entry.consecutiveDefers >= maxConsecutiveDefers {
			escalate = true
		} else if until.After(entry.reclaimBackoffUntil) {
			entry.reclaimBackoffUntil = until
		}
	}
	r.mu.Unlock()
	if escalate {
		r.applyExhaustedBackoffAndParkLocked(ctx, entry, expectedEpoch)
	}
}

func resetBackoffLocked(entry *sandboxEntry) {
	entry.reclaimBackoffUntil = time.Time{}
	entry.reclaimBackoffStep = 0
	entry.consecutiveDefers = 0
	entry.cgroupBackoffUntil = time.Time{}
}

func exhaustedBackoffDuration(step int) time.Duration {
	if step <= 0 {
		return reclaimExhaustedBackoffMin
	}
	delay := reclaimExhaustedBackoffMin << step
	if delay > reclaimExhaustedBackoffMax || delay <= 0 {
		return reclaimExhaustedBackoffMax
	}
	return delay
}
