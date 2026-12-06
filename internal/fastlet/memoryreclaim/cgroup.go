package memoryreclaim

import (
	"errors"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/fastlet/podcgroup"
)

const cgroupMinProgressBytes = 1 * mibBytes

func (r *Reclaimer) reclaimViaCgroupLocked(
	entry *sandboxEntry,
	expectedEpoch uint64,
	beforeStat podcgroup.SandboxMemoryStat,
	beforeErr error,
) (pathOutcome, bool) {
	if r.cgroupReclaimUnsupported.Load() {
		return pathOutcomeExhausted, false
	}
	minWait := time.Duration(r.config.StatsActiveIntervalS) * time.Second
	if beforeErr != nil {
		r.deferSandbox(entry, expectedEpoch, minWait)
		return pathOutcomeWaitingIPC, false
	}
	minBytes := uint64(r.config.MinFileMappedReclaimMiB) * mibBytes
	if beforeStat.FileMappedBytes < minBytes {
		return pathOutcomeExhausted, false
	}
	if !r.entryEligible(entry, expectedEpoch) {
		return pathOutcomeWaitingIPC, false
	}

	stepBytes := uint64(r.config.CgroupReclaimStepMiB) * mibBytes
	if err := r.leaves.ReclaimSandboxMemory(entry.uid, stepBytes); err != nil {
		if errors.Is(err, podcgroup.ErrMemoryReclaimUnsupported) {
			if r.cgroupReclaimUnsupported.CompareAndSwap(false, true) {
				klog.InfoS("host kernel does not expose cgroup v2 memory.reclaim; disabling cgroup file_mapped reclaim path", "err", err)
			}
			return pathOutcomeExhausted, true
		}
		r.deferSandbox(entry, expectedEpoch, minWait)
		return pathOutcomeWaitingIPC, true
	}

	afterStat, afterErr := r.leaves.ReadSandboxMemoryStat(entry.uid)
	if afterErr != nil {
		r.deferSandbox(entry, expectedEpoch, minWait)
		return pathOutcomeWaitingIPC, true
	}
	var evictedBytes uint64
	if beforeStat.FileMappedBytes > afterStat.FileMappedBytes {
		evictedBytes = beforeStat.FileMappedBytes - afterStat.FileMappedBytes
		reclaimedBytesTotal.WithLabelValues("cgroup_reclaim").Add(float64(evictedBytes))
	}
	// Linux >= 5.19 returns EAGAIN (swallowed as nil by podcgroup) when remaining
	// file_mapped pages are hot/unevictable; require actual eviction progress so
	// hot pages above MinFileMappedReclaimMiB do not pin the sandbox at queue head.
	if evictedBytes < cgroupMinProgressBytes {
		return pathOutcomeExhausted, true
	}

	r.mu.Lock()
	if r.isEntryEligibleLocked(entry, expectedEpoch) {
		entry.state = stateReclaiming
		r.updateGaugesLocked()
	}
	r.mu.Unlock()
	return pathOutcomeReclaimed, true
}

func (r *Reclaimer) recordLeafOOM(entry *sandboxEntry, currentOOM uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry.hasLeafOOM && currentOOM > entry.lastLeafOOM {
		stateLabel := "idle_below_watermark"
		if entry.state == stateReclaiming || entry.inflatedMiB > 0 {
			stateLabel = "reclaimed_sandbox"
		} else if r.reclaimActive {
			stateLabel = "active_reclaiming"
		}
		reclaimOOMEventsTotal.WithLabelValues("leaf", stateLabel).Add(float64(currentOOM - entry.lastLeafOOM))
	}
	entry.lastLeafOOM = currentOOM
	entry.hasLeafOOM = true
}
