package guestcontrol

import "errors"

const (
	// OptimizeStep* identify per-step records in Response.OptimizeSteps.
	OptimizeStepFreezeWorkloads = "freeze_workloads"
	OptimizeStepSyncRootfs      = "sync_rootfs"
	OptimizeStepTrimRootfs      = "trim_rootfs"
	OptimizeStepDropCaches      = "drop_caches"
	OptimizeStepCompactMemory   = "compact_memory"
	OptimizeStepFlushFPR        = "flush_fpr"

	// OptimizeOutcome* classify individual OptimizeStepResult outcomes.
	OptimizeOutcomeOK                 = "ok"
	OptimizeOutcomeSkippedDisabled    = "skipped_disabled"
	OptimizeOutcomeSkippedNoCgroup    = "skipped_no_cgroup"
	OptimizeOutcomeSkippedUnsupported = "skipped_unsupported"
	OptimizeOutcomeTimedOut           = "timed_out"
	OptimizeOutcomeError              = "error"

	// OptimizeErrorUnsafeKernel is returned in Response.Error when Diff
	// checkpoint optimization is skipped due to init_on_free/page_poison.
	OptimizeErrorUnsafeKernel = "skipped_unsafe_kernel"

	defaultFreezeWorkloadsMs int64 = 500
	defaultFreezeLeaseMs     int64 = 7000
	maxFreezeLeaseMs         int64 = 10000
	defaultSyncRootfsMs      int64 = 1000
	defaultDropCachesMs      int64 = 500
	defaultCompactMemoryMs   int64 = 500
)

type optimizePauseResult struct {
	MemoryBefore    *GuestMemoryStats
	MemoryAfter     *GuestMemoryStats
	WorkloadsFrozen bool
	FrozenCgroup    string
	FPRFlushed      bool
	Steps           []OptimizeStepResult
	UnsafeKernel    bool
	HasStraggler    bool
}

func defaultPauseOptimizeOptions() PauseOptimizeOptions {
	return PauseOptimizeOptions{
		FreezeWorkloadsMs: defaultFreezeWorkloadsMs,
		FreezeLeaseMs:     defaultFreezeLeaseMs,
		SyncRootfsMs:      defaultSyncRootfsMs,
		DropCachesMs:      defaultDropCachesMs,
		CompactMemoryMs:   defaultCompactMemoryMs,
	}
}

func normalizePauseOptimizeOptions(raw *PauseOptimizeOptions) (PauseOptimizeOptions, error) {
	if raw == nil {
		return defaultPauseOptimizeOptions(), nil
	}
	opts := *raw
	if opts.FreezeWorkloadsMs < 0 || opts.FreezeLeaseMs < 0 || opts.SyncRootfsMs < 0 ||
		opts.TrimRootfsMs < 0 || opts.DropCachesMs < 0 || opts.CompactMemoryMs < 0 {
		return PauseOptimizeOptions{}, errors.New("negative optimize step budget")
	}
	if opts.FreezeWorkloadsMs > 0 {
		if opts.FreezeLeaseMs == 0 {
			opts.FreezeLeaseMs = defaultFreezeLeaseMs
		}
		if opts.FreezeLeaseMs > maxFreezeLeaseMs {
			opts.FreezeLeaseMs = maxFreezeLeaseMs
		}
	}
	return opts, nil
}
