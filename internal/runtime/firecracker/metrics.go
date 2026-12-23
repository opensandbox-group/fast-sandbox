package firecracker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const metricLabelOutcome = "outcome"

var (
	snapshotUpperReflinkFallbackTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_firecracker_snapshot_upper_reflink_fallback_total",
		Help: "Count of frozen upper reflink failures that triggered or were rejected from byte-copy fallback.",
	}, []string{"reason", metricLabelOutcome})

	pauseOptimizeAttemptsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_pause_optimize_attempts_total",
		Help: "Count of pre-pause checkpoint optimization attempts classified by outcome.",
	}, []string{metricLabelOutcome})

	pauseOptimizeDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_pause_optimize_duration_seconds",
		Help:    "Duration of pre-pause checkpoint optimization phases in seconds.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 12),
	}, []string{"phase"})

	pauseOptimizeStepDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_pause_optimize_step_duration_seconds",
		Help:    "Duration of individual guest pre-pause optimization steps in seconds.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 11),
	}, []string{"step", metricLabelOutcome})

	pauseOptimizeWorkloadFreezeTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_pause_optimize_workload_freeze_total",
		Help: "Count of pre-pause workload cgroup freeze attempts classified by outcome.",
	}, []string{metricLabelOutcome})

	pauseOptimizeReclaimedBytesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "fast_sandbox_pause_optimize_reclaimed_bytes_total",
		Help: "Estimated host VMM RSS bytes reclaimed by pre-pause checkpoint optimization before snapshot capture.",
	})
)
