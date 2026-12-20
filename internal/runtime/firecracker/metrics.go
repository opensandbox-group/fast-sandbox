package firecracker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	snapshotUpperReflinkFallbackTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_firecracker_snapshot_upper_reflink_fallback_total",
		Help: "Count of frozen upper reflink failures that triggered or were rejected from byte-copy fallback.",
	}, []string{"reason", "outcome"})

	pauseOptimizeAttemptsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_pause_optimize_attempts_total",
		Help: "Count of pre-pause checkpoint optimization attempts classified by outcome.",
	}, []string{"outcome"})

	pauseOptimizeDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_pause_optimize_duration_seconds",
		Help:    "Duration of pre-pause checkpoint optimization phases in seconds.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 11),
	}, []string{"phase"})

	pauseOptimizeReclaimedBytesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "fast_sandbox_pause_optimize_reclaimed_bytes_total",
		Help: "Estimated host VMM RSS bytes reclaimed by pre-pause checkpoint optimization before snapshot capture.",
	})
)
