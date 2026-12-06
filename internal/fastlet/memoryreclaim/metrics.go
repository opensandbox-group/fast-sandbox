package memoryreclaim

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	reclaimedBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_soft_memory_reclaimed_bytes_total",
		Help: "Estimated host memory bytes reclaimed by experimental L1 soft memory reclamation, attributed by method.",
	}, []string{"method"})

	balloonInflatedMiB = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "fast_sandbox_soft_memory_reclaim_balloon_inflated_mib",
		Help: "Current total inflated virtio-balloon target MiB across soft-reclaimed sandboxes in this Fastlet.",
	})

	softReclaimedSandboxes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "fast_sandbox_soft_memory_reclaim_sandboxes",
		Help: "Current count of sandboxes tracked by the L1 soft memory reclaimer partitioned by state.",
	}, []string{"state"})

	balloonAPILatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_soft_memory_reclaim_balloon_api_duration_seconds",
		Help:    "Latency of Firecracker virtio-balloon API calls issued by the L1 soft memory reclaimer.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 13),
	}, []string{"operation", "result"})

	reclaimOOMEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_soft_memory_reclaim_oom_events_total",
		Help: "Aggregate, leaf cgroup, and guest balloon OOM kill deltas observed while the L1 soft memory reclaimer is enabled, correlated with reclaim state.",
	}, []string{"scope", "reclaim_state"})
)

func observeBalloonCall(operation, result string, started time.Time) {
	balloonAPILatency.WithLabelValues(operation, result).Observe(time.Since(started).Seconds())
}
