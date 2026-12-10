package memoryreclaim

import (
	"errors"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	registerMetricsOnce sync.Once

	reclaimedBytesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_soft_memory_reclaimed_bytes_total",
		Help: "Estimated host memory bytes reclaimed by experimental L1 soft memory reclamation, attributed by method.",
	}, []string{"method"})

	balloonInflatedMiB = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "fast_sandbox_soft_memory_reclaim_balloon_inflated_mib",
		Help: "Current total inflated virtio-balloon target MiB across soft-reclaimed sandboxes in this Fastlet.",
	})

	softReclaimedSandboxes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "fast_sandbox_soft_memory_reclaim_sandboxes",
		Help: "Current count of sandboxes tracked by the L1 soft memory reclaimer partitioned by state.",
	}, []string{"state"})

	balloonAPILatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_soft_memory_reclaim_balloon_api_duration_seconds",
		Help:    "Latency of Firecracker virtio-balloon API calls issued by the L1 soft memory reclaimer.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 13),
	}, []string{"operation", "result"})

	reclaimOOMEventsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_soft_memory_reclaim_oom_events_total",
		Help: "Aggregate, leaf cgroup, and guest balloon OOM kill deltas observed while the L1 soft memory reclaimer is enabled, correlated with reclaim state.",
	}, []string{"scope", "reclaim_state"})
)

func registerMetrics() {
	registerMetricsOnce.Do(func() {
		for _, collector := range []prometheus.Collector{
			reclaimedBytesTotal,
			balloonInflatedMiB,
			softReclaimedSandboxes,
			balloonAPILatency,
			reclaimOOMEventsTotal,
		} {
			if err := prometheus.DefaultRegisterer.Register(collector); err != nil {
				var alreadyRegistered prometheus.AlreadyRegisteredError
				if !errors.As(err, &alreadyRegistered) {
					panic(err)
				}
			}
		}
	})
}

func observeBalloonCall(operation, result string, started time.Time) {
	balloonAPILatency.WithLabelValues(operation, result).Observe(time.Since(started).Seconds())
}
