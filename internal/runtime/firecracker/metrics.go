package firecracker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var snapshotUpperReflinkFallbackTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "fast_sandbox_firecracker_snapshot_upper_reflink_fallback_total",
	Help: "Count of frozen upper reflink failures that triggered or were rejected from byte-copy fallback.",
}, []string{"reason", "outcome"})
