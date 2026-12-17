package firecracker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	checkpointUploadCanceledInGraceTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "fast_sandbox_checkpoint_upload_canceled_in_grace_total",
		Help: "Total number of PauseSandbox checkpoint uploads canceled during the delayed upload grace window.",
	})
	checkpointUploadCanceledInGraceSavedBytesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "fast_sandbox_checkpoint_upload_canceled_in_grace_saved_bytes_total",
		Help: "Total newly staged checkpoint bytes avoided from OCI registry upload by grace-window cancellation.",
	})
	checkpointUploadEarlyFlushedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_checkpoint_upload_early_flushed_total",
		Help: "Total number of delayed PauseSandbox checkpoint uploads flushed before grace-window expiry.",
	}, []string{"reason"})
)
