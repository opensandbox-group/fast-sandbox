package placement

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	controlPlaneMetricFactory = promauto.With(controllermetrics.Registry)
	registryHeartbeatAge      = controlPlaneMetricFactory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_registry_heartbeat_age_seconds",
		Help:    "Maximum Fastlet heartbeat age per state when Top-K evaluates the local registry.",
		Buckets: []float64{1, 2, 5, 10, 20, 30, 45, 60, 120, 300},
	}, []string{"state"})
	registryCandidateCount = controlPlaneMetricFactory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fast_sandbox_registry_candidate_count",
		Help:    "Number of Fastlet candidates before and after hard filtering.",
		Buckets: []float64{0, 1, 2, 3, 5, 10, 20, 50, 100, 250, 500, 1000, 2500, 5000},
	}, []string{"state"})
	imageAffinityResult = controlPlaneMetricFactory.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_image_affinity_result_total",
		Help: "Image-affinity outcome for Top-K selections.",
	}, []string{"result"})
	placementAffinityResult = controlPlaneMetricFactory.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_placement_affinity_result_total",
		Help: "Fastlet placement-affinity outcome by mode and result.",
	}, []string{"mode", "result"})
)

type heartbeatAgeState struct {
	seen bool
	max  time.Duration
}

type heartbeatAgeSummary struct {
	fresh   heartbeatAgeState
	stale   heartbeatAgeState
	missing heartbeatAgeState
}

func (s *heartbeatAgeSummary) observe(lastHeartbeat, now time.Time, staleAfter time.Duration) bool {
	if lastHeartbeat.IsZero() {
		s.missing.seen = true
		return false
	}
	ageDuration := now.Sub(lastHeartbeat)
	if ageDuration < 0 {
		ageDuration = 0
	}
	if ageDuration > staleAfter {
		s.stale.seen = true
		if ageDuration > s.stale.max {
			s.stale.max = ageDuration
		}
		return false
	}
	s.fresh.seen = true
	if ageDuration > s.fresh.max {
		s.fresh.max = ageDuration
	}
	return true
}

func recordHeartbeatAgeSummary(summary heartbeatAgeSummary) {
	for _, state := range []struct {
		name string
		age  heartbeatAgeState
	}{
		{name: "fresh", age: summary.fresh},
		{name: "stale", age: summary.stale},
		{name: "missing", age: summary.missing},
	} {
		if state.age.seen {
			registryHeartbeatAge.WithLabelValues(state.name).Observe(state.age.max.Seconds())
		}
	}
}

func recordTopK(watched, eligible int, requestedImage string, selectedImageHit bool) {
	registryCandidateCount.WithLabelValues("watched").Observe(float64(watched))
	registryCandidateCount.WithLabelValues("eligible").Observe(float64(eligible))
	result := "not_requested"
	if requestedImage != "" {
		result = "no_candidate"
		if eligible > 0 {
			result = "miss"
			if selectedImageHit {
				result = "hit"
			}
		}
	}
	imageAffinityResult.WithLabelValues(result).Inc()
}

// RecordPlacementAffinity records a bounded-label placement affinity outcome.
// Orchestrator-level hard-affinity rejections (such as ReserveLocal conflicts)
// share this counter with registry-level selections.
func RecordPlacementAffinity(mode AffinityMode, result string) {
	placementAffinityResult.WithLabelValues(string(mode), result).Inc()
}
