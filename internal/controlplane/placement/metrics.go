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
	registryNoCandidate = controlPlaneMetricFactory.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_registry_no_candidate_total",
		Help: "Ranked selections with no eligible Fastlet, counted once per distinct rejection reason in the requested Pool.",
	}, []string{"reason"})
	imageAffinityResult = controlPlaneMetricFactory.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_image_affinity_result_total",
		Help: "Image-affinity outcome for Top-K selections.",
	}, []string{"result"})
	placementAffinityResult = controlPlaneMetricFactory.NewCounterVec(prometheus.CounterOpts{
		Name: "fast_sandbox_placement_affinity_result_total",
		Help: "Fastlet placement-affinity outcome by mode and result.",
	}, []string{"mode", "result"})
)

type filterResult uint8

const (
	filterPass filterResult = iota
	outsidePool
	missingCapability
	excludedFastlet
	missingHeartbeat
	staleHeartbeat
	drainingFastlet
	unavailableRuntime
	notReady
	rejectionCooldown
	noFreeSlots
	incompatibleProfile
	hostMemoryPressure
	resourceAdmissionClosed
	invalidDemand
	insufficientCPU
	insufficientMemory
)

var rejectionLabels = [...]string{
	missingCapability:       "missing_capability",
	excludedFastlet:         "excluded",
	missingHeartbeat:        "missing_heartbeat",
	staleHeartbeat:          "stale_heartbeat",
	drainingFastlet:         "draining",
	unavailableRuntime:      "runtime_unavailable",
	notReady:                "not_ready",
	rejectionCooldown:       "cooldown",
	noFreeSlots:             "no_slots",
	incompatibleProfile:     "incompatible_profile",
	hostMemoryPressure:      "host_memory_pressure",
	resourceAdmissionClosed: "resource_admission_closed",
	invalidDemand:           "invalid_demand",
	insufficientCPU:         "insufficient_cpu",
	insufficientMemory:      "insufficient_memory",
}

// Collect flags while scanning slots so metric updates stay outside slot
// locks and the number of updates is independent of the size of the Pool.
type rejectionSummary [len(rejectionLabels)]bool

func (s rejectionSummary) recordNoCandidate() {
	matched := false
	for reason, label := range rejectionLabels {
		if label != "" && s[reason] {
			registryNoCandidate.WithLabelValues(label).Inc()
			matched = true
		}
	}
	if !matched {
		registryNoCandidate.WithLabelValues("no_matching_pool").Inc()
	}
}

type heartbeatAgeState struct {
	seen bool
	max  float64
}

type heartbeatAgeSummary struct {
	fresh   heartbeatAgeState
	stale   heartbeatAgeState
	missing heartbeatAgeState
}

func (s *heartbeatAgeSummary) observe(lastHeartbeat, now time.Time, staleAfter time.Duration) {
	state := &s.fresh
	age := 0.0
	if lastHeartbeat.IsZero() {
		state = &s.missing
	} else {
		ageDuration := now.Sub(lastHeartbeat)
		if ageDuration < 0 {
			ageDuration = 0
		}
		age = ageDuration.Seconds()
		if ageDuration > staleAfter {
			state = &s.stale
		}
	}
	state.seen = true
	if age > state.max {
		state.max = age
	}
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
			registryHeartbeatAge.WithLabelValues(state.name).Observe(state.age.max)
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
