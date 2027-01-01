package placement

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func noCandidateCount(t *testing.T, reason string) float64 {
	t.Helper()
	registryNoCandidate.WithLabelValues(reason)
	return gatheredCounterValue(t, "fast_sandbox_registry_no_candidate_total", map[string]string{"reason": reason})
}

func TestNoCandidateCountsEachPoolReasonOncePerFailedSelection(t *testing.T) {
	registry := NewInMemoryRegistry()
	other := readyFastlet("other", 0, 2)
	other.PoolName = "different"
	other.RuntimeReady = false
	seedFastlet(t, registry, other)
	request := candidate("", "request")
	noPool := noCandidateCount(t, "no_matching_pool")
	unavailable := noCandidateCount(t, "runtime_unavailable")
	require.Empty(t, registry.TopK(request, 1))
	require.Equal(t, noPool+1, noCandidateCount(t, "no_matching_pool"))

	seedFastlet(t, registry, readyFastlet("full-a", 2, 2))
	seedFastlet(t, registry, readyFastlet("full-b", 2, 2))
	draining := readyFastlet("draining", 2, 2)
	draining.Draining = true
	seedFastlet(t, registry, draining)
	full := noCandidateCount(t, "no_slots")
	drain := noCandidateCount(t, "draining")
	request.Affinity = FastletAffinity{Mode: AffinityPreferred, FastletName: "full-a"}
	require.Empty(t, registry.TopK(request, 1))
	require.Equal(t, full+1, noCandidateCount(t, "no_slots"))
	require.Equal(t, drain+1, noCandidateCount(t, "draining"))
	require.Equal(t, unavailable, noCandidateCount(t, "runtime_unavailable"))
	require.Equal(t, noPool+1, noCandidateCount(t, "no_matching_pool"))

	seedFastlet(t, registry, readyFastlet("fallback", 0, 2))
	require.Len(t, registry.TopK(request, 1), 1)
	request.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "full-a", PodUID: "uid-full-a"}
	_, err := registry.SelectCandidates(request, 1)
	require.Error(t, err)
	require.Equal(t, full+1, noCandidateCount(t, "no_slots"))
	require.Equal(t, drain+1, noCandidateCount(t, "draining"))
}

func TestNoCandidateClassifiesRankedRejections(t *testing.T) {
	for _, tc := range []struct {
		reason string
		mutate func(*FastletInfo)
	}{
		{"stale_heartbeat", func(f *FastletInfo) { f.LastHeartbeat = registryNow.Add(-time.Minute) }},
		{"runtime_unavailable", func(f *FastletInfo) { f.RuntimeReady = false }},
		{"incompatible_profile", func(f *FastletInfo) { f.ResourceProfileHash = "old" }},
		{"resource_admission_closed", func(f *FastletInfo) { f.Admission.Resources.State = fastletapi.AdmissionStateBlocked }},
		{"insufficient_cpu", func(f *FastletInfo) { f.Admission.Resources.Committed.CPU = "4" }},
		{"insufficient_cpu", func(f *FastletInfo) { f.Admission.Resources.Committed.CPU = "3500m" }},
		{"insufficient_memory", func(f *FastletInfo) { f.Admission.Resources.Committed.Memory = "8Gi" }},
		{"insufficient_memory", func(f *FastletInfo) { f.Admission.Resources.Committed.Memory = "7Gi" }},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			registry := NewInMemoryRegistry()
			info := resourceAwareFastlet("target", 1, fastletapi.AdmissionStateOpen, 1)
			tc.mutate(&info)
			seedFastlet(t, registry, info)
			before := noCandidateCount(t, tc.reason)
			require.Empty(t, registry.TopK(resourceAwareCandidate("app"), 1))
			require.Equal(t, before+1, noCandidateCount(t, tc.reason))
		})
	}
}

func TestTopKMetricsClassifyImageAffinityWithoutIdentityLabels(t *testing.T) {
	hit := imageAffinityResult.WithLabelValues("hit")
	miss := imageAffinityResult.WithLabelValues("miss")
	hitBefore := gatheredCounterValue(t, "fast_sandbox_image_affinity_result_total", map[string]string{"result": "hit"})
	missBefore := gatheredCounterValue(t, "fast_sandbox_image_affinity_result_total", map[string]string{"result": "miss"})

	recordTopK(1, 1, "registry.example/app:v1", true)
	recordTopK(1, 1, "registry.example/app:v1", false)

	_ = hit
	_ = miss
	require.Equal(t, hitBefore+1, gatheredCounterValue(t, "fast_sandbox_image_affinity_result_total", map[string]string{"result": "hit"}))
	require.Equal(t, missBefore+1, gatheredCounterValue(t, "fast_sandbox_image_affinity_result_total", map[string]string{"result": "miss"}))
}

func TestHeartbeatAgeSummaryEmitsAtMostOneSamplePerState(t *testing.T) {
	now := time.Unix(1000, 0)
	beforeFresh := gatheredHistogramCount(t, "fast_sandbox_registry_heartbeat_age_seconds", map[string]string{"state": "fresh"})
	beforeStale := gatheredHistogramCount(t, "fast_sandbox_registry_heartbeat_age_seconds", map[string]string{"state": "stale"})
	beforeMissing := gatheredHistogramCount(t, "fast_sandbox_registry_heartbeat_age_seconds", map[string]string{"state": "missing"})

	summary := heartbeatAgeSummary{}
	summary.observe(now.Add(-time.Second), now, 30*time.Second)
	summary.observe(now.Add(-2*time.Second), now, 30*time.Second)
	summary.observe(now.Add(-time.Minute), now, 30*time.Second)
	summary.observe(now.Add(-2*time.Minute), now, 30*time.Second)
	summary.observe(time.Time{}, now, 30*time.Second)
	summary.observe(time.Time{}, now, 30*time.Second)
	recordHeartbeatAgeSummary(summary)

	require.Equal(t, beforeFresh+1, gatheredHistogramCount(t, "fast_sandbox_registry_heartbeat_age_seconds", map[string]string{"state": "fresh"}))
	require.Equal(t, beforeStale+1, gatheredHistogramCount(t, "fast_sandbox_registry_heartbeat_age_seconds", map[string]string{"state": "stale"}))
	require.Equal(t, beforeMissing+1, gatheredHistogramCount(t, "fast_sandbox_registry_heartbeat_age_seconds", map[string]string{"state": "missing"}))
}

func gatheredCounterValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := controllermetrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			matches := len(metric.Label) == len(labels)
			for _, pair := range metric.Label {
				if labels[pair.GetName()] != pair.GetValue() {
					matches = false
					break
				}
			}
			if matches && metric.Counter != nil {
				return metric.Counter.GetValue()
			}
		}
	}
	t.Fatalf("counter %s with labels %v not found", name, labels)
	return 0
}

func gatheredHistogramCount(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	families, err := controllermetrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			matches := len(metric.Label) == len(labels)
			for _, pair := range metric.Label {
				if labels[pair.GetName()] != pair.GetValue() {
					matches = false
					break
				}
			}
			if matches && metric.Histogram != nil {
				return metric.Histogram.GetSampleCount()
			}
		}
	}
	return 0
}
