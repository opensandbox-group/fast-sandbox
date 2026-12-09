package sandbox

import (
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// The READY completion wait outlives the sub-second stage buckets, so it has
// its own histogram; a RUNTIME_READY create must not sample it.
func TestReadyWaitHasItsOwnHistogram(t *testing.T) {
	runtime := newAdmissionRuntime()
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-uid-a", RuntimeName: "test-runtime"})
	require.NoError(t, err)
	for _, tc := range []struct {
		sandbox    string
		completion fastletapi.CreateCompletion
	}{
		{"sb-runtime-ready", fastletapi.CreateCompletionRuntimeReady},
		{"sb-ready", fastletapi.CreateCompletionReady},
	} {
		_, err := manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID: "request-" + tc.sandbox, SpecGeneration: 1, Completion: tc.completion,
			Identity: fastletapi.SandboxIdentity{SandboxUID: tc.sandbox, Namespace: "default", Name: tc.sandbox, InstanceGeneration: 1, RuntimeInstanceID: "runtime-" + tc.sandbox, AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"},
			Sandbox:  fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
		})
		require.NoError(t, err)
	}
	require.Equal(t, uint64(1), gatheredHistogramSamples(t, "fast_sandbox_fastlet_ready_wait_latency_seconds",
		map[string]string{"runtime": "test-runtime", "result": "success"}))
}

func TestAdmissionMetricsUseBoundedOutcomeLabels(t *testing.T) {
	accepted := fastletAdmissionTotal.WithLabelValues("test-reserve", "accepted", "none")
	rejected := fastletAdmissionTotal.WithLabelValues("test-reserve", "rejected", string(fastletapi.ErrorCapacityRejected))
	failed := fastletAdmissionTotal.WithLabelValues("test-reserve", "error", "unknown")
	acceptedBefore := gatheredMetricValue(t, "fast_sandbox_fastlet_admission_total", map[string]string{"operation": "test-reserve", "result": "accepted", "reason": "none"})
	rejectedBefore := gatheredMetricValue(t, "fast_sandbox_fastlet_admission_total", map[string]string{"operation": "test-reserve", "result": "rejected", "reason": string(fastletapi.ErrorCapacityRejected)})
	failedBefore := gatheredMetricValue(t, "fast_sandbox_fastlet_admission_total", map[string]string{"operation": "test-reserve", "result": "error", "reason": "unknown"})

	recordAdmission("test-reserve", nil)
	recordAdmission("test-reserve", &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full"})
	recordAdmission("test-reserve", errors.New("transport failure"))

	_ = accepted
	_ = rejected
	_ = failed
	require.Equal(t, acceptedBefore+1, gatheredMetricValue(t, "fast_sandbox_fastlet_admission_total", map[string]string{"operation": "test-reserve", "result": "accepted", "reason": "none"}))
	require.Equal(t, rejectedBefore+1, gatheredMetricValue(t, "fast_sandbox_fastlet_admission_total", map[string]string{"operation": "test-reserve", "result": "rejected", "reason": string(fastletapi.ErrorCapacityRejected)}))
	require.Equal(t, failedBefore+1, gatheredMetricValue(t, "fast_sandbox_fastlet_admission_total", map[string]string{"operation": "test-reserve", "result": "error", "reason": "unknown"}))
}

func TestAdmissionStatusMetricsReflectLatestSnapshot(t *testing.T) {
	recordAdmissionStatus(fastletapi.AdmissionStatus{
		Capacity: 8, Used: 7, Creating: 1, Running: 3, Deleting: 1,
		Resources: &fastletapi.ResourceAdmissionStatus{
			Version: "v2", Epoch: "epoch-a", Revision: 4,
			Capacity:  fastletapi.SandboxResourceVector{CPU: "2", Memory: "8Gi"},
			Committed: fastletapi.SandboxResourceVector{CPU: "1", Memory: "4Gi"},
			State:     fastletapi.AdmissionStateBlocked, Reason: fastletapi.AdmissionReasonFastletMemoryHighWatermark,
		},
	})

	require.Equal(t, float64(8), gatheredMetricValue(t, "fast_sandbox_fastlet_admission_slots", map[string]string{"state": "capacity"}))
	require.Equal(t, float64(7), gatheredMetricValue(t, "fast_sandbox_fastlet_admission_slots", map[string]string{"state": "used"}))
	require.Equal(t, float64(1), gatheredMetricValue(t, "fast_sandbox_fastlet_admission_slots", map[string]string{"state": "creating"}))
	require.Equal(t, float64(3), gatheredMetricValue(t, "fast_sandbox_fastlet_admission_slots", map[string]string{"state": "running"}))
	require.Equal(t, float64(1), gatheredMetricValue(t, "fast_sandbox_fastlet_admission_slots", map[string]string{"state": "deleting"}))
	require.Equal(t, float64(1), gatheredMetricValue(t, "fast_sandbox_fastlet_resource_admission_state", map[string]string{
		"state": string(fastletapi.AdmissionStateBlocked), "reason": string(fastletapi.AdmissionReasonFastletMemoryHighWatermark),
	}))
}

func TestUserProcessStartMetricsRejectUnprovenSupervisorStart(t *testing.T) {
	observedCounter := userProcessStartObservationTotal.WithLabelValues("test-runtime", "test-revision", string(fastletapi.UserProcessStartRuntimeDirect), "observed")
	unavailableCounter := userProcessStartObservationTotal.WithLabelValues("test-runtime", "test-revision", string(fastletapi.UserProcessStartSandboxInitUnreported), "unavailable")
	observedHistogram := userProcessStartLatency.WithLabelValues("test-runtime", "test-revision", string(fastletapi.UserProcessStartRuntimeDirect))
	_ = observedCounter
	_ = unavailableCounter
	_ = observedHistogram
	observedBefore := gatheredMetricValue(t, "fast_sandbox_user_process_start_observation_total", map[string]string{
		"runtime": "test-runtime", "infra_revision": "test-revision", "source": string(fastletapi.UserProcessStartRuntimeDirect), "result": "observed",
	})
	unavailableBefore := gatheredMetricValue(t, "fast_sandbox_user_process_start_observation_total", map[string]string{
		"runtime": "test-runtime", "infra_revision": "test-revision", "source": string(fastletapi.UserProcessStartSandboxInitUnreported), "result": "unavailable",
	})
	histogramBefore := gatheredHistogramCount(t, "fast_sandbox_user_process_start_latency_seconds", map[string]string{
		"runtime": "test-runtime", "infra_revision": "test-revision", "source": string(fastletapi.UserProcessStartRuntimeDirect),
	})

	started := time.Unix(1700000000, 0)
	observeUserProcessStart("test-runtime", "test-revision", started, &SandboxMetadata{
		UserProcessStartedAt: started.Add(40 * time.Millisecond), UserProcessStartSource: fastletapi.UserProcessStartRuntimeDirect,
	})
	observeUserProcessStart("test-runtime", "test-revision", started, &SandboxMetadata{
		UserProcessStartSource: fastletapi.UserProcessStartSandboxInitUnreported,
	})

	require.Equal(t, observedBefore+1, gatheredMetricValue(t, "fast_sandbox_user_process_start_observation_total", map[string]string{
		"runtime": "test-runtime", "infra_revision": "test-revision", "source": string(fastletapi.UserProcessStartRuntimeDirect), "result": "observed",
	}))
	require.Equal(t, unavailableBefore+1, gatheredMetricValue(t, "fast_sandbox_user_process_start_observation_total", map[string]string{
		"runtime": "test-runtime", "infra_revision": "test-revision", "source": string(fastletapi.UserProcessStartSandboxInitUnreported), "result": "unavailable",
	}))
	require.Equal(t, histogramBefore+1, gatheredHistogramCount(t, "fast_sandbox_user_process_start_latency_seconds", map[string]string{
		"runtime": "test-runtime", "infra_revision": "test-revision", "source": string(fastletapi.UserProcessStartRuntimeDirect),
	}))
}

// gatheredHistogramSamples sums the sample count of the histogram series
// carrying exactly labels, or zero when the series does not exist yet.
func gatheredHistogramSamples(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var count uint64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.Metric {
			if metric.Histogram == nil || len(metric.Label) != len(labels) {
				continue
			}
			matched := true
			for _, pair := range metric.Label {
				if labels[pair.GetName()] != pair.GetValue() {
					matched = false
					break
				}
			}
			if matched {
				count += metric.Histogram.GetSampleCount()
			}
		}
	}
	return count
}

func gatheredMetricValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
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
			if !matches {
				continue
			}
			if metric.Counter != nil {
				return metric.Counter.GetValue()
			}
			if metric.Gauge != nil {
				return metric.Gauge.GetValue()
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", name, labels)
	return 0
}

func gatheredHistogramCount(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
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
	t.Fatalf("histogram %s with labels %v not found", name, labels)
	return 0
}
