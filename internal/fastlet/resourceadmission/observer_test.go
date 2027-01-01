package resourceadmission

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type sequenceReader struct {
	samples []Sample
	errs    []error
	index   int
}

func (r *sequenceReader) Read() (Sample, error) {
	index := r.index
	if index >= len(r.samples) {
		index = len(r.samples) - 1
	}
	r.index++
	if index >= 0 && index < len(r.errs) && r.errs[index] != nil {
		return Sample{}, r.errs[index]
	}
	return r.samples[index], nil
}

type recordingSetter struct {
	states  []fastletapi.AdmissionState
	reasons []fastletapi.AdmissionReason
	err     error
}

func (s *recordingSetter) SetResourceAdmissionState(state fastletapi.AdmissionState, reason fastletapi.AdmissionReason) error {
	if s.err != nil {
		return s.err
	}
	s.states = append(s.states, state)
	s.reasons = append(s.reasons, reason)
	return nil
}

func testConfig() Config {
	config := DefaultConfig()
	config.Interval = time.Millisecond
	config.HighSamples = 2
	config.RecoverySamples = 2
	return config
}

func memorySample(usage uint64, hostAvailable float64) Sample {
	return Sample{MemoryRawBytes: usage, MemoryCurrentBytes: usage, MemoryLimitBytes: 100, HostAvailableRatio: hostAvailable, HostMemoryObserved: true}
}

func requireObservation(t *testing.T, observer *Observer, wantState fastletapi.AdmissionState, wantReason fastletapi.AdmissionReason) {
	t.Helper()
	state, reason := observer.ObserveOnce()
	require.Equal(t, wantState, state)
	require.Equal(t, wantReason, reason)
}

func registerObserverMetrics(t *testing.T, observer *Observer) *prometheus.Registry {
	t.Helper()
	registry := prometheus.NewRegistry()
	require.NoError(t, observer.RegisterMetrics(registry))
	return registry
}

func gatherAdmissionMetrics(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	values := make(map[string]float64, len(families))
	for _, family := range families {
		require.Len(t, family.Metric, 1)
		metric := family.Metric[0]
		require.Empty(t, metric.Label)
		require.NotNil(t, metric.Gauge)
		values[family.GetName()] = metric.Gauge.GetValue()
	}
	return values
}

func expectedAdmissionMetrics(sample Sample, at time.Time) map[string]float64 {
	return map[string]float64{
		"fast_sandbox_fastlet_memory_admission_raw_usage_bytes":                float64(sample.MemoryRawBytes),
		"fast_sandbox_fastlet_memory_admission_adjusted_usage_bytes":           float64(sample.MemoryCurrentBytes),
		"fast_sandbox_fastlet_memory_admission_effective_limit_bytes":          float64(sample.MemoryLimitBytes),
		"fast_sandbox_fastlet_memory_admission_last_success_timestamp_seconds": float64(at.UnixNano()) / 1e9,
	}
}

func TestObserverMetricsLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := memorySample(50, 0.30), memorySample(60, 0.30)
		first.MemoryRawBytes = 95
		second.MemoryRawBytes = 110
		second.MemoryLimitBytes = 120
		reader := &sequenceReader{samples: []Sample{first, second, {HostMemoryObserved: true}}}
		observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
		require.NoError(t, err)
		registry := registerObserverMetrics(t, observer)
		require.Error(t, observer.RegisterMetrics(registry), "duplicate registration must return an error")
		require.Empty(t, gatherAdmissionMetrics(t, registry))
		require.Zero(t, reader.index)

		requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
		require.Equal(t, expectedAdmissionMetrics(first, time.Now()), gatherAdmissionMetrics(t, registry))
		require.Equal(t, 1, reader.index)
		time.Sleep(500 * time.Millisecond)
		requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
		want := expectedAdmissionMetrics(second, time.Now())
		for range 3 {
			time.Sleep(time.Second)
			require.Equal(t, want, gatherAdmissionMetrics(t, registry))
		}
		require.Equal(t, 2, reader.index)

		requireObservation(t, observer, fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
		require.Equal(t, want, gatherAdmissionMetrics(t, registry), "a zero limit invalidates the sample")
	})
}

func TestObserverMetricsConcurrentScrapes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		samples := make([]Sample, 100)
		for i := range samples {
			samples[i] = memorySample(uint64(i+1), 0.30)
			samples[i].MemoryRawBytes = uint64(i + 101)
			samples[i].MemoryLimitBytes = uint64(i + 201)
		}
		observer, err := NewObserver(&sequenceReader{samples: samples}, &recordingSetter{}, testConfig())
		require.NoError(t, err)
		registry := registerObserverMetrics(t, observer)
		observer.ObserveOnce()
		previous := expectedAdmissionMetrics(samples[0], time.Now())
		for _, sample := range samples[1:] {
			time.Sleep(time.Second)
			go observer.ObserveOnce()
			got := gatherAdmissionMetrics(t, registry)
			synctest.Wait()
			current := expectedAdmissionMetrics(sample, time.Now())
			require.Contains(t, []map[string]float64{previous, current}, got)
			previous = current
		}
	})
}

func TestObserverAppliesHighLowWatermarkHysteresis(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 91, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 92, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 85, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 79, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 78, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
	}}
	setter := &recordingSetter{}
	observer, err := NewObserver(reader, setter, testConfig())
	require.NoError(t, err)

	state, _ := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state)
	observer.ObserveOnce()
	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state)
	require.Equal(t, fastletapi.AdmissionReasonFastletMemoryHighWatermark, reason)
	state, _ = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state, "the gap between watermarks preserves the block")
	observer.ObserveOnce()
	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state)
	require.Empty(t, reason)
}

func TestObserverDoesNotChargeSidecarUsageAgainstRuntimeOwnerEnvelope(t *testing.T) {
	// The aggregate Pod observer receives the Pod memory budget (3 GiB), not
	// the 1 GiB runtime-owner envelope. A 1.5 GiB sidecar-inclusive sample is
	// therefore healthy instead of a false high-watermark block.
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 1536, MemoryLimitBytes: 3072, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 1536, MemoryLimitBytes: 3072, HostAvailableRatio: 0.5, HostMemoryObserved: true},
	}}
	observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
	require.NoError(t, err)

	observer.ObserveOnce()
	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state)
	require.Empty(t, reason)
}

func TestObserverBlocksOOMPSIAndNodePressure(t *testing.T) {
	tests := []struct {
		name    string
		samples []Sample
		reason  fastletapi.AdmissionReason
	}{
		{name: "oom increase", samples: []Sample{
			{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, OOMKills: 1, HostAvailableRatio: 0.5, HostMemoryObserved: true},
			{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, OOMKills: 2, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		}, reason: fastletapi.AdmissionReasonFastletOOMEvent},
		{name: "memory PSI", samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, MemoryPSIAvg10: 11, HostAvailableRatio: 0.5, HostMemoryObserved: true}}, reason: fastletapi.AdmissionReasonFastletMemoryPSI},
		{name: "host memory", samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.04, HostMemoryObserved: true}}, reason: fastletapi.AdmissionReasonHostMemoryPressure},
		{name: "host memory exhausted", samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0, HostMemoryObserved: true}}, reason: fastletapi.AdmissionReasonHostMemoryPressure},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			observer, err := NewObserver(&sequenceReader{samples: test.samples}, &recordingSetter{}, testConfig())
			require.NoError(t, err)
			var state fastletapi.AdmissionState
			var reason fastletapi.AdmissionReason
			for range test.samples {
				state, reason = observer.ObserveOnce()
			}
			require.Equal(t, fastletapi.AdmissionStateBlocked, state)
			require.Equal(t, test.reason, reason)
		})
	}
}

func TestObserverRestartsBothRecoveriesBelowHostRecoveryWatermark(t *testing.T) {
	pressured := memorySample(80, 0.05)
	pressured.OOMKills = 1
	pressured.MemoryPSIAvg10 = 10
	recovering := memorySample(80, 0.10)
	recovering.OOMKills = 1
	hostRecoveryInterrupted := recovering
	hostRecoveryInterrupted.HostAvailableRatio = 0.07
	localBetweenWatermarks := recovering
	localBetweenWatermarks.MemoryCurrentBytes = 85
	samples := []Sample{memorySample(50, 0.30), pressured}
	for range 4 {
		samples = append(samples, recovering)
	}
	samples = append(samples, hostRecoveryInterrupted)
	for range 5 {
		samples = append(samples, localBetweenWatermarks)
	}
	for range 5 {
		samples = append(samples, recovering)
	}
	setter := &recordingSetter{}
	observer, err := NewObserver(&sequenceReader{samples: samples}, setter, DefaultConfig())
	require.NoError(t, err)

	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	for range 10 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	}
	for range 5 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletOOMEvent)
	}
	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	require.Equal(t, []fastletapi.AdmissionReason{
		"", fastletapi.AdmissionReasonHostMemoryPressure, fastletapi.AdmissionReasonFastletOOMEvent, "",
	}, setter.reasons)
}

func TestObserverReportsLocalPSIWhenHostRecovers(t *testing.T) {
	highPSI := memorySample(80, 0.30)
	highPSI.MemoryPSIAvg10 = 10
	observer, err := NewObserver(&sequenceReader{samples: []Sample{
		memorySample(50, 0.30), memorySample(50, 0.04),
		memorySample(50, 0.30), highPSI,
		memorySample(80, 0.30), highPSI, memorySample(80, 0.30), memorySample(80, 0.30),
	}}, &recordingSetter{}, testConfig())
	require.NoError(t, err)

	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	for range 2 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	}
	for range 4 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletMemoryPSI)
	}
	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
}

func TestObserverStartsConservativelyBetweenWatermarks(t *testing.T) {
	for _, tc := range []struct {
		name       string
		first      Sample
		recovering Sample
	}{
		{"host between watermarks", memorySample(50, 0.07), memorySample(85, 0.10)},
		{"local between watermarks", memorySample(85, 0.30), memorySample(80, 0.07)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			samples := []Sample{tc.first, tc.recovering, memorySample(80, 0.10)}
			observer, err := NewObserver(&sequenceReader{samples: samples}, &recordingSetter{}, testConfig())
			require.NoError(t, err)
			registry := registerObserverMetrics(t, observer)
			for _, sample := range samples {
				requireObservation(t, observer, fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
				values := gatherAdmissionMetrics(t, registry)
				require.Equal(t, float64(sample.MemoryCurrentBytes), values["fast_sandbox_fastlet_memory_admission_adjusted_usage_bytes"])
			}
			requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
		})
	}
}

func TestObserverFailsClosedAndRestartsRecoveryWhenTelemetryDisappears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		healthy := memorySample(50, 0.30)
		pressured := memorySample(50, 0.04)
		pressured.MemoryPSIAvg10 = 10
		recovered := memorySample(60, 0.30)
		reader := &sequenceReader{
			samples: []Sample{healthy, pressured, healthy, {}, recovered, memorySample(85, 0.30), healthy, healthy},
			errs:    []error{nil, nil, nil, errors.New("cgroup removed")},
		}
		observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
		require.NoError(t, err)
		registry := registerObserverMetrics(t, observer)

		requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
		for range 2 {
			requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
		}
		before := expectedAdmissionMetrics(healthy, time.Now())
		require.Equal(t, before, gatherAdmissionMetrics(t, registry))
		time.Sleep(time.Second)
		requireObservation(t, observer, fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
		require.Equal(t, before, gatherAdmissionMetrics(t, registry))
		time.Sleep(time.Second)
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
		require.Equal(t, expectedAdmissionMetrics(recovered, time.Now()), gatherAdmissionMetrics(t, registry))
		for range 2 {
			requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletMemoryPSI)
		}
		requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	})
}

func TestObserverRetriesPublishingLocalOOMAfterHostRecovers(t *testing.T) {
	recovering := memorySample(85, 0.30)
	recovering.OOMKills = 1
	hostRecovered := recovering
	hostRecovered.MemoryRawBytes = 98
	hostBetweenWatermarks := recovering
	hostBetweenWatermarks.HostAvailableRatio = 0.07
	setter := &recordingSetter{}
	observer, err := NewObserver(&sequenceReader{samples: []Sample{
		memorySample(50, 0.30), memorySample(50, 0.04), recovering, hostRecovered, hostBetweenWatermarks,
	}}, setter, testConfig())
	require.NoError(t, err)
	registry := registerObserverMetrics(t, observer)

	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	for range 2 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	}
	setter.err = errors.New("admission update failed")
	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	require.Equal(t, float64(98), gatherAdmissionMetrics(t, registry)["fast_sandbox_fastlet_memory_admission_raw_usage_bytes"])
	setter.err = nil
	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletOOMEvent)
	require.Equal(t, []fastletapi.AdmissionReason{
		"", fastletapi.AdmissionReasonHostMemoryPressure, fastletapi.AdmissionReasonFastletOOMEvent,
	}, setter.reasons)
}

func TestObserverFailsClosedWhenHostMemoryTelemetryIsMissing(t *testing.T) {
	observer, err := NewObserver(&sequenceReader{samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100}}}, &recordingSetter{}, testConfig())
	require.NoError(t, err)
	registry := registerObserverMetrics(t, observer)
	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateUnknown, state)
	require.Equal(t, fastletapi.AdmissionReasonTelemetryMissing, reason)
	require.Empty(t, gatherAdmissionMetrics(t, registry))
}

func TestObserverAllowsMissingHostTelemetryWhenHostPolicyIsDisabled(t *testing.T) {
	config := testConfig()
	config.NodeLowWatermark = 0
	config.NodeRecoveryWatermark = 0
	observer, err := NewObserver(&sequenceReader{samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100}}}, &recordingSetter{}, config)
	require.NoError(t, err)
	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state)
	require.Empty(t, reason)
}
