package resourceadmission

import (
	"errors"
	"testing"
	"time"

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
	return Sample{MemoryCurrentBytes: usage, MemoryLimitBytes: 100, HostAvailableRatio: hostAvailable, HostMemoryObserved: true}
}

func requireObservation(t *testing.T, observer *Observer, wantState fastletapi.AdmissionState, wantReason fastletapi.AdmissionReason) {
	t.Helper()
	state, reason := observer.ObserveOnce()
	require.Equal(t, wantState, state)
	require.Equal(t, wantReason, reason)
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

// TestObserverBlocksOnCordonedNode is the Fastlet half of #282: a cordoned
// node turns the resource admission BLOCKED with the maintenance reason, which
// the heartbeat and Create responses carry like HOST_MEMORY_PRESSURE.
func TestObserverBlocksOnCordonedNode(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true, NodeCordoned: true, NodeCordonedObserved: true},
	}}
	observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
	require.NoError(t, err)

	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state)
	require.Empty(t, reason)

	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state)
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)
}

// TestObserverCordonOutranksMissingMemoryTelemetry keeps the fence decisive
// while the cgroup read is failing: the maintenance signal does not depend on
// the memory telemetry, and UNKNOWN would leave the reason unactionable.
func TestObserverCordonOutranksMissingMemoryTelemetry(t *testing.T) {
	reader := WithNodeFence(
		&sequenceReader{samples: []Sample{{}}, errs: []error{errors.New("cgroup removed")}},
		func() (bool, bool) { return true, true },
	)
	observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
	require.NoError(t, err)

	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state)
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)
}

// TestObserverUncordonPublishesTheMemoryVerdict keeps the cordon from being a
// memory reset: the memory state machines run while cordoned, so lifting the
// cordon publishes the current verdict. A healthy node opens without an extra
// hysteresis wait, and a node whose memory was blocked before the cordon
// stays blocked.
func TestObserverUncordonPublishesTheMemoryVerdict(t *testing.T) {
	for _, tc := range []struct {
		name       string
		usage      uint64
		wantState  fastletapi.AdmissionState
		wantReason fastletapi.AdmissionReason
	}{
		{name: "healthy memory reopens", usage: 50, wantState: fastletapi.AdmissionStateOpen},
		{name: "memory block survives", usage: 95, wantState: fastletapi.AdmissionStateBlocked, wantReason: fastletapi.AdmissionReasonFastletMemoryHighWatermark},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &sequenceReader{samples: []Sample{
				{MemoryCurrentBytes: tc.usage, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true, NodeCordoned: true, NodeCordonedObserved: true},
				{MemoryCurrentBytes: tc.usage, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true, NodeCordoned: false, NodeCordonedObserved: true},
			}}
			observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
			require.NoError(t, err)

			state, reason := observer.ObserveOnce()
			require.Equal(t, fastletapi.AdmissionStateBlocked, state)
			require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)

			state, reason = observer.ObserveOnce()
			require.Equal(t, tc.wantState, state)
			require.Equal(t, tc.wantReason, reason)
		})
	}
}

// TestObserverHoldsTheFenceWhileTheNodeIsUnobservable keeps an unreachable
// agent from both lifting a cordon and flapping admission.
func TestObserverHoldsTheFenceWhileTheNodeIsUnobservable(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true, NodeCordoned: true, NodeCordonedObserved: true},
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true},
	}}
	setter := &recordingSetter{}
	observer, err := NewObserver(reader, setter, testConfig())
	require.NoError(t, err)

	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state)
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)

	transitions := len(setter.states)
	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state, "no node observation must not open admission")
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)
	require.Len(t, setter.states, transitions, "holding the fence must not write a redundant state")
}

// TestObserverBoundsTheBlindFenceHold pins the bounded-hold contract: the
// fence rides out a short Node-observation gap as BLOCKED, but once the gap
// exceeds the grace window the observer publishes UNKNOWN with
// NODE_CORDON_UNOBSERVED — admission stays rejected, and operators see the
// degradation. A returning observation clears the degraded state.
func TestObserverBoundsTheBlindFenceHold(t *testing.T) {
	healthy := func() Sample {
		return Sample{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true}
	}
	cordoned := healthy()
	cordoned.NodeCordoned = true
	cordoned.NodeCordonedObserved = true
	uncordoned := healthy()
	uncordoned.NodeCordonedObserved = true
	samples := []Sample{cordoned}
	for range 2 {
		samples = append(samples, healthy()) // blind: no cordon observation
	}
	samples = append(samples, uncordoned) // observation returns
	reader := &sequenceReader{samples: samples}
	setter := &recordingSetter{}
	config := testConfig()
	config.CordonBlindSamples = 2
	observer, err := NewObserver(reader, setter, config)
	require.NoError(t, err)

	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state)
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)

	transitions := len(setter.states)
	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state, "within the grace window the fence holds as BLOCKED")
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)
	require.Len(t, setter.states, transitions, "holding the fence must not write a redundant state")

	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateUnknown, state, "past the grace window the hold surfaces as UNKNOWN")
	require.Equal(t, fastletapi.AdmissionReasonNodeCordonUnobserved, reason)

	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state, "a returning observation must clear the degraded hold")
	require.Empty(t, reason)
}

// TestObserverBlindFenceStaysHeldPastTheGraceWindow keeps the degraded
// UNKNOWN from being lifted by memory verdicts while the Node remains
// unobservable: a healthy memory sample must not open admission.
func TestObserverBlindFenceStaysHeldPastTheGraceWindow(t *testing.T) {
	cordoned := memorySample(50, 0.30)
	cordoned.NodeCordoned = true
	cordoned.NodeCordonedObserved = true
	samples := []Sample{cordoned}
	for range 3 {
		samples = append(samples, memorySample(50, 0.30))
	}
	reader := &sequenceReader{samples: samples}
	setter := &recordingSetter{}
	config := testConfig()
	config.CordonBlindSamples = 2
	observer, err := NewObserver(reader, setter, config)
	require.NoError(t, err)

	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonNodeUnschedulable)
	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonNodeUnschedulable)
	for range 2 {
		requireObservation(t, observer, fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonNodeCordonUnobserved)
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
			observer, err := NewObserver(&sequenceReader{samples: []Sample{
				tc.first, tc.recovering, memorySample(80, 0.10),
			}}, &recordingSetter{}, testConfig())
			require.NoError(t, err)
			for range 3 {
				requireObservation(t, observer, fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
			}
			requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
		})
	}
}

func TestObserverFailsClosedAndRestartsRecoveryWhenTelemetryDisappears(t *testing.T) {
	healthy := memorySample(50, 0.30)
	pressured := memorySample(50, 0.04)
	pressured.MemoryPSIAvg10 = 10
	reader := &sequenceReader{
		samples: []Sample{healthy, pressured, healthy, {}, healthy, memorySample(85, 0.30), healthy, healthy},
		errs:    []error{nil, nil, nil, errors.New("cgroup removed")},
	}
	observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
	require.NoError(t, err)

	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	for range 2 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	}
	requireObservation(t, observer, fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	for range 2 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletMemoryPSI)
	}
	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
}

func TestObserverRetriesPublishingLocalOOMAfterHostRecovers(t *testing.T) {
	recovering := memorySample(85, 0.30)
	recovering.OOMKills = 1
	hostBetweenWatermarks := recovering
	hostBetweenWatermarks.HostAvailableRatio = 0.07
	setter := &recordingSetter{}
	observer, err := NewObserver(&sequenceReader{samples: []Sample{
		memorySample(50, 0.30), memorySample(50, 0.04), recovering, recovering, hostBetweenWatermarks,
	}}, setter, testConfig())
	require.NoError(t, err)

	requireObservation(t, observer, fastletapi.AdmissionStateOpen, "")
	for range 2 {
		requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	}
	setter.err = errors.New("admission update failed")
	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	setter.err = nil
	requireObservation(t, observer, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletOOMEvent)
	require.Equal(t, []fastletapi.AdmissionReason{
		"", fastletapi.AdmissionReasonHostMemoryPressure, fastletapi.AdmissionReasonFastletOOMEvent,
	}, setter.reasons)
}

func TestObserverFailsClosedWhenHostMemoryTelemetryIsMissing(t *testing.T) {
	observer, err := NewObserver(&sequenceReader{samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100}}}, &recordingSetter{}, testConfig())
	require.NoError(t, err)
	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateUnknown, state)
	require.Equal(t, fastletapi.AdmissionReasonTelemetryMissing, reason)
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
