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
}

func (s *recordingSetter) SetResourceAdmissionState(state fastletapi.AdmissionState, reason fastletapi.AdmissionReason) error {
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

// TestObserverUncordonReopensWithoutMemoryHysteresis guards the expensive
// edge: usage between the low and high watermarks never opens the memory gate
// on its own, so a lifting cordon must reopen instead of leaving the Fastlet
// fenced with a stale maintenance reason.
func TestObserverUncordonReopensWithoutMemoryHysteresis(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 85, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true, NodeCordoned: true, NodeCordonedObserved: true},
		{MemoryCurrentBytes: 85, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true, NodeCordoned: false, NodeCordonedObserved: true},
	}}
	observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
	require.NoError(t, err)

	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateBlocked, state)
	require.Equal(t, fastletapi.AdmissionReasonNodeUnschedulable, reason)

	state, reason = observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateOpen, state)
	require.Empty(t, reason)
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

func TestObserverFailsClosedWhenTelemetryDisappears(t *testing.T) {
	reader := &sequenceReader{
		samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100, HostAvailableRatio: 0.5, HostMemoryObserved: true}, {}},
		errs:    []error{nil, errors.New("cgroup removed")},
	}
	observer, err := NewObserver(reader, &recordingSetter{}, testConfig())
	require.NoError(t, err)
	observer.ObserveOnce()
	state, reason := observer.ObserveOnce()
	require.Equal(t, fastletapi.AdmissionStateUnknown, state)
	require.Equal(t, fastletapi.AdmissionReasonTelemetryMissing, reason)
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
