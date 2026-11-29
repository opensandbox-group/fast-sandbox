package resourceadmission

import (
	"context"
	"errors"
	"time"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type Sample struct {
	MemoryCurrentBytes uint64
	MemoryLimitBytes   uint64
	OOMKills           uint64
	MemoryPSIAvg10     float64
	HostAvailableRatio float64
	HostMemoryObserved bool
	// NodeCordoned reports that the node is cordoned (spec.unschedulable),
	// as observed through the runtime-agent. It is a maintenance fence, not
	// a memory signal: it blocks admission regardless of the memory
	// telemetry.
	NodeCordoned bool
	// NodeCordonedObserved reports whether the cordon state was observed
	// for this sample. False when the Fastlet has no runtime-agent socket
	// (local mode) or the agent is unreachable.
	NodeCordonedObserved bool
}

type Reader interface {
	Read() (Sample, error)
}

type StateSetter interface {
	SetResourceAdmissionState(fastletapi.AdmissionState, fastletapi.AdmissionReason) error
}

type Config struct {
	Interval              time.Duration
	HighWatermark         float64
	LowWatermark          float64
	HighSamples           int
	RecoverySamples       int
	PSIAvg10Threshold     float64
	NodeLowWatermark      float64
	NodeRecoveryWatermark float64
}

func DefaultConfig() Config {
	return Config{
		Interval: 2 * time.Second, HighWatermark: 0.90, LowWatermark: 0.80,
		HighSamples: 3, RecoverySamples: 5, PSIAvg10Threshold: 10,
		NodeLowWatermark: 0.05, NodeRecoveryWatermark: 0.10,
	}
}

func (c Config) Validate() error {
	if c.Interval <= 0 || c.HighWatermark <= 0 || c.HighWatermark > 1 || c.LowWatermark < 0 || c.LowWatermark >= c.HighWatermark {
		return errors.New("invalid memory observer interval or watermarks")
	}
	if c.HighSamples <= 0 || c.RecoverySamples <= 0 || c.PSIAvg10Threshold < 0 {
		return errors.New("invalid memory observer samples or PSI threshold")
	}
	if c.NodeLowWatermark < 0 || c.NodeRecoveryWatermark < c.NodeLowWatermark || c.NodeRecoveryWatermark > 1 {
		return errors.New("invalid node memory watermarks")
	}
	return nil
}

type Observer struct {
	reader Reader
	setter StateSetter
	config Config

	publishedState  fastletapi.AdmissionState
	publishedReason fastletapi.AdmissionReason

	hostState           fastletapi.AdmissionState
	hostRecoverySamples int

	localState           fastletapi.AdmissionState
	localReason          fastletapi.AdmissionReason
	localHighSamples     int
	localRecoverySamples int
	lastOOMKills         uint64
	initialized          bool
}

func NewObserver(reader Reader, setter StateSetter, config Config) (*Observer, error) {
	if reader == nil || setter == nil {
		return nil, errors.New("memory observer reader and state setter are required")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Observer{
		reader: reader, setter: setter, config: config,
		publishedState: fastletapi.AdmissionStateUnknown, publishedReason: fastletapi.AdmissionReasonTelemetryMissing,
		hostState: fastletapi.AdmissionStateUnknown, localState: fastletapi.AdmissionStateUnknown,
	}, nil
}

func (o *Observer) Run(ctx context.Context) {
	_ = o.setter.SetResourceAdmissionState(fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
	o.observe()
	ticker := time.NewTicker(o.config.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.observe()
		}
	}
}

func (o *Observer) ObserveOnce() (fastletapi.AdmissionState, fastletapi.AdmissionReason) {
	o.observe()
	return o.publishedState, o.publishedReason
}

func (o *Observer) observe() {
	sample, err := o.reader.Read()
	telemetryInvalid := false
	hostObservationRequired := o.config.NodeLowWatermark > 0 || o.config.NodeRecoveryWatermark > 0
	if err != nil || sample.MemoryLimitBytes == 0 ||
		(hostObservationRequired && !sample.HostMemoryObserved) {
		telemetryInvalid = true
		o.hostRecoverySamples = 0
		o.localHighSamples = 0
		o.localRecoverySamples = 0
		// A telemetry gap invalidates healthy observations but does not clear pressure.
		if o.hostState == fastletapi.AdmissionStateOpen {
			o.hostState = fastletapi.AdmissionStateUnknown
		}
		if o.localState == fastletapi.AdmissionStateOpen {
			o.localState = fastletapi.AdmissionStateUnknown
		}
	} else {
		firstValidSample := !o.initialized
		oomIncreased := o.initialized && sample.OOMKills > o.lastOOMKills
		o.initialized = true
		o.lastOOMKills = sample.OOMKills

		hostWasBlocked := o.hostState == fastletapi.AdmissionStateBlocked
		o.observeHostMemory(sample.HostAvailableRatio, firstValidSample)
		hostRecovered := hostWasBlocked && o.hostState == fastletapi.AdmissionStateOpen
		o.observeLocalMemory(sample, oomIncreased, firstValidSample, hostRecovered)
	}
	o.publish(sample, telemetryInvalid)
}

// publish applies the cordon override to the memory verdict. The memory
// state machines keep running on every sample, cordoned or not, so
// uncordoning publishes the current verdict: a memory block held before the
// cordon is not lost, and a node whose memory is healthy opens without an
// extra hysteresis wait. The cordon itself outranks both the memory verdict
// and a telemetry gap.
func (o *Observer) publish(sample Sample, telemetryInvalid bool) {
	holdingFence := o.publishedState == fastletapi.AdmissionStateBlocked &&
		o.publishedReason == fastletapi.AdmissionReasonNodeUnschedulable
	switch {
	case sample.NodeCordonedObserved && sample.NodeCordoned:
		o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonNodeUnschedulable)
	case !sample.NodeCordonedObserved && holdingFence:
		// Blind to the Node: hold the fence instead of guessing, so an
		// unreachable agent can neither lift a cordon nor flap admission.
		return
	case telemetryInvalid:
		o.transition(fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
	case o.hostState == fastletapi.AdmissionStateBlocked:
		o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
	case o.localState == fastletapi.AdmissionStateBlocked:
		o.transition(fastletapi.AdmissionStateBlocked, o.localReason)
	case o.hostState == fastletapi.AdmissionStateOpen && o.localState == fastletapi.AdmissionStateOpen:
		o.transition(fastletapi.AdmissionStateOpen, "")
	default:
		o.transition(fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
	}
}

func (o *Observer) observeHostMemory(availableRatio float64, firstValidSample bool) {
	switch {
	case o.config.NodeRecoveryWatermark == 0:
		o.hostState = fastletapi.AdmissionStateOpen
	case o.config.NodeLowWatermark > 0 && availableRatio <= o.config.NodeLowWatermark:
		o.hostRecoverySamples = 0
		o.hostState = fastletapi.AdmissionStateBlocked
	case availableRatio >= o.config.NodeRecoveryWatermark && o.hostState != fastletapi.AdmissionStateOpen:
		o.hostRecoverySamples++
		if firstValidSample || o.hostRecoverySamples >= o.config.RecoverySamples {
			o.hostState = fastletapi.AdmissionStateOpen
		}
	default:
		o.hostRecoverySamples = 0
	}
}

func (o *Observer) observeLocalMemory(sample Sample, oomIncreased, firstValidSample, hostRecovered bool) {
	usageRatio := float64(sample.MemoryCurrentBytes) / float64(sample.MemoryLimitBytes)

	switch {
	case oomIncreased:
		o.localHighSamples = 0
		o.localRecoverySamples = 0
		o.localState = fastletapi.AdmissionStateBlocked
		o.localReason = fastletapi.AdmissionReasonFastletOOMEvent
	case o.config.PSIAvg10Threshold > 0 && sample.MemoryPSIAvg10 >= o.config.PSIAvg10Threshold:
		o.localHighSamples = 0
		o.localRecoverySamples = 0
		o.localState = fastletapi.AdmissionStateBlocked
		o.localReason = fastletapi.AdmissionReasonFastletMemoryPSI
	case usageRatio >= o.config.HighWatermark:
		o.localHighSamples++
		o.localRecoverySamples = 0
		// When host pressure clears, keep admission closed if local usage is already high.
		if o.localHighSamples >= o.config.HighSamples || (hostRecovered && o.localState != fastletapi.AdmissionStateBlocked) {
			o.localState = fastletapi.AdmissionStateBlocked
			o.localReason = fastletapi.AdmissionReasonFastletMemoryHighWatermark
		}
	case usageRatio <= o.config.LowWatermark &&
		(o.config.NodeRecoveryWatermark == 0 || sample.HostAvailableRatio >= o.config.NodeRecoveryWatermark):
		o.localHighSamples = 0
		if o.localState != fastletapi.AdmissionStateOpen {
			o.localRecoverySamples++
			if firstValidSample || o.localRecoverySamples >= o.config.RecoverySamples {
				o.localState = fastletapi.AdmissionStateOpen
				o.localReason = ""
			}
		}
	default:
		o.localHighSamples = 0
		o.localRecoverySamples = 0
	}
}

func (o *Observer) transition(state fastletapi.AdmissionState, reason fastletapi.AdmissionReason) {
	if o.publishedState == state && o.publishedReason == reason {
		return
	}
	if err := o.setter.SetResourceAdmissionState(state, reason); err != nil {
		return
	}
	o.publishedState = state
	o.publishedReason = reason
}
