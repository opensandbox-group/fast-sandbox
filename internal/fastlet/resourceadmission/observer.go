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

	state           fastletapi.AdmissionState
	reason          fastletapi.AdmissionReason
	highSamples     int
	recoverySamples int
	lastOOMKills    uint64
	initialized     bool
}

func NewObserver(reader Reader, setter StateSetter, config Config) (*Observer, error) {
	if reader == nil || setter == nil {
		return nil, errors.New("memory observer reader and state setter are required")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Observer{reader: reader, setter: setter, config: config, state: fastletapi.AdmissionStateUnknown, reason: fastletapi.AdmissionReasonTelemetryMissing}, nil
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
	return o.state, o.reason
}

func (o *Observer) observe() {
	sample, err := o.reader.Read()
	if sample.NodeCordonedObserved {
		if sample.NodeCordoned {
			// The node is cordoned: stop new admissions before any memory
			// reasoning. The fence outranks the memory verdict, so it holds
			// even while the cgroup or meminfo read is failing.
			o.highSamples = 0
			o.recoverySamples = 0
			o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonNodeUnschedulable)
			return
		}
	} else if o.reason == fastletapi.AdmissionReasonNodeUnschedulable {
		// Blind to the Node: hold the fence instead of guessing, so an
		// unreachable agent can neither lift a cordon nor flap admission.
		return
	}
	hostObservationRequired := o.config.NodeLowWatermark > 0 || o.config.NodeRecoveryWatermark > 0
	if err != nil || sample.MemoryLimitBytes == 0 ||
		(hostObservationRequired && !sample.HostMemoryObserved) {
		o.transition(fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing)
		o.highSamples = 0
		o.recoverySamples = 0
		return
	}

	if o.state == fastletapi.AdmissionStateBlocked && o.reason == fastletapi.AdmissionReasonNodeUnschedulable {
		// The cordon lifted. It was never a memory observation, so do not
		// make the node wait for the memory hysteresis: reopen from a clean
		// baseline and let the cases below re-block on a fresh signal.
		o.highSamples = 0
		o.recoverySamples = 0
		o.transition(fastletapi.AdmissionStateOpen, "")
	}

	firstValidSample := !o.initialized
	oomIncreased := o.initialized && sample.OOMKills > o.lastOOMKills
	o.initialized = true
	o.lastOOMKills = sample.OOMKills
	usageRatio := float64(sample.MemoryCurrentBytes) / float64(sample.MemoryLimitBytes)

	switch {
	case oomIncreased:
		o.highSamples = 0
		o.recoverySamples = 0
		o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletOOMEvent)
		return
	case o.config.NodeLowWatermark > 0 && sample.HostAvailableRatio <= o.config.NodeLowWatermark:
		o.highSamples = 0
		o.recoverySamples = 0
		o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure)
		return
	case o.config.PSIAvg10Threshold > 0 && sample.MemoryPSIAvg10 >= o.config.PSIAvg10Threshold:
		o.highSamples = 0
		o.recoverySamples = 0
		o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletMemoryPSI)
		return
	case usageRatio >= o.config.HighWatermark:
		o.highSamples++
		o.recoverySamples = 0
		if o.highSamples >= o.config.HighSamples {
			o.transition(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonFastletMemoryHighWatermark)
		}
		return
	}

	o.highSamples = 0
	if usageRatio <= o.config.LowWatermark &&
		(o.config.NodeRecoveryWatermark == 0 || sample.HostAvailableRatio >= o.config.NodeRecoveryWatermark) {
		o.recoverySamples++
		if firstValidSample || o.recoverySamples >= o.config.RecoverySamples {
			o.transition(fastletapi.AdmissionStateOpen, "")
		}
		return
	}
	o.recoverySamples = 0
}

func (o *Observer) transition(state fastletapi.AdmissionState, reason fastletapi.AdmissionReason) {
	if o.state == state && o.reason == reason {
		return
	}
	if err := o.setter.SetResourceAdmissionState(state, reason); err != nil {
		return
	}
	o.state = state
	o.reason = reason
}
