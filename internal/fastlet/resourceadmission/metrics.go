package resourceadmission

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const admissionMetricPrefix = "fast_sandbox_fastlet_memory_admission_"

var (
	rawUsageDesc = prometheus.NewDesc(admissionMetricPrefix+"raw_usage_bytes",
		"Cgroup memory.current in bytes before the admission cache deduction.", nil, nil)
	adjustedUsageDesc = prometheus.NewDesc(admissionMetricPrefix+"adjusted_usage_bytes",
		"Memory usage in bytes used for admission after excluding reclaimable file cache.", nil, nil)
	effectiveLimitDesc = prometheus.NewDesc(admissionMetricPrefix+"effective_limit_bytes",
		"Effective memory limit in bytes used for admission.", nil, nil)
	lastSuccessDesc = prometheus.NewDesc(admissionMetricPrefix+"last_success_timestamp_seconds",
		"Unix time in seconds of the last valid memory admission sample.", nil, nil)
)

type admissionSnapshot struct {
	sample           Sample
	timestampSeconds float64
}

type admissionMetrics struct {
	latest atomic.Pointer[admissionSnapshot]
}

func (o *Observer) RegisterMetrics(reg prometheus.Registerer) error {
	return reg.Register(&o.metrics)
}

func (m *admissionMetrics) record(sample Sample) {
	m.latest.Store(&admissionSnapshot{
		sample:           sample,
		timestampSeconds: float64(time.Now().UnixNano()) / 1e9,
	})
}

func (m *admissionMetrics) Describe(out chan<- *prometheus.Desc) {
	out <- rawUsageDesc
	out <- adjustedUsageDesc
	out <- effectiveLimitDesc
	out <- lastSuccessDesc
}

func (m *admissionMetrics) Collect(out chan<- prometheus.Metric) {
	snapshot := m.latest.Load()
	if snapshot == nil {
		return
	}
	out <- prometheus.MustNewConstMetric(rawUsageDesc, prometheus.GaugeValue, float64(snapshot.sample.MemoryRawBytes))
	out <- prometheus.MustNewConstMetric(adjustedUsageDesc, prometheus.GaugeValue, float64(snapshot.sample.MemoryCurrentBytes))
	out <- prometheus.MustNewConstMetric(effectiveLimitDesc, prometheus.GaugeValue, float64(snapshot.sample.MemoryLimitBytes))
	out <- prometheus.MustNewConstMetric(lastSuccessDesc, prometheus.GaugeValue, snapshot.timestampSeconds)
}
