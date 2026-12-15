package memoryreclaim

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"fast-sandbox/internal/firecrackerconfig"
)

const (
	EnvEnabled = "FAST_SANDBOX_EXPERIMENTAL_SOFT_MEMORY_RECLAIM"

	defaultSoftWatermarkGap   = 0.05
	defaultTargetWatermarkGap = 0.03
)

// Config tunes the experimental L1 soft memory reclaimer.
type Config struct {
	// Enabled turns on the periodic L1 soft memory reclamation loop.
	Enabled bool

	// SoftWatermark and TargetWatermark are aggregate runtime cgroup effective
	// memory ratios (withoutReclaimableFileCache, 0 < Target < Soft < 1) that
	// enter and exit active reclamation. Fastlet derives both below the
	// admission observer's low watermark via WithObserverLowWatermark.
	SoftWatermark   float64
	TargetWatermark float64

	// Interval is the control-loop tick period for watermark and CPU sampling.
	Interval time.Duration

	// IdleCPUThreshold and ActiveCPUThreshold compare per-sandbox CPU usage
	// (delta_cpu_usec / elapsed_usec, where 1.0 = one saturated vCPU): usage
	// below IdleCPUThreshold counts toward IdleDuration; usage above
	// ActiveCPUThreshold triggers immediate CPU-rebound deflation.
	IdleCPUThreshold   float64
	ActiveCPUThreshold float64

	// IdleDuration is the continuous quiet window (no inbound activity and CPU
	// below IdleCPUThreshold) required before a sandbox is eligible for reclaim.
	IdleDuration time.Duration

	// BalloonSafetyFloorMiB is the minimum guest available_memory (MiB) always
	// preserved during virtio-balloon inflation.
	BalloonSafetyFloorMiB int

	// BalloonInflateRatio is the fraction of guest available_memory headroom
	// above BalloonSafetyFloorMiB reclaimed per step, clamped to
	// [BalloonMinStepMiB, BalloonMaxStepMiB].
	BalloonInflateRatio float64
	BalloonMinStepMiB   int
	BalloonMaxStepMiB   int

	// CgroupReclaimStepMiB is the per-step write size (MiB) to
	// <leaf>/memory.reclaim when leaf file_mapped >= MinFileMappedReclaimMiB.
	CgroupReclaimStepMiB    int
	MinFileMappedReclaimMiB int

	// StatsActiveIntervalS is the Firecracker balloon stats polling interval
	// (seconds) while actively reclaiming; the reclaimer waits 1x after
	// activation and 2x after each inflation step for fresh stats.
	// StatsIdleIntervalS is the parked polling interval (65535s) used when idle
	// or saturated because Firecracker rejects runtime 0 <-> non-zero changes.
	StatsActiveIntervalS int
	StatsIdleIntervalS   int

	// MaxSandboxesPerTick caps how many sandboxes are actively mutated
	// (activated or reclaimed) per tick; inspection is bounded to 4x this limit.
	MaxSandboxesPerTick int

	// SnapshotDeflateTimeout bounds the synchronous BeginSnapshot wait for
	// actual_mib == 0 before pausing the VM (0 disables the wait).
	SnapshotDeflateTimeout time.Duration

	// OOMCooldown suppresses reclamation for a sandbox after a guest OOM or
	// host-observed deflate_on_oom event.
	OOMCooldown time.Duration
}

// DefaultConfig returns conservative defaults coordinated below Observer's
// 0.80/0.90 admission watermarks, with the feature disabled by default.
func DefaultConfig() Config {
	return Config{
		Enabled:                 false,
		SoftWatermark:           0.75,
		TargetWatermark:         0.72,
		Interval:                2 * time.Second,
		IdleCPUThreshold:        0.02,
		ActiveCPUThreshold:      0.10,
		IdleDuration:            3 * time.Second,
		BalloonSafetyFloorMiB:   256,
		BalloonInflateRatio:     0.65,
		BalloonMinStepMiB:       32,
		BalloonMaxStepMiB:       512,
		CgroupReclaimStepMiB:    64,
		MinFileMappedReclaimMiB: 16,
		StatsActiveIntervalS:    2,
		StatsIdleIntervalS:      firecrackerconfig.DefaultBalloonStatsIdleIntervalSeconds,
		MaxSandboxesPerTick:     4,
		SnapshotDeflateTimeout:  1 * time.Second,
		OOMCooldown:             60 * time.Second,
	}
}

// ConfigFromEnv reads the opt-in feature flag from the environment and returns
// DefaultConfig. Tuning parameters remain internal or derived from the
// admission observer configuration while this feature is experimental.
func ConfigFromEnv() (Config, error) {
	cfg := DefaultConfig()
	rawEnabled := strings.TrimSpace(os.Getenv(EnvEnabled))
	if rawEnabled == "" {
		return cfg, nil
	}
	enabled, err := strconv.ParseBool(rawEnabled)
	if err != nil {
		return cfg, fmt.Errorf("parse %s: %w", EnvEnabled, err)
	}
	cfg.Enabled = enabled
	if !cfg.Enabled {
		return cfg, nil
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// WithObserverLowWatermark derives SoftWatermark and TargetWatermark below the
// admission observer's low watermark so L1 reclamation buffers admission
// pressure automatically. Out-of-range inputs leave the existing watermarks
// unchanged.
func (c Config) WithObserverLowWatermark(lowWatermark float64) Config {
	if !(lowWatermark > 0 && lowWatermark < 1) || math.IsNaN(lowWatermark) || math.IsInf(lowWatermark, 0) {
		return c
	}
	softGap := math.Min(defaultSoftWatermarkGap, lowWatermark*0.1)
	c.SoftWatermark = lowWatermark - softGap
	targetGap := math.Min(defaultTargetWatermarkGap, c.SoftWatermark*0.1)
	c.TargetWatermark = c.SoftWatermark - targetGap
	return c
}

// Validate checks bounds and ordering invariants of Config.
func (c Config) Validate() error {
	if !(c.TargetWatermark > 0 && c.TargetWatermark < c.SoftWatermark && c.SoftWatermark < 1) {
		return errors.New("soft memory reclaim watermarks must satisfy 0 < target < soft < 1")
	}
	if c.Interval <= 0 || c.IdleDuration <= 0 {
		return errors.New("soft memory reclaim interval and idle duration must be positive")
	}
	if !(c.IdleCPUThreshold > 0 && c.IdleCPUThreshold < c.ActiveCPUThreshold && c.ActiveCPUThreshold <= 1) {
		return errors.New("soft memory reclaim CPU thresholds must satisfy 0 < idle < active <= 1")
	}
	if c.BalloonSafetyFloorMiB <= 0 {
		return errors.New("balloon safety floor must be positive")
	}
	if !(c.BalloonInflateRatio > 0 && c.BalloonInflateRatio <= 0.95) {
		return errors.New("balloon inflate ratio must be in (0, 0.95]")
	}
	if c.BalloonMinStepMiB <= 0 || c.BalloonMaxStepMiB < c.BalloonMinStepMiB {
		return errors.New("invalid balloon step bounds")
	}
	if c.CgroupReclaimStepMiB <= 0 || c.MinFileMappedReclaimMiB < 0 {
		return errors.New("invalid cgroup memory.reclaim step bounds")
	}
	if c.StatsActiveIntervalS <= 0 || c.StatsActiveIntervalS > 65535 || c.StatsIdleIntervalS <= 0 || c.StatsIdleIntervalS > 65535 {
		return errors.New("balloon stats intervals must be in [1, 65535]")
	}
	if c.MaxSandboxesPerTick <= 0 {
		return errors.New("max sandboxes per tick must be positive")
	}
	if c.SnapshotDeflateTimeout < 0 || c.OOMCooldown < 0 {
		return errors.New("timeouts and cooldowns must be non-negative")
	}
	return nil
}
