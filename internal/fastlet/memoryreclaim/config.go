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
	Enabled                 bool
	SoftWatermark           float64
	TargetWatermark         float64
	Interval                time.Duration
	IdleCPUThreshold        float64
	ActiveCPUThreshold      float64
	IdleDuration            time.Duration
	BalloonSafetyFloorMiB   int
	BalloonInflateRatio     float64
	BalloonMinStepMiB       int
	BalloonMaxStepMiB       int
	CgroupReclaimStepMiB    int
	MinFileMappedReclaimMiB int
	StatsActiveIntervalS    int
	StatsIdleIntervalS      int
	MaxSandboxesPerTick     int
	SnapshotDeflateTimeout  time.Duration
	OOMCooldown             time.Duration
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
