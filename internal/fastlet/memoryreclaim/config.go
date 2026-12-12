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
	EnvEnabled               = "FAST_SANDBOX_EXPERIMENTAL_SOFT_MEMORY_RECLAIM"
	EnvSoftWatermark         = "FAST_SANDBOX_SOFT_RECLAIM_WATERMARK"
	EnvTargetWatermark       = "FAST_SANDBOX_SOFT_RECLAIM_TARGET_WATERMARK"
	EnvInterval              = "FAST_SANDBOX_SOFT_RECLAIM_INTERVAL"
	EnvIdleDuration          = "FAST_SANDBOX_SOFT_RECLAIM_IDLE_DURATION"
	EnvBalloonSafetyFloorMiB = "FAST_SANDBOX_SOFT_RECLAIM_BALLOON_SAFETY_FLOOR_MIB"
	EnvMaxSandboxesPerTick   = "FAST_SANDBOX_SOFT_RECLAIM_MAX_SANDBOXES_PER_TICK"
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

// ConfigFromEnv parses optional environment overrides. When the feature flag is
// false or unset, it returns Enabled=false without validating tuning overrides.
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
	for _, parse := range []func() error{
		func() error { return parseFloatEnv(EnvSoftWatermark, &cfg.SoftWatermark) },
		func() error { return parseFloatEnv(EnvTargetWatermark, &cfg.TargetWatermark) },
		func() error { return parseDurationEnv(EnvInterval, &cfg.Interval) },
		func() error { return parseDurationEnv(EnvIdleDuration, &cfg.IdleDuration) },
		func() error { return parseIntEnv(EnvBalloonSafetyFloorMiB, &cfg.BalloonSafetyFloorMiB) },
		func() error { return parseIntEnv(EnvMaxSandboxesPerTick, &cfg.MaxSandboxesPerTick) },
	} {
		if err := parse(); err != nil {
			return cfg, err
		}
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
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

func parseFloatEnv(name string, target *float64) error {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return nil
	}
	val, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fmt.Errorf("parse %s: %w", name, err)
	}
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return fmt.Errorf("parse %s: must be a finite number", name)
	}
	*target = val
	return nil
}

func parseIntEnv(name string, target *int) error {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return nil
	}
	val, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("parse %s: %w", name, err)
	}
	*target = val
	return nil
}

func parseDurationEnv(name string, target *time.Duration) error {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return nil
	}
	val, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("parse %s: %w", name, err)
	}
	*target = val
	return nil
}
