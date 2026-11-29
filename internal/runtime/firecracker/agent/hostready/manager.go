package hostready

import (
	"context"
	"path/filepath"
	"sync"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
)

// DefaultInterval is the recheck cadence: frequent enough to pull the
// labels within minutes of a host healing (e.g. after the KVM module is
// reloaded), rare enough to be free.
const DefaultInterval = 5 * time.Minute

// DefaultFailureRetryInterval is the shorter recheck cadence used after a
// failed readiness pass so a node whose daemon recovers shortly after a
// timeout is relabeled promptly instead of waiting the full DefaultInterval.
const DefaultFailureRetryInterval = 15 * time.Second

// DefaultCordonWatchInterval is the cadence of the cordon-only Node read.
// The full readiness pass is minutes by design (it installs assets and runs
// host checks), but a cordon should fence admission in seconds, so the
// cordon observation runs in its own lightweight loop.
const DefaultCordonWatchInterval = 10 * time.Second

// Settings is the mutable subset of the manager configuration, re-read
// before every pass (a mounted ConfigMap file can retune the thresholds,
// the asset source and the cadence without a restart).
type Settings struct {
	Check    CheckConfig
	Assets   *AssetConfig
	Interval time.Duration
}

// ManagerConfig assembles the readiness manager.
type ManagerConfig struct {
	// NodeName is the Node object to label (the DaemonSet injects
	// spec.nodeName). Empty disables node writes (checks-only mode).
	NodeName string
	// Check carries the paths and thresholds of the checks.
	Check CheckConfig
	// Assets configures the Firecracker asset installation; the agent
	// config always produces one (a pass installs before it checks).
	// Tests may pass nil to keep a pass checks-only.
	Assets *AssetConfig
	// Interval is the recheck cadence (0 = DefaultInterval).
	Interval time.Duration
	// FailureRetryInterval is the recheck cadence after a failed pass
	// (0 = DefaultFailureRetryInterval, capped by Interval).
	FailureRetryInterval time.Duration
	// CordonWatchInterval is the cadence of the cordon-only Node read
	// (0 = DefaultCordonWatchInterval).
	CordonWatchInterval time.Duration
	// Settings re-reads the mutable subset before every pass (hot config
	// reload); nil keeps the static config above. A reload error keeps
	// the previous settings (a broken config edit never stops the loop).
	Settings func() (Settings, error)
	// Probes overrides the host observations (tests).
	Probes Probes
	// Client performs the node writes; nil keeps the checks local (no
	// labels or condition are written).
	Client NodeClient
}

// Manager runs the check/install/label loop: one full pass at startup,
// then a recheck every interval. Every pass converges the node labels and
// the FirecrackerReady condition onto the latest report; a degraded host
// loses its labels until the next healthy pass.
type Manager struct {
	config     ManagerConfig
	reconciler *NodeReconciler
	// current is the settings of the upcoming pass (Run-goroutine only).
	current Settings

	mu      sync.RWMutex
	last    *Report
	checked time.Time
}

// NewManager assembles the readiness manager.
func NewManager(config ManagerConfig) *Manager {
	manager := &Manager{config: config}
	manager.current = manager.staticSettings()
	if config.Client != nil && config.NodeName != "" {
		manager.reconciler = NewNodeReconciler(config.Client, config.NodeName)
	}
	return manager
}

// staticSettings renders the fixed config as the initial settings.
func (m *Manager) staticSettings() Settings {
	interval := m.config.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	return Settings{Check: m.config.Check, Assets: m.config.Assets, Interval: interval}
}

// reloadSettings refreshes the mutable subset; an error (or a Settings
// func absent) keeps whatever is loaded.
func (m *Manager) reloadSettings() {
	if m.config.Settings == nil {
		return
	}
	settings, err := m.config.Settings()
	if err != nil {
		klog.ErrorS(err, "host readiness settings reload failed; keeping the previous settings")
		return
	}
	if settings.Interval <= 0 {
		settings.Interval = DefaultInterval
	}
	m.current = settings
}

// Run executes passes until the context is canceled. The first pass runs
// immediately; every error is logged and folded into the next pass — the
// manager never takes the agent down (the node keeps serving pulls).
func (m *Manager) Run(ctx context.Context) {
	m.reloadSettings()
	ready := m.pass(ctx)
	for {
		timer := time.NewTimer(m.nextDelay(ready))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		m.reloadSettings()
		ready = m.pass(ctx)
	}
}

func (m *Manager) nextDelay(ready bool) time.Duration {
	if ready {
		return m.current.Interval
	}
	retry := m.config.FailureRetryInterval
	if retry <= 0 {
		retry = DefaultFailureRetryInterval
	}
	if retry > m.current.Interval {
		return m.current.Interval
	}
	return retry
}

// RunCordonWatch observes spec.unschedulable on its own short cadence until
// the context is canceled. The full readiness pass stays minutes-long; this
// loop only reads the Node, so a cordon fences admission without waiting
// for the next pass. A manager without a Node client (checks-only mode) has
// nothing to observe and returns immediately.
func (m *Manager) RunCordonWatch(ctx context.Context) {
	if m.reconciler == nil {
		return
	}
	interval := m.config.CordonWatchInterval
	if interval <= 0 {
		interval = DefaultCordonWatchInterval
	}
	m.reconciler.ObserveCordon(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.reconciler.ObserveCordon(ctx)
		}
	}
}

// pass runs one full check/install/label cycle and reports whether the host is ready.
func (m *Manager) pass(ctx context.Context) bool {
	klog.InfoS("host readiness pass started")
	var assetErr error
	if m.current.Assets != nil {
		if err := m.current.Assets.Ensure(ctx); err != nil {
			assetErr = err
			// The fc-assets check below fails on the same condition;
			// the error detail goes to the log for diagnosis.
			klog.ErrorS(err, "firecracker asset installation failed; the fc-assets check will report the outcome")
		}
	}
	report := runChecks(ctx, m.current.Check, m.config.Probes)
	if assetErr != nil {
		report.fail("fc-assets-install", assetErr.Error())
		report.summarize()
	}
	for _, check := range report.Checks {
		if check.Status == StatusWarn {
			klog.Warningf("host readiness %s: %s", check.Name, check.Detail)
		}
	}
	if m.reconciler != nil {
		// The CPU tier is a fact of hardware + the installed binary;
		// resolved every pass so a first-pass asset install is reflected.
		identity := artifacts.HostCPUIdentity()
		cpuTemplate := artifacts.CompatibilityCPUTemplate(
			artifacts.FirecrackerVersion(filepath.Join(m.current.Check.AssetsDir, assetFirecracker)),
			identity)
		cpuIdentity, cpuStepping := "", ""
		if cpuTemplate == artifacts.CPUTemplateNone {
			cpuIdentity = artifacts.CPUIdentityLabel(identity)
			cpuStepping = artifacts.CPUSteppingLabel(identity)
		}
		if err := m.reconciler.Apply(ctx, report, cpuTemplate, cpuIdentity, cpuStepping); err != nil {
			klog.ErrorS(err, "node readiness convergence failed", "ready", report.Ready, "cpuTemplate", cpuTemplate)
		}
	}
	m.mu.Lock()
	m.last = &report
	m.checked = time.Now()
	m.mu.Unlock()
	if report.Ready {
		klog.InfoS("host readiness check passed", "summary", report.Summary)
	} else {
		klog.InfoS("host readiness check failed", "summary", report.Summary)
	}
	klog.V(2).InfoS("host readiness detail", "report", report.String())
	return report.Ready
}

// Snapshot returns the last report and whether one has completed.
func (m *Manager) Snapshot() (Report, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.last == nil {
		return Report{}, false
	}
	return *m.last, true
}

// Health reports the readiness state for the agent UDS health endpoint:
// the boolean is the last check outcome, the string the summary ("check
// pending" before the first pass completes).
func (m *Manager) Health() (bool, string) {
	report, ok := m.Snapshot()
	if !ok {
		return false, "check pending"
	}
	return report.Ready, report.Summary
}

// Cordoned reports the node's spec.unschedulable as last observed by the
// node reconciler (see NodeReconciler.Cordoned). The second value is false
// when the reconciler is disabled (checks-only mode) or has not read the
// Node yet, so the health endpoint can report "unknown" instead of
// "not cordoned".
func (m *Manager) Cordoned() (bool, bool) {
	if m.reconciler == nil {
		return false, false
	}
	return m.reconciler.Cordoned()
}
