package hostready

import (
	"context"
	"fmt"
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

// DefaultVolumeStoreCheckTimeout bounds each volumeStore admission check so a
// stalled hard-mounted NFS call or .init.lock wait cannot freeze host readiness
// convergence or leave fast-sandbox.io/volume-store-ready stale.
const DefaultVolumeStoreCheckTimeout = 15 * time.Second

const reasonVolumeStoreCheckTimedOut = "VolumeStoreCheckTimedOut"

// Settings is the mutable subset of the manager configuration, re-read
// before every pass (a mounted ConfigMap file can retune the thresholds,
// the asset source and the cadence without a restart).
type Settings struct {
	Check       CheckConfig
	Assets      *AssetConfig
	VolumeStore *VolumeStoreConfig
	Interval    time.Duration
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
	// VolumeStore enables independent volumeStore mount admission and seed init.
	VolumeStore *VolumeStoreConfig
	// VolumeStoreDeps overrides volumeStore observations/backend assembly (tests).
	VolumeStoreDeps VolumeStoreDeps
	// VolumeStoreCheckTimeout bounds how long pass waits for a single
	// volumeStore check (0 = DefaultVolumeStoreCheckTimeout).
	VolumeStoreCheckTimeout time.Duration
	// Interval is the recheck cadence (0 = DefaultInterval).
	Interval time.Duration
	// FailureRetryInterval is the recheck cadence after a failed pass
	// (0 = DefaultFailureRetryInterval, capped by Interval).
	FailureRetryInterval time.Duration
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

	mu                sync.RWMutex
	last              *Report
	lastVolumeStore   VolumeStoreReport
	vsWithdrawPending bool
	vsFlight          *volumeStoreFlight
	checked           time.Time
}

type volumeStoreFlight struct {
	key    string
	done   chan VolumeStoreReport
	cancel context.CancelFunc
}

func volumeStoreConfigKey(cfg VolumeStoreConfig) string {
	return fmt.Sprintf("%s|%s|%s|%t|%s|%v", cfg.MountPath, cfg.Driver, cfg.DeliveryMode, cfg.AllowRootDevice, cfg.StateRoot, cfg.SeedSizes)
}

// NewManager assembles the readiness manager.
func NewManager(config ManagerConfig) *Manager {
	if config.VolumeStoreDeps.NodeName == "" {
		config.VolumeStoreDeps.NodeName = config.NodeName
	}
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
	return Settings{
		Check:       m.config.Check,
		Assets:      m.config.Assets,
		VolumeStore: m.config.VolumeStore,
		Interval:    interval,
	}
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

	var volumeStoreReport VolumeStoreReport
	var volumeStoreReady *bool
	volumeStoreHealthy := true
	withdrawPending := false
	if m.current.VolumeStore != nil && m.current.VolumeStore.MountPath != "" {
		m.mu.Lock()
		m.vsWithdrawPending = false
		m.mu.Unlock()
		vsCfg := *m.current.VolumeStore
		if vsCfg.StateRoot == "" {
			vsCfg.StateRoot = m.current.Check.StateRoot
		}
		volumeStoreReport = m.runVolumeStoreCheck(ctx, vsCfg)
		volumeStoreHealthy = volumeStoreReport.Ready
		readyVal := volumeStoreReport.Ready
		volumeStoreReady = &readyVal
		if volumeStoreReport.Ready {
			klog.InfoS("volume store readiness check passed", "driver", volumeStoreReport.Driver, "mountPath", vsCfg.MountPath)
		} else {
			klog.Warningf("volume store readiness check degraded: driver=%s reason=%s message=%s", volumeStoreReport.Driver, volumeStoreReport.Reason, volumeStoreReport.Message)
		}
	} else {
		m.cancelVolumeStoreFlight()
		m.mu.Lock()
		needWithdraw := m.reconciler != nil && (m.lastVolumeStore.Configured || m.vsWithdrawPending)
		m.vsWithdrawPending = needWithdraw
		m.mu.Unlock()
		if needWithdraw {
			readyVal := false
			volumeStoreReady = &readyVal
			withdrawPending = true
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
		if err := m.reconciler.ApplyWithVolumeStore(ctx, report, cpuTemplate, cpuIdentity, cpuStepping, volumeStoreReady); err != nil {
			klog.ErrorS(err, "node readiness convergence failed", "ready", report.Ready, "volumeStoreReady", volumeStoreReport.Ready, "cpuTemplate", cpuTemplate)
		} else if withdrawPending {
			m.mu.Lock()
			m.vsWithdrawPending = false
			m.mu.Unlock()
			withdrawPending = false
		}
	}
	m.mu.Lock()
	m.last = &report
	m.lastVolumeStore = volumeStoreReport
	m.checked = time.Now()
	m.mu.Unlock()
	if report.Ready {
		klog.InfoS("host readiness check passed", "summary", report.Summary)
	} else {
		klog.InfoS("host readiness check failed", "summary", report.Summary)
	}
	klog.V(2).InfoS("host readiness detail", "report", report.String())
	return report.Ready && volumeStoreHealthy && !withdrawPending
}

// VolumeStoreSnapshot returns the last volume store readiness report.
func (m *Manager) VolumeStoreSnapshot() VolumeStoreReport {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastVolumeStore
}

func (m *Manager) volumeStoreTimeout() time.Duration {
	if m.config.VolumeStoreCheckTimeout > 0 {
		return m.config.VolumeStoreCheckTimeout
	}
	return DefaultVolumeStoreCheckTimeout
}

func (m *Manager) cancelVolumeStoreFlight() {
	m.mu.Lock()
	flight := m.vsFlight
	m.mu.Unlock()
	if flight != nil {
		flight.cancel()
	}
}

func (m *Manager) finishVolumeStoreFlight(flight *volumeStoreFlight) {
	m.mu.Lock()
	if m.vsFlight == flight {
		m.vsFlight = nil
	}
	m.mu.Unlock()
}

func (m *Manager) checkInFlightVolumeStore(key string) (VolumeStoreReport, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	flight := m.vsFlight
	if flight == nil {
		return VolumeStoreReport{}, false
	}
	select {
	case rep := <-flight.done:
		m.vsFlight = nil
		if flight.key == key {
			return rep, true
		}
		return VolumeStoreReport{}, false
	default:
		return VolumeStoreReport{
			Configured: true,
			Ready:      false,
			Reason:     reasonVolumeStoreCheckTimedOut,
			Message:    "previous volume store check is still blocked",
		}, true
	}
}

// runVolumeStoreCheck executes CheckVolumeStoreMount under a bounded deadline
// and single-flight guard. Uninterruptible kernel calls (such as a hung
// hard-mounted NFS syscall) therefore time out cleanly without leaking
// goroutines or blocking FirecrackerReady publication.
func (m *Manager) runVolumeStoreCheck(ctx context.Context, cfg VolumeStoreConfig) VolumeStoreReport {
	key := volumeStoreConfigKey(cfg)
	if rep, handled := m.checkInFlightVolumeStore(key); handled {
		return rep
	}

	timeout := m.volumeStoreTimeout()
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	flight := &volumeStoreFlight{
		key:    key,
		done:   make(chan VolumeStoreReport, 1),
		cancel: cancel,
	}
	m.mu.Lock()
	if m.vsFlight != nil {
		m.mu.Unlock()
		cancel()
		return VolumeStoreReport{
			Configured: true,
			Ready:      false,
			Reason:     reasonVolumeStoreCheckTimedOut,
			Message:    "previous volume store check is still blocked",
		}
	}
	m.vsFlight = flight
	m.mu.Unlock()

	go func() {
		defer cancel()
		rep := CheckVolumeStoreMount(checkCtx, cfg, m.config.VolumeStoreDeps)
		flight.done <- rep
		m.finishVolumeStoreFlight(flight)
	}()

	select {
	case rep := <-flight.done:
		m.finishVolumeStoreFlight(flight)
		return rep
	case <-checkCtx.Done():
		cancel()
		select {
		case rep := <-flight.done:
			m.finishVolumeStoreFlight(flight)
			return rep
		default:
			return VolumeStoreReport{
				Configured: true,
				Ready:      false,
				Reason:     reasonVolumeStoreCheckTimedOut,
				Message:    fmt.Sprintf("volume store check timed out after %s: %v", timeout, checkCtx.Err()),
			}
		}
	}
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
