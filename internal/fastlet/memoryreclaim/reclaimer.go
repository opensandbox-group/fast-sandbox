package memoryreclaim

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/fastlet/resourceadmission"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	mibBytes                = 1 << 20
	wakeDeflateTimeout      = 3 * time.Second
	snapshotPollStep        = 25 * time.Millisecond
	balloonCallTimeout      = 2 * time.Second
	activityRetryMin        = 1 * time.Second
	activityRetryMax        = 15 * time.Second
	metricResultSuccess     = "success"
	metricResultError       = "error"
	metricResultUnsupported = "unsupported"
	metricResultTimeout     = "timeout"
)

// AggregateMemoryReader reads the shared Pod runtime cgroup memory sample
// (reusing resourceadmission's withoutReclaimableFileCache accounting).
type AggregateMemoryReader interface {
	Read() (resourceadmission.Sample, error)
}

// LeafCgroupController reads per-sandbox cgroup stats and triggers bounded
// cgroup v2 memory.reclaim.
type LeafCgroupController interface {
	ReadSandboxCPUUsageUsec(sandboxID string) (uint64, error)
	ReadSandboxMemoryStat(sandboxID string) (podcgroup.SandboxMemoryStat, error)
	ReclaimSandboxMemory(sandboxID string, targetBytes uint64) error
}

// ManagedSandbox describes a running Sandbox eligible for idle detection.
type ManagedSandbox struct {
	SandboxUID string
	MemoryMiB  int
}

// SandboxLister enumerates currently running Sandboxes managed by Fastlet.
type SandboxLister interface {
	ListRunningSandboxesForReclaim() []ManagedSandbox
}

type sandboxState string

const (
	stateActive       sandboxState = "active"
	stateIdle         sandboxState = "idle"
	stateReclaiming   sandboxState = "reclaiming"
	stateSnapshotting sandboxState = "snapshotting"
)

type sandboxEntry struct {
	uid string
	// opMu serializes balloon and cgroup reclaim I/O for this sandbox.
	// Lock ordering rule: never acquire opMu while holding Reclaimer.mu.
	opMu sync.Mutex

	state                 sandboxState
	epoch                 uint64
	memoryMiB             int
	lastCPUUsec           uint64
	lastCPUSample         time.Time
	hasCPUSample          bool
	idleSince             time.Time
	lastActivity          time.Time
	inflatedMiB           int
	lastObservedActualMiB int
	statsInterval         int
	statsActivatedAt      time.Time
	lastBalloonUpdate     time.Time
	balloonChecked        bool
	balloonUnsupported    bool
	recoveredPending      bool
	deflatePending        bool
	deflateUnconfirmed    bool
	lastGuestOOM          uint64
	hasGuestOOM           bool
	lastLeafOOM           uint64
	hasLeafOOM            bool
	cooldownUntil         time.Time
	reclaimBackoffUntil   time.Time
	reclaimBackoffStep    int
	snapshotting          bool
}

// Dependencies wires runtime-neutral collaborators into Reclaimer.
type Dependencies struct {
	AggregateReader AggregateMemoryReader
	LeafCgroup      LeafCgroupController
	Sandboxes       SandboxLister
	Balloon         runtimecontract.MemoryBalloonController // optional
	Now             func() time.Time
}

// Reclaimer coordinates watermark-driven L1 soft memory reclamation for
// short-idle microVMs without pausing vCPUs.
type Reclaimer struct {
	config  Config
	agg     AggregateMemoryReader
	leaves  LeafCgroupController
	lister  SandboxLister
	balloon runtimecontract.MemoryBalloonController
	now     func() time.Time

	cgroupReclaimUnsupported atomic.Bool

	mu                 sync.Mutex
	stopped            bool
	reclaimActive      bool
	lastAggregateOOM   uint64
	hasAggregateOOM    bool
	sandboxes          map[string]*sandboxEntry
	asyncDeflateCancel context.CancelFunc
	asyncDeflateCtx    context.Context
	wakeWG             sync.WaitGroup
	activityRetryMin   time.Duration
}

// New constructs a validated Reclaimer. Callers should only construct and run
// it when Config.Enabled is true.
func New(cfg Config, deps Dependencies) (*Reclaimer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if deps.AggregateReader == nil || deps.LeafCgroup == nil || deps.Sandboxes == nil {
		return nil, errors.New("aggregate reader, leaf cgroup controller, and sandbox lister are required")
	}
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	asyncCtx, asyncCancel := context.WithCancel(context.Background())
	return &Reclaimer{
		config:             cfg,
		agg:                deps.AggregateReader,
		leaves:             deps.LeafCgroup,
		lister:             deps.Sandboxes,
		balloon:            deps.Balloon,
		now:                nowFn,
		sandboxes:          make(map[string]*sandboxEntry),
		asyncDeflateCtx:    asyncCtx,
		asyncDeflateCancel: asyncCancel,
	}, nil
}

// Run drives the periodic soft memory reclamation loop until ctx is canceled.
func (r *Reclaimer) Run(ctx context.Context) {
	ticker := time.NewTicker(r.config.Interval)
	defer ticker.Stop()
	defer func() {
		r.mu.Lock()
		r.stopped = true
		r.mu.Unlock()
		r.asyncDeflateCancel()
		r.wakeWG.Wait()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.Step(ctx)
		}
	}
}

// RunActivityWatcher consumes an external inbound-activity stream (e.g. from
// fastlet-proxy over UDS) until ctx is canceled. If isNotFound returns true,
// the watcher logs once and stops cleanly for rolling-upgrade compatibility.
func (r *Reclaimer) RunActivityWatcher(
	ctx context.Context,
	watch func(context.Context, func(sandboxUID string) error) error,
	isNotFound func(error) bool,
) {
	if r == nil || watch == nil {
		return
	}
	minBackoff := r.activityRetryMin
	if minBackoff <= 0 {
		minBackoff = activityRetryMin
	}
	backoff := minBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		connectedAt := r.now()
		received := false
		err := watch(ctx, func(sandboxUID string) error {
			received = true
			r.MarkActive(sandboxUID, "fastlet_proxy")
			return nil
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil && isNotFound != nil && isNotFound(err) {
			klog.InfoS("fastlet-proxy activity watch endpoint unavailable (HTTP 404); falling back to InvokeHandler and cpu.stat wake-up")
			return
		}
		if received || r.now().Sub(connectedAt) >= minBackoff {
			backoff = minBackoff
		}
		if err != nil {
			klog.V(2).InfoS("fastlet-proxy activity watch disconnected; retrying", "retryIn", backoff.String(), "err", err)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, activityRetryMax)
	}
}

// MarkActive records inbound request activity for sandboxUID and triggers an
// immediate asynchronous balloon deflation if the sandbox is currently inflated
// or actively polling balloon statistics.
func (r *Reclaimer) MarkActive(sandboxUID, source string) {
	if r == nil || sandboxUID == "" {
		return
	}
	now := r.now()
	r.mu.Lock()
	// Ignore untracked sandboxes so late asynchronous fastlet-proxy events
	// cannot revive deleted sandboxes or populate tracking entries while below
	// the soft watermark. Newly tracked sandboxes always wait for a fresh CPU
	// baseline plus a full IdleDuration before reclamation can start.
	entry, ok := r.sandboxes[sandboxUID]
	if !ok {
		r.mu.Unlock()
		return
	}
	entry.lastActivity = now
	entry.idleSince = time.Time{}
	resetBackoffLocked(entry)
	if entry.snapshotting {
		r.mu.Unlock()
		return
	}
	prevState := entry.state
	entry.epoch++
	entry.state = stateActive
	needsDeflate := entry.inflatedMiB > 0
	needsPark := r.needsStatsPark(entry.statsInterval)
	if prevState != stateActive {
		r.updateGaugesLocked()
	}
	r.mu.Unlock()

	if needsDeflate || needsPark {
		r.launchAsyncDeflate(entry, source)
	}
}

// ReconcileRecovered probes live balloons for sandboxes recovered after a
// Fastlet restart and seeds tracking state only for those still inflated or
// actively polling statistics, keeping clean VMs zero-overhead below watermark.
func (r *Reclaimer) ReconcileRecovered(ctx context.Context, sandboxUIDs []string) {
	if r == nil || r.balloon == nil || len(sandboxUIDs) == 0 {
		return
	}
	for _, uid := range sandboxUIDs {
		if uid == "" || ctx.Err() != nil {
			continue
		}
		r.reconcileRecoveredSandbox(ctx, uid)
	}
}

func (r *Reclaimer) reconcileRecoveredSandbox(ctx context.Context, uid string) {
	r.mu.Lock()
	_, tracked := r.sandboxes[uid]
	r.mu.Unlock()
	if tracked {
		return
	}

	callCtx, cancel := context.WithTimeout(ctx, balloonCallTimeout)
	started := time.Now()
	cfg, err := r.balloon.GetBalloonConfig(callCtx, uid)
	cancel()
	if err != nil {
		if errors.Is(err, runtimecontract.ErrSandboxNotFound) || errors.Is(err, runtimecontract.ErrBalloonUnsupported) {
			observeBalloonCall("get_config", metricResultUnsupported, started)
			return
		}
		observeBalloonCall("get_config", metricResultError, started)
		klog.V(2).InfoS("failed to probe recovered sandbox balloon", "sandboxUID", uid, "err", err)
		return
	}
	observeBalloonCall("get_config", metricResultSuccess, started)

	unsupported := !cfg.DeflateOnOOM || cfg.StatsPollingIntervalS == 0
	if cfg.AmountMiB == 0 && (unsupported || !r.needsStatsPark(cfg.StatsPollingIntervalS)) {
		return
	}

	var cpuUsec uint64
	var hasCPU bool
	if cfg.AmountMiB > 0 {
		if usec, cpuErr := r.leaves.ReadSandboxCPUUsageUsec(uid); cpuErr == nil {
			cpuUsec, hasCPU = usec, true
		}
	}

	now := r.now()
	r.mu.Lock()
	if _, exists := r.sandboxes[uid]; !exists {
		entry := &sandboxEntry{
			uid:                   uid,
			state:                 stateActive,
			inflatedMiB:           cfg.AmountMiB,
			lastObservedActualMiB: cfg.AmountMiB,
			statsInterval:         cfg.StatsPollingIntervalS,
			balloonChecked:        true,
			balloonUnsupported:    unsupported,
			recoveredPending:      true,
		}
		if cfg.AmountMiB > 0 {
			entry.state = stateReclaiming
		}
		if !unsupported && cfg.StatsPollingIntervalS == r.config.StatsActiveIntervalS {
			entry.statsActivatedAt = now
		}
		if hasCPU {
			entry.lastCPUUsec, entry.lastCPUSample, entry.hasCPUSample = cpuUsec, now, true
		}
		r.sandboxes[uid] = entry
		r.updateGaugesLocked()
	}
	r.mu.Unlock()
}

// ForgetSandbox removes per-sandbox tracking state once a Sandbox is deleted.
func (r *Reclaimer) ForgetSandbox(sandboxUID string) {
	if r == nil || sandboxUID == "" {
		return
	}
	r.mu.Lock()
	if entry, ok := r.sandboxes[sandboxUID]; ok {
		delete(r.sandboxes, sandboxUID)
		if entry.inflatedMiB > 0 || entry.state != stateActive {
			r.updateGaugesLocked()
		}
	}
	r.mu.Unlock()
}

// BeginSnapshot fences sandboxUID out of soft memory reclamation during the
// snapshot pause window, synchronously deflates any inflated balloon to 0 MiB
// (with a bounded wait for actual_mib == 0), and parks stats polling back to
// StatsIdleIntervalS so checkpoints neither inflate #337 Diff dirty pages nor
// persist a short polling interval.
func (r *Reclaimer) BeginSnapshot(ctx context.Context, sandboxUID string) (func(), error) {
	if r == nil || sandboxUID == "" {
		return func() {}, nil
	}
	now := r.now()
	r.mu.Lock()
	entry := r.getOrCreateEntryLocked(sandboxUID, 0)
	entry.snapshotting = true
	entry.state = stateSnapshotting
	entry.epoch++
	entry.idleSince = time.Time{}
	entry.lastActivity = now
	resetBackoffLocked(entry)
	r.updateGaugesLocked()
	r.mu.Unlock()

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			r.mu.Lock()
			if current, ok := r.sandboxes[sandboxUID]; ok && current == entry {
				current.snapshotting = false
				current.state = stateActive
				current.idleSince = time.Time{}
				current.lastActivity = r.now()
				current.epoch++
				resetBackoffLocked(current)
			}
			r.updateGaugesLocked()
			r.mu.Unlock()
		})
	}

	if err := r.deflateForSnapshot(ctx, entry); err != nil {
		// Log and keep the fence active so snapshot is not aborted on a
		// best-effort balloon cleanup issue; release is always returned.
		klog.InfoS("pre-snapshot balloon deflation incomplete", "sandboxUID", sandboxUID, "err", err)
	}
	return release, nil
}

// Step executes one observation and (when above SoftWatermark) bounded reclaim
// cycle. Exposed for deterministic unit tests.
func (r *Reclaimer) Step(ctx context.Context) {
	sample, err := r.agg.Read()
	if err != nil || sample.MemoryLimitBytes == 0 {
		return
	}
	usageRatio := float64(sample.MemoryCurrentBytes) / float64(sample.MemoryLimitBytes)

	r.mu.Lock()
	r.recordAggregateOOMLocked(sample.OOMKills)
	switch {
	case !r.reclaimActive && usageRatio >= r.config.SoftWatermark:
		r.reclaimActive = true
	case r.reclaimActive && usageRatio <= r.config.TargetWatermark:
		r.reclaimActive = false
	}
	active := r.reclaimActive
	var inflatedEntries, parkEntries []*sandboxEntry
	if !active {
		inflatedEntries, parkEntries = r.collectBelowWatermarkWorkLocked()
	}
	r.mu.Unlock()

	if !active {
		for _, entry := range parkEntries {
			r.parkStatsInterval(ctx, entry)
		}
		// Keep watching cpu.stat ONLY on sandboxes that still hold an inflated
		// balloon so outbound LLM wake-ups deflate promptly even below 75%.
		if len(inflatedEntries) > 0 {
			r.checkInflatedSandboxesWakeUp(ctx, inflatedEntries)
		}
		return
	}

	r.runActiveReclaimCycle(ctx, usageRatio)
}

func (r *Reclaimer) recordAggregateOOMLocked(currentOOM uint64) {
	if r.hasAggregateOOM && currentOOM > r.lastAggregateOOM {
		delta := currentOOM - r.lastAggregateOOM
		stateLabel := "idle_below_watermark"
		if r.reclaimActive {
			stateLabel = "active_reclaiming"
		}
		reclaimOOMEventsTotal.WithLabelValues("aggregate", stateLabel).Add(float64(delta))
	}
	r.lastAggregateOOM = currentOOM
	r.hasAggregateOOM = true
}

func (r *Reclaimer) collectBelowWatermarkWorkLocked() (inflated, toPark []*sandboxEntry) {
	for _, entry := range r.sandboxes {
		if entry.snapshotting {
			continue
		}
		if entry.inflatedMiB > 0 {
			inflated = append(inflated, entry)
		}
		if !entry.balloonUnsupported && r.needsStatsPark(entry.statsInterval) {
			toPark = append(toPark, entry)
		}
	}
	return inflated, toPark
}

func (r *Reclaimer) checkInflatedSandboxesWakeUp(ctx context.Context, entries []*sandboxEntry) {
	now := r.now()
	maxAge := 3 * r.config.Interval
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		usec, err := r.leaves.ReadSandboxCPUUsageUsec(entry.uid)
		if err != nil {
			continue
		}
		var woke bool
		r.mu.Lock()
		if current, ok := r.sandboxes[entry.uid]; ok && current == entry && !current.snapshotting {
			cpuUtil, _, valid := sampleCPUUtilLocked(current, usec, now, maxAge)
			if valid && cpuUtil > r.config.ActiveCPUThreshold {
				current.state = stateActive
				current.idleSince = time.Time{}
				current.lastActivity = now
				current.epoch++
				resetBackoffLocked(current)
				woke = true
				r.updateGaugesLocked()
			}
		}
		r.mu.Unlock()
		if woke {
			r.launchAsyncDeflate(entry, "cpu_rebound_below_watermark")
		}
	}
}

func (r *Reclaimer) isEntryEligibleLocked(entry *sandboxEntry, expectedEpoch uint64) bool {
	current, ok := r.sandboxes[entry.uid]
	return ok && current == entry && current.epoch == expectedEpoch && !current.snapshotting && current.state != stateActive
}

func (r *Reclaimer) entryEligible(entry *sandboxEntry, expectedEpoch uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.isEntryEligibleLocked(entry, expectedEpoch)
}

func (r *Reclaimer) markBalloonUnsupported(entry *sandboxEntry) {
	r.mu.Lock()
	entry.balloonChecked = true
	entry.balloonUnsupported = true
	r.mu.Unlock()
}

func (r *Reclaimer) clearGoneSandboxBalloon(entry *sandboxEntry) {
	r.mu.Lock()
	entry.balloonChecked = true
	entry.balloonUnsupported = true
	entry.recoveredPending = false
	entry.inflatedMiB = 0
	entry.lastObservedActualMiB = 0
	entry.deflateUnconfirmed = false
	entry.lastBalloonUpdate = time.Time{}
	entry.statsActivatedAt = time.Time{}
	resetBackoffLocked(entry)
	r.updateGaugesLocked()
	r.mu.Unlock()
}

func (r *Reclaimer) getOrCreateEntryLocked(uid string, memMiB int) *sandboxEntry {
	if existing, ok := r.sandboxes[uid]; ok {
		return existing
	}
	entry := &sandboxEntry{
		uid:       uid,
		state:     stateActive,
		memoryMiB: memMiB,
	}
	r.sandboxes[uid] = entry
	return entry
}

func (r *Reclaimer) updateGaugesLocked() {
	var totalInflated, idleCount, reclaimingCount, snapshottingCount int
	for _, entry := range r.sandboxes {
		totalInflated += entry.inflatedMiB
		switch entry.state {
		case stateIdle:
			idleCount++
		case stateReclaiming:
			reclaimingCount++
		case stateSnapshotting:
			snapshottingCount++
		}
	}
	balloonInflatedMiB.Set(float64(totalInflated))
	softReclaimedSandboxes.WithLabelValues(string(stateIdle)).Set(float64(idleCount))
	softReclaimedSandboxes.WithLabelValues(string(stateReclaiming)).Set(float64(reclaimingCount))
	softReclaimedSandboxes.WithLabelValues(string(stateSnapshotting)).Set(float64(snapshottingCount))
}
