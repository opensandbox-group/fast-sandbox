package memoryreclaim

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/fastlet/resourceadmission"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type fakeAggregateReader struct {
	mu     sync.Mutex
	sample resourceadmission.Sample
	onRead func()
}

func (f *fakeAggregateReader) Read() (resourceadmission.Sample, error) {
	f.mu.Lock()
	cb := f.onRead
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sample, nil
}

func (f *fakeAggregateReader) setUsage(current, limit uint64) {
	f.mu.Lock()
	f.sample.MemoryCurrentBytes, f.sample.MemoryLimitBytes = current, limit
	f.mu.Unlock()
}

type fakeLeafCgroup struct {
	mu           sync.Mutex
	cpuUsec      map[string]uint64
	memStats     map[string]podcgroup.SandboxMemoryStat
	reclaimCalls map[string][]uint64
	noEvict      map[string]bool
	memStatReads map[string]int
	reclaimErr   error
	cpuReads     int
}

func newFakeLeafCgroup() *fakeLeafCgroup {
	return &fakeLeafCgroup{
		cpuUsec: map[string]uint64{}, memStats: map[string]podcgroup.SandboxMemoryStat{},
		reclaimCalls: map[string][]uint64{}, noEvict: map[string]bool{}, memStatReads: map[string]int{},
	}
}

func (f *fakeLeafCgroup) ReadSandboxCPUUsageUsec(id string) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cpuReads++
	return f.cpuUsec[id], nil
}

func (f *fakeLeafCgroup) ReadSandboxMemoryStat(id string) (podcgroup.SandboxMemoryStat, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.memStatReads[id]++
	return f.memStats[id], nil
}

func (f *fakeLeafCgroup) ReclaimSandboxMemory(id string, targetBytes uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reclaimErr != nil {
		return f.reclaimErr
	}
	f.reclaimCalls[id] = append(f.reclaimCalls[id], targetBytes)
	if f.noEvict[id] {
		return nil
	}
	stat := f.memStats[id]
	if stat.FileMappedBytes >= targetBytes {
		stat.FileMappedBytes -= targetBytes
	} else {
		stat.FileMappedBytes = 0
	}
	f.memStats[id] = stat
	return nil
}

type fakeSandboxLister struct {
	mu        sync.Mutex
	sandboxes []ManagedSandbox
}

func (f *fakeSandboxLister) ListRunningSandboxesForReclaim() []ManagedSandbox {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ManagedSandbox(nil), f.sandboxes...)
}

type fakeBalloonController struct {
	mu                 sync.Mutex
	configs            map[string]runtimecontract.BalloonConfig
	stats              map[string]runtimecontract.BalloonStats
	configErr          map[string]error
	statsErr           map[string]error
	intervalErr        map[string]error
	updateErr          map[string]error
	updateFailOnce     map[string]error
	updateApplyThenErr map[string]error
	updateCalls        map[string][]int
	intervalCalls      map[string][]int
	statsCalls         map[string]int
	asyncMode          bool
	onGetBalloonConfig func(sandboxID string)
	onUpdateBalloon    func(sandboxID string, amountMiB int)
}

func newFakeBalloonController() *fakeBalloonController {
	return &fakeBalloonController{
		configs: map[string]runtimecontract.BalloonConfig{}, stats: map[string]runtimecontract.BalloonStats{},
		configErr: map[string]error{}, statsErr: map[string]error{}, intervalErr: map[string]error{},
		updateErr: map[string]error{}, updateFailOnce: map[string]error{}, updateApplyThenErr: map[string]error{},
		updateCalls: map[string][]int{}, intervalCalls: map[string][]int{}, statsCalls: map[string]int{},
	}
}

func (f *fakeBalloonController) GetBalloonConfig(_ context.Context, id string) (runtimecontract.BalloonConfig, error) {
	f.mu.Lock()
	cb := f.onGetBalloonConfig
	f.mu.Unlock()
	if cb != nil {
		cb(id)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.configErr[id]; err != nil {
		return runtimecontract.BalloonConfig{}, err
	}
	cfg, ok := f.configs[id]
	if !ok {
		return runtimecontract.BalloonConfig{}, runtimecontract.ErrBalloonUnsupported
	}
	return cfg, nil
}

func (f *fakeBalloonController) UpdateBalloon(_ context.Context, id string, amountMiB int) error {
	f.mu.Lock()
	if err := f.updateFailOnce[id]; err != nil {
		delete(f.updateFailOnce, id)
		f.mu.Unlock()
		return err
	}
	if err := f.updateErr[id]; err != nil {
		f.mu.Unlock()
		return err
	}
	applyErr := f.updateApplyThenErr[id]
	delete(f.updateApplyThenErr, id)
	f.updateCalls[id] = append(f.updateCalls[id], amountMiB)
	cfg := f.configs[id]
	cfg.AmountMiB = amountMiB
	f.configs[id] = cfg
	st := f.stats[id]
	st.TargetMiB = amountMiB
	if !f.asyncMode {
		applyActualDelta(&st, amountMiB)
	}
	f.stats[id] = st
	cb := f.onUpdateBalloon
	f.mu.Unlock()
	if cb != nil {
		cb(id, amountMiB)
	}
	return applyErr
}

func (f *fakeBalloonController) converge(id string, actualMiB int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := f.stats[id]
	applyActualDelta(&st, actualMiB)
	f.stats[id] = st
}

func applyActualDelta(st *runtimecontract.BalloonStats, actualMiB int) {
	delta := actualMiB - st.ActualMiB
	st.ActualMiB = actualMiB
	if delta > 0 {
		if deltaBytes := uint64(delta) * mibBytes; st.AvailableMemoryBytes > deltaBytes {
			st.AvailableMemoryBytes -= deltaBytes
		} else {
			st.AvailableMemoryBytes = 0
		}
	} else if delta < 0 {
		st.AvailableMemoryBytes += uint64(-delta) * mibBytes
	}
}

func (f *fakeBalloonController) UpdateBalloonStatsInterval(_ context.Context, id string, interval int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.intervalErr[id]; err != nil {
		return err
	}
	f.intervalCalls[id] = append(f.intervalCalls[id], interval)
	cfg := f.configs[id]
	cfg.StatsPollingIntervalS = interval
	f.configs[id] = cfg
	return nil
}

func (f *fakeBalloonController) GetBalloonStats(_ context.Context, id string) (runtimecontract.BalloonStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statsCalls[id]++
	if err := f.statsErr[id]; err != nil {
		return runtimecontract.BalloonStats{}, err
	}
	return f.stats[id], nil
}

func (f *fakeBalloonController) statsCallCount(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.statsCalls[id]
}

type entryView struct {
	state              sandboxState
	inflatedMiB        int
	statsInterval      int
	backoffStep        int
	balloonUnsupported bool
	snapshotting       bool
	cooldownUntil      time.Time
	backoffUntil       time.Time
}

// reclaimHarness bundles fakes, a thread-safe fake clock, and common step helpers.
type reclaimHarness struct {
	t       *testing.T
	agg     *fakeAggregateReader
	leaves  *fakeLeafCgroup
	lister  *fakeSandboxLister
	balloon *fakeBalloonController
	rec     *Reclaimer

	clockMu sync.Mutex
	now     time.Time
}

func newTestHarness(t *testing.T, usage, limit uint64, opts ...func(*Config, *reclaimHarness)) *reclaimHarness {
	t.Helper()
	h := &reclaimHarness{
		t:       t,
		agg:     &fakeAggregateReader{sample: resourceadmission.Sample{MemoryCurrentBytes: usage, MemoryLimitBytes: limit}},
		leaves:  newFakeLeafCgroup(),
		lister:  &fakeSandboxLister{},
		balloon: newFakeBalloonController(),
		now:     time.Unix(1_700_000_000, 0),
	}
	cfg := DefaultConfig()
	cfg.Enabled = true
	for _, opt := range opts {
		opt(&cfg, h)
	}
	var balloonCtrl runtimecontract.MemoryBalloonController
	if h.balloon != nil {
		balloonCtrl = h.balloon
	}
	var err error
	h.rec, err = New(cfg, Dependencies{
		AggregateReader: h.agg, LeafCgroup: h.leaves, Sandboxes: h.lister, Balloon: balloonCtrl, Now: h.currentTime,
	})
	require.NoError(t, err)
	return h
}

func (h *reclaimHarness) currentTime() time.Time {
	h.clockMu.Lock()
	defer h.clockMu.Unlock()
	return h.now
}

func (h *reclaimHarness) advance(d time.Duration) {
	h.clockMu.Lock()
	h.now = h.now.Add(d)
	h.clockMu.Unlock()
}

func (h *reclaimHarness) addSandbox(uid string, memMiB, availMiB, fileMappedMiB int) {
	h.lister.mu.Lock()
	h.lister.sandboxes = append(h.lister.sandboxes, ManagedSandbox{SandboxUID: uid, MemoryMiB: memMiB})
	h.lister.mu.Unlock()

	h.leaves.mu.Lock()
	h.leaves.cpuUsec[uid] = 1_000
	h.leaves.memStats[uid] = podcgroup.SandboxMemoryStat{
		CurrentBytes: uint64(memMiB/2) * mibBytes, AnonBytes: uint64(memMiB/2) * mibBytes,
		FileMappedBytes: uint64(fileMappedMiB) * mibBytes,
	}
	h.leaves.mu.Unlock()

	if h.balloon != nil {
		h.seedBalloon(uid, 0, 65535, availMiB)
		h.balloon.mu.Lock()
		st := h.balloon.stats[uid]
		st.TotalMemoryBytes = uint64(memMiB) * mibBytes
		h.balloon.stats[uid] = st
		h.balloon.mu.Unlock()
	}
}

func (h *reclaimHarness) addSandboxes(ids []string, memMiB, availMiB, fileMappedMiB int) {
	for _, id := range ids {
		h.addSandbox(id, memMiB, availMiB, fileMappedMiB)
	}
}

func (h *reclaimHarness) stepAfter(d time.Duration) {
	if d > 0 {
		h.advance(d)
	}
	h.rec.Step(context.Background())
}

func (h *reclaimHarness) stepN(n int, d time.Duration) {
	for range n {
		h.stepAfter(d)
	}
}

// activateStats advances 3 ticks (0s, +2s, +2s) so idle sandboxes switch stats
// polling from 65535s to 2s without inflating yet.
func (h *reclaimHarness) activateStats() {
	h.stepAfter(0)
	h.stepN(2, 2*time.Second)
}

// inflateOnce reaches idle, activates 2s stats, waits one interval, and inflates once.
func (h *reclaimHarness) inflateOnce() {
	h.activateStats()
	h.stepAfter(2 * time.Second)
}

func (h *reclaimHarness) addCPU(uid string, deltaUsec uint64) {
	h.leaves.mu.Lock()
	h.leaves.cpuUsec[uid] += deltaUsec
	h.leaves.mu.Unlock()
}

func (h *reclaimHarness) setGuestOOM(uid string, oomKill uint64) {
	h.balloon.mu.Lock()
	st := h.balloon.stats[uid]
	st.OOMKill = oomKill
	h.balloon.stats[uid] = st
	h.balloon.mu.Unlock()
}

func (h *reclaimHarness) seedBalloon(uid string, amountMiB, intervalS, availMiB int) {
	h.balloon.mu.Lock()
	h.balloon.configs[uid] = runtimecontract.BalloonConfig{
		AmountMiB: amountMiB, DeflateOnOOM: true, StatsPollingIntervalS: intervalS, FreePageReporting: true,
	}
	h.balloon.stats[uid] = runtimecontract.BalloonStats{
		TargetMiB: amountMiB, ActualMiB: amountMiB,
		TotalMemoryBytes: 2048 * mibBytes, AvailableMemoryBytes: uint64(availMiB) * mibBytes,
	}
	h.balloon.mu.Unlock()
}

func (h *reclaimHarness) assertDeflatedParked(uid string) {
	h.t.Helper()
	h.balloon.mu.Lock()
	defer h.balloon.mu.Unlock()
	require.Zero(h.t, h.balloon.stats[uid].ActualMiB)
	require.Equal(h.t, 65535, h.balloon.configs[uid].StatsPollingIntervalS)
}

func (h *reclaimHarness) awaitSnapshotConverge(uid string) {
	h.t.Helper()
	statsBefore := h.balloon.statsCallCount(uid)
	done := make(chan struct{})
	var release func()
	var snapErr error
	go func() {
		release, snapErr = h.rec.BeginSnapshot(context.Background(), uid)
		close(done)
	}()
	require.Eventually(h.t, func() bool {
		return h.balloon.statsCallCount(uid) > statsBefore
	}, time.Second, 5*time.Millisecond)
	select {
	case <-done:
		h.t.Fatal("BeginSnapshot returned before in-flight deflation converged")
	default:
	}
	h.balloon.converge(uid, 0)
	<-done
	require.NoError(h.t, snapErr)
	release()
}

func (h *reclaimHarness) entryView(uid string) entryView {
	h.rec.mu.Lock()
	defer h.rec.mu.Unlock()
	e := h.rec.sandboxes[uid]
	if e == nil {
		return entryView{}
	}
	return entryView{
		state: e.state, inflatedMiB: e.inflatedMiB, statsInterval: e.statsInterval,
		backoffStep: e.reclaimBackoffStep, balloonUnsupported: e.balloonUnsupported,
		snapshotting: e.snapshotting, cooldownUntil: e.cooldownUntil, backoffUntil: e.reclaimBackoffUntil,
	}
}
