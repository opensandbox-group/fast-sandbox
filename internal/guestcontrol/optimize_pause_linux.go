//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	defaultFlushFPRBudget      = 1500 * time.Millisecond
	defaultFreezePollInterval  = 5 * time.Millisecond
	defaultFreezeRetryInterval = 500 * time.Millisecond
	maxThawedOptimizeOps       = 64

	procMeminfoPath             = "/proc/meminfo"
	procCmdlinePath             = "/proc/cmdline"
	procSelfCgroupPath          = "/proc/self/cgroup"
	defaultCgroupV2Root         = "/sys/fs/cgroup"
	sysctlDropCachesPath        = "/proc/sys/vm/drop_caches"
	sysctlCompactMemoryPath     = "/proc/sys/vm/compact_memory"
	sysfsPageReportingFlushPath = "/sys/kernel/mm/page_reporting/flush"
)

type optimizePauseOps struct {
	cgroupRoot     string
	isCgroup2      func(root string) bool
	syncRoot       func() error
	writeFile      func(path string, data []byte) error
	readFile       func(path string) ([]byte, error)
	now            func() time.Time
	pollInterval   time.Duration
	flushFPRBudget time.Duration
}

type workloadFreezeState struct {
	mu          sync.Mutex
	frozenPath  string
	gen         uint64
	thawEpoch   uint64
	thawedOps   map[string]struct{}
	thawedOrder []string
	timer       *time.Timer
	closed      bool
	writeFile   func(path string, data []byte) error
}

var errWorkloadFreezeSuperseded = errors.New("unfrozen concurrently")

func newWorkloadFreezeState() *workloadFreezeState {
	return &workloadFreezeState{writeFile: writeControlFile}
}

func (w *workloadFreezeState) currentThawEpoch() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.thawEpoch
}

func (w *workloadFreezeState) writeFreeze(path, val string) error {
	fn := w.writeFile
	if fn == nil {
		fn = writeControlFile
	}
	return fn(filepath.Join(path, "cgroup.freeze"), []byte(val))
}

func (w *workloadFreezeState) stopTimerLocked() {
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

func (w *workloadFreezeState) recordThawedOpLocked(opID string) {
	if opID == "" {
		return
	}
	if w.thawedOps == nil {
		w.thawedOps = make(map[string]struct{}, maxThawedOptimizeOps)
	}
	if _, exists := w.thawedOps[opID]; exists {
		return
	}
	if len(w.thawedOrder) >= maxThawedOptimizeOps {
		delete(w.thawedOps, w.thawedOrder[0])
		w.thawedOrder = w.thawedOrder[1:]
	}
	w.thawedOps[opID] = struct{}{}
	w.thawedOrder = append(w.thawedOrder, opID)
}

func (w *workloadFreezeState) freeze(target string, lease time.Duration, attemptEpoch uint64, opID string, writeFn func(string, []byte) error) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, errors.New("guest control service closed")
	}
	if w.thawEpoch != attemptEpoch {
		return 0, errWorkloadFreezeSuperseded
	}
	if opID != "" {
		if _, thawed := w.thawedOps[opID]; thawed {
			return 0, errWorkloadFreezeSuperseded
		}
	}
	if writeFn != nil {
		w.writeFile = writeFn
	}
	// If a prior thaw failed and left a frozen path retrying, confirm it is
	// thawed before starting a new freeze; on failure, keep frozenPath and the
	// retry timer intact so cgroup.freeze=1 is never orphaned.
	if w.frozenPath != "" {
		w.stopTimerLocked()
		w.gen++
		if err := w.thawLocked(w.gen); err != nil {
			return 0, err
		}
	}
	w.stopTimerLocked()
	w.gen++
	gen := w.gen
	if err := w.writeFreeze(target, "1"); err != nil {
		w.frozenPath = ""
		return 0, err
	}
	w.frozenPath = target
	w.timer = time.AfterFunc(lease, func() { w.autoThaw(gen) })
	return gen, nil
}

func (w *workloadFreezeState) isActive(gen uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.closed && w.gen == gen && w.frozenPath != ""
}

func (w *workloadFreezeState) thawLocked(gen uint64) error {
	if err := w.writeFreeze(w.frozenPath, "0"); err != nil && !errors.Is(err, os.ErrNotExist) {
		w.timer = time.AfterFunc(defaultFreezeRetryInterval, func() { w.autoThaw(gen) })
		return err
	}
	w.frozenPath = ""
	w.timer = nil
	return nil
}

func (w *workloadFreezeState) autoThaw(gen uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.gen != gen || w.frozenPath == "" {
		return
	}
	_ = w.thawLocked(gen)
}

func (w *workloadFreezeState) unfreezeIfGen(gen uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gen != gen || w.frozenPath == "" {
		return nil
	}
	return w.unfreezeLocked()
}

func (w *workloadFreezeState) unfreeze(opID string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.thawEpoch++
	w.recordThawedOpLocked(opID)
	if w.frozenPath == "" {
		return nil
	}
	return w.unfreezeLocked()
}

func (w *workloadFreezeState) unfreezeLocked() error {
	w.stopTimerLocked()
	w.gen++
	return w.thawLocked(w.gen)
}

func (w *workloadFreezeState) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	w.stopTimerLocked()
	w.gen++
	w.thawEpoch++
	if w.frozenPath != "" {
		_ = w.writeFreeze(w.frozenPath, "0")
		w.frozenPath = ""
	}
}

func defaultOptimizePauseOps() optimizePauseOps {
	return optimizePauseOps{
		cgroupRoot:     defaultCgroupV2Root,
		isCgroup2:      isCgroup2Mount,
		syncRoot:       syncRootFS,
		writeFile:      writeControlFile,
		readFile:       os.ReadFile,
		now:            time.Now,
		pollInterval:   defaultFreezePollInterval,
		flushFPRBudget: defaultFlushFPRBudget,
	}
}

func isCgroup2Mount(root string) bool {
	var st unix.Statfs_t
	if err := unix.Statfs(root, &st); err != nil {
		return false
	}
	return st.Type == unix.CGROUP2_SUPER_MAGIC
}

func syncRootFS() error {
	fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open rootfs /: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Syncfs(fd); err != nil {
		return fmt.Errorf("syncfs /: %w", err)
	}
	return nil
}

func writeControlFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0) //nolint:gosec // controlled sysfs/procfs/cgroupfs control files
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func runOptimizePause(wf *workloadFreezeState, opts PauseOptimizeOptions, attemptEpoch uint64, opID string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
	return runOptimizePauseWithOps(defaultOptimizePauseOps(), wf, opts, attemptEpoch, opID, bgWG)
}

func isUnsafeDiffKernel(ops optimizePauseOps) bool {
	raw, err := ops.readFile(procCmdlinePath)
	if err != nil {
		return true
	}
	return cmdlineHasUnsafeDiffFlags(raw)
}

func runOptimizePauseWithOps(
	ops optimizePauseOps,
	wf *workloadFreezeState,
	opts PauseOptimizeOptions,
	attemptEpoch uint64,
	opID string,
	bgWG *sync.WaitGroup,
) (optimizePauseResult, error) {
	var res optimizePauseResult
	// Step 0: Diff kernel safety gate before any guest mutation.
	if opts.IsDiffSnapshot && isUnsafeDiffKernel(ops) {
		res.UnsafeKernel = true
		return res, nil
	}

	readStats := func() *GuestMemoryStats {
		raw, err := ops.readFile(procMeminfoPath)
		if err != nil {
			return nil
		}
		return parseProcMeminfo(raw)
	}
	res.MemoryBefore = readStats()

	// Step 1: freeze_workloads
	step1, frozen, frozenPath := runFreezeWorkloadsStep(ops, wf, opts, attemptEpoch, opID)
	res.Steps = append(res.Steps, step1)
	res.WorkloadsFrozen = frozen
	res.FrozenCgroup = frozenPath

	// Step 2: sync_rootfs (syncs "/" only so external virtio-blk volumes cannot stall reclaim).
	step2, straggler := runBoundedStep(ops.now, bgWG, OptimizeStepSyncRootfs, time.Duration(opts.SyncRootfsMs)*time.Millisecond, ops.syncRoot)
	res.Steps = append(res.Steps, step2)
	res.HasStraggler = res.HasStraggler || straggler

	// Step 3: trim_rootfs (Phase 2 reserved slot).
	trimOutcome := OptimizeOutcomeSkippedDisabled
	if opts.TrimRootfsMs > 0 {
		trimOutcome = OptimizeOutcomeSkippedUnsupported
	}
	res.Steps = append(res.Steps, OptimizeStepResult{Step: OptimizeStepTrimRootfs, Outcome: trimOutcome})

	// Steps 4–6: drop_caches, compact_memory, optional flush_fpr.
	runReclaimSysctls(ops, opts, bgWG, &res)

	// Step 7: capture post-reclaim meminfo while workloads remain frozen under lease.
	res.MemoryAfter = readStats()
	return res, nil
}

func runReclaimSysctls(ops optimizePauseOps, opts PauseOptimizeOptions, bgWG *sync.WaitGroup, res *optimizePauseResult) {
	step4, s4 := runBoundedStep(ops.now, bgWG, OptimizeStepDropCaches, time.Duration(opts.DropCachesMs)*time.Millisecond, func() error {
		return ops.writeFile(sysctlDropCachesPath, []byte("3\n"))
	})
	res.Steps = append(res.Steps, step4)
	res.HasStraggler = res.HasStraggler || s4
	dropFailed := opts.DropCachesMs > 0 && step4.Outcome != OptimizeOutcomeOK

	if opts.CompactMemoryMs <= 0 {
		res.Steps = append(res.Steps, OptimizeStepResult{Step: OptimizeStepCompactMemory, Outcome: OptimizeOutcomeSkippedDisabled})
	} else if dropFailed {
		res.Steps = append(res.Steps, OptimizeStepResult{
			Step:    OptimizeStepCompactMemory,
			Outcome: OptimizeOutcomeSkippedDisabled,
			Detail:  "skipped after drop_caches " + step4.Outcome,
		})
	} else {
		step5, s5 := runBoundedStep(ops.now, bgWG, OptimizeStepCompactMemory, time.Duration(opts.CompactMemoryMs)*time.Millisecond, func() error {
			return ops.writeFile(sysctlCompactMemoryPath, []byte("1\n"))
		})
		res.Steps = append(res.Steps, step5)
		res.HasStraggler = res.HasStraggler || s5
	}

	if dropFailed || (opts.DropCachesMs <= 0 && opts.CompactMemoryMs <= 0) {
		res.Steps = append(res.Steps, OptimizeStepResult{Step: OptimizeStepFlushFPR, Outcome: OptimizeOutcomeSkippedDisabled})
		return
	}
	step6, s6 := runBoundedStep(ops.now, bgWG, OptimizeStepFlushFPR, ops.flushFPRBudget, func() error {
		return ops.writeFile(sysfsPageReportingFlushPath, []byte("1\n"))
	})
	res.Steps = append(res.Steps, step6)
	res.HasStraggler = res.HasStraggler || s6
	if step6.Outcome == OptimizeOutcomeOK {
		res.FPRFlushed = true
	}
}

func resolveFreezeTarget(ops optimizePauseOps) (string, bool) {
	if ops.isCgroup2 == nil || !ops.isCgroup2(ops.cgroupRoot) {
		return "", false
	}
	selfRaw, err := ops.readFile(procSelfCgroupPath)
	if err != nil {
		return "", false
	}
	selfDir, ok := parseSelfCgroupV2Dir(ops.cgroupRoot, selfRaw)
	if !ok {
		return "", false
	}
	return resolveWorkloadFreezeTarget(ops.cgroupRoot, selfDir)
}

func runFreezeWorkloadsStep(
	ops optimizePauseOps,
	wf *workloadFreezeState,
	opts PauseOptimizeOptions,
	attemptEpoch uint64,
	opID string,
) (OptimizeStepResult, bool, string) {
	if opts.FreezeWorkloadsMs <= 0 {
		return OptimizeStepResult{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeSkippedDisabled}, false, ""
	}
	started := ops.now()
	elapsedMs := func() int64 { return max(0, ops.now().Sub(started).Milliseconds()) }
	target, ok := resolveFreezeTarget(ops)
	if wf == nil || !ok {
		return OptimizeStepResult{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeSkippedNoCgroup, DurationMs: elapsedMs()}, false, ""
	}
	lease := time.Duration(opts.FreezeLeaseMs) * time.Millisecond
	if lease <= 0 {
		lease = time.Duration(defaultFreezeLeaseMs) * time.Millisecond
	}
	gen, err := wf.freeze(target, lease, attemptEpoch, opID, ops.writeFile)
	if err != nil {
		return OptimizeStepResult{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeError, DurationMs: elapsedMs(), Detail: err.Error()}, false, ""
	}

	eventsPath := filepath.Join(target, "cgroup.events")
	deadline := started.Add(time.Duration(opts.FreezeWorkloadsMs) * time.Millisecond)
	for {
		raw, readErr := ops.readFile(eventsPath)
		if !wf.isActive(gen) {
			return OptimizeStepResult{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeError, DurationMs: elapsedMs(), Detail: "unfrozen concurrently"}, false, ""
		}
		if readErr == nil && cgroupEventsFrozen(raw) {
			return OptimizeStepResult{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeOK, DurationMs: elapsedMs()}, true, target
		}
		remaining := deadline.Sub(ops.now())
		if remaining <= 0 {
			if thawErr := wf.unfreezeIfGen(gen); thawErr != nil {
				return OptimizeStepResult{
					Step:       OptimizeStepFreezeWorkloads,
					Outcome:    OptimizeOutcomeTimedOut,
					DurationMs: elapsedMs(),
					Detail:     "freeze rollback failed: " + thawErr.Error(),
				}, true, target
			}
			return OptimizeStepResult{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeTimedOut, DurationMs: elapsedMs()}, false, ""
		}
		time.Sleep(min(ops.pollInterval, remaining))
	}
}

func runBoundedStep(
	nowFn func() time.Time,
	bgWG *sync.WaitGroup,
	step string,
	budget time.Duration,
	fn func() error,
) (OptimizeStepResult, bool) {
	if budget <= 0 {
		return OptimizeStepResult{Step: step, Outcome: OptimizeOutcomeSkippedDisabled}, false
	}
	if fn == nil {
		return OptimizeStepResult{Step: step, Outcome: OptimizeOutcomeSkippedUnsupported}, false
	}
	started := nowFn()
	ch := make(chan error, 1)
	if bgWG != nil {
		bgWG.Add(1)
	}
	go func() {
		if bgWG != nil {
			defer bgWG.Done()
		}
		ch <- fn()
	}()
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case err := <-ch:
		dur := max(0, nowFn().Sub(started).Milliseconds())
		if err == nil {
			return OptimizeStepResult{Step: step, Outcome: OptimizeOutcomeOK, DurationMs: dur}, false
		}
		if errors.Is(err, os.ErrNotExist) {
			return OptimizeStepResult{Step: step, Outcome: OptimizeOutcomeSkippedUnsupported, DurationMs: dur}, false
		}
		return OptimizeStepResult{Step: step, Outcome: OptimizeOutcomeError, DurationMs: dur, Detail: err.Error()}, false
	case <-timer.C:
		dur := max(0, nowFn().Sub(started).Milliseconds())
		return OptimizeStepResult{Step: step, Outcome: OptimizeOutcomeTimedOut, DurationMs: dur}, true
	}
}

// resolveWorkloadFreezeTarget probes candidate cgroup v2 leaves in OSEP-0039
// priority order, rejecting root, self, and any ancestor of self.
func resolveWorkloadFreezeTarget(cgroupRoot, selfDir string) (string, bool) {
	candidates := []string{
		filepath.Join(cgroupRoot, "fsb-workload", "opensandbox-workload"),
		filepath.Join(cgroupRoot, "opensandbox-workload"),
		filepath.Join(cgroupRoot, "fsb-workload"),
	}
	for _, cand := range candidates {
		if isSelfOrAncestorCgroup(cand, cgroupRoot, selfDir) {
			continue
		}
		if !isSafeCgroupFreezeDir(cgroupRoot, cand) {
			continue
		}
		return cand, true
	}
	return "", false
}

func isSafeCgroupFreezeDir(cgroupRoot, candidate string) bool {
	rel, err := filepath.Rel(cgroupRoot, candidate)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return false
	}
	cur := filepath.Clean(cgroupRoot)
	for _, comp := range strings.Split(rel, string(filepath.Separator)) {
		if comp == "" || comp == "." {
			continue
		}
		cur = filepath.Join(cur, comp)
		info, lErr := os.Lstat(cur)
		if lErr != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return false
		}
	}
	freezeInfo, err := os.Lstat(filepath.Join(candidate, "cgroup.freeze"))
	if err != nil || freezeInfo.Mode()&os.ModeSymlink != 0 || freezeInfo.IsDir() {
		return false
	}
	return true
}

func isSelfOrAncestorCgroup(candidate, cgroupRoot, selfDir string) bool {
	c := filepath.Clean(candidate)
	r := filepath.Clean(cgroupRoot)
	s := filepath.Clean(selfDir)
	if c == r || c == s {
		return true
	}
	return strings.HasPrefix(s, c+string(filepath.Separator))
}

func parseSelfCgroupV2Dir(cgroupRoot string, raw []byte) (string, bool) {
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "0::") {
			continue
		}
		rel := strings.TrimPrefix(line, "0::")
		if rel == "" || !strings.HasPrefix(rel, "/") {
			return "", false
		}
		return filepath.Clean(filepath.Join(cgroupRoot, strings.TrimPrefix(rel, "/"))), true
	}
	return "", false
}

func cgroupEventsFrozen(raw []byte) bool {
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "frozen" && fields[1] == "1" {
			return true
		}
	}
	return false
}

func parseKernelBool(v string) (bool, bool) {
	if b, err := strconv.ParseBool(v); err == nil {
		return b, true
	}
	switch strings.ToLower(v) {
	case "on", "y", "yes":
		return true, true
	case "off", "n", "no":
		return false, true
	default:
		return false, false
	}
}

// cmdlineHasUnsafeDiffFlags checks whether guest /proc/cmdline enables
// init_on_free or page_poison using Linux early_param last-wins semantics.
func cmdlineHasUnsafeDiffFlags(raw []byte) bool {
	var initOnFree, pagePoison bool
	for _, tok := range strings.Fields(string(raw)) {
		key, val, ok := strings.Cut(tok, "=")
		if !ok {
			continue
		}
		b, valid := parseKernelBool(val)
		if !valid {
			continue
		}
		switch key {
		case "init_on_free":
			initOnFree = b
		case "page_poison":
			pagePoison = b
		}
	}
	return initOnFree || pagePoison
}

// parseProcMeminfo extracts the selected /proc/meminfo counters (in KiB).
// Returns nil when no recognized field is present.
func parseProcMeminfo(raw []byte) *GuestMemoryStats {
	var stats GuestMemoryStats
	found := false
	for _, line := range strings.Split(string(raw), "\n") {
		key, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		val, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			continue
		}
		switch key {
		case "MemTotal":
			stats.MemTotalKiB, found = val, true
		case "MemFree":
			stats.MemFreeKiB, found = val, true
		case "Cached":
			stats.CachedKiB, found = val, true
		case "AnonPages":
			stats.AnonPagesKiB, found = val, true
		case "Slab":
			stats.SlabKiB, found = val, true
		case "SReclaimable":
			stats.SReclaimKiB, found = val, true
		}
	}
	if !found {
		return nil
	}
	return &stats
}
