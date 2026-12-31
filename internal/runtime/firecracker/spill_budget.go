package firecracker

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"fast-sandbox/internal/artifacts"
)

const (
	// snapshotMaxConcurrentDumpsEnv bounds how many sandboxes on one Fastlet
	// may execute pause/dump/resume concurrently. Setting it to 1 restores
	// strict serialization.
	snapshotMaxConcurrentDumpsEnv = "FAST_SANDBOX_SNAPSHOT_MAX_CONCURRENT_DUMPS"
	// snapshotSpillWaitEnv bounds how long a snapshot waits for in-flight dumps
	// or pack cleanup to free /spill headroom before falling back to StateRoot.
	snapshotSpillWaitEnv = "FAST_SANDBOX_SNAPSHOT_SPILL_WAIT"

	defaultMaxConcurrentDumps = 4
	defaultSpillBudgetWait    = 5 * time.Second
)

// spillBudget coordinates concurrent Firecracker dump windows on one VMMEngine.
// It tracks only in-flight (not yet finished) dump reservations and subtracts
// already-allocated on-disk bytes from each active entry so live statfs checks
// neither oversubscribe /spill nor double-count bytes already written to tmpfs.
type spillBudget struct {
	mu            sync.Mutex
	maxConcurrent int
	waitTimeout   time.Duration
	freeBytesFn   func(string) int64
	totalBytesFn  func(string) int64

	nextID   uint64
	inflight map[uint64]*spillReservationEntry
	notifyCh chan struct{}
}

type spillReservationEntry struct {
	spillDir string
	need     int64
}

type spillAcquireResult struct {
	reservation    *spillReservation
	spilled        bool
	reservedBytes  int64
	waitDuration   time.Duration
	inflightCount  int
	inflightBytes  int64
	fallbackReason string
}

type spillReservation struct {
	budget  *spillBudget
	id      uint64
	once    sync.Once
	spilled bool
}

func (r *spillReservation) Release() {
	if r == nil || r.budget == nil {
		return
	}
	r.once.Do(func() {
		r.budget.release(r.id)
	})
}

func newSpillBudget(maxConcurrent int, waitTimeout time.Duration, freeFn, totalFn func(string) int64) *spillBudget {
	if maxConcurrent <= 0 {
		maxConcurrent = resolveMaxConcurrentDumps()
	}
	if waitTimeout <= 0 {
		waitTimeout = resolveSpillBudgetWait()
	}
	if freeFn == nil {
		freeFn = stagingFree
	}
	if totalFn == nil {
		totalFn = stagingTotal
	}
	return &spillBudget{
		maxConcurrent: maxConcurrent,
		waitTimeout:   waitTimeout,
		freeBytesFn:   freeFn,
		totalBytesFn:  totalFn,
		inflight:      make(map[uint64]*spillReservationEntry),
		notifyCh:      make(chan struct{}),
	}
}

func resolveMaxConcurrentDumps() int {
	raw := strings.TrimSpace(os.Getenv(snapshotMaxConcurrentDumpsEnv))
	if raw == "" {
		return defaultMaxConcurrentDumps
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultMaxConcurrentDumps
	}
	return n
}

func resolveSpillBudgetWait() time.Duration {
	raw := strings.TrimSpace(os.Getenv(snapshotSpillWaitEnv))
	if raw == "" {
		return defaultSpillBudgetWait
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return defaultSpillBudgetWait
	}
	return d
}

// stagingTotal reports the total capacity in bytes of the filesystem holding root.
// Returns 0 when statfs fails so callers treat the total as unknown.
func stagingTotal(root string) int64 {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(root, &stat); err != nil {
		return 0
	}
	return int64(stat.Blocks) * int64(stat.Bsize)
}

func spillNeedBytes(memBytes int64) int64 {
	return memBytes + memBytes/8 + (64 << 20)
}

// diffSpillNeedBytes sizes the /spill reservation for an eligible Diff memory
// dump from observed live VM memory (VMM RSS or cgroup memory.current) plus
// safety headroom, capped at spillNeedBytes(memBytes). When live memory cannot
// be observed (liveBytes <= 0), it falls back conservatively to the full limit.
func diffSpillNeedBytes(memBytes, liveBytes int64) int64 {
	fullNeed := spillNeedBytes(memBytes)
	if liveBytes <= 0 || liveBytes >= memBytes {
		return fullNeed
	}
	return spillNeedBytes(liveBytes)
}

func readCgroupMemoryCurrentBytes(cgroupPath string) (int64, error) {
	raw, err := os.ReadFile(filepath.Join(cgroupPath, "memory.current"))
	if err != nil {
		return 0, err
	}
	value, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, err
	}
	if value > math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(value), nil
}

func isSpillENOSPCError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ENOSPC) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no space left on device") || strings.Contains(msg, "enospc") || strings.Contains(msg, "os error 28")
}

// potentialCapacity reports the maximum spill headroom root can provide once
// transient in-flight dumps or pack cleanups clear. Callers use it for
// pre-admission footprint sizing so temporary /spill saturation still enters
// the spill wait window instead of failing early on a StateRoot-only gate.
func (b *spillBudget) potentialCapacity(root string) int64 {
	if root == "" {
		return 0
	}
	if total := b.totalBytesFn(root); total > 0 {
		return total
	}
	return b.freeBytesFn(root)
}

func (b *spillBudget) inflightRemainingLocked() int64 {
	var total int64
	for _, entry := range b.inflight {
		remaining := entry.need
		if remaining <= 0 {
			continue
		}
		if entry.spillDir != "" {
			var onDisk int64
			for _, name := range []string{jailedDumpMemoryName, jailedDumpVMStateName} {
				if _, allocated, err := artifacts.AllocatedFileBytes(filepath.Join(entry.spillDir, name)); err == nil && allocated > 0 {
					onDisk += allocated
				}
			}
			if onDisk >= remaining {
				remaining = 0
			} else {
				remaining -= onDisk
			}
		}
		total += remaining
	}
	return total
}

func (b *spillBudget) broadcastLocked() {
	close(b.notifyCh)
	b.notifyCh = make(chan struct{})
}

func (r *spillReservation) ClearSpill() {
	if r == nil || r.budget == nil {
		return
	}
	r.budget.clearSpillBytes(r.id)
}

// EnableOnDiskTracking activates on-disk block subtraction for this active
// reservation. Callers must invoke it only AFTER stale dump targets in spillDir
// have been unlinked so concurrent acquisitions cannot credit stale blocks
// before unlink and then observe them freed in statfs (double credit).
func (r *spillReservation) EnableOnDiskTracking(spillDir string) {
	if r == nil || r.budget == nil || spillDir == "" {
		return
	}
	r.budget.enableOnDiskTracking(r.id, spillDir)
}

func (b *spillBudget) enableOnDiskTracking(id uint64, spillDir string) {
	b.mu.Lock()
	if entry, ok := b.inflight[id]; ok && entry.need > 0 {
		entry.spillDir = spillDir
	}
	b.mu.Unlock()
}

func (b *spillBudget) clearSpillBytes(id uint64) {
	b.mu.Lock()
	if entry, ok := b.inflight[id]; ok && entry.need > 0 {
		entry.need = 0
		entry.spillDir = ""
		b.broadcastLocked()
	}
	b.mu.Unlock()
}

func (b *spillBudget) release(id uint64) {
	b.mu.Lock()
	if _, ok := b.inflight[id]; ok {
		delete(b.inflight, id)
		b.broadcastLocked()
	}
	b.mu.Unlock()
}

// NotifyFreed wakes waiters blocked on /spill headroom after a finished spill
// directory has been unlinked by post-dump relocation or OCI pack cleanup.
func (b *spillBudget) NotifyFreed() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.broadcastLocked()
	b.mu.Unlock()
}

// acquire reserves a concurrent dump slot and, when wantSpill is true, tries to
// reserve need bytes of /spill headroom. If /spill is temporarily saturated, it
// waits up to b.waitTimeout for capacity to clear before falling back to a
// non-spilled slot (StateRoot dump). It always respects maxConcurrent and ctx.
func (b *spillBudget) acquire(
	ctx context.Context,
	wantSpill bool,
	spillRoot string,
	need int64,
) (spillAcquireResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	var spillDeadline time.Time
	var spillTimer *time.Timer
	stopTimer := func() {
		if spillTimer != nil {
			spillTimer.Stop()
			spillTimer = nil
		}
	}
	defer stopTimer()

	for {
		if err := ctx.Err(); err != nil {
			return spillAcquireResult{}, err
		}

		b.mu.Lock()
		inflightCount := len(b.inflight)
		if inflightCount >= b.maxConcurrent {
			ch := b.notifyCh
			b.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return spillAcquireResult{}, ctx.Err()
			}
		}

		inflightBytes := b.inflightRemainingLocked()
		if !wantSpill || spillRoot == "" || need <= 0 {
			res := b.admitLocked(0, false)
			b.mu.Unlock()
			return spillAcquireResult{
				reservation:   res,
				spilled:       false,
				waitDuration:  time.Since(started),
				inflightCount: inflightCount + 1,
				inflightBytes: inflightBytes,
			}, nil
		}

		// Sample inflightRemainingLocked BEFORE freeBytesFn: once on-disk
		// tracking is enabled (strictly after stale unlinks), active files only
		// grow monotonically until Release(), so any concurrent write between
		// stat and statfs errs strictly on the conservative side.
		free := b.freeBytesFn(spillRoot) - inflightBytes
		if free >= need {
			res := b.admitLocked(need, true)
			b.mu.Unlock()
			return spillAcquireResult{
				reservation:   res,
				spilled:       true,
				reservedBytes: need,
				waitDuration:  time.Since(started),
				inflightCount: inflightCount + 1,
				inflightBytes: inflightBytes + need,
			}, nil
		}

		// If the /spill filesystem's total size cannot ever fit need, skip
		// waiting and fall back to StateRoot immediately.
		total := b.totalBytesFn(spillRoot)
		if total > 0 && total < need {
			res := b.admitLocked(0, false)
			b.mu.Unlock()
			return spillAcquireResult{
				reservation:    res,
				spilled:        false,
				waitDuration:   time.Since(started),
				inflightCount:  inflightCount + 1,
				inflightBytes:  inflightBytes,
				fallbackReason: "spill_filesystem_too_small",
			}, nil
		}

		now := time.Now()
		if spillDeadline.IsZero() {
			spillDeadline = now.Add(b.waitTimeout)
		}
		remainingWait := spillDeadline.Sub(now)
		if remainingWait <= 0 {
			res := b.admitLocked(0, false)
			b.mu.Unlock()
			return spillAcquireResult{
				reservation:    res,
				spilled:        false,
				waitDuration:   time.Since(started),
				inflightCount:  inflightCount + 1,
				inflightBytes:  inflightBytes,
				fallbackReason: "insufficient_capacity",
			}, nil
		}

		ch := b.notifyCh
		b.mu.Unlock()

		stopTimer()
		spillTimer = time.NewTimer(remainingWait)
		select {
		case <-ch:
		case <-spillTimer.C:
		case <-ctx.Done():
			return spillAcquireResult{}, ctx.Err()
		}
	}
}

func (b *spillBudget) admitLocked(need int64, spilled bool) *spillReservation {
	b.nextID++
	id := b.nextID
	// Leave spillDir empty until stale targets have been unlinked so
	// inflightRemainingLocked deducts the full reservation in the meantime.
	b.inflight[id] = &spillReservationEntry{
		need: need,
	}
	return &spillReservation{
		budget:  b,
		id:      id,
		spilled: spilled,
	}
}
