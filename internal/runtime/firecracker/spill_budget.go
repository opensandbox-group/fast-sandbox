package firecracker

import (
	"context"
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

// effectiveFree returns the live free bytes on root minus the unwritten tail of
// all currently in-flight spill dumps, together with current in-flight metrics.
func (b *spillBudget) effectiveFree(root string) (effectiveFree, inflightBytes int64, inflightCount int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	inflightBytes = b.inflightRemainingLocked()
	inflightCount = len(b.inflight)
	if root == "" {
		return 0, inflightBytes, inflightCount
	}
	free := b.freeBytesFn(root) - inflightBytes
	if free < 0 {
		free = 0
	}
	return free, inflightBytes, inflightCount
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
	spillRoot, spillDir string,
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
			res := b.admitLocked("", 0, false)
			b.mu.Unlock()
			return spillAcquireResult{
				reservation:   res,
				spilled:       false,
				waitDuration:  time.Since(started),
				inflightCount: inflightCount + 1,
				inflightBytes: inflightBytes,
			}, nil
		}

		free := b.freeBytesFn(spillRoot) - inflightBytes
		if free >= need {
			res := b.admitLocked(spillDir, need, true)
			b.mu.Unlock()
			return spillAcquireResult{
				reservation:   res,
				spilled:       true,
				waitDuration:  time.Since(started),
				inflightCount: inflightCount + 1,
				inflightBytes: inflightBytes + need,
			}, nil
		}

		// If the /spill filesystem's total size cannot ever fit need, skip
		// waiting and fall back to StateRoot immediately.
		total := b.totalBytesFn(spillRoot)
		if total > 0 && total < need {
			res := b.admitLocked("", 0, false)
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
			res := b.admitLocked("", 0, false)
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

func (b *spillBudget) admitLocked(spillDir string, need int64, spilled bool) *spillReservation {
	b.nextID++
	id := b.nextID
	b.inflight[id] = &spillReservationEntry{
		spillDir: spillDir,
		need:     need,
	}
	return &spillReservation{
		budget:  b,
		id:      id,
		spilled: spilled,
	}
}
