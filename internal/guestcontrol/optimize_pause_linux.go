//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	procMeminfoPath         = "/proc/meminfo"
	sysctlDropCachesPath    = "/proc/sys/vm/drop_caches"
	sysctlCompactMemoryPath = "/proc/sys/vm/compact_memory"
)

type optimizePauseOps struct {
	syncRoot    func() error
	readMeminfo func() ([]byte, error)
	writeSysctl func(path string, data []byte) error
	now         func() time.Time
}

func defaultOptimizePauseOps() optimizePauseOps {
	return optimizePauseOps{
		syncRoot:    syncRootFS,
		readMeminfo: func() ([]byte, error) { return os.ReadFile(procMeminfoPath) },
		writeSysctl: writeSysctlFile,
		now:         time.Now,
	}
}

func syncRootFS() error {
	fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open rootfs /: %w", err)
	}
	syncErr := unix.Syncfs(fd)
	_ = unix.Close(fd)
	if syncErr != nil {
		return fmt.Errorf("syncfs /: %w", syncErr)
	}
	return nil
}

func writeSysctlFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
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

func runOptimizePause(opts PauseOptimizeOptions, deadline time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
	return runOptimizePauseWithOps(defaultOptimizePauseOps(), opts, deadline)
}

func runOptimizePauseWithOps(ops optimizePauseOps, opts PauseOptimizeOptions, deadline time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
	readStats := func() *GuestMemoryStats {
		raw, err := ops.readMeminfo()
		if err != nil {
			return nil
		}
		return parseProcMeminfo(raw)
	}
	expired := func() bool {
		return !deadline.IsZero() && !ops.now().Before(deadline)
	}

	before := readStats()
	if !opts.DropCaches && !opts.CompactMemory {
		return before, before, nil
	}

	// Sync only "/" so slow external OSEP-0037 /dev/vd[b-z] volumes cannot
	// stall optimize_pause; drop_caches=3 below still reclaims clean page cache
	// across all mounts while external dirty flush remains owned by quiesce_volumes.
	if err := ops.syncRoot(); err != nil {
		return before, readStats(), err
	}
	if expired() {
		return before, readStats(), fmt.Errorf("optimize_pause deadline exceeded after syncfs: %w", context.DeadlineExceeded)
	}

	if opts.DropCaches {
		if err := ops.writeSysctl(sysctlDropCachesPath, []byte("3\n")); err != nil {
			return before, readStats(), fmt.Errorf("write drop_caches: %w", err)
		}
	}
	if opts.CompactMemory {
		if expired() {
			return before, readStats(), fmt.Errorf("optimize_pause deadline exceeded after drop_caches: %w", context.DeadlineExceeded)
		}
		if err := ops.writeSysctl(sysctlCompactMemoryPath, []byte("1\n")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return before, readStats(), fmt.Errorf("write compact_memory: %w", err)
		}
	}
	return before, readStats(), nil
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
