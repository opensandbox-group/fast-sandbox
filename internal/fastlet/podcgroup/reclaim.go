package podcgroup

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// ErrMemoryReclaimUnsupported reports that the host kernel does not expose
// cgroup v2 memory.reclaim (introduced in Linux 5.19).
var ErrMemoryReclaimUnsupported = errors.New("cgroup memory.reclaim is unavailable")

// SandboxMemoryStat captures leaf cgroup memory usage and breakdown fields
// needed for soft memory reclamation accounting and observability.
type SandboxMemoryStat struct {
	CurrentBytes    uint64
	AnonBytes       uint64
	FileMappedBytes uint64
	OOMKills        uint64
}

// SandboxFilesystemPath returns the writable host filesystem path of a
// Sandbox's deterministic cgroup v2 leaf directory.
func (m *RuntimeManager) SandboxFilesystemPath(sandboxID string) (string, error) {
	if m == nil {
		return "", errors.New("runtime cgroup manager is required")
	}
	if sandboxID == "" {
		return "", errors.New("sandbox ID is required")
	}
	cgroupPath, err := m.layout.SandboxPath(sandboxID)
	if err != nil {
		return "", err
	}
	return cgroupFilesystemPath(m.root, cgroupPath), nil
}

// ReadSandboxCPUUsageUsec reads cpu.stat usage_usec from a Sandbox leaf cgroup.
func (m *RuntimeManager) ReadSandboxCPUUsageUsec(sandboxID string) (uint64, error) {
	path, err := m.SandboxFilesystemPath(sandboxID)
	if err != nil {
		return 0, err
	}
	return readKeyedUint(filepath.Join(path, "cpu.stat"), "usage_usec")
}

// ReadSandboxMemoryStat reads memory.current, memory.stat (anon, file_mapped),
// and optional memory.events (oom_kill) from a Sandbox leaf cgroup.
func (m *RuntimeManager) ReadSandboxMemoryStat(sandboxID string) (SandboxMemoryStat, error) {
	path, err := m.SandboxFilesystemPath(sandboxID)
	if err != nil {
		return SandboxMemoryStat{}, err
	}
	current, err := readSingleUint(filepath.Join(path, "memory.current"))
	if err != nil {
		return SandboxMemoryStat{}, err
	}
	stats, err := readKeyValueMap(filepath.Join(path, "memory.stat"))
	if err != nil {
		return SandboxMemoryStat{}, err
	}
	out := SandboxMemoryStat{
		CurrentBytes:    current,
		AnonBytes:       stats["anon"],
		FileMappedBytes: stats["file_mapped"],
	}
	if events, evErr := readKeyValueMap(filepath.Join(path, "memory.events")); evErr == nil {
		out.OOMKills = events["oom_kill"]
	}
	return out, nil
}

// ReclaimSandboxMemory triggers proactive cgroup v2 reclamation of up to
// targetBytes on the Sandbox leaf via <leaf>/memory.reclaim. Partial reclaim
// (EAGAIN) is treated as a normal bounded outcome; missing kernel support
// returns ErrMemoryReclaimUnsupported.
func (m *RuntimeManager) ReclaimSandboxMemory(sandboxID string, targetBytes uint64) error {
	if targetBytes == 0 {
		return nil
	}
	path, err := m.SandboxFilesystemPath(sandboxID)
	if err != nil {
		return err
	}
	return writeMemoryReclaim(filepath.Join(path, "memory.reclaim"), targetBytes)
}

func writeMemoryReclaim(controlPath string, targetBytes uint64) error {
	// Open without O_CREATE so an unsupported kernel (or test fixture missing
	// memory.reclaim) returns ENOENT instead of creating a regular file.
	file, err := os.OpenFile(controlPath, os.O_WRONLY, 0)
	if err != nil {
		if isControlFileUnsupportedErr(controlPath, err) {
			return fmt.Errorf("%w: %w", ErrMemoryReclaimUnsupported, err)
		}
		return fmt.Errorf("open memory.reclaim: %w", err)
	}
	defer file.Close()
	_, err = file.WriteString(strconv.FormatUint(targetBytes, 10))
	if err != nil {
		// Linux cgroup v2 returns EAGAIN when it cannot reclaim the full
		// requested amount in one pass; treat partial reclaim as success.
		if errors.Is(err, syscall.EAGAIN) {
			return nil
		}
		if isReclaimWriteUnsupportedErr(err) {
			return fmt.Errorf("%w: %w", ErrMemoryReclaimUnsupported, err)
		}
		return fmt.Errorf("write memory.reclaim: %w", err)
	}
	return nil
}

func isControlFileUnsupportedErr(controlPath string, err error) bool {
	if isReclaimWriteUnsupportedErr(err) {
		return true
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	// Only treat ENOENT as kernel-unsupported when the leaf cgroup directory
	// itself still exists; if the sandbox leaf was concurrently removed, leave
	// the error as a normal not-found error so global memory.reclaim stays on.
	info, statErr := os.Stat(filepath.Dir(controlPath))
	return statErr == nil && info.IsDir()
}

func isReclaimWriteUnsupportedErr(err error) bool {
	return errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, errors.ErrUnsupported)
}

func readSingleUint(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", filepath.Base(path), err)
	}
	value, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", filepath.Base(path), err)
	}
	return value, nil
}

func readKeyedUint(path, key string) (uint64, error) {
	values, err := readKeyValueMap(path)
	if err != nil {
		return 0, err
	}
	val, ok := values[key]
	if !ok {
		return 0, fmt.Errorf("%s missing %q", filepath.Base(path), key)
	}
	return val, nil
}

func readKeyValueMap(path string) (map[string]uint64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", filepath.Base(path), err)
	}
	defer file.Close()
	values := make(map[string]uint64)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 2 {
			continue
		}
		val, parseErr := strconv.ParseUint(fields[1], 10, 64)
		if parseErr != nil {
			continue
		}
		values[fields[0]] = val
	}
	return values, scanner.Err()
}
