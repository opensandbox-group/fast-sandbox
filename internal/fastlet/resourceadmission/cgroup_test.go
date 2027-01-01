package resourceadmission

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCgroupReaderReadsV2MemoryAndNodeSignals(t *testing.T) {
	root := t.TempDir()
	procCgroup := filepath.Join(root, "self-cgroup")
	cgroupRoot := filepath.Join(root, "cgroup")
	cgroupPath := filepath.Join(cgroupRoot, "kubepods", "pod-a")
	meminfo := filepath.Join(root, "meminfo")
	require.NoError(t, os.MkdirAll(cgroupPath, 0o755))
	writeTestFile(t, procCgroup, "0::/kubepods/pod-a\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.current"), "734003200\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.max"), "max\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.events"), "low 0\nhigh 3\nmax 1\noom 2\noom_kill 1\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.pressure"), "some avg10=1.25 avg60=0.50 avg300=0.10 total=10\n")
	writeTestFile(t, meminfo, "MemTotal:       1000000 kB\nMemAvailable:    250000 kB\n")

	reader, err := NewCgroupReader(procCgroup, cgroupRoot, meminfo, 1024*1024*1024)
	require.NoError(t, err)
	sample, err := reader.Read()
	require.NoError(t, err)
	require.Equal(t, uint64(734003200), sample.MemoryCurrentBytes)
	require.Equal(t, uint64(1024*1024*1024), sample.MemoryLimitBytes)
	require.Equal(t, uint64(1), sample.OOMKills)
	require.Equal(t, 1.25, sample.MemoryPSIAvg10)
	require.Equal(t, 0.25, sample.HostAvailableRatio)
	require.True(t, sample.HostMemoryObserved)

	writeTestFile(t, filepath.Join(cgroupPath, "memory.max"), "2147483648\n")
	sample, err = reader.Read()
	require.NoError(t, err)
	require.Equal(t, uint64(1024*1024*1024), sample.MemoryLimitBytes)
}

func TestReadNodeAvailableRatioDistinguishesZeroFromMissing(t *testing.T) {
	meminfo := filepath.Join(t.TempDir(), "meminfo")
	writeTestFile(t, meminfo, "MemTotal:       1000000 kB\nMemAvailable:          0 kB\n")
	ratio, observed, err := readNodeAvailableRatio(meminfo)
	require.NoError(t, err)
	require.True(t, observed)
	require.Zero(t, ratio)

	writeTestFile(t, meminfo, "MemTotal:       1000000 kB\n")
	ratio, observed, err = readNodeAvailableRatio(meminfo)
	require.NoError(t, err)
	require.False(t, observed)
	require.Zero(t, ratio)

	writeTestFile(t, meminfo, "MemTotal:       1000000 kB\nVendorExtra:    unavailable\nMemAvailable:    500000 kB\nVendorTail:     N/A\n")
	ratio, observed, err = readNodeAvailableRatio(meminfo)
	require.NoError(t, err)
	require.True(t, observed)
	require.Equal(t, 0.5, ratio)
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

// Checkpoint and restore I/O leaves tens of GiB of clean, unmapped page cache in
// the Fastlet Pod cgroup (seen on bare metal: 31 GiB of 34 GiB). That cache is
// reclaimable and must not count; mapped VM memory, tmpfs spill and dirty or
// in-flight pages must.
func TestCgroupReaderExcludesReclaimableFileCache(t *testing.T) {
	const gib = uint64(1) << 30
	cgroupPath := t.TempDir()
	writeTestFile(t, filepath.Join(cgroupPath, "memory.current"), strconv.FormatUint(34*gib, 10)+"\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.max"), strconv.FormatUint(39*gib, 10)+"\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.events"), "oom_kill 0\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.stat"), fmt.Sprintf(
		"anon %d\nfile %d\nfile_mapped %d\nshmem %d\nfile_dirty %d\nfile_writeback %d\n",
		2*gib, 31*gib, 4*gib, 3*gib, gib, 0))
	reader, err := NewCgroupPathReader(cgroupPath, filepath.Join(cgroupPath, "no-meminfo"), 0)
	require.NoError(t, err)
	sample, err := reader.Read()
	require.NoError(t, err)
	// reclaimable = file - mapped - shmem - dirty = 31 - 4 - 3 - 1 = 23 GiB
	require.Equal(t, 34*gib, sample.MemoryRawBytes)
	require.Equal(t, 11*gib, sample.MemoryCurrentBytes)

	// only cache: never below zero
	writeTestFile(t, filepath.Join(cgroupPath, "memory.current"), strconv.FormatUint(5*gib, 10)+"\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.stat"), fmt.Sprintf("file %d\n", 6*gib))
	sample, err = reader.Read()
	require.NoError(t, err)
	require.Equal(t, 5*gib, sample.MemoryRawBytes)
	require.Zero(t, sample.MemoryCurrentBytes)

	// no memory.stat: raw memory.current
	require.NoError(t, os.Remove(filepath.Join(cgroupPath, "memory.stat")))
	sample, err = reader.Read()
	require.NoError(t, err)
	require.Equal(t, 5*gib, sample.MemoryRawBytes)
	require.Equal(t, 5*gib, sample.MemoryCurrentBytes)
}

func TestIsPSIOptionallyUnavailable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "not exist", err: os.ErrNotExist, want: true},
		{name: "eopnotsupp", err: syscall.EOPNOTSUPP, want: true},
		{
			name: "wrapped eopnotsupp path error",
			err:  &os.PathError{Op: "read", Path: "/sys/fs/cgroup/memory.pressure", Err: syscall.EOPNOTSUPP},
			want: true,
		},
		{name: "err unsupported", err: errors.ErrUnsupported, want: true},
		{name: "eacces", err: syscall.EACCES, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isPSIOptionallyUnavailable(tc.err))
		})
	}
}

func TestCgroupReaderToleratesUnavailablePSI(t *testing.T) {
	cgroupPath := t.TempDir()
	writeTestFile(t, filepath.Join(cgroupPath, "memory.current"), "1048576\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.max"), "4194304\n")
	writeTestFile(t, filepath.Join(cgroupPath, "memory.events"), "oom_kill 2\n")

	reader, err := NewCgroupPathReader(cgroupPath, filepath.Join(cgroupPath, "no-meminfo"), 0)
	require.NoError(t, err)

	t.Run("missing memory.pressure", func(t *testing.T) {
		reader.readPSI = nil
		sample, err := reader.Read()
		require.NoError(t, err)
		require.Equal(t, uint64(1048576), sample.MemoryCurrentBytes)
		require.Equal(t, uint64(4194304), sample.MemoryLimitBytes)
		require.Equal(t, uint64(2), sample.OOMKills)
		require.Zero(t, sample.MemoryPSIAvg10)
	})

	t.Run("psi read returns EOPNOTSUPP", func(t *testing.T) {
		reader.readPSI = func(path string) (float64, error) {
			return 99, &os.PathError{Op: "read", Path: path, Err: syscall.EOPNOTSUPP}
		}
		sample, err := reader.Read()
		require.NoError(t, err)
		require.Equal(t, uint64(1048576), sample.MemoryCurrentBytes)
		require.Equal(t, uint64(4194304), sample.MemoryLimitBytes)
		require.Equal(t, uint64(2), sample.OOMKills)
		require.Zero(t, sample.MemoryPSIAvg10)
	})

	t.Run("psi read returns ErrUnsupported", func(t *testing.T) {
		reader.readPSI = func(string) (float64, error) {
			return 0, errors.ErrUnsupported
		}
		sample, err := reader.Read()
		require.NoError(t, err)
		require.Zero(t, sample.MemoryPSIAvg10)
	})

	t.Run("psi read returns EACCES fails closed", func(t *testing.T) {
		reader.readPSI = func(path string) (float64, error) {
			return 0, &os.PathError{Op: "open", Path: path, Err: syscall.EACCES}
		}
		_, err := reader.Read()
		require.ErrorIs(t, err, syscall.EACCES)
	})
}
