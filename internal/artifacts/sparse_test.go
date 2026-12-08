package artifacts

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestAsyncWritebackKickerBatchesEvery32MiB(t *testing.T) {
	type kick struct {
		fd     int
		offset int64
		length int64
	}
	var kicks []kick
	orig := kickAsyncWriteback
	kickAsyncWriteback = func(fd int, offset, length int64) {
		kicks = append(kicks, kick{fd: fd, offset: offset, length: length})
	}
	t.Cleanup(func() { kickAsyncWriteback = orig })

	k := NewAsyncWritebackKicker(42)
	k.Record(0, 16<<20)
	require.Empty(t, kicks)

	k.Record(16<<20, 16<<20)
	require.Equal(t, []kick{{fd: 42, offset: 0, length: 32 << 20}}, kicks)

	// Discontiguous write after a sparse hole flushes only the trailing range on Flush.
	k.Record(100<<20, 4<<20)
	require.Len(t, kicks, 1)
	k.Flush()
	require.Equal(t, []kick{
		{fd: 42, offset: 0, length: 32 << 20},
		{fd: 42, offset: 100 << 20, length: 4 << 20},
	}, kicks)
}

func TestCopyFileSparseZeroSkippingNoSyncKicksWriteback(t *testing.T) {
	var totalKicked int64
	orig := kickAsyncWriteback
	kickAsyncWriteback = func(_ int, _, length int64) {
		totalKicked += length
	}
	t.Cleanup(func() { kickAsyncWriteback = orig })

	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.mem")
	dstPath := filepath.Join(dir, "dst.mem")

	const page = sparsePageBytes
	payload := make([]byte, 4*page)
	copy(payload[0:page], bytes.Repeat([]byte{0xaa}, page))
	// page 1 stays all zeros
	copy(payload[2*page:3*page], bytes.Repeat([]byte{0xbb}, page))
	// page 3 stays all zeros
	require.NoError(t, os.WriteFile(srcPath, payload, 0o600))

	// Simulate a filesystem without SEEK_DATA/SEEK_HOLE support to exercise
	// zero-page scanning across the full range portably on Linux and macOS.
	err := CopyFileSparseZeroSkippingNoSync(srcPath, dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640, func(int, int64, int) (int64, error) {
		return 0, unix.ENOTSUP
	})
	require.NoError(t, err)

	got, err := os.ReadFile(dstPath)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.GreaterOrEqual(t, totalKicked, int64(2*page))
}
