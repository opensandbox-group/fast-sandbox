//go:build linux

package firecracker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/sys/unix"

	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
)

func TestSyncFileRangeWindowedRespectsCancellationAndUnsupportedErrno(t *testing.T) {
	// Sequential (block device) mode waits on each chunk before advancing.
	type call struct {
		offset, length int64
		flags          int
	}
	var calls []call
	err := syncFileRangeWindowedWith(t.Context(), 3, 25, 10, false, func(_ int, off, n int64, flags int) error {
		calls = append(calls, call{off, n, flags})
		return nil
	})
	require.NoError(t, err)
	const waitFlags = unix.SYNC_FILE_RANGE_WAIT_BEFORE | unix.SYNC_FILE_RANGE_WRITE | unix.SYNC_FILE_RANGE_WAIT_AFTER
	require.Equal(t, []call{
		{0, 10, waitFlags},
		{10, 10, waitFlags},
		{20, 5, waitFlags},
	}, calls)

	// Pipelined (backing file) mode queues chunk i while waiting on chunk i-1.
	calls = nil
	err = syncFileRangeWindowedWith(t.Context(), 3, 25, 10, true, func(_ int, off, n int64, flags int) error {
		calls = append(calls, call{off, n, flags})
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []call{
		{0, 10, unix.SYNC_FILE_RANGE_WRITE},
		{10, 10, unix.SYNC_FILE_RANGE_WRITE},
		{0, 10, waitFlags},
		{20, 5, unix.SYNC_FILE_RANGE_WRITE},
		{10, 10, waitFlags},
		{20, 5, waitFlags},
	}, calls)

	// Cancellation mid-loop stops immediately before the next chunk.
	ctx, cancel := context.WithCancel(t.Context())
	count := 0
	err = syncFileRangeWindowedWith(ctx, 3, 100, 10, false, func(_ int, _, _ int64, _ int) error {
		count++
		if count == 2 {
			cancel()
		}
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, count)

	// Unsupported filesystem errno degrades cleanly without failing capture.
	for _, unsupported := range []error{unix.ENOSYS, unix.EINVAL, unix.EOPNOTSUPP} {
		err = syncFileRangeWindowedWith(t.Context(), 3, 25, 10, false, func(_ int, _, _ int64, _ int) error {
			return unsupported
		})
		require.NoError(t, err)
	}
}

func TestPreFlushFilePathRejectsSymlinksAndHandlesEmptyFiles(t *testing.T) {
	dir := t.TempDir()
	regular := filepath.Join(dir, "writable_data")
	require.NoError(t, os.WriteFile(regular, make([]byte, 16<<10), 0o600))
	require.NoError(t, preFlushFilePath(t.Context(), regular))

	empty := filepath.Join(dir, "empty")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))
	require.NoError(t, preFlushFilePath(t.Context(), empty))

	outside := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(outside, []byte("outside"), 0o600))
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink(outside, link))
	require.ErrorIs(t, preFlushFilePath(t.Context(), link), unix.ELOOP)
}

func TestPreFlushOverlayBDUpperValidatesContainment(t *testing.T) {
	overlaybdRoot := t.TempDir()
	home := filepath.Join(overlaybdRoot, "sandboxes", "sb-1")
	upperDir := filepath.Join(home, "upper")
	require.NoError(t, os.MkdirAll(upperDir, 0o750))
	data := filepath.Join(upperDir, "writable_data")
	index := filepath.Join(upperDir, "writable_index")
	require.NoError(t, os.WriteFile(data, make([]byte, 8<<10), 0o600))
	require.NoError(t, os.WriteFile(index, make([]byte, 4<<10), 0o600))

	cfgPath := filepath.Join(home, "rootfs.config.v1.json")
	raw, err := json.Marshal(map[string]any{"upper": map[string]string{"data": data, "index": index}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cfgPath, raw, 0o600))
	require.NoError(t, preFlushOverlayBDUpper(t.Context(), overlaybdRoot, "sb-1"))

	// Escaping path outside upper/ is rejected.
	escaped := filepath.Join(home, "outside_data")
	require.NoError(t, os.WriteFile(escaped, []byte("x"), 0o600))
	raw, err = json.Marshal(map[string]any{"upper": map[string]string{"data": escaped, "index": index}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cfgPath, raw, 0o600))
	require.ErrorContains(t, preFlushOverlayBDUpper(t.Context(), overlaybdRoot, "sb-1"), "rootfs upper outside sandbox directory")
}

func TestPreFlushRootfsSourceRecordsSpanAndErrors(t *testing.T) {
	spans := observabilitytest.Install(t)
	ctx, captureSpan := observability.Start(t.Context(), "fastlet.firecracker.snapshot.capture")
	// Passing a regular file for an OCI block-device pre-flush must fail and
	// record the error on fastlet.firecracker.snapshot.pre_flush under capture.
	regular, err := os.Create(filepath.Join(t.TempDir(), "not-a-blk"))
	require.NoError(t, err)
	defer regular.Close()

	err = preFlushRootfsSource(ctx, regular, false, t.TempDir(), "sb-1")
	captureSpan.End()
	require.ErrorContains(t, err, "pre-flush requires a block device")

	recorded := spans.Named("fastlet.firecracker.snapshot.pre_flush")
	require.Len(t, recorded, 1)
	require.Equal(t, captureSpan.SpanContext().TraceID(), recorded[0].SpanContext().TraceID())
	require.Equal(t, captureSpan.SpanContext().SpanID(), recorded[0].Parent().SpanID())
	require.Equal(t, codes.Error, recorded[0].Status().Code)

	// Pre-canceled context returns immediately without emitting a span.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, preFlushRootfsSource(canceledCtx, regular, false, t.TempDir(), "sb-1"), context.Canceled)
}
