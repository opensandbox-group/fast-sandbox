package firecracker

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/sys/unix"

	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	"fast-sandbox/internal/ocitemplate"
)

func TestCaptureOCIUpperPreservesSparsePrivateChangesAndParent(t *testing.T) {
	root, staging := t.TempDir(), t.TempDir()
	home := filepath.Join(root, "oci/sandboxes/test")
	require.NoError(t, os.MkdirAll(filepath.Join(home, "upper"), 0750))
	require.NoError(t, os.MkdirAll(filepath.Join(home, "mnt"), 0750))
	data := filepath.Join(home, "upper/writable_data")
	index := filepath.Join(home, "upper/writable_index")
	file, err := os.Create(data)
	require.NoError(t, err)
	require.NoError(t, file.Truncate(1<<30))
	_, err = file.WriteAt([]byte("changed block"), 128<<20)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.NoError(t, os.WriteFile(index, []byte("frozen mapping"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(home, "mnt/manifest.json"), mustPreparedManifest(t), 0600))
	config := map[string]any{"repoBlobUrl": "https://r.example/v2/templates/base/blobs", "lowers": []map[string]any{{"digest": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "size": 123}}, "upper": map[string]string{"data": data, "index": index}}
	raw, err := json.Marshal(config)
	require.NoError(t, err)
	path := filepath.Join(home, "rootfs.config.v1.json")
	require.NoError(t, os.WriteFile(path, raw, 0600))
	state := map[string]any{"format_version": 2, "sandbox_id": "test", "rootfs_base_layers": 1}
	raw, err = json.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), raw, 0600))
	require.NoError(t, captureOCIUpper(t.Context(), filepath.Join(root, "oci"), "test", staging))
	upper, err := ocitemplate.ReadRootfsUpper(staging)
	require.NoError(t, err)
	require.Equal(t, "r.example/templates/base", upper.Repository)
	require.Equal(t, int64(1<<30), upper.VirtualSizeBytes)
	require.Len(t, upper.Lowers, 1)
	require.Equal(t, 1, upper.BaseLayers)
	// A failed upload can leave the original VM running without changing its
	// frozen capture: later guest writes cannot leak into that checkpoint.
	require.NoError(t, os.WriteFile(index, []byte("later mapping"), 0600))
	original, err := os.OpenFile(data, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = original.WriteAt([]byte("later writes!"), 128<<20)
	require.NoError(t, err)
	require.NoError(t, original.Close())
	captured, err := os.Open(filepath.Join(staging, ocitemplate.UpperDataName))
	require.NoError(t, err)
	defer captured.Close()
	buf := make([]byte, len("changed block"))
	_, err = captured.ReadAt(buf, 128<<20)
	require.NoError(t, err)
	require.Equal(t, "changed block", string(buf))
	raw, err = os.ReadFile(filepath.Join(staging, ocitemplate.UpperIndexName))
	require.NoError(t, err)
	require.Equal(t, "frozen mapping", string(raw))
	_, err = os.Stat(filepath.Join(staging, publishedRootfsName))
	require.True(t, os.IsNotExist(err))
	// Invalid parent metadata is rejected before copying anything.
	config["lowers"] = []map[string]any{{"digest": "sha256:bad", "size": 123}}
	raw, err = json.Marshal(config)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0600))
	require.Error(t, captureOCIUpper(t.Context(), filepath.Join(root, "oci"), "test", t.TempDir()))
}

func TestCopyFrozenUpperFileRecordsMethodAndSourceSizes(t *testing.T) {
	spans := observabilitytest.Install(t)
	dir := t.TempDir()
	source := filepath.Join(dir, "writable_data")
	file, err := os.Create(source)
	require.NoError(t, err)
	require.NoError(t, file.Truncate(1<<30))
	_, err = file.WriteAt([]byte("dirty block"), 128<<20)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	target := filepath.Join(dir, "staging", ocitemplate.UpperDataName)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0750))

	ctx, cut := observability.Start(t.Context(), "fastlet.firecracker.snapshot.cut")
	require.NoError(t, copyFrozenUpperFile(ctx, source, target))
	cut.End()

	// reflink is metadata-only on XFS; elsewhere it is refused and the extent
	// walk runs. Either way the stage names the path that actually ran, so a
	// long cut can be told apart from a slow device fsync in the same window.
	copies := spans.Named("fastlet.firecracker.snapshot.upper_copy")
	require.Len(t, copies, 1)
	require.Equal(t, cut.SpanContext().TraceID(), copies[0].SpanContext().TraceID())
	require.Equal(t, cut.SpanContext().SpanID(), copies[0].Parent().SpanID(), "the copy must nest under snapshot.cut")
	method, ok := observabilitytest.Attribute(copies[0], "fast_sandbox.upper_copy_method")
	require.True(t, ok)
	require.Contains(t, []string{upperCopyReflink, upperCopyExtent, upperCopySparseScan}, method)
	reason, hasReason := observabilitytest.Attribute(copies[0], "fast_sandbox.reflink_error")
	if method == upperCopyReflink {
		require.False(t, hasReason, "a successful clone has no refusal to report")
	} else {
		require.True(t, hasReason, "a byte copy must carry the reason the clone was refused")
		require.NotEmpty(t, reason)
	}
	name, ok := observabilitytest.Attribute(copies[0], "fast_sandbox.upper_file")
	require.True(t, ok)
	require.Equal(t, ocitemplate.UpperDataName, name)
	logical, ok := observabilitytest.IntAttribute(copies[0], "fast_sandbox.upper_logical_bytes")
	require.True(t, ok)
	require.Equal(t, int64(1<<30), logical, "the logical size is what a sparse scan would have to read")
	allocated, ok := observabilitytest.IntAttribute(copies[0], "fast_sandbox.upper_allocated_bytes")
	require.True(t, ok)
	require.Positive(t, allocated)
	require.Less(t, allocated, int64(1<<30), "the allocated size is what an extent copy moves; holes stay holes")
	captured, err := os.Open(target)
	require.NoError(t, err)
	defer captured.Close()
	buf := make([]byte, len("dirty block"))
	_, err = captured.ReadAt(buf, 128<<20)
	require.NoError(t, err)
	require.Equal(t, "dirty block", string(buf))

	// The contract behind the span: a refused clone reports both the copy
	// path and the reason, a successful one reports neither error nor reason.
	copiedMethod, copyReflinkErr, err := copyFrozenUpper(source, filepath.Join(dir, "staging", ocitemplate.UpperIndexName))
	require.NoError(t, err)
	require.Equal(t, method, copiedMethod)
	if copiedMethod == upperCopyReflink {
		require.NoError(t, copyReflinkErr)
	} else {
		require.Error(t, copyReflinkErr)
	}
}

func TestReflinkFailureNamesTheErrnoWithoutThePath(t *testing.T) {
	require.Equal(t, "EXDEV", reflinkFailure(&os.PathError{Op: "ioctl", Path: "/var/lib/fast-sandbox/upper/writable_data", Err: unix.EXDEV}))
	// EOPNOTSUPP is not usable here: Linux aliases it to ENOTSUP and the
	// name table only lists the latter, while darwin gives them distinct values.
	require.Equal(t, "EINVAL", reflinkFailure(unix.EINVAL))
	require.Equal(t, "errno 99999", reflinkFailure(syscall.Errno(99999)), "an errno without a symbol keeps its numeric text")
	require.Equal(t, "exit status 1", reflinkFailure(errors.New("exit status 1")), "an error that is not an errno keeps its text")
}

func TestCopyUpperReportsThePathThatFailed(t *testing.T) {
	dir := t.TempDir()
	source, err := os.Create(filepath.Join(dir, "writable_data"))
	require.NoError(t, err)
	defer source.Close()
	require.NoError(t, source.Truncate(1<<20))
	_, err = source.WriteAt([]byte("dirty block"), 4096)
	require.NoError(t, err)
	output, err := os.Create(filepath.Join(dir, "copy"))
	require.NoError(t, err)
	require.NoError(t, output.Close(), "writes to a closed target fail only once a path has been selected")

	// The extent walk (or the sparse scan it falls back to) is chosen from the
	// first data extent of a readable source; the failure that follows must
	// still name it.
	method, err := copyUpperExtents(source, output, 1<<20)
	require.Error(t, err)
	require.Contains(t, []string{upperCopyExtent, upperCopySparseScan}, method)

	// Before any path is selected there is nothing to name, and the refused
	// clone is still reported next to the error that stopped the copy.
	method, reflinkErr, err := copyFrozenUpper(filepath.Join(dir, "writable_data"), filepath.Join(dir, "missing", "copy"))
	require.Error(t, err)
	require.Empty(t, method)
	require.Error(t, reflinkErr)
}

func TestCopyFrozenUpperFileFailedBeforeAnyPathLeavesNoMethodAttribute(t *testing.T) {
	spans := observabilitytest.Install(t)
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "staging"), 0750))
	err := copyFrozenUpperFile(t.Context(), filepath.Join(dir, "absent"), filepath.Join(dir, "staging", ocitemplate.UpperDataName))
	require.Error(t, err)
	failed := spans.Named("fastlet.firecracker.snapshot.upper_copy")
	require.Len(t, failed, 1)
	require.Equal(t, codes.Error, failed[0].Status().Code)
	_, hasMethod := observabilitytest.Attribute(failed[0], "fast_sandbox.upper_copy_method")
	require.False(t, hasMethod, "no path ran, so no method is reported")
	_, hasReason := observabilitytest.Attribute(failed[0], "fast_sandbox.reflink_error")
	require.False(t, hasReason, "the clone was never attempted")
}

func TestCopyUpperSparseFallbackPreservesHolesAndTail(t *testing.T) {
	for _, allZero := range []bool{false, true} {
		t.Run(fmt.Sprintf("zero=%t", allZero), func(t *testing.T) {
			source, err := os.Create(filepath.Join(t.TempDir(), "source"))
			require.NoError(t, err)
			defer source.Close()
			length := int64(32<<20) + 123
			require.NoError(t, source.Truncate(length))
			if !allZero {
				for _, offset := range []int64{0, 4093, 10 << 20, length - 5} {
					_, err = source.WriteAt([]byte("proof"), offset)
					require.NoError(t, err)
				}
			}
			output, err := os.Create(filepath.Join(t.TempDir(), "copy"))
			require.NoError(t, err)
			defer output.Close()
			require.NoError(t, output.Truncate(length))
			method, err := copyUpperExtentsWithSeek(source, output, length, func(int, int64, int) (int64, error) { return 0, unix.EINVAL })
			require.NoError(t, err)
			require.Equal(t, upperCopySparseScan, method, "a filesystem that cannot seek extents must report the full scan")
			expected := sha256.New()
			actual := sha256.New()
			_, err = source.Seek(0, io.SeekStart)
			require.NoError(t, err)
			_, err = output.Seek(0, io.SeekStart)
			require.NoError(t, err)
			_, err = io.Copy(expected, source)
			require.NoError(t, err)
			_, err = io.Copy(actual, output)
			require.NoError(t, err)
			require.Equal(t, expected.Sum(nil), actual.Sum(nil))
			info, err := output.Stat()
			require.NoError(t, err)
			require.Equal(t, length, info.Size())
			require.Less(t, info.Sys().(*syscall.Stat_t).Blocks*512, int64(1<<20), "zero-filled holes must remain sparse")
		})
	}
}

func mustPreparedManifest(t *testing.T) []byte {
	t.Helper()
	raw, err := json.Marshal(preparedMetadata(t))
	require.NoError(t, err)
	return raw
}
