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

	"github.com/prometheus/client_golang/prometheus"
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
	require.NoError(t, os.MkdirAll(filepath.Join(home, "upper"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(home, "mnt"), 0o750))
	data := filepath.Join(home, "upper/writable_data")
	index := filepath.Join(home, "upper/writable_index")
	file, err := os.Create(data)
	require.NoError(t, err)
	require.NoError(t, file.Truncate(1<<30))
	_, err = file.WriteAt([]byte("changed block"), 128<<20)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.NoError(t, os.WriteFile(index, []byte("frozen mapping"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(home, "mnt/manifest.json"), mustPreparedManifest(t), 0o600))
	config := map[string]any{"repoBlobUrl": "https://r.example/v2/templates/base/blobs", "lowers": []map[string]any{{"digest": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "size": 123}}, "upper": map[string]string{"data": data, "index": index}}
	raw, err := json.Marshal(config)
	require.NoError(t, err)
	path := filepath.Join(home, "rootfs.config.v1.json")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	state := map[string]any{"format_version": 2, "sandbox_id": "test", "rootfs_base_layers": 1}
	raw, err = json.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), raw, 0o600))
	require.NoError(t, captureOCIUpper(t.Context(), filepath.Join(root, "oci"), "test", staging, upperCopyPolicy{}))
	upper, err := ocitemplate.ReadRootfsUpper(staging)
	require.NoError(t, err)
	require.Equal(t, "r.example/templates/base", upper.Repository)
	require.Equal(t, int64(1<<30), upper.VirtualSizeBytes)
	require.Len(t, upper.Lowers, 1)
	require.Equal(t, 1, upper.BaseLayers)
	// A failed upload can leave the original VM running without changing its
	// frozen capture: later guest writes cannot leak into that checkpoint.
	require.NoError(t, os.WriteFile(index, []byte("later mapping"), 0o600))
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
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	require.Error(t, captureOCIUpper(t.Context(), filepath.Join(root, "oci"), "test", t.TempDir(), upperCopyPolicy{}))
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
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o750))

	ctx, cut := observability.Start(t.Context(), "fastlet.firecracker.snapshot.cut")
	require.NoError(t, copyFrozenUpperFile(ctx, source, target, upperCopyPolicy{}))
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
	copiedMethod, copyReflinkErr, err := copyFrozenUpperWithReflink(source, filepath.Join(dir, "staging", ocitemplate.UpperIndexName), upperCopyPolicy{}, nil)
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
	method, err := copyUpperExtents(source, output, 1<<20, upperCopyPolicy{})
	require.Error(t, err)
	require.Contains(t, []string{upperCopyExtent, upperCopySparseScan}, method)

	// Before any path is selected there is nothing to name, and the refused
	// clone is still reported next to the error that stopped the copy.
	method, reflinkErr, err := copyFrozenUpperWithReflink(filepath.Join(dir, "writable_data"), filepath.Join(dir, "missing", "copy"), upperCopyPolicy{}, nil)
	require.Error(t, err)
	require.Empty(t, method)
	require.Error(t, reflinkErr)
}

func TestCopyFrozenUpperFileFailedBeforeAnyPathLeavesNoMethodAttribute(t *testing.T) {
	spans := observabilitytest.Install(t)
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "staging"), 0o750))
	err := copyFrozenUpperFile(t.Context(), filepath.Join(dir, "absent"), filepath.Join(dir, "staging", ocitemplate.UpperDataName), upperCopyPolicy{})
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
			method, err := copyUpperExtentsWithSeek(source, output, length, upperCopyPolicy{}, func(int, int64, int) (int64, error) { return 0, unix.EINVAL })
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

func upperReflinkFallbackCounter(t *testing.T, reason, outcome string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "fast_sandbox_firecracker_snapshot_upper_reflink_fallback_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			var gotReason, gotOutcome string
			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "reason":
					gotReason = label.GetValue()
				case "outcome":
					gotOutcome = label.GetValue()
				}
			}
			if gotReason == reason && gotOutcome == outcome {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestCopyFrozenUpperStrictPolicyRejectsFallbackAndTracksMetrics(t *testing.T) {
	spans := observabilitytest.Install(t)
	dir := t.TempDir()
	source := filepath.Join(dir, "writable_data")
	require.NoError(t, os.WriteFile(source, make([]byte, 64<<10), 0o600))
	target := filepath.Join(dir, "staging", ocitemplate.UpperDataName)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o750))

	beforeRejected := upperReflinkFallbackCounter(t, "EXDEV", "rejected")
	exdevClone := func(string, string) error { return unix.EXDEV }

	ctx, cut := observability.Start(t.Context(), "fastlet.firecracker.snapshot.cut")
	err := copyFrozenUpperFileWithReflink(ctx, source, target, upperCopyPolicy{RequireReflink: true}, exdevClone)
	cut.End()
	require.ErrorIs(t, err, errReflinkCopyFallbackRejected)
	require.ErrorIs(t, err, unix.EXDEV)
	require.NoFileExists(t, target, "rejected fallback must not leave a partial copy in staging")

	afterRejected := upperReflinkFallbackCounter(t, "EXDEV", "rejected")
	require.Equal(t, beforeRejected+1, afterRejected)

	copies := spans.Named("fastlet.firecracker.snapshot.upper_copy")
	require.Len(t, copies, 1)
	require.Equal(t, codes.Error, copies[0].Status().Code)
	reason, ok := observabilitytest.Attribute(copies[0], "fast_sandbox.reflink_error")
	require.True(t, ok)
	require.Equal(t, "EXDEV", reason)
	_, hasMethod := observabilitytest.Attribute(copies[0], "fast_sandbox.upper_copy_method")
	require.False(t, hasMethod, "no copy path ran when strict reflink rejected fallback")
}

func TestCopyFrozenUpperStrictPolicyFallbackMaxBytesThreshold(t *testing.T) {
	dir := t.TempDir()
	small := filepath.Join(dir, "small_upper")
	require.NoError(t, os.WriteFile(small, []byte("tiny-upper"), 0o600))
	large := filepath.Join(dir, "large_upper")
	require.NoError(t, os.WriteFile(large, make([]byte, 256<<10), 0o600))
	_, smallAlloc, err := upperFileBytes(small)
	require.NoError(t, err)
	_, largeAlloc, err := upperFileBytes(large)
	require.NoError(t, err)
	require.Greater(t, largeAlloc, smallAlloc)

	policy := upperCopyPolicy{RequireReflink: true, FallbackMaxBytes: smallAlloc}
	exdevClone := func(string, string) error { return unix.EXDEV }

	beforeFallback := upperReflinkFallbackCounter(t, "EXDEV", "fallback")
	smallTarget := filepath.Join(dir, "small_copy")
	require.NoError(t, copyFrozenUpperFileWithReflink(t.Context(), small, smallTarget, policy, exdevClone))
	require.FileExists(t, smallTarget)
	require.Equal(t, beforeFallback+1, upperReflinkFallbackCounter(t, "EXDEV", "fallback"))

	largeTarget := filepath.Join(dir, "large_copy")
	err = copyFrozenUpperFileWithReflink(t.Context(), large, largeTarget, policy, exdevClone)
	require.ErrorIs(t, err, errReflinkCopyFallbackRejected)
	require.NoFileExists(t, largeTarget)
}

func TestResolveUpperCopyPolicyEnvOverrides(t *testing.T) {
	t.Setenv(snapshotAllowCopyFallbackEnv, "")
	t.Setenv(snapshotCopyFallbackMaxBytesEnv, "")
	require.Equal(t, upperCopyPolicy{RequireReflink: true}, resolveUpperCopyPolicy(true))
	require.Equal(t, upperCopyPolicy{RequireReflink: false}, resolveUpperCopyPolicy(false))

	t.Setenv(snapshotAllowCopyFallbackEnv, "true")
	require.Equal(t, upperCopyPolicy{RequireReflink: false}, resolveUpperCopyPolicy(true))

	t.Setenv(snapshotAllowCopyFallbackEnv, "false")
	t.Setenv(snapshotCopyFallbackMaxBytesEnv, "67108864")
	require.Equal(t, upperCopyPolicy{RequireReflink: true, FallbackMaxBytes: 67108864}, resolveUpperCopyPolicy(false))
}

func TestReflinkMetricReasonIsBounded(t *testing.T) {
	require.Equal(t, "EXDEV", reflinkMetricReason(&os.PathError{Op: "ioctl", Path: "/var/lib/fast-sandbox/sb-1/writable_data", Err: unix.EXDEV}))
	require.Equal(t, "EINVAL", reflinkMetricReason(unix.EINVAL))
	require.Equal(t, "other", reflinkMetricReason(syscall.Errno(99999)))
	require.Equal(t, "other", reflinkMetricReason(errors.New("reflink source /var/lib/fast-sandbox/sb-123/upper/writable_data is not a regular file")))

	spans := observabilitytest.Install(t)
	dir := t.TempDir()
	source := filepath.Join(dir, "writable_data")
	require.NoError(t, os.WriteFile(source, make([]byte, 4096), 0o600))
	target := filepath.Join(dir, "staging", ocitemplate.UpperDataName)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o750))

	beforeOther := upperReflinkFallbackCounter(t, "other", "rejected")
	nonErrnoErr := errors.New("reflink source /var/lib/fast-sandbox/sb-123/upper/writable_data is not a regular file")
	err := copyFrozenUpperFileWithReflink(t.Context(), source, target, upperCopyPolicy{RequireReflink: true}, func(string, string) error {
		return nonErrnoErr
	})
	require.ErrorIs(t, err, errReflinkCopyFallbackRejected)
	require.Equal(t, beforeOther+1, upperReflinkFallbackCounter(t, "other", "rejected"))
	require.Equal(t, float64(0), upperReflinkFallbackCounter(t, nonErrnoErr.Error(), "rejected"), "raw error strings must never become Prometheus label values")

	copies := spans.Named("fastlet.firecracker.snapshot.upper_copy")
	require.Len(t, copies, 1)
	reason, ok := observabilitytest.Attribute(copies[0], "fast_sandbox.reflink_error")
	require.True(t, ok)
	require.Equal(t, nonErrnoErr.Error(), reason)
}

func TestCopyFrozenUpperFallbackFailureBeforeMethodSelection(t *testing.T) {
	spans := observabilitytest.Install(t)
	dir := t.TempDir()
	source := filepath.Join(dir, "writable_data")
	require.NoError(t, os.WriteFile(source, make([]byte, 4096), 0o600))
	missingTarget := filepath.Join(dir, "nonexistent", ocitemplate.UpperDataName)

	beforeFallback := upperReflinkFallbackCounter(t, "EXDEV", "fallback")
	err := copyFrozenUpperFileWithReflink(t.Context(), source, missingTarget, upperCopyPolicy{RequireReflink: false}, func(string, string) error {
		return unix.EXDEV
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, errReflinkCopyFallbackRejected)
	require.Equal(t, beforeFallback+1, upperReflinkFallbackCounter(t, "EXDEV", "fallback"))

	copies := spans.Named("fastlet.firecracker.snapshot.upper_copy")
	require.Len(t, copies, 1)
	require.Equal(t, codes.Error, copies[0].Status().Code)
	_, hasMethod := observabilitytest.Attribute(copies[0], "fast_sandbox.upper_copy_method")
	require.False(t, hasMethod)
	reason, ok := observabilitytest.Attribute(copies[0], "fast_sandbox.reflink_error")
	require.True(t, ok)
	require.Equal(t, "EXDEV", reason)
}

func TestUpperCopyBudgetBytesCapsPostEOFPreallocation(t *testing.T) {
	require.Equal(t, int64(4<<20), upperCopyBudgetBytes(1<<30, 4<<20), "sparse files budget allocated extents only")
	require.Equal(t, int64(4<<30), upperCopyBudgetBytes(4<<30, 4<<30), "dense files budget full logical size")
	require.Equal(t, int64(4<<30), upperCopyBudgetBytes(4<<30, 8<<30), "XFS speculative post-EOF preallocation must be capped at logical size")
	require.Equal(t, int64(10), upperCopyBudgetBytes(10, 4096), "sub-block files budget logical size")
	require.Equal(t, int64(1024), upperCopyBudgetBytes(1024, -1), "negative stat values fall back to logical size")
}

func TestProbeReflinkDirCleansUpAndHandlesInvalidPaths(t *testing.T) {
	require.False(t, probeReflinkDir(""))
	require.False(t, probeReflinkDir(filepath.Join(t.TempDir(), "does-not-exist")))

	dir := t.TempDir()
	_ = probeReflinkDir(dir)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "probe must clean up its temporary directory")
}

func TestVMMEngineUpperCopyPolicy(t *testing.T) {
	t.Setenv(snapshotAllowCopyFallbackEnv, "")
	t.Setenv(snapshotCopyFallbackMaxBytesEnv, "")

	qualified := &VMMEngine{cfg: VMMEngineConfig{ReflinkQualified: true}}
	require.Equal(t, upperCopyPolicy{RequireReflink: true}, qualified.upperCopyPolicy())

	unqualified := &VMMEngine{cfg: VMMEngineConfig{ReflinkQualified: false}}
	require.Equal(t, upperCopyPolicy{RequireReflink: false}, unqualified.upperCopyPolicy())

	t.Setenv(snapshotAllowCopyFallbackEnv, "true")
	require.Equal(t, upperCopyPolicy{RequireReflink: false}, qualified.upperCopyPolicy())
}

func TestCopyUpperExtentsRejectsSparseScanExceedingLogicalCap(t *testing.T) {
	dir := t.TempDir()
	source, err := os.Create(filepath.Join(dir, "sparse_upper"))
	require.NoError(t, err)
	defer source.Close()
	logical := int64(1 << 30) // 1 GiB logical, 4 KiB allocated
	require.NoError(t, source.Truncate(logical))
	_, err = source.WriteAt([]byte("dirty"), 4096)
	require.NoError(t, err)

	output, err := os.Create(filepath.Join(dir, "copy"))
	require.NoError(t, err)
	defer output.Close()
	require.NoError(t, output.Truncate(logical))

	// A 64 MiB FallbackMaxBytes cap permits allocated-only extent copies of
	// this sparse file, but must reject degrading to sparse_scan (which reads
	// the entire 1 GiB logical address space).
	strictCap := upperCopyPolicy{RequireReflink: true, FallbackMaxBytes: 64 << 20}
	for _, tc := range []struct {
		name string
		seek func(int, int64, int) (int64, error)
	}{
		{
			name: "seek_data_unsupported",
			seek: func(int, int64, int) (int64, error) { return 0, unix.ENOTSUP },
		},
		{
			name: "seek_hole_unsupported",
			seek: func(_ int, offset int64, whence int) (int64, error) {
				if whence == unix.SEEK_DATA {
					return offset, nil
				}
				return 0, unix.EINVAL
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method, err := copyUpperExtentsWithSeek(source, output, logical, strictCap, tc.seek)
			require.ErrorIs(t, err, errReflinkCopyFallbackRejected)
			require.Empty(t, method)
		})
	}

	// Small logical upper within FallbackMaxBytes still allows sparse_scan.
	smallLen := int64(8 << 10)
	smallSrc, err := os.Create(filepath.Join(dir, "small_src"))
	require.NoError(t, err)
	defer smallSrc.Close()
	require.NoError(t, smallSrc.Truncate(smallLen))
	_, err = smallSrc.WriteAt([]byte("ok"), 0)
	require.NoError(t, err)
	smallDst, err := os.Create(filepath.Join(dir, "small_dst"))
	require.NoError(t, err)
	defer smallDst.Close()
	require.NoError(t, smallDst.Truncate(smallLen))
	method, err := copyUpperExtentsWithSeek(smallSrc, smallDst, smallLen, upperCopyPolicy{RequireReflink: true, FallbackMaxBytes: smallLen}, func(int, int64, int) (int64, error) {
		return 0, unix.EINVAL
	})
	require.NoError(t, err)
	require.Equal(t, upperCopySparseScan, method)
}

func TestProbeSparseHoleDirGranularityAndTHPDetection(t *testing.T) {
	t.Run("rejects_empty_and_missing_dirs_and_cleans_up_probe_file", func(t *testing.T) {
		require.False(t, probeSparseHoleDir(""))
		require.False(t, probeSparseHoleDir(filepath.Join(t.TempDir(), "does-not-exist")))

		dir := t.TempDir()
		_ = probeSparseHoleDir(dir)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Empty(t, entries, "probe must remove its temporary file")
	})

	t.Run("uses_4MiB_logical_file_and_checks_exact_4KiB_extent_boundaries", func(t *testing.T) {
		dir := t.TempDir()
		var observedSize int64
		ok := probeSparseHoleDirWithSeek(dir, func(fd int, offset int64, whence int) (int64, error) {
			var st unix.Stat_t
			require.NoError(t, unix.Fstat(fd, &st))
			observedSize = st.Size
			switch {
			case whence == unix.SEEK_HOLE && offset == 0:
				return 0, nil
			case whence == unix.SEEK_DATA && offset == 0:
				return firecrackerPageBytes, nil
			case whence == unix.SEEK_HOLE && offset == firecrackerPageBytes:
				return 2 * firecrackerPageBytes, nil
			default:
				t.Fatalf("unexpected seek(%d, %d)", offset, whence)
				return 0, unix.EINVAL
			}
		})
		require.True(t, ok)
		require.Equal(t, int64(4<<20), observedSize, "probe file must exceed 2 MiB so tmpfs huge=within_size cannot bypass detection")
	})

	t.Run("rejects_2MiB_thp_folio_materialization", func(t *testing.T) {
		dir := t.TempDir()
		// Simulates tmpfs with huge=always or huge=within_size materializing
		// [0, 2 MiB) on the 4 KiB write at offset 4096.
		ok := probeSparseHoleDirWithSeek(dir, func(_ int, offset int64, whence int) (int64, error) {
			switch {
			case whence == unix.SEEK_HOLE && offset == 0:
				return 2 << 20, nil
			case whence == unix.SEEK_DATA && offset == 0:
				return 0, nil
			default:
				return 2 << 20, nil
			}
		})
		require.False(t, ok)
	})

	t.Run("rejects_trailing_extent_expansion_beyond_4KiB", func(t *testing.T) {
		dir := t.TempDir()
		// Leading hole [0, 4096) survives, but the allocated data extent runs
		// past 8192 (e.g., larger block/allocation granularity or tail prealloc).
		ok := probeSparseHoleDirWithSeek(dir, func(_ int, offset int64, whence int) (int64, error) {
			switch {
			case whence == unix.SEEK_HOLE && offset == 0:
				return 0, nil
			case whence == unix.SEEK_DATA && offset == 0:
				return firecrackerPageBytes, nil
			case whence == unix.SEEK_HOLE && offset == firecrackerPageBytes:
				return 2 << 20, nil
			default:
				return 0, unix.EINVAL
			}
		})
		require.False(t, ok)
	})
}
