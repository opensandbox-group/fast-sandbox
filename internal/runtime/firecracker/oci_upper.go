package firecracker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
)

// How the frozen upper reached staging. reflink is a metadata-only clone;
// extent_copy walks allocated extents only; sparse_scan reads the whole
// logical file in blocks on filesystems that cannot seek extents, so its
// cost tracks the virtual disk size rather than the dirty bytes.
const (
	upperCopyReflink    = "reflink"
	upperCopyExtent     = "extent_copy"
	upperCopySparseScan = "sparse_scan"

	snapshotAllowCopyFallbackEnv    = "FAST_SANDBOX_SNAPSHOT_ALLOW_COPY_FALLBACK"
	snapshotCopyFallbackMaxBytesEnv = "FAST_SANDBOX_SNAPSHOT_COPY_FALLBACK_MAX_BYTES"
)

var errReflinkCopyFallbackRejected = errors.New("reflink copy fallback disabled")

// upperCopyPolicy controls whether copyFrozenUpper may fall back to a full
// extent/sparse byte copy inside VM.Pause when FICLONE fails.
type upperCopyPolicy struct {
	// RequireReflink fails fast when FICLONE is refused rather than silently
	// copying multi-GiB uppers while the source VM is paused.
	RequireReflink bool
	// FallbackMaxBytes optionally permits a bounded byte-copy fallback even
	// when RequireReflink is true, if the fallback's byte budget does not
	// exceed this limit (min of allocated and logical size for extent_copy;
	// full logical size for sparse_scan). 0 disables size-based fallback.
	FallbackMaxBytes int64
}

func (p upperCopyPolicy) allowsFallback(bytes int64) bool {
	return !p.RequireReflink || (p.FallbackMaxBytes > 0 && bytes <= p.FallbackMaxBytes)
}

func resolveUpperCopyPolicy(reflinkQualified bool) upperCopyPolicy {
	policy := upperCopyPolicy{RequireReflink: reflinkQualified}
	if raw := strings.TrimSpace(os.Getenv(snapshotAllowCopyFallbackEnv)); raw != "" {
		if allow, err := strconv.ParseBool(raw); err == nil {
			policy.RequireReflink = !allow
		} else {
			klog.Warningf("ignoring invalid %s=%q (expected boolean)", snapshotAllowCopyFallbackEnv, raw)
		}
	}
	if raw := strings.TrimSpace(os.Getenv(snapshotCopyFallbackMaxBytesEnv)); raw != "" {
		if limit, err := strconv.ParseInt(raw, 10, 64); err == nil && limit > 0 {
			policy.FallbackMaxBytes = limit
		} else {
			klog.Warningf("ignoring invalid %s=%q (expected positive integer bytes)", snapshotCopyFallbackMaxBytesEnv, raw)
		}
	}
	return policy
}

// probeReflinkDir reports whether dir's underlying filesystem supports FICLONE.
func probeReflinkDir(dir string) bool {
	if dir == "" {
		return false
	}
	probeDir, err := os.MkdirTemp(dir, ".reflink-probe-")
	if err != nil {
		return false
	}
	defer func() { _ = os.RemoveAll(probeDir) }()
	src := filepath.Join(probeDir, "src")
	dst := filepath.Join(probeDir, "dst")
	if err := os.WriteFile(src, make([]byte, 4096), 0o600); err != nil {
		return false
	}
	return reflinkOnly(src, dst) == nil
}

func validateOCIUpperPath(upperDir, path string) error {
	relative, err := filepath.Rel(upperDir, path)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("rootfs upper outside sandbox directory")
	}
	return nil
}

// captureOCIUpper runs only after snapshot creation has drained/flushed the
// drive, while vCPUs are paused. It never modifies the live writable layer.
// ctx carries the stage span only; the copy must finish once started.
func captureOCIUpper(ctx context.Context, ociRoot, sandboxID, staging string, policy upperCopyPolicy) error {
	home := filepath.Join(ociRoot, "sandboxes", sandboxID)
	raw, err := os.ReadFile(filepath.Join(home, "rootfs.config.v1.json"))
	if err != nil {
		return err
	}
	var config struct {
		RepoBlobURL string `json:"repoBlobUrl"`
		Lowers      []struct {
			Digest string `json:"digest"`
			Size   int64  `json:"size"`
		} `json:"lowers"`
		Upper struct {
			Data  string `json:"data"`
			Index string `json:"index"`
		} `json:"upper"`
	}
	if err = json.Unmarshal(raw, &config); err != nil {
		return err
	}
	repository, err := repositoryFromBlobURL(config.RepoBlobURL)
	if err != nil {
		return err
	}
	raw, err = os.ReadFile(filepath.Join(home, "mnt/manifest.json"))
	if err != nil {
		return err
	}
	manifest, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return err
	}
	upper := ocitemplate.RootfsUpper{Repository: repository, VirtualSizeBytes: manifest.Machine.RootfsSizeMiB << 20}
	for _, lower := range config.Lowers {
		upper.Lowers = append(upper.Lowers, oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.Digest(lower.Digest), Size: lower.Size})
	}
	// The template base boundary was recorded at attach time from the
	// published rootfs manifest; carrying it into the upper keeps the squash
	// policy from ever merging shared template base layers.
	state, err := readSandboxBaseLayers(home)
	if err != nil {
		return err
	}
	upper.BaseLayers = state
	if err = upper.Validate(); err != nil {
		return err
	}
	upperDir := filepath.Join(home, "upper")
	for _, entry := range []struct{ source, name string }{{config.Upper.Data, ocitemplate.UpperDataName}, {config.Upper.Index, ocitemplate.UpperIndexName}} {
		// Upper files are owned by this sandbox, not arbitrary config paths.
		if err = validateOCIUpperPath(upperDir, entry.source); err != nil {
			return err
		}
		if err = copyFrozenUpperFile(ctx, entry.source, filepath.Join(staging, entry.name), policy); err != nil {
			return err
		}
	}
	raw, err = json.Marshal(upper)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName), raw, 0600)
}

// copyFrozenUpperFile stages one frozen upper file under its own stage. The
// source sizes are measured here, after the device fsync, unlike the
// pre-capture capacity estimate; the method shows whether reflink fell back
// to a byte copy whose cost scales with the virtual disk size, and when it
// did, why.
func copyFrozenUpperFile(ctx context.Context, source, target string, policy upperCopyPolicy) error {
	return copyFrozenUpperFileWithReflink(ctx, source, target, policy, reflinkOnly)
}

func copyFrozenUpperFileWithReflink(ctx context.Context, source, target string, policy upperCopyPolicy, clone func(string, string) error) error {
	logical, allocated, _ := upperFileBytes(source)
	_, span := observability.Start(ctx, "fastlet.firecracker.snapshot.upper_copy",
		attribute.String("fast_sandbox.upper_file", filepath.Base(target)),
		attribute.Int64("fast_sandbox.upper_logical_bytes", logical),
		attribute.Int64("fast_sandbox.upper_allocated_bytes", allocated),
	)
	method, reflinkErr, err := copyFrozenUpperWithReflink(source, target, policy, clone)
	if method != "" {
		span.SetAttributes(attribute.String("fast_sandbox.upper_copy_method", method))
	}
	if reflinkErr != nil {
		reason := reflinkFailure(reflinkErr)
		metricReason := reflinkMetricReason(reflinkErr)
		span.SetAttributes(attribute.String("fast_sandbox.reflink_error", reason))
		if errors.Is(err, errReflinkCopyFallbackRejected) {
			span.SetAttributes(attribute.Bool("fast_sandbox.reflink_fallback_rejected", true))
			snapshotUpperReflinkFallbackTotal.WithLabelValues(metricReason, "rejected").Inc()
			klog.Warningf("refusing byte-copy fallback for frozen upper %s after reflink failure (%s); allocated=%d bytes", filepath.Base(target), reason, allocated)
		} else {
			snapshotUpperReflinkFallbackTotal.WithLabelValues(metricReason, "fallback").Inc()
			fallbackTarget := method
			if fallbackTarget == "" {
				fallbackTarget = "byte_copy"
			}
			if err != nil {
				klog.Warningf("reflink failed for frozen upper %s (%s); %s fallback failed (allocated=%d bytes): %v", filepath.Base(target), reason, fallbackTarget, allocated, err)
			} else {
				klog.Warningf("reflink failed for frozen upper %s (%s); fell back to %s (allocated=%d bytes)", filepath.Base(target), reason, fallbackTarget, allocated)
			}
		}
	}
	observability.End(span, err)
	return err
}

// reflinkFailure names why the metadata-only clone was refused: the errno
// symbol (EXDEV across mounts, ENOTSUP on a filesystem without reflink)
// when the kernel gave one, otherwise the error text. The raw error can wrap
// a path, which would turn the reason into a high-cardinality value.
func reflinkFailure(err error) string {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		if name := unix.ErrnoName(errno); name != "" {
			return name
		}
		return errno.Error()
	}
	return err.Error()
}

// reflinkMetricReason maps a reflink refusal to a bounded Prometheus label
// value (the kernel errno symbol when present, otherwise "other") so raw
// error strings carrying file paths never create unbounded label cardinality.
func reflinkMetricReason(err error) string {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		if name := unix.ErrnoName(errno); name != "" {
			return name
		}
	}
	return "other"
}

// upperCopyBudgetBytes estimates the upper bound of bytes that extent/sparse
// fallback would copy: allocated bytes for sparse uppers, capped at the
// logical size so XFS speculative post-EOF preallocation (st_blocks*512 >
// i_size) does not overcount bytes outside [0, info.Size()).
func upperCopyBudgetBytes(logical, allocated int64) int64 {
	if allocated < 0 || allocated > logical {
		return logical
	}
	return allocated
}

func upperFileBytes(path string) (logical, allocated int64, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, 0, err
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return info.Size(), stat.Blocks * 512, nil
	}
	return info.Size(), info.Size(), nil
}

// readSandboxBaseLayers reads the template base boundary fsb-vm persisted in
// the sandbox state at attach time. Legacy states without the field mean
// unknown (0).
func readSandboxBaseLayers(home string) (int, error) {
	raw, err := os.ReadFile(filepath.Join(home, "state.json"))
	if err != nil {
		return 0, err
	}
	var state struct {
		RootfsBaseLayers int `json:"rootfs_base_layers,omitempty"`
	}
	if err = json.Unmarshal(raw, &state); err != nil {
		return 0, fmt.Errorf("parse sandbox state %s: %w", filepath.Join(home, "state.json"), err)
	}
	return state.RootfsBaseLayers, nil
}

func repositoryFromBlobURL(blobURL string) (string, error) {
	endpoint, err := url.Parse(blobURL)
	if err != nil || endpoint.Host == "" || !strings.HasPrefix(endpoint.Path, "/v2/") || !strings.HasSuffix(endpoint.Path, "/blobs") {
		return "", fmt.Errorf("invalid OverlayBD parent blob URL")
	}
	return endpoint.Host + strings.TrimSuffix(strings.TrimPrefix(endpoint.Path, "/v2"), "/blobs"), nil
}

// readOCISnapfilesParent inspects the shared snapfiles lease recorded by fsb-vm
// at create time so a Diff memory snapshot can build a layered snapfiles image
// without re-writing untouched parent memory blocks. Returns ok=false when the
// sandbox has no OverlayBD snapfiles parent (e.g. a RootfsOnly boot).
func readOCISnapfilesParent(ociRoot, sandboxID string) (ocitemplate.SnapfilesParent, bool, error) {
	sandboxesDir := filepath.Join(ociRoot, "sandboxes")
	home := filepath.Join(sandboxesDir, sandboxID)
	raw, err := os.ReadFile(filepath.Join(home, "state.json"))
	if err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	var state struct {
		SharedSnapfiles          string `json:"shared_snapfiles,omitempty"`
		SnapfilesBaseLayers      int    `json:"snapfiles_base_layers,omitempty"`
		SnapfilesVirtualSizeByte int64  `json:"snapfiles_vsize_bytes,omitempty"`
	}
	if err = json.Unmarshal(raw, &state); err != nil {
		return ocitemplate.SnapfilesParent{}, false, fmt.Errorf("parse sandbox state %s: %w", filepath.Join(home, "state.json"), err)
	}
	key := state.SharedSnapfiles
	if key == "" {
		return ocitemplate.SnapfilesParent{}, false, nil
	}
	if filepath.Base(key) != key || key == "." || key == ".." || strings.ContainsAny(key, `/\`) {
		return ocitemplate.SnapfilesParent{}, false, fmt.Errorf("invalid shared snapfiles key %q", key)
	}
	sharedHome := filepath.Join(sandboxesDir, ".snapfiles", key)
	vsizeBytes := state.SnapfilesVirtualSizeByte
	if vsizeBytes <= 0 {
		if sharedRaw, readErr := os.ReadFile(filepath.Join(sharedHome, "state.json")); readErr == nil {
			var shared struct {
				VirtualSizeBytes int64 `json:"virtual_size_bytes,omitempty"`
				RootfsOnly       bool  `json:"rootfs_only,omitempty"`
			}
			if json.Unmarshal(sharedRaw, &shared) == nil {
				if shared.RootfsOnly {
					return ocitemplate.SnapfilesParent{}, false, nil
				}
				vsizeBytes = shared.VirtualSizeBytes
			}
		}
	}
	if vsizeBytes <= 0 {
		return ocitemplate.SnapfilesParent{}, false, nil
	}
	configRaw, err := os.ReadFile(filepath.Join(sharedHome, "snapfiles.config.v1.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ocitemplate.SnapfilesParent{}, false, nil
		}
		return ocitemplate.SnapfilesParent{}, false, err
	}
	var config struct {
		RepoBlobURL string `json:"repoBlobUrl"`
		Lowers      []struct {
			Digest string `json:"digest"`
			Size   int64  `json:"size"`
		} `json:"lowers"`
	}
	if err = json.Unmarshal(configRaw, &config); err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	repository, err := repositoryFromBlobURL(config.RepoBlobURL)
	if err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	parent := ocitemplate.SnapfilesParent{
		Repository:       repository,
		VirtualSizeBytes: vsizeBytes,
		BaseLayers:       state.SnapfilesBaseLayers,
	}
	for _, lower := range config.Lowers {
		parent.Lowers = append(parent.Lowers, oci.Descriptor{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    digest.Digest(lower.Digest),
			Size:      lower.Size,
		})
	}
	if err = parent.Validate(); err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	return parent, true, nil
}

func writeOCISnapfilesParent(staging string, parent ocitemplate.SnapfilesParent) error {
	raw, err := json.Marshal(parent)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(staging, ocitemplate.SnapfilesParentName), raw, 0600)
}

const firecrackerPageBytes int64 = 4096

// probeSparseHoleDir verifies that dir preserves 4 KiB unallocated holes across
// SEEK_HOLE/SEEK_DATA. Diff memory snapshots encode untouched pages as holes
// rather than zeros, so filesystems that coalesce or materialize 4 KiB holes
// must fall back to Full snapshots before pausing the VM.
var probeSparseHoleDir = func(dir string) bool {
	if dir == "" {
		return false
	}
	file, err := os.CreateTemp(dir, ".sparse-probe-*")
	if err != nil {
		return false
	}
	name := file.Name()
	defer func() {
		_ = file.Close()
		_ = os.Remove(name)
	}()
	if err := file.Truncate(2 * firecrackerPageBytes); err != nil {
		return false
	}
	block := bytes.Repeat([]byte{0x5a}, int(firecrackerPageBytes))
	if _, err := file.WriteAt(block, firecrackerPageBytes); err != nil {
		return false
	}
	hole, err := unix.Seek(int(file.Fd()), 0, unix.SEEK_HOLE)
	if err != nil || hole != 0 {
		return false
	}
	data, err := unix.Seek(int(file.Fd()), 0, unix.SEEK_DATA)
	return err == nil && data == firecrackerPageBytes
}

// copySparseExtentsStrict relocates a Diff memory snapshot across filesystems
// while preserving exact SEEK_DATA/SEEK_HOLE boundaries. Unlike rootfs uppers,
// an allocated all-zero page in a Diff snapshot means the guest zeroed a dirty
// page and MUST be copied; it therefore never falls back to zero-block scanning
// or dense copying.
func copySparseExtentsStrict(source, target string) error {
	return copySparseExtentsStrictWithSeek(source, target, reflinkOnly, unix.Seek)
}

func copySparseExtentsStrictWithSeek(source, target string, clone func(string, string) error, seek func(int, int64, int) (int64, error)) (resultErr error) {
	info, err := os.Stat(source)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("diff memory snapshot %s is not a regular file", source)
	}
	if clone != nil {
		if err = clone(source, target); err == nil {
			return nil
		}
		_ = os.Remove(target)
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if resultErr != nil {
			_ = output.Close()
			_ = os.Remove(target)
		}
	}()
	length := info.Size()
	if err = output.Truncate(length); err != nil {
		return err
	}
	for offset := int64(0); offset < length; {
		data, seekErr := seek(int(input.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			break
		}
		if seekErr != nil {
			return fmt.Errorf("seek diff snapshot data extent: %w", seekErr)
		}
		hole, seekErr := seek(int(input.Fd()), data, unix.SEEK_HOLE)
		if seekErr != nil {
			return fmt.Errorf("seek diff snapshot hole extent: %w", seekErr)
		}
		if hole > length {
			hole = length
		}
		if hole <= data {
			return fmt.Errorf("invalid diff snapshot extent [%d, %d)", data, hole)
		}
		if _, err = input.Seek(data, io.SeekStart); err != nil {
			return err
		}
		if _, err = output.Seek(data, io.SeekStart); err != nil {
			return err
		}
		if _, err = io.CopyN(output, input, hole-data); err != nil {
			return err
		}
		offset = hole
	}
	if err = output.Sync(); err != nil {
		return err
	}
	return output.Close()
}

// copySparseZeroSkipping relocates a Full memory snapshot across filesystems.
// Unlike Diff snapshots (which layer over a non-zero parent), a Full snapshot
// has no parent memory layer, so both sparse holes and allocated all-zero 4 KiB
// pages are semantically identical and safe to omit as sparse holes.
func copySparseZeroSkipping(source, target string) error {
	return copySparseZeroSkippingWithSeek(source, target, reflinkOnly, unix.Seek)
}

func copySparseZeroSkippingWithSeek(source, target string, clone func(string, string) error, seek func(int, int64, int) (int64, error)) (resultErr error) {
	info, err := os.Stat(source)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("full memory snapshot %s is not a regular file", source)
	}
	if clone != nil {
		if err = clone(source, target); err == nil {
			return nil
		}
		_ = os.Remove(target)
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640) //nolint:gosec // matches copyFile mode so runtime-agent can publish native snapshots
	if err != nil {
		return err
	}
	defer func() {
		if resultErr != nil {
			_ = output.Close()
			_ = os.Remove(target)
		}
	}()
	length := info.Size()
	if err = output.Truncate(length); err != nil {
		return err
	}
	if err = copyFileExtentsZeroSkipping(input, output, length, seek); err != nil {
		return err
	}
	if err = output.Sync(); err != nil {
		return err
	}
	return output.Close()
}

func copyFileExtentsZeroSkipping(input, output *os.File, length int64, seek func(int, int64, int) (int64, error)) error {
	buffer := make([]byte, 1<<20)
	zeros := make([]byte, firecrackerPageBytes)
	for offset := int64(0); offset < length; {
		data, seekErr := seek(int(input.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			return nil
		}
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.ENOTSUP) {
			return copyRangeZeroSkipping(input, output, 0, length, buffer, zeros)
		}
		if seekErr != nil {
			return fmt.Errorf("seek full snapshot data extent: %w", seekErr)
		}
		hole, seekErr := seek(int(input.Fd()), data, unix.SEEK_HOLE)
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.ENOTSUP) {
			return copyRangeZeroSkipping(input, output, data, length, buffer, zeros)
		}
		if seekErr != nil {
			return fmt.Errorf("seek full snapshot hole extent: %w", seekErr)
		}
		if hole > length {
			hole = length
		}
		if hole <= data {
			return fmt.Errorf("invalid full snapshot extent [%d, %d)", data, hole)
		}
		if err := copyRangeZeroSkipping(input, output, data, hole, buffer, zeros); err != nil {
			return err
		}
		offset = hole
	}
	return nil
}

func copyRangeZeroSkipping(input, output *os.File, startOffset, endOffset int64, buffer, zeros []byte) error {
	for pos := startOffset; pos < endOffset; {
		size := int64(len(buffer))
		if endOffset-pos < size {
			size = endOffset - pos
		}
		chunk := buffer[:size]
		if _, err := input.ReadAt(chunk, pos); err != nil {
			return err
		}
		if err := writeNonZeroPages(chunk, pos, zeros, output); err != nil {
			return err
		}
		pos += size
	}
	return nil
}

func writeNonZeroPages(chunk []byte, baseOffset int64, zeros []byte, output *os.File) error {
	pageSize := len(zeros)
	runStart := -1
	for start := 0; start < len(chunk); start += pageSize {
		end := start + pageSize
		if end > len(chunk) {
			end = len(chunk)
		}
		if bytes.Equal(chunk[start:end], zeros[:end-start]) {
			if runStart >= 0 {
				if _, err := output.WriteAt(chunk[runStart:start], baseOffset+int64(runStart)); err != nil {
					return err
				}
				runStart = -1
			}
			continue
		}
		if runStart < 0 {
			runStart = start
		}
	}
	if runStart >= 0 {
		_, err := output.WriteAt(chunk[runStart:], baseOffset+int64(runStart))
		return err
	}
	return nil
}

// Hybrid uppers have a large sparse address space. Copying only allocated
// extents avoids scanning/materializing holes and never reads the remote base.
// method is the path that ran, also when the copy failed partway, and is
// empty only when no path had been selected yet; reflinkErr says why the
// metadata-only clone was refused when a byte copy ran instead and is nil
// when method is reflink.
func copyFrozenUpperWithReflink(source, target string, policy upperCopyPolicy, clone func(string, string) error) (method string, reflinkErr error, err error) {
	info, err := os.Stat(source)
	if err != nil {
		return "", nil, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return "", nil, fmt.Errorf("invalid writable upper %s", source)
	}
	if clone == nil {
		clone = reflinkOnly
	}
	if err = clone(source, target); err == nil {
		return upperCopyReflink, nil, nil
	}
	reflinkErr = err
	_ = os.Remove(target)
	allocated := info.Size()
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		allocated = stat.Blocks * 512
	}
	copyBytes := upperCopyBudgetBytes(info.Size(), allocated)
	if !policy.allowsFallback(copyBytes) {
		return "", reflinkErr, fmt.Errorf("reflink frozen upper %s: %w (%w)", filepath.Base(target), reflinkErr, errReflinkCopyFallbackRejected)
	}
	input, err := os.Open(source)
	if err != nil {
		return "", reflinkErr, err
	}
	defer input.Close()
	output, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", reflinkErr, err
	}
	defer output.Close()
	if err = output.Truncate(info.Size()); err != nil {
		return "", reflinkErr, err
	}
	method, err = copyUpperExtents(input, output, info.Size(), policy)
	if err != nil {
		if errors.Is(err, errReflinkCopyFallbackRejected) {
			_ = output.Close()
			_ = os.Remove(target)
			return "", reflinkErr, fmt.Errorf("reflink frozen upper %s: %w (%w)", filepath.Base(target), reflinkErr, err)
		}
		return method, reflinkErr, err
	}

	return method, reflinkErr, output.Close()
}

func copyUpperExtents(input, output *os.File, length int64, policy upperCopyPolicy) (string, error) {
	return copyUpperExtentsWithSeek(input, output, length, policy, unix.Seek)
}

func copyUpperExtentsWithSeek(input, output *os.File, length int64, policy upperCopyPolicy, seek func(int, int64, int) (int64, error)) (string, error) {
	var err error
	for offset := int64(0); offset < length; {
		data, e := seek(int(input.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(e, unix.ENXIO) {
			break
		}
		// A filesystem without extent seeking can still export a consistent upper;
		// this fallback copies the private upper, never the full stacked rootfs.
		if errors.Is(e, unix.EINVAL) || errors.Is(e, unix.ENOTSUP) {
			if !policy.allowsFallback(length) {
				return "", fmt.Errorf("sparse scan requires reading %d logical bytes: %w", length, errReflinkCopyFallbackRejected)
			}
			return upperCopySparseScan, copyUpperSparseScan(input, output, length)
		}
		if e != nil {
			return "", e
		}
		// From the first successful data extent on, the extent walk is the path
		// that runs; a later failure still reports it, so a copy that failed
		// names the path that failed.
		hole, e := seek(int(input.Fd()), data, unix.SEEK_HOLE)
		if errors.Is(e, unix.EINVAL) || errors.Is(e, unix.ENOTSUP) {
			if !policy.allowsFallback(length) {
				return "", fmt.Errorf("sparse scan requires reading %d logical bytes: %w", length, errReflinkCopyFallbackRejected)
			}
			return upperCopySparseScan, copyUpperSparseScan(input, output, length)
		}
		if e != nil {
			return upperCopyExtent, e
		}
		if hole > length {
			hole = length
		}
		if hole <= data {
			return upperCopyExtent, fmt.Errorf("invalid sparse upper extent")
		}
		if _, err = input.Seek(data, io.SeekStart); err != nil {
			return upperCopyExtent, err
		}
		if _, err = output.Seek(data, io.SeekStart); err != nil {
			return upperCopyExtent, err
		}
		if _, err = io.CopyN(output, input, hole-data); err != nil {
			return upperCopyExtent, err
		}
		offset = hole
	}
	return upperCopyExtent, nil
}

// copyUpperSparseScan scans in bounded blocks when extent seeking is unavailable.
// Skipping all-zero blocks preserves holes even for large logical uppers.
func copyUpperSparseScan(input, output *os.File, length int64) error {
	buffer := make([]byte, 1<<20)
	zeros := make([]byte, 4096)
	for offset := int64(0); offset < length; {
		size := int64(len(buffer))
		if length-offset < size {
			size = length - offset
		}
		chunk := buffer[:size]
		if _, err := input.ReadAt(chunk, offset); err != nil {
			return err
		}
		for start := 0; start < len(chunk); start += len(zeros) {
			end := start + len(zeros)
			if end > len(chunk) {
				end = len(chunk)
			}
			block := chunk[start:end]
			if !bytes.Equal(block, zeros[:len(block)]) {
				if _, err := output.WriteAt(block, offset+int64(start)); err != nil {
					return err
				}
			}
		}
		offset += size
	}
	return nil
}
