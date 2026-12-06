package hostready

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"
)

const (
	kernelsSubdir      = "kernels"
	defaultKernelAlias = "vmlinux.bin"
)

// installKernelBundle publishes bundled guest kernels into {Dir}/kernels
// atomically with SHA-256 verification. Legacy bundles without a kernels
// directory are skipped so older images and bare-process runs stay compatible.
func (c AssetConfig) installKernelBundle(ctx context.Context) error {
	sourceDir := filepath.Join(c.bundleDir(), kernelsSubdir)
	if _, err := os.Stat(filepath.Join(sourceDir, "SHA256SUMS")); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("stat bundled kernel SHA256SUMS: %w", err)
	}
	if err := requireAssetDirectory(sourceDir); err != nil {
		return err
	}
	sums, err := parseSHA256Sums(filepath.Join(sourceDir, "SHA256SUMS"))
	if err != nil {
		return err
	}
	if len(sums) == 0 {
		return errors.New("bundled kernel SHA256SUMS is empty")
	}

	if err := os.MkdirAll(c.dir(), 0o755); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(c.dir(), ".install.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	defer func() { _ = unix.Flock(int(lock.Fd()), unix.LOCK_UN) }()

	destDir := filepath.Join(c.dir(), kernelsSubdir)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return err
	}
	if err := requireAssetDirectory(destDir); err != nil {
		return err
	}

	names := make([]string, 0, len(sums))
	for name := range sums {
		if !isSafeAssetFilename(name) {
			return fmt.Errorf("invalid bundled kernel filename %q", name)
		}
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		want := sums[name]
		dst := filepath.Join(destDir, name)
		if kernelMatchesDigest(dst, want) {
			continue
		}
		src := filepath.Join(sourceDir, name)
		if err := copyVerifiedFile(src, dst, want, 0o644); err != nil {
			return fmt.Errorf("install kernel %s: %w", name, err)
		}
		klog.InfoS("guest kernel installed from image bundle", "file", name, "dir", destDir)
	}

	if err := installKernelAlias(sourceDir, destDir, sums); err != nil {
		return err
	}
	mergedSums := formatMergedKernelSHA256Sums(destDir, sums)
	if err := writeAtomicFile(filepath.Join(destDir, "SHA256SUMS"), mergedSums, 0o644); err != nil {
		return err
	}
	return syncAssetDirectory(destDir)
}

// formatMergedKernelSHA256Sums merges existing checksums for retained older
// kernel files in destDir with the newly installed bundle entries so upgrades
// do not drop digests for older coexisting kernels.
func formatMergedKernelSHA256Sums(destDir string, current map[string]string) []byte {
	merged := make(map[string]string, len(current))
	if existing, err := parseSHA256Sums(filepath.Join(destDir, "SHA256SUMS")); err == nil {
		for name, digest := range existing {
			if !isSafeAssetFilename(name) {
				continue
			}
			if info, statErr := os.Lstat(filepath.Join(destDir, name)); statErr == nil && info.Mode().IsRegular() {
				merged[name] = digest
			}
		}
	}
	for name, digest := range current {
		merged[name] = digest
	}
	names := make([]string, 0, len(merged))
	for name := range merged {
		names = append(names, name)
	}
	sort.Strings(names)
	var buf bytes.Buffer
	for _, name := range names {
		fmt.Fprintf(&buf, "%s  %s\n", merged[name], name)
	}
	return buf.Bytes()
}

func isSafeAssetFilename(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name && !strings.ContainsAny(name, "\x00\\/")
}

func kernelMatchesDigest(path, want string) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]) == want
}

func copyVerifiedFile(src, dst, want string, perm os.FileMode) error {
	payload, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(payload)
	if got := hex.EncodeToString(sum[:]); got != want {
		return fmt.Errorf("sha256 mismatch: got %s, want %s", got, want)
	}
	return writeAtomicFile(dst, payload, perm)
}

func writeAtomicFile(dst string, payload []byte, perm os.FileMode) error {
	if existing, err := os.ReadFile(dst); err == nil && bytes.Equal(existing, payload) {
		return nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".kernel-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, dst)
}

func installKernelAlias(sourceDir, destDir string, sums map[string]string) error {
	srcAlias := filepath.Join(sourceDir, defaultKernelAlias)
	info, err := os.Lstat(srcAlias)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink == 0 {
		// Regular vmlinux.bin file is handled via SHA256SUMS if listed.
		return nil
	}
	target, err := os.Readlink(srcAlias)
	if err != nil {
		return err
	}
	if !isSafeAssetFilename(target) {
		return fmt.Errorf("invalid kernel alias target %q", target)
	}
	if _, ok := sums[target]; !ok {
		return fmt.Errorf("kernel alias target %q is not listed in SHA256SUMS", target)
	}
	dstAlias := filepath.Join(destDir, defaultKernelAlias)
	if existing, err := os.Readlink(dstAlias); err == nil && existing == target {
		return nil
	}
	tmp, err := os.CreateTemp(destDir, ".alias-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	_ = tmp.Close()
	_ = os.Remove(tmpPath)
	if err := os.Symlink(target, tmpPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstAlias); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
