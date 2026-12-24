// Package fsimage provides the shared file-backed ext4 volume toolkit used by
// shared-filesystem VolumeDriver implementations (posix, nfs4, juicefs, cephfs).
package fsimage

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	volumecontract "fast-sandbox/internal/volume/contract"
)

const (
	dirPerm  os.FileMode = 0o750
	filePerm os.FileMode = 0o600
	seedPerm os.FileMode = 0o444

	kib int64 = 1024
	mib int64 = 1024 * kib
	gib int64 = 1024 * mib
)

// Layout computes canonical paths under a volumeStore mount root.
type Layout struct {
	Root string
}

func (l Layout) SeedsDir() string {
	return filepath.Join(l.Root, ".seeds")
}

func (l Layout) SeedInitLockPath() string {
	return filepath.Join(l.SeedsDir(), ".init.lock")
}

func (l Layout) SeedPath(sizeBytes int64) string {
	return filepath.Join(l.SeedsDir(), fmt.Sprintf("ext4-%s.seed", FormatTier(sizeBytes)))
}

func (l Layout) ProbeDir() string {
	return filepath.Join(l.Root, ".probe")
}

func (l Layout) ClaimsDir() string {
	return filepath.Join(l.Root, "claims")
}

func (l Layout) NamespaceDir(namespace string) string {
	return filepath.Join(l.ClaimsDir(), namespace)
}

func (l Layout) ClaimDir(namespace, claimName string) string {
	return filepath.Join(l.NamespaceDir(namespace), claimName)
}

func (l Layout) ClaimLockPath(namespace, claimName string) string {
	return filepath.Join(l.ClaimDir(namespace, claimName), "lock")
}

func (l Layout) ClaimMetaPath(namespace, claimName string) string {
	return filepath.Join(l.ClaimDir(namespace, claimName), "meta.json")
}

func (l Layout) ClaimDiskPath(namespace, claimName string) string {
	return filepath.Join(l.ClaimDir(namespace, claimName), "disk.ext4")
}

func (l Layout) ClaimLeasesDir(namespace, claimName string) string {
	return filepath.Join(l.ClaimDir(namespace, claimName), "leases")
}

func (l Layout) ClaimLeaseCtlLockPath(namespace, claimName string) string {
	return filepath.Join(l.ClaimLeasesDir(namespace, claimName), ".ctl.lock")
}

func (l Layout) ClaimRWLeasePath(namespace, claimName string) string {
	return filepath.Join(l.ClaimLeasesDir(namespace, claimName), "rw.json")
}

func (l Layout) ClaimROLeasePath(namespace, claimName, sandboxUID string) string {
	return filepath.Join(l.ClaimLeasesDir(namespace, claimName), "ro-"+sandboxUID+".json")
}

const maxPathSegmentBytes = 255

// ClaimDeletingPrefix returns the deterministic, collision-free, fixed-length
// prefix used for staged auto-delete directories belonging to (claimName, sandboxUID).
func ClaimDeletingPrefix(claimName, sandboxUID string) string {
	sum := sha256.Sum256([]byte(claimName + "\x00" + sandboxUID))
	return ".deleting-" + hex.EncodeToString(sum[:8]) + "-"
}

// ClaimDeletingDir returns a bounded 43-byte staged deletion directory path
// under NamespaceDir so auto-delete renames never exceed filesystem NAME_MAX
// and remain uniquely scoped to (claimName, sandboxUID) for retry cleanup.
func (l Layout) ClaimDeletingDir(namespace, claimName, sandboxUID string) string {
	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	return filepath.Join(l.NamespaceDir(namespace), ClaimDeletingPrefix(claimName, sandboxUID)+hex.EncodeToString(suffix[:]))
}

// ValidatePathSegment ensures namespace, claimName, and sandboxUID are single
// safe directory components that cannot traverse outside their parent dir or
// collide with dot-prefixed internal entries (.seeds, .probe, .deleting-*).
func ValidatePathSegment(field, value string) error {
	if value == "" || len(value) > maxPathSegmentBytes || strings.HasPrefix(value, ".") || strings.ContainsAny(value, `/\`) || strings.ContainsRune(value, 0) {
		return fmt.Errorf("%w: invalid %s %q", volumecontract.ErrInvalidVolumeRequest, field, value)
	}
	return nil
}

// FormatTier formats a byte size into the canonical seed filename suffix
// (for example 1Gi, 10Gi, 512Mi, or raw bytes if unaligned).
func FormatTier(sizeBytes int64) string {
	switch {
	case sizeBytes > 0 && sizeBytes%gib == 0:
		return strconv.FormatInt(sizeBytes/gib, 10) + "Gi"
	case sizeBytes > 0 && sizeBytes%mib == 0:
		return strconv.FormatInt(sizeBytes/mib, 10) + "Mi"
	case sizeBytes > 0 && sizeBytes%kib == 0:
		return strconv.FormatInt(sizeBytes/kib, 10) + "Ki"
	default:
		return strconv.FormatInt(sizeBytes, 10) + "B"
	}
}

// ParseTier parses a canonical seed tier suffix back into bytes.
func ParseTier(tier string) (int64, error) {
	var mult int64
	var raw string
	switch {
	case strings.HasSuffix(tier, "Gi"):
		mult, raw = gib, strings.TrimSuffix(tier, "Gi")
	case strings.HasSuffix(tier, "Mi"):
		mult, raw = mib, strings.TrimSuffix(tier, "Mi")
	case strings.HasSuffix(tier, "Ki"):
		mult, raw = kib, strings.TrimSuffix(tier, "Ki")
	case strings.HasSuffix(tier, "B"):
		mult, raw = 1, strings.TrimSuffix(tier, "B")
	default:
		return 0, fmt.Errorf("invalid seed tier %q", tier)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid seed tier %q", tier)
	}
	return n * mult, nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	return publishFile(path, data, perm, os.Rename)
}

// createFileAtomic is writeFileAtomic for a file that must not exist yet: it
// fails with os.ErrExist instead of replacing one written by another node.
func createFileAtomic(path string, data []byte, perm os.FileMode) error {
	return publishFile(path, data, perm, func(tmpPath, path string) error {
		if err := os.Link(tmpPath, path); err != nil {
			return err
		}
		_ = os.Remove(tmpPath)
		return nil
	})
}

func publishFile(path string, data []byte, perm os.FileMode, publish func(tmpPath, path string) error) (retErr error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() {
		if retErr != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		return err
	}
	if err := Fdatasync(tmp); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := publish(tmpPath, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func openNoFollow(path string, flags int, perm os.FileMode) (*os.File, error) {
	return os.OpenFile(path, flags|unix.O_NOFOLLOW, perm) //nolint:gosec // caller-validated volumeStore path
}

func readFileNoFollow(path string) ([]byte, error) {
	f, err := openNoFollow(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q is not a regular file", path)
	}
	return io.ReadAll(f)
}

func syncDir(dir string) error {
	f, err := os.Open(dir) //nolint:gosec // internal layout directory
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
