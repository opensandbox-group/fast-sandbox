//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	ext4SuperblockOffset  = 1024
	ext4SuperblockReadLen = 256
	ext4MagicOffset       = 0x38
	ext4SuperMagic        = 0xEF53
	ext4UUIDOffset        = 0x68
	ext4UUIDLen           = 16
	// FS_IOC_GETFSUUID = _IOR(0x15, 0, struct fsuuid2) where struct fsuuid2
	// is { uint8 len; [16]byte uuid } (17 bytes on amd64 and arm64; Linux 6.10+).
	fsIOCGetFSUUID = 0x80111500
)

var mountInfoUnescaper = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

type mountInfoEntry struct {
	mountID, parentID                                                  string
	majorMinor, root, mountPoint, mountOpts, fsType, source, superOpts string
}

func (v *volumeState) discoverDevices(ctx context.Context, vols []VolumeSpec) (map[string]string, error) {
	needed := make(map[string]struct{}, len(vols))
	for _, vol := range vols {
		needed[vol.FSUUID] = struct{}{}
	}

	// Fast pre-check: cold-boot drives (attached before InstanceStart) and
	// already-enumerated PCI hotplug drives are visible without triggering a
	// synchronous guest PCI bus rescan.
	if devs, _, err := v.scanBlockDevices(); err == nil && len(devs) >= len(needed) {
		if matched, matchErr := matchExt4Devices(devs, needed); matchErr != nil {
			return nil, matchErr
		} else if len(matched) == len(needed) {
			return matched, nil
		}
	}

	if f, err := os.OpenFile(v.env.pciRescanPath, os.O_WRONLY, 0); err == nil {
		_, writeErr := f.WriteString("1\n")
		_ = f.Close()
		if writeErr != nil {
			return nil, fmt.Errorf("pci rescan: %w", writeErr)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("pci rescan: %w", err)
	}

	deadline := time.Now().Add(v.env.pollTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	maxInterval := max(v.env.pollInterval, time.Millisecond)
	interval := min(2*time.Millisecond, maxInterval)

	var (
		matched     map[string]string
		lastNodeErr error
	)
	for {
		devs, nodeErr, err := v.scanBlockDevices()
		if err != nil {
			return nil, fmt.Errorf("discover block devices: %w", err)
		}
		if nodeErr != nil {
			lastNodeErr = nodeErr
		}
		matched, err = matchExt4Devices(devs, needed)
		if err != nil {
			return nil, err
		}
		if len(matched) == len(needed) || !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		time.Sleep(interval)
		interval = min(interval*2, maxInterval)
	}
	if len(matched) == len(needed) {
		return matched, nil
	}
	return nil, formatMissingVolumesError(needed, matched, lastNodeErr)
}

func matchExt4Devices(devs []string, needed map[string]struct{}) (map[string]string, error) {
	matched := make(map[string]string, len(needed))
	for _, devPath := range devs {
		uuid, err := readExt4SuperblockUUID(devPath)
		if err != nil {
			continue
		}
		if _, want := needed[uuid]; !want {
			continue
		}
		if prev, dup := matched[uuid]; dup {
			return nil, fmt.Errorf("duplicate ext4 fsUuid %s on %s and %s", uuid, prev, devPath)
		}
		matched[uuid] = devPath
	}
	return matched, nil
}

func formatMissingVolumesError(needed map[string]struct{}, matched map[string]string, lastNodeErr error) error {
	var missing []string
	for id := range needed {
		if _, ok := matched[id]; !ok {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	if lastNodeErr != nil {
		return fmt.Errorf("timed out waiting for ext4 volume device(s): %s (last block node error: %w)", strings.Join(missing, ", "), lastNodeErr)
	}
	return fmt.Errorf("timed out waiting for ext4 volume device(s): %s", strings.Join(missing, ", "))
}

func (v *volumeState) scanBlockDevices() ([]string, error, error) {
	entries, err := os.ReadDir(v.env.sysBlockDir)
	if err != nil {
		return nil, nil, err
	}
	var names []string
	for _, entry := range entries {
		if isVolumeBlockName(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	devs := make([]string, 0, len(names))
	var lastNodeErr error
	for _, name := range names {
		devPath := filepath.Join(v.env.devDir, name)
		if err := v.ensureBlockNode(name, devPath); err != nil {
			lastNodeErr = fmt.Errorf("ensure %s: %w", devPath, err)
			continue
		}
		devs = append(devs, devPath)
	}
	return devs, lastNodeErr, nil
}

func readSysBlockDev(sysBlockDir, name string) (uint64, error) {
	raw, err := os.ReadFile(filepath.Join(sysBlockDir, name, "dev")) // #nosec G304 -- name validated vd[b-z]
	if err != nil {
		return 0, err
	}
	majStr, minStr, ok := strings.Cut(strings.TrimSpace(string(raw)), ":")
	if !ok {
		return 0, fmt.Errorf("invalid dev numbers for %s", name)
	}
	maj, err := strconv.ParseUint(majStr, 10, 32)
	if err != nil {
		return 0, err
	}
	minor, err := strconv.ParseUint(minStr, 10, 32)
	if err != nil {
		return 0, err
	}
	return unix.Mkdev(uint32(maj), uint32(minor)), nil
}

func (v *volumeState) ensureBlockNode(name, devPath string) error {
	var st unix.Stat_t
	err := unix.Lstat(devPath, &st)
	if err == nil {
		mode := st.Mode & unix.S_IFMT
		if mode == unix.S_IFREG && v.env.devDir != defaultDevDir {
			return nil
		}
		if mode != unix.S_IFBLK {
			return fmt.Errorf("unexpected node type at %s", devPath)
		}
		expected, devErr := readSysBlockDev(v.env.sysBlockDir, name)
		if devErr != nil {
			return devErr
		}
		if st.Rdev != expected {
			return fmt.Errorf("block device %s has dev %d:%d, want %d:%d", devPath, unix.Major(st.Rdev), unix.Minor(st.Rdev), unix.Major(expected), unix.Minor(expected))
		}
		return nil
	}
	if !errors.Is(err, unix.ENOENT) {
		return err
	}
	dev, err := readSysBlockDev(v.env.sysBlockDir, name)
	if err != nil {
		return err
	}
	if err := v.env.mknod(devPath, unix.S_IFBLK|0o660, int(dev)); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	return nil
}

func formatUUID(u []byte) string {
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
}

func parseExt4SuperblockUUID(sb []byte) (string, error) {
	if len(sb) < ext4SuperblockReadLen {
		return "", fmt.Errorf("short ext4 superblock: %d bytes", len(sb))
	}
	if magic := binary.LittleEndian.Uint16(sb[ext4MagicOffset : ext4MagicOffset+2]); magic != ext4SuperMagic {
		return "", fmt.Errorf("invalid ext4 superblock magic: 0x%04x", magic)
	}
	return formatUUID(sb[ext4UUIDOffset : ext4UUIDOffset+ext4UUIDLen]), nil
}

func readMountedFSUUID(fd int) (string, error) {
	var u struct {
		length uint8
		uuid   [ext4UUIDLen]byte
	}
	// #nosec G103 -- FS_IOC_GETFSUUID requires passing a pointer to struct fsuuid2.
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), fsIOCGetFSUUID, uintptr(unsafe.Pointer(&u)))
	if errno != 0 {
		return "", errno
	}
	if u.length != ext4UUIDLen {
		return "", fmt.Errorf("unexpected filesystem uuid length %d", u.length)
	}
	return formatUUID(u.uuid[:]), nil
}

func blockDevMajorMinor(devPath string) (string, bool) {
	var st unix.Stat_t
	if unix.Stat(devPath, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return "", false
	}
	return fmt.Sprintf("%d:%d", unix.Major(st.Rdev), unix.Minor(st.Rdev)), true
}

func fdDevMajorMinor(fd int) (string, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d:%d", unix.Major(st.Dev), unix.Minor(st.Dev)), nil
}

func readExt4SuperblockUUID(devPath string) (string, error) {
	fd, err := unix.Open(devPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return "", err
	}
	mode := st.Mode & unix.S_IFMT
	if mode != unix.S_IFBLK && mode != unix.S_IFREG {
		_ = unix.Close(fd)
		return "", fmt.Errorf("unsupported device mode for %s", devPath)
	}
	f := os.NewFile(uintptr(fd), devPath)
	defer f.Close()
	buf := make([]byte, ext4SuperblockReadLen)
	n, err := f.ReadAt(buf, ext4SuperblockOffset)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return parseExt4SuperblockUUID(buf[:n])
}

func parseMountInfo(raw []byte) []mountInfoEntry {
	var out []mountInfoEntry
	for line := range strings.SplitSeq(string(raw), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Split(line, " ")
		if len(fields) < 10 {
			continue
		}
		relSep := slices.Index(fields[6:], "-")
		if relSep < 0 {
			continue
		}
		sep := 6 + relSep
		if sep+3 >= len(fields) {
			continue
		}
		out = append(out, mountInfoEntry{
			mountID:    fields[0],
			parentID:   fields[1],
			majorMinor: fields[2],
			root:       mountInfoUnescaper.Replace(fields[3]),
			mountPoint: mountInfoUnescaper.Replace(fields[4]),
			mountOpts:  fields[5],
			fsType:     fields[sep+1],
			source:     mountInfoUnescaper.Replace(fields[sep+2]),
			superOpts:  fields[sep+3],
		})
	}
	return out
}

func isVolumeBlockName(name string) bool {
	return len(name) == 3 && name[0] == 'v' && name[1] == 'd' && name[2] >= 'b' && name[2] <= 'z'
}

func isVolumeBlockDevice(devPath string) bool {
	return strings.HasPrefix(devPath, "/dev/") && isVolumeBlockName(strings.TrimPrefix(devPath, "/dev/"))
}

func hasMountOpt(opts, want string) bool {
	for opt := range strings.SplitSeq(opts, ",") {
		if opt == want {
			return true
		}
	}
	return false
}

func (v *volumeState) targetMounted(entries []mountInfoEntry, mountFD int, devPath, canonicalMountPath, wantUUID string, volReadOnly bool, t VolumeMountTarget) bool {
	// Inspect only the topmost (last) mount on canonicalMountPath so an
	// occluded earlier mount cannot falsely satisfy idempotency.
	topIdx := -1
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].mountPoint == canonicalMountPath {
			topIdx = i
			break
		}
	}
	if topIdx < 0 {
		return false
	}
	e := entries[topIdx]
	baseName := filepath.Base(devPath)
	wantRoot := "/"
	if t.SubPath != "" {
		wantRoot = "/" + t.SubPath
	}
	if e.fsType != ext4FSType || !isVolumeBlockDevice(e.source) || filepath.Base(e.source) != baseName || e.root != wantRoot {
		return false
	}
	// Verify the mounted superblock identity rather than trusting source pathname
	// alone in case /dev/vdX was reassigned while an earlier mount remained active.
	if wantDev, ok := v.env.devMajorMinor(devPath); ok && e.majorMinor != wantDev {
		return false
	}
	if mountedUUID, err := v.env.readMountUUID(mountFD); err == nil {
		if mountedUUID != wantUUID {
			return false
		}
	} else if !errors.Is(err, unix.ENOTTY) && !errors.Is(err, unix.EOPNOTSUPP) {
		return false
	}
	superRO := hasMountOpt(e.superOpts, "ro")
	if superRO != volReadOnly {
		return false
	}
	gotRO := hasMountOpt(e.mountOpts, "ro") || superRO
	return gotRO == (volReadOnly || t.ReadOnly)
}

func deviceMounted(entries []mountInfoEntry, devPath string) bool {
	baseName := filepath.Base(devPath)
	wantDev, _ := blockDevMajorMinor(devPath)
	for _, e := range entries {
		if (isVolumeBlockDevice(e.source) && filepath.Base(e.source) == baseName) || (wantDev != "" && e.majorMinor == wantDev) {
			return true
		}
	}
	return false
}

func hasConflictingVolumeMount(entries []mountInfoEntry, mountPoint string) bool {
	for _, e := range entries {
		if e.fsType == ext4FSType && isVolumeBlockDevice(e.source) && e.mountPoint == mountPoint {
			return true
		}
	}
	return false
}
