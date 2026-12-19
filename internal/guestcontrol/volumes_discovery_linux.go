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

	"golang.org/x/sys/unix"
)

const (
	ext4SuperblockOffset  = 1024
	ext4SuperblockReadLen = 256
	ext4MagicOffset       = 0x38
	ext4SuperMagic        = 0xEF53
	ext4UUIDOffset        = 0x68
	ext4UUIDLen           = 16
)

var mountInfoUnescaper = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

type mountInfoEntry struct {
	root, mountPoint, mountOpts, fsType, source, superOpts string
}

func (v *volumeState) discoverDevices(ctx context.Context, vols []VolumeSpec) (map[string]string, error) {
	if f, err := os.OpenFile(v.env.pciRescanPath, os.O_WRONLY, 0); err == nil {
		_, writeErr := f.WriteString("1\n")
		_ = f.Close()
		if writeErr != nil {
			return nil, fmt.Errorf("pci rescan: %w", writeErr)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("pci rescan: %w", err)
	}

	needed := make(map[string]struct{}, len(vols))
	for _, vol := range vols {
		needed[vol.FSUUID] = struct{}{}
	}
	deadline := time.Now().Add(v.env.pollTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	interval := max(v.env.pollInterval, time.Millisecond)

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

func (v *volumeState) ensureBlockNode(name, devPath string) error {
	if _, err := os.Lstat(devPath); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(v.env.sysBlockDir, name, "dev")) // #nosec G304 -- name validated vd[b-z]
	if err != nil {
		return err
	}
	majStr, minStr, ok := strings.Cut(strings.TrimSpace(string(raw)), ":")
	if !ok {
		return fmt.Errorf("invalid dev numbers for %s", name)
	}
	maj, err := strconv.ParseUint(majStr, 10, 32)
	if err != nil {
		return err
	}
	minor, err := strconv.ParseUint(minStr, 10, 32)
	if err != nil {
		return err
	}
	dev := unix.Mkdev(uint32(maj), uint32(minor))
	if err := v.env.mknod(devPath, unix.S_IFBLK|0o660, int(dev)); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	return nil
}

func parseExt4SuperblockUUID(sb []byte) (string, error) {
	if len(sb) < ext4SuperblockReadLen {
		return "", fmt.Errorf("short ext4 superblock: %d bytes", len(sb))
	}
	if magic := binary.LittleEndian.Uint16(sb[ext4MagicOffset : ext4MagicOffset+2]); magic != ext4SuperMagic {
		return "", fmt.Errorf("invalid ext4 superblock magic: 0x%04x", magic)
	}
	u := sb[ext4UUIDOffset : ext4UUIDOffset+ext4UUIDLen]
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16]), nil
}

func readExt4SuperblockUUID(devPath string) (string, error) {
	f, err := os.Open(devPath) // #nosec G304 -- device path validated under devDir/vd[b-z]
	if err != nil {
		return "", err
	}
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
		fields := strings.Fields(line)
		sep := slices.Index(fields, "-")
		if sep < 6 || sep+3 >= len(fields) {
			continue
		}
		out = append(out, mountInfoEntry{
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

func targetMounted(entries []mountInfoEntry, devPath, canonicalMountPath string, volReadOnly bool, t VolumeMountTarget) bool {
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
	superRO := hasMountOpt(e.superOpts, "ro")
	if volReadOnly && !superRO {
		return false
	}
	gotRO := hasMountOpt(e.mountOpts, "ro") || superRO
	return gotRO == (volReadOnly || t.ReadOnly)
}

func deviceMounted(entries []mountInfoEntry, devPath string) bool {
	baseName := filepath.Base(devPath)
	for _, e := range entries {
		if e.fsType == ext4FSType && isVolumeBlockDevice(e.source) && filepath.Base(e.source) == baseName {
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
