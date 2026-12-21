//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

func (v *volumeState) quiesceVolumes(action VolumeQuiesceAction, leaseMillis int64, operationID string) error {
	v.opMu.Lock()
	defer v.opMu.Unlock()
	switch action {
	case VolumeQuiesceFreeze:
		lease := defaultVolumeFreezeLease
		if leaseMillis < 0 || leaseMillis > maxVolumeFreezeLease.Milliseconds() {
			return errors.New("invalid lease")
		}
		if leaseMillis > 0 {
			lease = time.Duration(leaseMillis) * time.Millisecond
		}
		return v.freezeVolumes(lease, operationID)
	case VolumeQuiesceThaw:
		if leaseMillis != 0 {
			return errors.New("lease only allowed on freeze")
		}
		return v.thawVolumes(operationID)
	case VolumeQuiesceUnmount:
		if leaseMillis != 0 {
			return errors.New("lease only allowed on freeze")
		}
		return v.unmountVolumes()
	default:
		return fmt.Errorf("unsupported quiesceAction %q", action)
	}
}

func (v *volumeState) rehydrateLocked() ([]mountInfoEntry, error) {
	raw, err := os.ReadFile(v.env.mountInfoPath)
	if err != nil {
		return nil, fmt.Errorf("read mountinfo: %w", err)
	}
	entries := parseMountInfo(raw)
	topIdxByMount := make(map[string]int, len(entries))
	for i, entry := range entries {
		topIdxByMount[entry.mountPoint] = i
	}
	seen := make(map[string]struct{}, len(v.fds))
	for _, h := range v.fds {
		seen[filepath.Base(h.devPath)] = struct{}{}
	}
	rehydrated := make(map[string]*volumeHandle)
	for i, entry := range entries {
		if topIdxByMount[entry.mountPoint] != i || !isTier2VolumeMount(entry) {
			continue
		}
		devBase := filepath.Base(entry.source)
		if _, dup := seen[devBase]; dup {
			continue
		}
		seen[devBase] = struct{}{}
		fd, openErr := v.env.openDirFD(hostPathUnderRoot(v.env.guestRoot, entry.mountPoint))
		if openErr != nil {
			for _, h := range rehydrated {
				_ = v.env.closeFD(h.fd)
			}
			return nil, fmt.Errorf("reopen volume %s (%s): %w", entry.source, entry.mountPoint, openErr)
		}
		key := entry.source
		uuid, uuidErr := v.env.readMountUUID(fd)
		if errors.Is(uuidErr, unix.ENOTTY) || errors.Is(uuidErr, unix.EOPNOTSUPP) {
			devNode := filepath.Join(v.env.devDir, devBase)
			if wantDev, ok := v.env.devMajorMinor(devNode); !ok || entry.majorMinor == wantDev {
				uuid, uuidErr = readExt4SuperblockUUID(devNode)
			}
		}
		if uuidErr == nil {
			if _, dup := rehydrated[uuid]; !dup && v.fds[uuid] == nil {
				key = uuid
			}
		}
		rehydrated[key] = &volumeHandle{fd: fd, devPath: entry.source, readOnly: hasMountOpt(entry.superOpts, "ro"), fromTier2: true}
	}
	for k, h := range rehydrated {
		v.fds[k] = h
	}
	return entries, nil
}

// checkUnhandledWritableVolumesLocked fails closed when mountinfo reports any
// writable Tier-2 volume device that has no open handle in v.fds (for example,
// after helper restart when the volume's only mount point is occluded by a
// non-volume overmount).
func (v *volumeState) checkUnhandledWritableVolumesLocked(entries []mountInfoEntry) error {
	handled := make(map[string]struct{}, len(v.fds))
	for _, h := range v.fds {
		if h.fd >= 0 {
			handled[filepath.Base(h.devPath)] = struct{}{}
		}
	}
	_, occludedDevs, _ := planTier2Unmounts(entries)
	var errs []error
	reported := make(map[string]struct{})
	for _, entry := range entries {
		if !isTier2VolumeMount(entry) || hasMountOpt(entry.superOpts, "ro") {
			continue
		}
		devBase := filepath.Base(entry.source)
		if _, ok := handled[devBase]; ok {
			continue
		}
		if _, dup := reported[devBase]; dup {
			continue
		}
		reported[devBase] = struct{}{}
		if occludedDevs[devBase] {
			errs = append(errs, fmt.Errorf("writable volume %s (%s) is occluded and has no freeze handle", entry.source, entry.mountPoint))
		} else {
			errs = append(errs, fmt.Errorf("writable volume %s (%s) has no freeze handle", entry.source, entry.mountPoint))
		}
	}
	return errors.Join(errs...)
}

func (v *volumeState) cancelFreezeTimerLocked() {
	if v.freezeTimer != nil {
		v.freezeTimer.Stop()
		v.freezeTimer = nil
	}
	v.freezeGen++
}

func (v *volumeState) scheduleAutoThawLocked(delay time.Duration) {
	v.cancelFreezeTimerLocked()
	gen := v.freezeGen
	v.freezeTimer = time.AfterFunc(delay, func() { v.autoThaw(gen) })
}

func (v *volumeState) anyFrozenLocked() bool {
	for _, h := range v.fds {
		if h.frozen {
			return true
		}
	}
	return false
}

func (v *volumeState) sortedKeysLocked() []string {
	keys := make([]string, 0, len(v.fds))
	for k := range v.fds {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (v *volumeState) freezeVolumes(lease time.Duration, operationID string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return errors.New("guest control service closed")
	}
	entries, err := v.rehydrateLocked()
	if err != nil {
		return err
	}
	if err := v.checkUnhandledWritableVolumesLocked(entries); err != nil {
		return err
	}
	if v.anyFrozenLocked() && (operationID == "" || v.freezeOwner != operationID) {
		return errors.New("volumes already frozen")
	}
	var newlyFrozen []*volumeHandle
	hasFrozen := false
	for _, k := range v.sortedKeysLocked() {
		h := v.fds[k]
		if h.readOnly {
			continue
		}
		if h.frozen {
			hasFrozen = true
			continue
		}
		if err := v.env.ioctlInt(h.fd, fsFreeze, 0); err != nil {
			errs := []error{fmt.Errorf("freeze volume %s: %w", k, err)}
			for i := len(newlyFrozen) - 1; i >= 0; i-- {
				if tErr := v.env.ioctlInt(newlyFrozen[i].fd, fsThaw, 0); tErr != nil && !errors.Is(tErr, unix.EINVAL) {
					errs = append(errs, fmt.Errorf("rollback thaw %s: %w", newlyFrozen[i].devPath, tErr))
					continue
				}
				newlyFrozen[i].frozen = false
			}
			if v.anyFrozenLocked() {
				v.freezeOwner = operationID
				v.scheduleAutoThawLocked(max(v.env.thawRetryInterval, time.Millisecond))
			}
			return errors.Join(errs...)
		}
		h.frozen = true
		newlyFrozen = append(newlyFrozen, h)
		hasFrozen = true
	}
	if hasFrozen {
		v.freezeOwner = operationID
		v.scheduleAutoThawLocked(lease)
	}
	return nil
}

func (v *volumeState) autoThaw(gen uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.freezeGen != gen {
		return
	}
	for _, k := range v.sortedKeysLocked() {
		if h := v.fds[k]; h.frozen {
			if err := v.env.ioctlInt(h.fd, fsThaw, 0); err == nil || errors.Is(err, unix.EINVAL) {
				h.frozen = false
			}
		}
	}
	if v.anyFrozenLocked() {
		v.freezeTimer = time.AfterFunc(max(v.env.thawRetryInterval, time.Millisecond), func() { v.autoThaw(gen) })
		return
	}
	v.freezeOwner = ""
	v.freezeTimer = nil
}

func (v *volumeState) thawVolumes(operationID string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return errors.New("guest control service closed")
	}
	if v.anyFrozenLocked() && v.freezeOwner != operationID {
		return errors.New("freeze operation ID mismatch")
	}
	if _, err := v.rehydrateLocked(); err != nil {
		return err
	}
	v.cancelFreezeTimerLocked()
	var errs []error
	for _, k := range v.sortedKeysLocked() {
		h := v.fds[k]
		if h.readOnly {
			continue
		}
		if err := v.env.ioctlInt(h.fd, fsThaw, 0); err != nil && !errors.Is(err, unix.EINVAL) {
			h.frozen = true
			errs = append(errs, fmt.Errorf("thaw volume %s: %w", k, err))
			continue
		}
		h.frozen = false
	}
	if v.anyFrozenLocked() {
		if v.freezeOwner == "" {
			v.freezeOwner = operationID
		}
		v.scheduleAutoThawLocked(max(v.env.thawRetryInterval, time.Millisecond))
	} else {
		v.freezeOwner = ""
	}
	return errors.Join(errs...)
}

func (v *volumeState) unmountVolumes() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return errors.New("guest control service closed")
	}
	raw, err := os.ReadFile(v.env.mountInfoPath)
	if err != nil {
		return fmt.Errorf("read mountinfo: %w", err)
	}
	if _, err := v.rehydrateLocked(); err != nil {
		return err
	}
	v.cancelFreezeTimerLocked()
	v.freezeOwner = ""
	byDev, thawFailedDevs, errs := v.syncWritableLocked()
	mounts, occludedDevs, occluded := planTier2Unmounts(parseMountInfo(raw))
	frozenBusy, failedDevs, detachErrs := v.detachTier2MountsLocked(mounts, byDev, thawFailedDevs)
	errs = append(errs, detachErrs...)
	errs = append(errs, occluded...)
	for devBase := range occludedDevs {
		failedDevs[devBase] = true
	}
	for k, h := range v.fds {
		devBase := filepath.Base(h.devPath)
		if h.fd >= 0 && failedDevs[devBase] {
			if frozenBusy[devBase] || thawFailedDevs[devBase] {
				h.frozen = true
			}
			continue
		}
		if h.fd >= 0 {
			_ = v.env.closeFD(h.fd)
		}
		delete(v.fds, k)
	}
	return errors.Join(errs...)
}

func (v *volumeState) syncWritableLocked() (map[string]*volumeHandle, map[string]bool, []error) {
	var errs []error
	byDev := make(map[string]*volumeHandle, len(v.fds))
	thawFailedDevs := make(map[string]bool)
	for _, k := range v.sortedKeysLocked() {
		h := v.fds[k]
		devBase := filepath.Base(h.devPath)
		byDev[devBase] = h
		if !h.readOnly {
			// Best-effort thaw before syncfs for known-frozen handles and
			// restart-rehydrated handles (whose kernel freeze state is unknown)
			// so syncfs cannot block indefinitely on a frozen superblock.
			thawFailed := false
			if h.frozen || h.fromTier2 {
				if err := v.env.ioctlInt(h.fd, fsThaw, 0); err != nil && !errors.Is(err, unix.EINVAL) {
					errs = append(errs, fmt.Errorf("thaw volume %s before unmount: %w", k, err))
					thawFailed = true
					thawFailedDevs[devBase] = true
				} else {
					h.frozen = false
				}
			}
			if !thawFailed {
				if err := v.env.syncFS(h.fd); err != nil {
					errs = append(errs, fmt.Errorf("syncfs volume %s: %w", k, err))
				}
			}
		}
		// Release handles reopened directly from Tier-2 after helper restart so they
		// do not self-trigger EBUSY on clean unmount.
		if h.fromTier2 {
			_ = v.env.closeFD(h.fd)
			h.fd = -1
		}
	}
	return byDev, thawFailedDevs, errs
}

func (v *volumeState) detachTier2MountsLocked(mounts []mountInfoEntry, byDev map[string]*volumeHandle, thawFailedDevs map[string]bool) (map[string]bool, map[string]bool, []error) {
	var errs []error
	frozenBusy := make(map[string]bool)
	failedDevs := make(map[string]bool)
	for _, m := range mounts {
		target := hostPathUnderRoot(v.env.guestRoot, m.mountPoint)
		devBase := filepath.Base(m.source)
		// Avoid blocking Unmount(0) when a superblock is still frozen (FITHAW
		// failed or an earlier EBUSY mount froze it): shutting down the last
		// mount of a frozen superblock deadlocks in kernel sync_filesystem.
		if thawFailedDevs[devBase] || frozenBusy[devBase] {
			if dErr := v.env.unmount(target, unix.MNT_DETACH); dErr != nil && !errors.Is(dErr, unix.EINVAL) && !errors.Is(dErr, unix.ENOENT) {
				failedDevs[devBase] = true
				errs = append(errs, fmt.Errorf("detach frozen mount %s: %w", m.mountPoint, dErr))
			}
			continue
		}
		err := v.env.unmount(target, 0)
		if err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
			continue
		}
		if !errors.Is(err, unix.EBUSY) {
			failedDevs[devBase] = true
			errs = append(errs, fmt.Errorf("unmount %s: %w", m.mountPoint, err))
			continue
		}
		if !frozenBusy[devBase] {
			froze, fErr := v.freezeBusyLocked(byDev[devBase], m, target)
			if froze {
				frozenBusy[devBase] = true
			}
			if fErr != nil {
				failedDevs[devBase] = true
				errs = append(errs, fErr)
				if !froze {
					continue
				}
			}
		}
		if dErr := v.env.unmount(target, unix.MNT_DETACH); dErr != nil && !errors.Is(dErr, unix.EINVAL) && !errors.Is(dErr, unix.ENOENT) {
			failedDevs[devBase] = true
			errs = append(errs, fmt.Errorf("detach busy mount %s: %w", m.mountPoint, dErr))
		}
	}
	return frozenBusy, failedDevs, errs
}

func (v *volumeState) freezeBusyLocked(h *volumeHandle, m mountInfoEntry, target string) (bool, error) {
	isRO := hasMountOpt(m.superOpts, "ro")
	if h != nil {
		isRO = h.readOnly
	}
	if isRO {
		return false, nil
	}
	if h != nil && h.fd >= 0 {
		if err := v.env.ioctlInt(h.fd, fsFreeze, 0); err != nil {
			return errors.Is(err, unix.EBUSY), fmt.Errorf("freeze busy volume %s: %w", m.source, err)
		}
		return true, nil
	}
	fd, err := v.env.openDirFD(target)
	if err != nil {
		return false, fmt.Errorf("reopen busy volume %s for freeze: %w", m.mountPoint, err)
	}
	defer func() { _ = v.env.closeFD(fd) }()
	if err := v.env.ioctlInt(fd, fsFreeze, 0); err != nil {
		return errors.Is(err, unix.EBUSY), fmt.Errorf("freeze busy volume %s: %w", m.source, err)
	}
	return true, nil
}

func isStagingMountPoint(mountPoint string) bool {
	return mountPoint == volumeStagingBase || strings.HasPrefix(mountPoint, volumeStagingBase+"/")
}

func isTier2VolumeMount(e mountInfoEntry) bool {
	return e.fsType == ext4FSType && isVolumeBlockDevice(e.source) && !isStagingMountPoint(e.mountPoint)
}

func planTier2Unmounts(entries []mountInfoEntry) ([]mountInfoEntry, map[string]bool, []error) {
	stacks := make(map[string][]mountInfoEntry)
	for _, e := range entries {
		if !isStagingMountPoint(e.mountPoint) {
			stacks[e.mountPoint] = append(stacks[e.mountPoint], e)
		}
	}
	keys := make([]string, 0, len(stacks))
	for k := range stacks {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var (
		mounts []mountInfoEntry
		errs   []error
	)
	occludedDevs := make(map[string]bool)
	for _, k := range keys {
		stack := stacks[k]
		i := len(stack) - 1
		// Peel only contiguous topmost volume mounts in LIFO order; report any lower volume covered by a non-volume overmount.
		for ; i >= 0 && isTier2VolumeMount(stack[i]); i-- {
			mounts = append(mounts, stack[i])
		}
		for j := i - 1; j >= 0; j-- {
			if isTier2VolumeMount(stack[j]) {
				occludedDevs[filepath.Base(stack[j].source)] = true
				errs = append(errs, fmt.Errorf("volume mount %s occluded by %s overmount", stack[j].mountPoint, stack[i].fsType))
			}
		}
	}
	sort.SliceStable(mounts, func(i, j int) bool {
		di, dj := strings.Count(mounts[i].mountPoint, "/"), strings.Count(mounts[j].mountPoint, "/")
		if di != dj {
			return di > dj
		}
		if len(mounts[i].mountPoint) != len(mounts[j].mountPoint) {
			return len(mounts[i].mountPoint) > len(mounts[j].mountPoint)
		}
		return mounts[i].mountPoint > mounts[j].mountPoint
	})
	return mounts, occludedDevs, errs
}
