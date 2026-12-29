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

func (v *volumeState) quiesceVolumes(action VolumeQuiesceAction, leaseMillis int64, operationID string) (VolumeQuiesceResult, error) {
	return v.quiesceVolumesWithFence(action, leaseMillis, operationID, nil, nil)
}

func (v *volumeState) quiesceVolumesWithFence(
	action VolumeQuiesceAction,
	leaseMillis int64,
	operationID string,
	freezeFence func() error,
	onThaw func(string),
) (VolumeQuiesceResult, error) {
	v.opMu.Lock()
	defer v.opMu.Unlock()
	switch action {
	case VolumeQuiesceFreeze:
		lease := defaultVolumeFreezeLease
		if leaseMillis < 0 || leaseMillis > maxVolumeFreezeLease.Milliseconds() {
			return VolumeQuiesceResult{}, errors.New("invalid lease")
		}
		if leaseMillis > 0 {
			lease = time.Duration(leaseMillis) * time.Millisecond
		}
		if freezeFence != nil {
			if err := freezeFence(); err != nil {
				return VolumeQuiesceResult{}, err
			}
		}
		return VolumeQuiesceResult{}, v.freezeVolumes(lease, operationID)
	case VolumeQuiesceThaw:
		if leaseMillis != 0 {
			return VolumeQuiesceResult{}, errors.New("lease only allowed on freeze")
		}
		err := v.thawVolumes(operationID)
		if err == nil && onThaw != nil {
			onThaw(operationID)
		}
		return VolumeQuiesceResult{}, err
	case VolumeQuiesceUnmount:
		if leaseMillis != 0 {
			return VolumeQuiesceResult{}, errors.New("lease only allowed on freeze")
		}
		if onThaw != nil {
			onThaw("")
		}
		return v.unmountVolumes()
	default:
		return VolumeQuiesceResult{}, fmt.Errorf("unsupported quiesceAction %q", action)
	}
}

func (v *volumeState) rehydrateLocked() ([]mountInfoEntry, error) {
	raw, err := os.ReadFile(v.env.mountInfoPath)
	if err != nil {
		return nil, fmt.Errorf("read mountinfo: %w", err)
	}
	entries := parseMountInfo(raw)
	occluded := occludedMountEntries(entries)
	seen := make(map[string]struct{}, len(v.fds))
	for _, h := range v.fds {
		seen[filepath.Base(h.devPath)] = struct{}{}
	}
	rehydrated := make(map[string]*volumeHandle)
	closeRehydrated := func() {
		for _, h := range rehydrated {
			_ = v.env.closeFD(h.fd)
		}
	}
	for i, entry := range entries {
		if occluded[i] || !isTier2VolumeMount(entry) {
			continue
		}
		devBase := filepath.Base(entry.source)
		if _, dup := seen[devBase]; dup {
			continue
		}
		key, handle, ok, err := v.rehydrateMountEntryLocked(entry, devBase, rehydrated)
		if err != nil {
			closeRehydrated()
			return nil, err
		}
		if !ok {
			continue
		}
		seen[devBase] = struct{}{}
		rehydrated[key] = handle
	}
	for k, h := range rehydrated {
		v.fds[k] = h
	}
	return entries, nil
}

func (v *volumeState) rehydrateMountEntryLocked(
	entry mountInfoEntry,
	devBase string,
	rehydrated map[string]*volumeHandle,
) (string, *volumeHandle, bool, error) {
	fd, openErr := v.env.openDirFD(hostPathUnderRoot(v.env.guestRoot, entry.mountPoint))
	if openErr != nil {
		return "", nil, false, fmt.Errorf("reopen volume %s (%s): %w", entry.source, entry.mountPoint, openErr)
	}
	// Verify the opened directory actually resides on the expected volume
	// superblock so an ancestor or concurrent overmount cannot impersonate
	// the volume handle.
	if entry.majorMinor != "" && v.env.fdMajorMinor != nil {
		gotDev, statErr := v.env.fdMajorMinor(fd)
		if statErr != nil {
			_ = v.env.closeFD(fd)
			return "", nil, false, fmt.Errorf("stat reopened volume %s (%s): %w", entry.source, entry.mountPoint, statErr)
		}
		if gotDev != entry.majorMinor {
			_ = v.env.closeFD(fd)
			return "", nil, false, nil
		}
	}
	key := entry.source
	var fsUUID string
	if uuid, uuidErr := v.resolveHandleFSUUID(fd, devBase, entry.majorMinor); uuidErr == nil {
		fsUUID = uuid
		if _, dup := rehydrated[uuid]; !dup && v.fds[uuid] == nil {
			key = uuid
		}
	}
	return key, &volumeHandle{fd: fd, devPath: entry.source, fsUUID: fsUUID, readOnly: hasMountOpt(entry.superOpts, "ro"), fromTier2: true}, true, nil
}

func (v *volumeState) resolveHandleFSUUID(fd int, devBase, majorMinor string) (string, error) {
	uuid, uuidErr := v.env.readMountUUID(fd)
	if errors.Is(uuidErr, unix.ENOTTY) || errors.Is(uuidErr, unix.EOPNOTSUPP) {
		devNode := filepath.Join(v.env.devDir, devBase)
		if wantDev, ok := v.env.devMajorMinor(devNode); !ok || majorMinor == wantDev {
			uuid, uuidErr = readExt4SuperblockUUID(devNode)
		}
	}
	if uuidErr != nil {
		return "", uuidErr
	}
	return strings.ToLower(strings.TrimSpace(uuid)), nil
}

func isStrictPathPrefix(prefix, path string) bool {
	if prefix == "" || path == "" || prefix == path {
		return false
	}
	if prefix == "/" {
		return strings.HasPrefix(path, "/")
	}
	return strings.HasPrefix(path, prefix+"/")
}

func isDirectlyOccludedMount(entries []mountInfoEntry, i int, topIdxByMount map[string]int, byParent map[string][]int) bool {
	e := entries[i]
	if topIdxByMount[e.mountPoint] != i {
		return true
	}
	if e.mountID != "" {
		for _, childIdx := range byParent[e.mountID] {
			if entries[childIdx].mountPoint == e.mountPoint {
				return true
			}
		}
	}
	for _, sibIdx := range byParent[e.parentID] {
		if sibIdx != i && isStrictPathPrefix(entries[sibIdx].mountPoint, e.mountPoint) {
			return true
		}
	}
	return false
}

// occludedMountEntries reports which mountinfo entries are unreachable by path
// lookup, either because another mount sits on top of the same mount point or
// because an overmount covers an ancestor path in the mount tree.
func occludedMountEntries(entries []mountInfoEntry) []bool {
	n := len(entries)
	topIdxByMount := make(map[string]int, n)
	byID := make(map[string]int, n)
	byParent := make(map[string][]int, n)
	for i, e := range entries {
		topIdxByMount[e.mountPoint] = i
		if e.mountID != "" {
			byID[e.mountID] = i
		}
		if e.parentID != "" {
			byParent[e.parentID] = append(byParent[e.parentID], i)
		}
	}

	direct := make([]bool, n)
	for i := range entries {
		direct[i] = isDirectlyOccludedMount(entries, i, topIdxByMount, byParent)
	}

	occluded := make([]bool, n)
	for i := range entries {
		occluded[i] = direct[i] || hasOccludedParentMount(entries, i, byID, direct)
	}
	return occluded
}

// hasOccludedParentMount walks parent mounts; a same-mountPoint stack entry
// inherits visibility from the base of its stack, whereas a mount attached
// below an occluded parent mountPoint is unreachable.
func hasOccludedParentMount(entries []mountInfoEntry, i int, byID map[string]int, direct []bool) bool {
	curr := i
	for range entries {
		pIdx, ok := byID[entries[curr].parentID]
		if !ok || pIdx == curr {
			return false
		}
		if entries[pIdx].mountPoint != entries[curr].mountPoint && direct[pIdx] {
			return true
		}
		curr = pIdx
	}
	return false
}

// checkUnhandledWritableVolumesLocked fails closed when mountinfo reports any
// writable Tier-2 volume device that has no open handle in v.fds (for example,
// after helper restart when the volume's only mount point is occluded by a
// same-path or ancestor overmount, or when reopened fd device verification
// fails).
func (v *volumeState) checkUnhandledWritableVolumesLocked(entries []mountInfoEntry) error {
	handled := make(map[string]struct{}, len(v.fds))
	for _, h := range v.fds {
		if h.fd >= 0 {
			handled[filepath.Base(h.devPath)] = struct{}{}
		}
	}
	occluded := occludedMountEntries(entries)
	var errs []error
	reported := make(map[string]struct{})
	for i, entry := range entries {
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
		if occluded[i] {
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
	defer func() {
		v.frozen.Store(v.anyFrozenLocked())
		v.mu.Unlock()
	}()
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
	defer func() {
		v.frozen.Store(v.anyFrozenLocked())
		v.mu.Unlock()
	}()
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
	defer func() {
		v.frozen.Store(v.anyFrozenLocked())
		v.mu.Unlock()
	}()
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

func (v *volumeState) unmountVolumes() (VolumeQuiesceResult, error) {
	v.mu.Lock()
	defer func() {
		v.frozen.Store(v.anyFrozenLocked())
		v.mu.Unlock()
	}()
	if v.closed {
		return VolumeQuiesceResult{}, errors.New("guest control service closed")
	}
	raw, err := os.ReadFile(v.env.mountInfoPath)
	if err != nil {
		return VolumeQuiesceResult{}, fmt.Errorf("read mountinfo: %w", err)
	}
	if _, err := v.rehydrateLocked(); err != nil {
		return VolumeQuiesceResult{}, err
	}
	v.cancelFreezeTimerLocked()
	v.freezeOwner = ""
	byDev, thawFailedDevs, errs := v.syncWritableLocked()
	mounts, occludedDevs, occluded := planTier2Unmounts(parseMountInfo(raw))
	frozenBusy, failedDevs, busyDiag, detachErrs := v.detachTier2MountsLocked(mounts, byDev, thawFailedDevs)
	errs = append(errs, detachErrs...)
	errs = append(errs, occluded...)
	for devBase := range occludedDevs {
		failedDevs[devBase] = true
	}
	res := collectRecoveryResult(frozenBusy, thawFailedDevs, byDev)
	res.BusyMountDiagnostics = busyDiag
	for k, h := range v.fds {
		devBase := filepath.Base(h.devPath)
		// Retain open descriptors for any failed, lazy-detached, or still-frozen
		// superblock: closing the last detached mount reference of a frozen
		// superblock deadlocks in kernel deactivate_super/sync_filesystem, and
		// keeping busyDetached handles preserves both freeze state and recovery
		// reporting across guest unmount retries when host VMM.Stop fails.
		if h.fd >= 0 && (h.busyDetached || failedDevs[devBase] || frozenBusy[devBase] || thawFailedDevs[devBase]) {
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
	return res, errors.Join(errs...)
}

func collectRecoveryResult(frozenBusy, thawFailedDevs map[string]bool, byDev map[string]*volumeHandle) VolumeQuiesceResult {
	var res VolumeQuiesceResult
	seen := make(map[string]struct{}, len(frozenBusy)+len(thawFailedDevs))
	recordDirty := func(devBase string) {
		h := byDev[devBase]
		if h != nil && h.readOnly {
			return
		}
		if h == nil || h.fsUUID == "" {
			res.VolumeRecoveryRequired = true
			return
		}
		if _, dup := seen[h.fsUUID]; !dup {
			seen[h.fsUUID] = struct{}{}
			res.NeedsRecoveryVolumes = append(res.NeedsRecoveryVolumes, h.fsUUID)
		}
	}
	for devBase := range frozenBusy {
		recordDirty(devBase)
	}
	for devBase := range thawFailedDevs {
		recordDirty(devBase)
	}
	sort.Strings(res.NeedsRecoveryVolumes)
	return res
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
			if err := v.syncOneWritableLocked(k, devBase, h, thawFailedDevs); err != nil {
				errs = append(errs, err)
			}
		}
		// Release handles reopened directly from Tier-2 after helper restart so they
		// do not self-trigger EBUSY on clean unmount, except when thaw failed or
		// the mount was already lazy-detached.
		if h.fromTier2 && !h.busyDetached && !thawFailedDevs[devBase] {
			_ = v.env.closeFD(h.fd)
			h.fd = -1
		}
	}
	return byDev, thawFailedDevs, errs
}

func (v *volumeState) syncOneWritableLocked(k, devBase string, h *volumeHandle, thawFailedDevs map[string]bool) error {
	if h.busyDetached {
		// Keep already lazy-detached writable superblocks frozen across unmount
		// retries so processes still holding open descriptors on the detached
		// mount cannot resume mutating ext4. Re-freeze only if an intermediate
		// thaw explicitly unfroze the retained handle.
		if !h.frozen && h.fd >= 0 {
			var syncErr error
			if err := v.env.syncFS(h.fd); err != nil {
				syncErr = fmt.Errorf("syncfs volume %s: %w", k, err)
			}
			if err := v.env.ioctlInt(h.fd, fsFreeze, 0); err != nil && !errors.Is(err, unix.EBUSY) {
				thawFailedDevs[devBase] = true
				return errors.Join(syncErr, fmt.Errorf("re-freeze lazy-detached volume %s: %w", k, err))
			}
			h.frozen = true
			return syncErr
		}
		return nil
	}
	// Best-effort thaw before syncfs for known-frozen handles and
	// restart-rehydrated handles (whose kernel freeze state is unknown)
	// so syncfs cannot block indefinitely on a frozen superblock.
	if h.frozen || h.fromTier2 {
		if err := v.env.ioctlInt(h.fd, fsThaw, 0); err != nil && !errors.Is(err, unix.EINVAL) {
			thawFailedDevs[devBase] = true
			return fmt.Errorf("thaw volume %s before unmount: %w", k, err)
		}
		h.frozen = false
	}
	if err := v.env.syncFS(h.fd); err != nil {
		return fmt.Errorf("syncfs volume %s: %w", k, err)
	}
	return nil
}

func (v *volumeState) detachTier2MountsLocked(mounts []mountInfoEntry, byDev map[string]*volumeHandle, thawFailedDevs map[string]bool) (map[string]bool, map[string]bool, []string, []error) {
	var (
		errs          []error
		retryDeadline time.Time
	)
	busyDiag := newBusyDiagCollector(v.env.busyDiagScanTimeout, v.env.busyDiagScanSteps)
	frozenBusy := make(map[string]bool)
	for devBase, h := range byDev {
		if h != nil && !h.readOnly && h.busyDetached {
			frozenBusy[devBase] = true
		}
	}
	failedDevs := make(map[string]bool)
	for _, m := range mounts {
		target := hostPathUnderRoot(v.env.guestRoot, m.mountPoint)
		devBase := filepath.Base(m.source)
		// Avoid blocking Unmount(0) when a superblock is still frozen (FITHAW
		// failed or an earlier EBUSY mount froze it): shutting down the last
		// mount of a frozen superblock deadlocks in kernel sync_filesystem.
		if thawFailedDevs[devBase] || frozenBusy[devBase] {
			if err := v.lazyDetachMountLocked("frozen", m, target, devBase, byDev, failedDevs); err != nil {
				errs = append(errs, err)
			}
			continue
		}
		err := v.unmountWithBusyRetryLocked(target, &retryDeadline)
		if err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
			continue
		}
		if !errors.Is(err, unix.EBUSY) {
			failedDevs[devBase] = true
			errs = append(errs, fmt.Errorf("unmount %s: %w", m.mountPoint, err))
			continue
		}
		errs = append(errs, v.handleBusyTier2MountLocked(m, target, devBase, byDev, frozenBusy, failedDevs, &busyDiag)...)
	}
	return frozenBusy, failedDevs, busyDiag.entries, errs
}

func (v *volumeState) handleBusyTier2MountLocked(
	m mountInfoEntry,
	target, devBase string,
	byDev map[string]*volumeHandle,
	frozenBusy, failedDevs map[string]bool,
	busyDiag *busyDiagCollector,
) []error {
	var errs []error
	if !isMountReadOnly(m, byDev[devBase]) {
		busyDiag.appendForMount(v.env.procRoot, m.mountPoint, v.env.selfPID)
	}
	if !frozenBusy[devBase] {
		froze, fErr := v.freezeBusyLocked(byDev, devBase, m, target)
		if froze {
			frozenBusy[devBase] = true
		}
		if fErr != nil {
			failedDevs[devBase] = true
			errs = append(errs, fErr)
			if !froze {
				return errs
			}
		}
	}
	if err := v.lazyDetachMountLocked("busy", m, target, devBase, byDev, failedDevs); err != nil {
		errs = append(errs, err)
	}
	return errs
}

func isMountReadOnly(m mountInfoEntry, h *volumeHandle) bool {
	if h != nil {
		return h.readOnly
	}
	return hasMountOpt(m.superOpts, "ro")
}

// unmountWithBusyRetryLocked absorbs brief post-command EBUSY windows before
// escalating to FIFREEZE + MNT_DETACH and flagging RWO recovery. A single
// shared deadline caps total retry latency across all mounts in one quiesce.
func (v *volumeState) unmountWithBusyRetryLocked(target string, sharedDeadline *time.Time) error {
	err := v.env.unmount(target, 0)
	if !errors.Is(err, unix.EBUSY) || v.env.unmountBusyRetryTimeout <= 0 {
		return err
	}
	if sharedDeadline.IsZero() {
		*sharedDeadline = time.Now().Add(v.env.unmountBusyRetryTimeout)
	}
	interval := v.env.unmountBusyRetryInterval
	if interval <= 0 {
		interval = defaultUnmountBusyRetryInterval
	}
	maxInterval := max(interval, maxUnmountBusyRetryInterval)
	for {
		remaining := time.Until(*sharedDeadline)
		if remaining <= 0 {
			return err
		}
		sleep := min(interval, remaining)
		time.Sleep(sleep)
		err = v.env.unmount(target, 0)
		if !errors.Is(err, unix.EBUSY) {
			return err
		}
		interval = min(interval*2, maxInterval)
	}
}

func (v *volumeState) lazyDetachMountLocked(label string, m mountInfoEntry, target, devBase string, byDev map[string]*volumeHandle, failedDevs map[string]bool) error {
	if dErr := v.env.unmount(target, unix.MNT_DETACH); dErr != nil && !errors.Is(dErr, unix.EINVAL) && !errors.Is(dErr, unix.ENOENT) {
		failedDevs[devBase] = true
		return fmt.Errorf("detach %s mount %s: %w", label, m.mountPoint, dErr)
	}
	if h := byDev[devBase]; h != nil && !h.readOnly {
		h.busyDetached = true
	}
	return nil
}

func (v *volumeState) freezeBusyLocked(byDev map[string]*volumeHandle, devBase string, m mountInfoEntry, target string) (bool, error) {
	h := byDev[devBase]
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
	if err := v.env.ioctlInt(fd, fsFreeze, 0); err != nil {
		froze := errors.Is(err, unix.EBUSY)
		if !froze {
			_ = v.env.closeFD(fd)
		} else {
			v.retainBusyFrozenFDLocked(byDev, devBase, m, fd)
		}
		return froze, fmt.Errorf("freeze busy volume %s: %w", m.source, err)
	}
	v.retainBusyFrozenFDLocked(byDev, devBase, m, fd)
	return true, nil
}

func (v *volumeState) retainBusyFrozenFDLocked(byDev map[string]*volumeHandle, devBase string, m mountInfoEntry, fd int) {
	if h := byDev[devBase]; h != nil {
		h.fd = fd
		h.frozen = true
		h.fromTier2 = false
		if h.fsUUID == "" {
			if uuid, err := v.resolveHandleFSUUID(fd, devBase, m.majorMinor); err == nil {
				h.fsUUID = uuid
			}
		}
		return
	}
	var fsUUID string
	key := m.source
	if uuid, err := v.resolveHandleFSUUID(fd, devBase, m.majorMinor); err == nil {
		fsUUID = uuid
		if v.fds[uuid] == nil {
			key = uuid
		}
	}
	h := &volumeHandle{fd: fd, devPath: m.source, fsUUID: fsUUID, frozen: true}
	v.fds[key] = h
	byDev[devBase] = h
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
