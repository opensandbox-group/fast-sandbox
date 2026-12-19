//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	volumeStagingBase        = "/.fast/volumes"
	bootMountsReadyPath      = "/run/fsb-boot-mounts.ready"
	bootVolInitFlag          = "fsb.vol_init=1"
	ext4FSType               = "ext4"
	defaultVolumeFreezeLease = 15 * time.Second
	maxVolumeFreezeLease     = time.Minute
	defaultMountBudget       = mountVolumesRequestDeadline - 2*time.Second
	defaultThawRetryInterval = 500 * time.Millisecond
	pciRescanTimeout         = 3 * time.Second
	pciRescanInterval        = 25 * time.Millisecond
)

type volumeEnv struct {
	guestRoot, stagingBase, procRoot, cmdlinePath, bootReadyPath string
	pciRescanPath, sysBlockDir, devDir, mountInfoPath            string
	e2fsckPaths                                                  []string
	selfPID                                                      int
	pollTimeout, pollInterval, mountBudget, thawRetryInterval    time.Duration

	mount      func(src, target, fstype string, flags uintptr, data string) error
	unmount    func(target string, flags int) error
	openTree   func(dfd int, path string, flags uint) (int, error)
	setAttr    func(dirfd int, path string, flags uint, attr *unix.MountAttr) error
	moveMount  func(fromFD int, fromPath string, toFD int, toPath string, flags int) error
	mknod      func(path string, mode uint32, dev int) error
	openDirFD  func(dir string) (int, error)
	closeFD    func(fd int) error
	syncFS     func(fd int) error
	ioctlInt   func(fd int, req uint, val int) error
	readFDPath func(fd int) (string, error)
}

func defaultVolumeEnv() volumeEnv {
	return volumeEnv{
		guestRoot:         "/",
		stagingBase:       volumeStagingBase,
		procRoot:          "/proc",
		cmdlinePath:       "/proc/cmdline",
		bootReadyPath:     bootMountsReadyPath,
		pciRescanPath:     "/sys/bus/pci/rescan",
		sysBlockDir:       "/sys/block",
		devDir:            "/dev",
		mountInfoPath:     "/proc/self/mountinfo",
		e2fsckPaths:       []string{"/sbin/e2fsck", "/usr/sbin/e2fsck"},
		selfPID:           os.Getpid(),
		pollTimeout:       pciRescanTimeout,
		pollInterval:      pciRescanInterval,
		mountBudget:       defaultMountBudget,
		thawRetryInterval: defaultThawRetryInterval,
		mount:             unix.Mount,
		unmount:           unix.Unmount,
		openTree:          unix.OpenTree,
		setAttr:           unix.MountSetattr,
		moveMount:         unix.MoveMount,
		mknod:             unix.Mknod,
		openDirFD:         func(dir string) (int, error) { return unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0) },
		closeFD:           unix.Close,
		syncFS:            unix.Syncfs,
		ioctlInt:          unix.IoctlSetInt,
		readFDPath:        func(fd int) (string, error) { return os.Readlink("/proc/self/fd/" + strconv.Itoa(fd)) },
	}
}

type volumeHandle struct {
	fd        int
	devPath   string
	readOnly  bool
	frozen    bool
	fromTier2 bool
}

type volumeState struct {
	mu          sync.Mutex
	env         volumeEnv
	fds         map[string]*volumeHandle
	freezeGen   uint64
	freezeOwner string
	freezeTimer *time.Timer
}

func newVolumeState() *volumeState {
	return &volumeState{env: defaultVolumeEnv(), fds: make(map[string]*volumeHandle)}
}

func (v *volumeState) close() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.cancelFreezeTimerLocked()
	v.freezeOwner = ""
	for k, h := range v.fds {
		_ = v.env.closeFD(h.fd)
		delete(v.fds, k)
	}
}

type stagedVolume struct {
	vol        VolumeSpec
	devPath    string
	stagingDir string
	stagingIdx int
	volRoot    *os.Root
}

type pendingTarget struct {
	stage         *stagedVolume
	target        VolumeMountTarget
	effectivePath string
}

func (v *volumeState) mountVolumes(specs []VolumeSpec, expectEntrypointRestart bool) error {
	cleanSpecs, err := validateVolumeSpecs(specs)
	if err != nil {
		return err
	}
	budget := v.env.mountBudget
	if budget <= 0 {
		budget = defaultMountBudget
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	devices, err := v.discoverDevices(ctx, cleanSpecs)
	if err != nil {
		return err
	}
	rawMI, err := os.ReadFile(v.env.mountInfoPath)
	if err != nil {
		return fmt.Errorf("read mountinfo: %w", err)
	}
	entries := parseMountInfo(rawMI)

	guestRoot, err := os.OpenRoot(v.env.guestRoot)
	if err != nil {
		return fmt.Errorf("open guest root: %w", err)
	}
	defer guestRoot.Close()

	var (
		rollbackMounts []string
		staged         []*stagedVolume
		pending        []pendingTarget
		seenCanonical  = make(map[string]struct{})
		opened         = make(map[string]*volumeHandle)
	)
	rollback := func() { v.rollbackVolumeMounts(staged, opened, rollbackMounts) }

	// Phase 1: check already-mounted targets and stage Tier-1 ext4 mounts for
	// volumes with pending targets.
	for _, vol := range cleanSpecs {
		devPath := devices[vol.FSUUID]
		volPending, firstMounted, err := v.classifyVolumeTargets(guestRoot, entries, vol, devPath, seenCanonical)
		if err != nil {
			rollback()
			return err
		}
		if len(volPending) == 0 {
			if err := v.trackExistingVolume(vol, devPath, firstMounted, opened); err != nil {
				rollback()
				return err
			}
			continue
		}
		st, err := v.stageTier1Volume(ctx, entries, vol, devPath, &rollbackMounts)
		if err != nil {
			rollback()
			return err
		}
		staged = append(staged, st)
		for i := range volPending {
			volPending[i].stage = st
		}
		pending = append(pending, volPending...)
	}

	// Phase 2: attach all pending Tier-2 targets globally sorted shallowest-first
	// so a parent volume cannot shadow a child volume mounted on a nested path.
	slices.SortStableFunc(pending, func(a, b pendingTarget) int {
		return strings.Count(a.effectivePath, "/") - strings.Count(b.effectivePath, "/")
	})
	for _, pt := range pending {
		if err := ctx.Err(); err != nil {
			rollback()
			return fmt.Errorf("mount_volumes deadline exceeded: %w", err)
		}
		attachedHost, err := v.attachTier2(guestRoot, pt.stage.volRoot, pt.target, expectEntrypointRestart, entries, seenCanonical)
		if err != nil {
			rollback()
			return fmt.Errorf("attach volume %s to %s: %w", pt.stage.vol.FSUUID, pt.target.MountPath, err)
		}
		rollbackMounts = append(rollbackMounts, attachedHost)
	}

	// Phase 3: retain each superblock fd and detach Tier-1 staging mounts.
	if err := v.detachStagedVolumes(staged, rollbackMounts, opened); err != nil {
		rollback()
		return err
	}
	if err := v.maybeSignalColdBootBarrier(); err != nil {
		rollback()
		return err
	}
	v.commitOpenedVolumes(opened)
	return nil
}

func (v *volumeState) rollbackVolumeMounts(staged []*stagedVolume, opened map[string]*volumeHandle, rollbackMounts []string) {
	for _, st := range staged {
		if st.volRoot != nil {
			_ = st.volRoot.Close()
			st.volRoot = nil
		}
	}
	for _, h := range opened {
		_ = v.env.closeFD(h.fd)
	}
	for i := len(rollbackMounts) - 1; i >= 0; i-- {
		if rollbackMounts[i] == "" {
			continue
		}
		if err := v.env.unmount(rollbackMounts[i], 0); errors.Is(err, unix.EBUSY) {
			_ = v.env.unmount(rollbackMounts[i], unix.MNT_DETACH)
		}
	}
}

func (v *volumeState) commitOpenedVolumes(opened map[string]*volumeHandle) {
	v.mu.Lock()
	for id, h := range opened {
		if prev, ok := v.fds[id]; ok {
			h.frozen = prev.frozen
			_ = v.env.closeFD(prev.fd)
		}
		v.fds[id] = h
	}
	v.mu.Unlock()
}

func (v *volumeState) classifyVolumeTargets(
	guestRoot *os.Root,
	entries []mountInfoEntry,
	vol VolumeSpec,
	devPath string,
	seenCanonical map[string]struct{},
) ([]pendingTarget, string, error) {
	var (
		pending      []pendingTarget
		firstMounted string
	)
	for _, target := range vol.Mounts {
		canonical, resolved := v.resolveExistingMountPath(guestRoot, target.MountPath)
		if resolved && targetMounted(entries, devPath, canonical, vol.ReadOnly, target) {
			if _, dup := seenCanonical[canonical]; dup {
				return nil, "", fmt.Errorf("duplicate canonical mountPath %q", canonical)
			}
			seenCanonical[canonical] = struct{}{}
			if firstMounted == "" {
				firstMounted = canonical
			}
			continue
		}
		if resolved && hasConflictingVolumeMount(entries, canonical) {
			return nil, "", fmt.Errorf("mountPath %s already mounted with conflicting volume configuration", canonical)
		}
		effective := canonical
		if !resolved {
			effective = v.projectCanonicalMountPath(guestRoot, target.MountPath)
		}
		pending = append(pending, pendingTarget{target: target, effectivePath: effective})
	}
	return pending, firstMounted, nil
}

// projectCanonicalMountPath resolves the deepest existing ancestor of a not-yet-created
// mountPath so Phase 2 global shallowest-first sorting reflects symlinked parent depths.
func (v *volumeState) projectCanonicalMountPath(guestRoot *os.Root, mountPath string) string {
	parts := strings.Split(strings.TrimPrefix(mountPath, "/"), "/")
	for i := len(parts) - 1; i >= 1; i-- {
		ancestor := "/" + strings.Join(parts[:i], "/")
		if canonicalParent, ok := v.resolveExistingMountPath(guestRoot, ancestor); ok {
			return filepath.Join(canonicalParent, strings.Join(parts[i:], "/"))
		}
	}
	return mountPath
}

func (v *volumeState) resolveFDCanonical(fd int) (string, string, error) {
	canonicalHost, err := v.env.readFDPath(fd)
	if err != nil {
		return "", "", err
	}
	canonicalGuest, err := canonicalPathUnderRoot(v.env.guestRoot, canonicalHost)
	if err != nil {
		return "", "", err
	}
	return canonicalHost, canonicalGuest, nil
}

func (v *volumeState) resolveExistingMountPath(guestRoot *os.Root, mountPath string) (string, bool) {
	f, err := guestRoot.Open(strings.TrimPrefix(mountPath, "/"))
	if err != nil {
		return "", false
	}
	_, canonicalGuest, err := v.resolveFDCanonical(int(f.Fd()))
	_ = f.Close()
	if err != nil {
		return "", false
	}
	return canonicalGuest, true
}

func (v *volumeState) trackExistingVolume(vol VolumeSpec, devPath, canonicalMount string, opened map[string]*volumeHandle) error {
	v.mu.Lock()
	_, exists := v.fds[vol.FSUUID]
	v.mu.Unlock()
	if exists {
		return nil
	}
	if err := validateGuestMountPath(canonicalMount); err != nil {
		return fmt.Errorf("reopen existing volume %s: %w", vol.FSUUID, err)
	}
	fd, err := v.env.openDirFD(hostPathUnderRoot(v.env.guestRoot, canonicalMount))
	if err != nil {
		return fmt.Errorf("reopen existing volume %s: %w", vol.FSUUID, err)
	}
	opened[vol.FSUUID] = &volumeHandle{fd: fd, devPath: devPath, readOnly: vol.ReadOnly, fromTier2: true}
	return nil
}

func (v *volumeState) stageTier1Volume(ctx context.Context, entries []mountInfoEntry, vol VolumeSpec, devPath string, rollbackMounts *[]string) (*stagedVolume, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mount_volumes deadline exceeded before %s: %w", vol.FSUUID, err)
	}
	stagingDir := filepath.Join(v.env.stagingBase, vol.FSUUID)
	if err := ensureStagingDir(v.env.stagingBase, stagingDir); err != nil {
		return nil, fmt.Errorf("prepare staging dir for %s: %w", vol.FSUUID, err)
	}
	// Never run e2fsck on an ext4 block device that already has active mounts.
	if !vol.ReadOnly && vol.NeedsRecovery && !deviceMounted(entries, devPath) {
		if err := runE2fsck(ctx, v.env.e2fsckPaths, devPath); err != nil {
			return nil, fmt.Errorf("recover volume %s (%s): %w", vol.FSUUID, devPath, err)
		}
	}
	flags := uintptr(unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOATIME | unix.MS_NODIRATIME)
	data := "commit=30"
	if vol.ReadOnly {
		flags |= unix.MS_RDONLY
		data = "noload"
	}
	if err := v.env.mount(devPath, stagingDir, ext4FSType, flags, data); err != nil {
		return nil, fmt.Errorf("mount tier-1 %s onto %s: %w", devPath, stagingDir, err)
	}
	stagingIdx := len(*rollbackMounts)
	*rollbackMounts = append(*rollbackMounts, stagingDir)

	volRoot, err := os.OpenRoot(stagingDir)
	if err != nil {
		return nil, fmt.Errorf("open staging root %s: %w", stagingDir, err)
	}
	return &stagedVolume{
		vol:        vol,
		devPath:    devPath,
		stagingDir: stagingDir,
		stagingIdx: stagingIdx,
		volRoot:    volRoot,
	}, nil
}

func (v *volumeState) detachStagedVolumes(staged []*stagedVolume, rollbackMounts []string, opened map[string]*volumeHandle) error {
	for _, st := range staged {
		sbFD, err := v.env.openDirFD(st.stagingDir)
		if err != nil {
			return fmt.Errorf("retain superblock fd for %s: %w", st.vol.FSUUID, err)
		}
		if err := st.volRoot.Close(); err != nil {
			_ = v.env.closeFD(sbFD)
			return fmt.Errorf("close staging root %s: %w", st.stagingDir, err)
		}
		st.volRoot = nil
		if err := v.env.unmount(st.stagingDir, unix.MNT_DETACH); err != nil {
			_ = v.env.closeFD(sbFD)
			return fmt.Errorf("detach tier-1 staging %s: %w", st.stagingDir, err)
		}
		rollbackMounts[st.stagingIdx] = ""
		_ = os.Remove(st.stagingDir)
		opened[st.vol.FSUUID] = &volumeHandle{fd: sbFD, devPath: st.devPath, readOnly: st.vol.ReadOnly}
	}
	return nil
}

func (v *volumeState) attachTier2(
	guestRoot, volRoot *os.Root,
	target VolumeMountTarget,
	expectRestart bool,
	entries []mountInfoEntry,
	seenCanonical map[string]struct{},
) (string, error) {
	openSub := "."
	if target.SubPath != "" {
		if !target.ReadOnly {
			if err := volRoot.MkdirAll(target.SubPath, 0o755); err != nil {
				return "", fmt.Errorf("create subPath %s: %w", target.SubPath, err)
			}
		}
		openSub = target.SubPath
	}
	srcFile, err := volRoot.Open(openSub)
	if err != nil {
		return "", fmt.Errorf("open subPath %q: %w", target.SubPath, err)
	}
	defer srcFile.Close()
	if info, err := srcFile.Stat(); err != nil || !info.IsDir() {
		return "", fmt.Errorf("subPath %q is not a directory", target.SubPath)
	}

	relTarget := strings.TrimPrefix(target.MountPath, "/")
	dstFile, canonicalHost, canonicalGuest, err := v.openOrCreateMountTarget(guestRoot, target.MountPath, relTarget)
	if err != nil {
		return "", err
	}
	defer dstFile.Close()
	if _, dup := seenCanonical[canonicalGuest]; dup {
		return "", fmt.Errorf("duplicate canonical mountPath %q", canonicalGuest)
	}
	if hasConflictingVolumeMount(entries, canonicalGuest) {
		return "", fmt.Errorf("mountPath %s already mounted with conflicting volume configuration", canonicalGuest)
	}
	if child, ok := findMountedVolumeDescendant(entries, seenCanonical, canonicalGuest); ok {
		return "", fmt.Errorf("mountPath %s would shadow existing mounted volume at %s", canonicalGuest, child)
	}
	if err := checkMountPathCollisions(v.env.procRoot, canonicalGuest, v.env.selfPID, expectRestart); err != nil {
		return "", err
	}

	if err := v.attachMountFD(int(srcFile.Fd()), guestRoot, relTarget, int(dstFile.Fd()), canonicalHost, target.ReadOnly); err != nil {
		return "", err
	}
	seenCanonical[canonicalGuest] = struct{}{}
	return canonicalHost, nil
}

func findMountedVolumeDescendant(entries []mountInfoEntry, seenCanonical map[string]struct{}, canonicalGuest string) (string, bool) {
	prefix := canonicalGuest + "/"
	for _, e := range entries {
		if isTier2VolumeMount(e) && strings.HasPrefix(e.mountPoint, prefix) {
			return e.mountPoint, true
		}
	}
	for mounted := range seenCanonical {
		if strings.HasPrefix(mounted, prefix) {
			return mounted, true
		}
	}
	return "", false
}

func (v *volumeState) ensureMountTargetDirs(guestRoot *os.Root, mountPath, relTarget string) error {
	parts := strings.Split(relTarget, "/")
	cur := ""
	for i, part := range parts {
		if i == 0 {
			cur = part
		} else {
			cur += "/" + part
		}
		info, err := guestRoot.Stat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if linfo, lerr := guestRoot.Lstat(cur); lerr == nil && linfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("mountpoint %s traverses dangling symlink %s", mountPath, "/"+cur)
			} else if lerr != nil && !errors.Is(lerr, os.ErrNotExist) {
				return fmt.Errorf("lstat mountpoint %s: %w", mountPath, lerr)
			}
			// Verify both the deepest existing ancestor and the projected target
			// path before MkdirAll so an in-root symlink (e.g. /foo -> /opt with
			// /foo/opensandbox/sub) cannot create directories under a reserved prefix.
			if i > 0 {
				if err := v.verifyAncestorSafety(guestRoot, strings.Join(parts[:i], "/"), parts[i:], mountPath); err != nil {
					return err
				}
			}
			if mkErr := guestRoot.MkdirAll(relTarget, 0o755); mkErr != nil {
				return fmt.Errorf("create mountpoint %s: %w", mountPath, mkErr)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("stat mountpoint %s: %w", mountPath, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("mountpoint %s is not a directory", mountPath)
		}
	}
	return nil
}

func (v *volumeState) openOrCreateMountTarget(guestRoot *os.Root, mountPath, relTarget string) (*os.File, string, string, error) {
	if err := v.ensureMountTargetDirs(guestRoot, mountPath, relTarget); err != nil {
		return nil, "", "", err
	}
	dstFile, err := guestRoot.Open(relTarget)
	if err != nil {
		return nil, "", "", fmt.Errorf("open mountpoint %s: %w", mountPath, err)
	}
	if info, err := dstFile.Stat(); err != nil || !info.IsDir() {
		_ = dstFile.Close()
		return nil, "", "", fmt.Errorf("mountpoint %s is not a directory", mountPath)
	}
	canonicalHost, canonicalGuest, err := v.resolveFDCanonical(int(dstFile.Fd()))
	if err != nil {
		_ = dstFile.Close()
		return nil, "", "", fmt.Errorf("resolve canonical path for %s: %w", mountPath, err)
	}
	if err := validateGuestMountPath(canonicalGuest); err != nil {
		_ = dstFile.Close()
		return nil, "", "", fmt.Errorf("resolved mountpoint %s rejected: %w", canonicalGuest, err)
	}
	return dstFile, canonicalHost, canonicalGuest, nil
}

func (v *volumeState) verifyAncestorSafety(guestRoot *os.Root, relDir string, remaining []string, mountPath string) error {
	f, err := guestRoot.Open(relDir)
	if err != nil {
		return fmt.Errorf("open mountpoint parent %s: %w", mountPath, err)
	}
	_, canonicalParent, err := v.resolveFDCanonical(int(f.Fd()))
	_ = f.Close()
	if err != nil {
		return fmt.Errorf("resolve mountpoint parent %s: %w", mountPath, err)
	}
	if isUnderReservedPrefix(canonicalParent) {
		return fmt.Errorf("resolved mountpoint parent %s falls under reserved guest path", canonicalParent)
	}
	projected := filepath.Join(canonicalParent, strings.Join(remaining, "/"))
	if err := validateGuestMountPath(projected); err != nil {
		return fmt.Errorf("projected mountpoint %s rejected: %w", projected, err)
	}
	return nil
}

func (v *volumeState) attachMountFD(srcFD int, guestRoot *os.Root, relTarget string, dstFD int, canonicalHost string, readOnly bool) error {
	err := v.attachAtomic(srcFD, dstFD, readOnly)
	if err == nil || (!errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EOPNOTSUPP)) {
		return err
	}
	// Fallback for kernels without open_tree/mount_setattr: bind then reopen
	// relTarget through guestRoot so MS_REMOUNT targets the newly stacked mount.
	srcPath := "/proc/self/fd/" + strconv.Itoa(srcFD)
	dstPath := "/proc/self/fd/" + strconv.Itoa(dstFD)
	if err := v.env.mount(srcPath, dstPath, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind mount: %w", err)
	}
	reopened, err := guestRoot.Open(relTarget)
	if err != nil {
		_ = v.env.unmount(canonicalHost, unix.MNT_DETACH)
		return fmt.Errorf("reopen bind target: %w", err)
	}
	defer reopened.Close()
	remountFlags := uintptr(unix.MS_BIND | unix.MS_REMOUNT | unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOATIME | unix.MS_NODIRATIME)
	if readOnly {
		remountFlags |= unix.MS_RDONLY
	}
	if err := v.env.mount("", "/proc/self/fd/"+strconv.Itoa(int(reopened.Fd())), "", remountFlags, ""); err != nil {
		_ = v.env.unmount(canonicalHost, unix.MNT_DETACH)
		return fmt.Errorf("remount bind target: %w", err)
	}
	return nil
}

func (v *volumeState) attachAtomic(srcFD, dstFD int, readOnly bool) error {
	treeFD, err := v.env.openTree(srcFD, "", unix.OPEN_TREE_CLONE|unix.AT_EMPTY_PATH|unix.OPEN_TREE_CLOEXEC)
	if err != nil {
		return fmt.Errorf("open_tree: %w", err)
	}
	defer func() { _ = v.env.closeFD(treeFD) }()

	attr := &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV}
	if readOnly {
		attr.Attr_set |= unix.MOUNT_ATTR_RDONLY
	}
	if err := v.env.setAttr(treeFD, "", unix.AT_EMPTY_PATH, attr); err != nil {
		return fmt.Errorf("mount_setattr: %w", err)
	}
	if err := v.env.moveMount(treeFD, "", dstFD, "", unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); err != nil {
		return fmt.Errorf("move_mount: %w", err)
	}
	return nil
}

func (v *volumeState) maybeSignalColdBootBarrier() error {
	raw, err := os.ReadFile(v.env.cmdlinePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read cmdline: %w", err)
	}
	if !slices.Contains(strings.Fields(string(raw)), bootVolInitFlag) {
		return nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(v.env.bootReadyPath), ".fsb-boot-mounts.ready.*")
	if err != nil {
		return fmt.Errorf("create cold-boot barrier: %w", err)
	}
	tmpPath := tmp.Name()
	if err := errors.Join(tmp.Chmod(0o600), tmp.Close()); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("prepare cold-boot barrier: %w", err)
	}
	if err := os.Rename(tmpPath, v.env.bootReadyPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("publish cold-boot barrier: %w", err)
	}
	return nil
}

func ensureStagingDir(baseDir, stagingDir string) error {
	if parent := filepath.Dir(baseDir); parent != "/" && parent != "." {
		if info, err := os.Lstat(parent); errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(parent, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
				return err
			}
		} else if err != nil {
			return err
		} else if !info.IsDir() {
			return fmt.Errorf("staging parent %s is not a directory", parent)
		}
	}
	for _, dir := range []string{baseDir, stagingDir} {
		if info, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
				return err
			}
		} else if err != nil {
			return err
		} else if !info.IsDir() {
			return fmt.Errorf("staging path %s is not a directory", dir)
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			return err
		}
	}
	return nil
}

func runE2fsck(ctx context.Context, candidates []string, devPath string) error {
	var bin string
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			bin = c
			break
		}
	}
	if bin == "" {
		return nil // Minimal images without e2fsck fall back to kernel JBD2 journal replay.
	}
	out, err := exec.CommandContext(ctx, bin, "-fp", devPath).CombinedOutput()
	if err == nil {
		return nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && (exitErr.ExitCode() == 1 || exitErr.ExitCode() == 2) {
		return nil
	}
	return fmt.Errorf("e2fsck -fp %s failed: %w (%s)", devPath, err, strings.TrimSpace(string(out)))
}
