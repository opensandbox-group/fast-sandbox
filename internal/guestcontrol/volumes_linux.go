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
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

const (
	volumeStagingBase                = "/.fast/volumes"
	defaultDevDir                    = "/dev"
	bootMountsReadyPath              = "/run/fsb-boot-mounts.ready"
	bootVolInitFlag                  = "fsb.vol_init=1"
	ext4FSType                       = "ext4"
	defaultVolumeFreezeLease         = 15 * time.Second
	defaultMountBudget               = mountVolumesRequestDeadline - 2*time.Second
	defaultThawRetryInterval         = 500 * time.Millisecond
	defaultUnmountBusyRetryTimeout   = 250 * time.Millisecond
	defaultUnmountBusyRetryInterval  = 10 * time.Millisecond
	maxUnmountBusyRetryInterval      = 80 * time.Millisecond
	maxBusyMountDiagnostics          = 8
	maxBusyMountDiagnosticEntryBytes = 256
	maxBusyMountDiagnosticTotalBytes = 2048
	defaultBusyDiagScanTimeout       = 100 * time.Millisecond
	defaultBusyDiagScanSteps         = 4096
	pciRescanTimeout                 = 3 * time.Second
	pciRescanInterval                = 25 * time.Millisecond
	maxE2fsckOutputBytes             = 4096
)

type volumeEnv struct {
	guestRoot, stagingBase, procRoot, cmdlinePath, bootReadyPath string
	pciRescanPath, sysBlockDir, devDir, mountInfoPath            string
	e2fsckPaths                                                  []string
	selfPID                                                      int
	pollTimeout, pollInterval, mountBudget, thawRetryInterval    time.Duration
	unmountBusyRetryTimeout, unmountBusyRetryInterval            time.Duration
	busyDiagScanTimeout                                          time.Duration
	busyDiagScanSteps                                            int

	mount         func(src, target, fstype string, flags uintptr, data string) error
	unmount       func(target string, flags int) error
	openTree      func(dfd int, path string, flags uint) (int, error)
	setAttr       func(dirfd int, path string, flags uint, attr *unix.MountAttr) error
	moveMount     func(fromFD int, fromPath string, toFD int, toPath string, flags int) error
	mknod         func(path string, mode uint32, dev int) error
	openDirFD     func(dir string) (int, error)
	closeFD       func(fd int) error
	syncFS        func(fd int) error
	ioctlInt      func(fd int, req uint, val int) error
	readFDPath    func(fd int) (string, error)
	readMountUUID func(fd int) (string, error)
	devMajorMinor func(devPath string) (string, bool)
	fdMajorMinor  func(fd int) (string, error)
}

func defaultVolumeEnv() volumeEnv {
	return volumeEnv{
		guestRoot:                "/",
		stagingBase:              volumeStagingBase,
		procRoot:                 "/proc",
		cmdlinePath:              "/proc/cmdline",
		bootReadyPath:            bootMountsReadyPath,
		pciRescanPath:            "/sys/bus/pci/rescan",
		sysBlockDir:              "/sys/block",
		devDir:                   defaultDevDir,
		mountInfoPath:            "/proc/self/mountinfo",
		e2fsckPaths:              []string{"/sbin/e2fsck", "/usr/sbin/e2fsck"},
		selfPID:                  os.Getpid(),
		pollTimeout:              pciRescanTimeout,
		pollInterval:             pciRescanInterval,
		mountBudget:              defaultMountBudget,
		thawRetryInterval:        defaultThawRetryInterval,
		unmountBusyRetryTimeout:  defaultUnmountBusyRetryTimeout,
		unmountBusyRetryInterval: defaultUnmountBusyRetryInterval,
		busyDiagScanTimeout:      defaultBusyDiagScanTimeout,
		busyDiagScanSteps:        defaultBusyDiagScanSteps,
		mount:                    unix.Mount,
		unmount:                  unix.Unmount,
		openTree:                 unix.OpenTree,
		setAttr:                  unix.MountSetattr,
		moveMount:                unix.MoveMount,
		mknod:                    unix.Mknod,
		openDirFD:                func(dir string) (int, error) { return unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0) },
		closeFD:                  unix.Close,
		syncFS:                   unix.Syncfs,
		ioctlInt:                 unix.IoctlSetInt,
		readFDPath:               func(fd int) (string, error) { return os.Readlink("/proc/self/fd/" + strconv.Itoa(fd)) },
		readMountUUID:            readMountedFSUUID,
		devMajorMinor:            blockDevMajorMinor,
		fdMajorMinor:             fdDevMajorMinor,
	}
}

type volumeHandle struct {
	fd           int
	devPath      string
	fsUUID       string
	readOnly     bool
	frozen       bool
	fromTier2    bool
	busyDetached bool
}

type volumeState struct {
	opMu        sync.Mutex
	mu          sync.Mutex
	env         volumeEnv
	fds         map[string]*volumeHandle
	closed      bool
	freezeGen   uint64
	freezeOwner string
	freezeTimer *time.Timer
	frozen      atomic.Bool
}

func newVolumeState() *volumeState {
	return &volumeState{env: defaultVolumeEnv(), fds: make(map[string]*volumeHandle)}
}

func (v *volumeState) hasFrozenVolumes() bool {
	return v != nil && v.frozen.Load()
}

func (v *volumeState) close() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed = true
	v.cancelFreezeTimerLocked()
	v.freezeOwner = ""
	for k, h := range v.fds {
		_ = v.env.closeFD(h.fd)
		delete(v.fds, k)
	}
	v.frozen.Store(false)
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
	v.opMu.Lock()
	defer v.opMu.Unlock()
	v.mu.Lock()
	closed := v.closed
	v.mu.Unlock()
	if closed {
		return errors.New("guest control service closed")
	}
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
	defer v.mu.Unlock()
	if v.closed {
		for _, h := range opened {
			_ = v.env.closeFD(h.fd)
		}
		return
	}
	for id, h := range opened {
		devBase := filepath.Base(h.devPath)
		for k, prev := range v.fds {
			if k == id || filepath.Base(prev.devPath) == devBase {
				h.frozen = h.frozen || prev.frozen
				h.busyDetached = h.busyDetached || prev.busyDetached
				_ = v.env.closeFD(prev.fd)
				delete(v.fds, k)
			}
		}
		v.fds[id] = h
	}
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
		f, canonical, resolved := v.openExistingMountPath(guestRoot, target.MountPath)
		if resolved {
			matched := v.targetMounted(entries, int(f.Fd()), devPath, canonical, vol.FSUUID, vol.ReadOnly, target)
			_ = f.Close()
			if matched {
				if _, dup := seenCanonical[canonical]; dup {
					return nil, "", fmt.Errorf("duplicate canonical mountPath %q", canonical)
				}
				seenCanonical[canonical] = struct{}{}
				if firstMounted == "" {
					firstMounted = canonical
				}
				continue
			}
			if hasConflictingVolumeMount(entries, canonical) {
				return nil, "", fmt.Errorf("mountPath %s already mounted with conflicting volume configuration", canonical)
			}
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

// openRootDir opens a directory relative to an os.Root with O_DIRECTORY so
// FIFOs or other blocking special files fail immediately with ENOTDIR instead
// of blocking openat in the kernel while holding volumeState.opMu.
func openRootDir(root *os.Root, rel string) (*os.File, error) {
	return root.OpenFile(rel, os.O_RDONLY|unix.O_DIRECTORY, 0)
}

func (v *volumeState) openExistingMountPath(guestRoot *os.Root, mountPath string) (*os.File, string, bool) {
	f, err := openRootDir(guestRoot, strings.TrimPrefix(mountPath, "/"))
	if err != nil {
		return nil, "", false
	}
	_, canonicalGuest, err := v.resolveFDCanonical(int(f.Fd()))
	if err != nil {
		_ = f.Close()
		return nil, "", false
	}
	return f, canonicalGuest, true
}

func (v *volumeState) resolveExistingMountPath(guestRoot *os.Root, mountPath string) (string, bool) {
	f, canonicalGuest, ok := v.openExistingMountPath(guestRoot, mountPath)
	if !ok {
		return "", false
	}
	_ = f.Close()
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
	opened[vol.FSUUID] = &volumeHandle{fd: fd, devPath: devPath, fsUUID: vol.FSUUID, readOnly: vol.ReadOnly, fromTier2: true}
	return nil
}

func (v *volumeState) stageTier1Volume(ctx context.Context, entries []mountInfoEntry, vol VolumeSpec, devPath string, rollbackMounts *[]string) (*stagedVolume, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mount_volumes deadline exceeded before %s: %w", vol.FSUUID, err)
	}
	stagingDir := filepath.Join(v.env.stagingBase, vol.FSUUID)
	guestStaging := filepath.Join(volumeStagingBase, vol.FSUUID)
	for _, e := range entries {
		if e.mountPoint == guestStaging {
			if err := v.env.unmount(stagingDir, unix.MNT_DETACH); err != nil && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOENT) {
				return nil, fmt.Errorf("detach stale staging mount %s: %w", stagingDir, err)
			}
		}
	}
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
	// Isolate the Tier-1 mount so MS_SHARED rootfs propagation cannot mirror
	// nested Tier-2 child mounts onto stagingDir and unmount them during Phase 3.
	if err := v.env.mount("", stagingDir, "", unix.MS_PRIVATE, ""); err != nil {
		return nil, fmt.Errorf("isolate tier-1 staging %s: %w", stagingDir, err)
	}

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
		opened[st.vol.FSUUID] = &volumeHandle{fd: sbFD, devPath: st.devPath, fsUUID: st.vol.FSUUID, readOnly: st.vol.ReadOnly}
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
	srcFile, err := openVolumeSubPath(volRoot, target.SubPath, target.ReadOnly)
	if err != nil {
		return "", err
	}
	defer srcFile.Close()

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

// openVolumeSubPath resolves target.SubPath inside a staged volume root while
// rejecting any in-volume symlink (preventing intra-volume subPath escapes,
// dangling-symlink directory creation, and mountinfo root mismatch on retry).
func openVolumeSubPath(volRoot *os.Root, subPath string, readOnly bool) (*os.File, error) {
	if subPath == "" {
		f, err := openRootDir(volRoot, ".")
		if err != nil {
			return nil, fmt.Errorf("open volume root: %w", err)
		}
		return f, nil
	}
	parts := strings.Split(subPath, "/")
	cur := ""
	for i, part := range parts {
		if i == 0 {
			cur = part
		} else {
			cur += "/" + part
		}
		info, err := volRoot.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if readOnly {
				return nil, fmt.Errorf("open subPath %q: %w", subPath, err)
			}
			if mkErr := volRoot.Mkdir(cur, 0o755); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
				return nil, fmt.Errorf("create subPath %s: %w", subPath, mkErr)
			}
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("stat subPath %q: %w", subPath, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("subPath %q must not traverse symlink %q", subPath, cur)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("subPath %q is not a directory", subPath)
		}
	}
	f, err := openRootDir(volRoot, subPath)
	if err != nil {
		return nil, fmt.Errorf("open subPath %q: %w", subPath, err)
	}
	return f, nil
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
	dstFile, err := openRootDir(guestRoot, relTarget)
	if err != nil {
		return nil, "", "", fmt.Errorf("open mountpoint %s: %w", mountPath, err)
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
	f, err := openRootDir(guestRoot, relDir)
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
	reopened, err := openRootDir(guestRoot, relTarget)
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
		fd, openErr := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if openErr != nil {
			return openErr
		}
		chmodErr := unix.Fchmod(fd, 0o700)
		_ = unix.Close(fd)
		if chmodErr != nil {
			return chmodErr
		}
	}
	return nil
}

type cappedBuffer struct {
	buf       []byte
	limit     int
	truncated bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if rem := b.limit - len(b.buf); rem > 0 {
		if len(p) > rem {
			b.buf = append(b.buf, p[:rem]...)
			b.truncated = true
		} else {
			b.buf = append(b.buf, p...)
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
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
	cmd := exec.CommandContext(ctx, bin, "-fp", devPath)
	out := cappedBuffer{limit: maxE2fsckOutputBytes}
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	if err == nil {
		return nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() >= 0 && exitErr.ExitCode()&^3 == 0 {
		return nil
	}
	msg := strings.TrimSpace(string(out.buf))
	if out.truncated {
		msg += "...(truncated)"
	}
	return fmt.Errorf("e2fsck -fp %s failed: %w (%s)", devPath, err, msg)
}
