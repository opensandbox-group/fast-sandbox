//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type volHarness struct {
	mu      sync.Mutex
	service *Service
	env     *volumeEnv

	mounts   []string
	unmounts []string
	attaches []string
	openFDs  map[int]string
	nextFD   int
	syncs    []int
	freezes  []int
	thaws    []int
	mknods   []string
}

func newVolHarness(t *testing.T) *volHarness {
	t.Helper()
	base := t.TempDir()
	h := &volHarness{openFDs: make(map[int]string), nextFD: 100}
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	guestRoot := filepath.Join(base, "guest")
	procRoot := filepath.Join(base, "proc")
	sysBlock := filepath.Join(base, "sys/block")
	devDir := filepath.Join(base, "dev")
	runDir := filepath.Join(base, "run")
	for _, d := range []string{guestRoot, procRoot, sysBlock, devDir, runDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmdline := filepath.Join(procRoot, "cmdline")
	mountInfo := filepath.Join(procRoot, "mountinfo")
	rescan := filepath.Join(base, "rescan")
	for p, content := range map[string]string{cmdline: "root=/dev/vda rw\n", mountInfo: "", rescan: ""} {
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := defaultVolumeEnv()
	env.guestRoot = guestRoot
	env.stagingBase = filepath.Join(guestRoot, ".fast/volumes")
	env.procRoot = procRoot
	env.cmdlinePath = cmdline
	env.bootReadyPath = filepath.Join(runDir, "fsb-boot-mounts.ready")
	env.pciRescanPath = rescan
	env.sysBlockDir = sysBlock
	env.devDir = devDir
	env.mountInfoPath = mountInfo
	env.e2fsckPaths = nil
	env.selfPID = 99999
	env.pollTimeout = 60 * time.Millisecond
	env.pollInterval = 5 * time.Millisecond
	env.unmountBusyRetryTimeout = 0
	env.mount = func(src, target, fstype string, flags uintptr, data string) error {
		h.mu.Lock()
		h.mounts = append(h.mounts, fmt.Sprintf("%s:%s:%x:%s", fstype, target, flags, data))
		h.mu.Unlock()
		return nil
	}
	env.unmount = func(target string, flags int) error {
		h.mu.Lock()
		h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
		h.mu.Unlock()
		return nil
	}
	env.openTree = func(dfd int, _ string, flags uint) (int, error) {
		if flags != unix.OPEN_TREE_CLONE|unix.AT_EMPTY_PATH|unix.OPEN_TREE_CLOEXEC {
			return -1, fmt.Errorf("unexpected open_tree flags %#x", flags)
		}
		return 500 + dfd, nil
	}
	env.setAttr = func(_ int, _ string, flags uint, attr *unix.MountAttr) error {
		if flags != unix.AT_EMPTY_PATH {
			return fmt.Errorf("unexpected mount_setattr flags %#x", flags)
		}
		h.mu.Lock()
		h.attaches = append(h.attaches, fmt.Sprintf("attr:%#x", attr.Attr_set))
		h.mu.Unlock()
		return nil
	}
	env.moveMount = func(_ int, _ string, dstFD int, _ string, flags int) error {
		if flags != unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH {
			return fmt.Errorf("unexpected move_mount flags %#x", flags)
		}
		dst, _ := os.Readlink("/proc/self/fd/" + strconv.Itoa(dstFD))
		h.mu.Lock()
		h.attaches = append(h.attaches, "move:"+dst)
		h.mu.Unlock()
		return nil
	}
	env.mknod = func(path string, mode uint32, dev int) error {
		h.mu.Lock()
		h.mknods = append(h.mknods, fmt.Sprintf("%s:%#o:%d", filepath.Base(path), mode, dev))
		h.mu.Unlock()
		return nil
	}
	env.openDirFD = func(dir string) (int, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		fd := h.nextFD
		h.nextFD++
		h.openFDs[fd] = dir
		return fd, nil
	}
	env.closeFD = func(fd int) error {
		h.mu.Lock()
		delete(h.openFDs, fd)
		h.mu.Unlock()
		return nil
	}
	env.syncFS = func(fd int) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if _, ok := h.openFDs[fd]; !ok {
			return fmt.Errorf("syncFS on closed fd %d", fd)
		}
		h.syncs = append(h.syncs, fd)
		return nil
	}
	env.ioctlInt = func(fd int, req uint, _ int) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if _, ok := h.openFDs[fd]; !ok {
			return fmt.Errorf("ioctl %#x on closed fd %d", req, fd)
		}
		if req == fsFreeze {
			h.freezes = append(h.freezes, fd)
		} else if req == fsThaw {
			h.thaws = append(h.thaws, fd)
		}
		return nil
	}
	env.readMountUUID = func(int) (string, error) { return "", unix.ENOTTY }
	env.fdMajorMinor = func(fd int) (string, error) {
		h.mu.Lock()
		dir, ok := h.openFDs[fd]
		h.mu.Unlock()
		if !ok {
			return "", unix.EBADF
		}
		raw, err := os.ReadFile(h.env.mountInfoPath)
		if err != nil {
			return "", err
		}
		guestPath := "/" + strings.TrimPrefix(strings.TrimPrefix(dir, h.env.guestRoot), "/")
		entries := parseMountInfo(raw)
		occluded := occludedMountEntries(entries)
		bestLen, bestDev := -1, ""
		for i, e := range entries {
			if occluded[i] {
				continue
			}
			if e.mountPoint == guestPath || isStrictPathPrefix(e.mountPoint, guestPath) {
				if len(e.mountPoint) >= bestLen {
					bestLen = len(e.mountPoint)
					bestDev = e.majorMinor
				}
			}
		}
		if bestDev == "" {
			return "0:0", nil
		}
		return bestDev, nil
	}
	s.volumes.env = env
	h.service = s
	h.env = &s.volumes.env
	t.Cleanup(s.Close)
	return h
}

func (h *volHarness) addDevice(t *testing.T, name string, magic uint16, uuidStr string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(h.env.sysBlockDir, name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.env.sysBlockDir, name, "dev"), []byte("254:16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, ext4SuperblockOffset+ext4SuperblockReadLen)
	binary.LittleEndian.PutUint16(buf[ext4SuperblockOffset+ext4MagicOffset:], magic)
	if uuidStr != "" {
		raw, err := hex.DecodeString(strings.ReplaceAll(uuidStr, "-", ""))
		if err != nil {
			t.Fatal(err)
		}
		copy(buf[ext4SuperblockOffset+ext4UUIDOffset:], raw)
	}
	if err := os.WriteFile(filepath.Join(h.env.devDir, name), buf, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (h *volHarness) callMount(vols []VolumeSpec, expectRestart bool) Response {
	return h.service.Handle(Request{
		Protocol:                Protocol,
		Method:                  methodMountVolumes,
		Epoch:                   h.service.epoch,
		Volumes:                 vols,
		ExpectEntrypointRestart: expectRestart,
	})
}

func (h *volHarness) callQuiesce(action VolumeQuiesceAction, leaseMillis int64) Response {
	return h.callQuiesceOp(action, leaseMillis, "")
}

func (h *volHarness) callQuiesceOp(action VolumeQuiesceAction, leaseMillis int64, operationID string) Response {
	return h.service.Handle(Request{
		Protocol:      Protocol,
		Method:        methodQuiesceVolumes,
		Epoch:         h.service.epoch,
		OperationID:   operationID,
		QuiesceAction: action,
		LeaseMillis:   leaseMillis,
	})
}

func (h *volHarness) mkdir(t *testing.T, rels ...string) {
	t.Helper()
	for _, rel := range rels {
		if err := os.MkdirAll(filepath.Join(h.env.guestRoot, rel), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *volHarness) symlink(t *testing.T, target, linkRel string) {
	t.Helper()
	if err := os.Symlink(target, filepath.Join(h.env.guestRoot, linkRel)); err != nil {
		t.Fatal(err)
	}
}

func (h *volHarness) setMountInfo(t *testing.T, lines ...string) {
	t.Helper()
	if err := os.WriteFile(h.env.mountInfoPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (h *volHarness) setCmdline(t *testing.T, content string) {
	t.Helper()
	if err := os.WriteFile(h.env.cmdlinePath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestMountVolumesFramingDynamicDeadlineAndClient(t *testing.T) {
	const uuid1 = "11111111-2222-5333-8444-555555555555"
	h := newVolHarness(t)
	h.addDevice(t, "vdb", ext4SuperMagic, uuid1)

	// Full Linux execution of a ~10 KiB (>4 KiB, <=16 KiB) mount_volumes frame with 30s deadline.
	before := time.Now()
	var out recordingDeadlineWriter
	if err := h.service.ServeOne(bytes.NewReader(buildLargeMountPayload(t, h.service.epoch, uuid1)), &out); err != nil {
		t.Fatalf("ServeOne 10KiB failed: %v", err)
	}
	if ds := out.snapshotDeadlines(); len(ds) != 1 || ds[0].Sub(before) < 28*time.Second || strings.Contains(out.String(), `"error"`) {
		t.Fatalf("10KiB mount_volumes failed: deadlines=%v resp=%s", ds, out.String())
	}

	// Client round-trip for MountVolumes + QuiesceVolumes over Unix socket handshake.
	client := operationClient(t, h.service)
	caps, err := client.Call(context.Background(), Request{Protocol: Protocol, Method: methodCapabilities})
	if err != nil {
		t.Fatal(err)
	}
	const uuid2 = "11111111-2222-5333-8444-555555555556"
	h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
	if _, err := client.MountVolumes(context.Background(), Request{Protocol: Protocol, Epoch: caps.Epoch}, []VolumeSpec{{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/client"}}}}, false); err != nil {
		t.Fatalf("Client.MountVolumes: %v", err)
	}
	if _, err := client.QuiesceVolumes(context.Background(), Request{Protocol: Protocol, Epoch: caps.Epoch}, VolumeQuiesceFreeze, 5*time.Second); err != nil {
		t.Fatalf("Client.QuiesceVolumes(freeze): %v", err)
	}
	if _, err := client.QuiesceVolumes(context.Background(), Request{Protocol: Protocol, Epoch: caps.Epoch}, VolumeQuiesceThaw, 0); err != nil {
		t.Fatalf("Client.QuiesceVolumes(thaw): %v", err)
	}
	if h.service.generation != 0 || h.service.operationID != "" {
		t.Fatal("volume RPCs mutated rootfs freeze generation")
	}
}

func TestExt4SuperblockParserAndMknodDiscovery(t *testing.T) {
	const want = "01234567-89ab-5cde-8f01-23456789abcd"
	h := newVolHarness(t)
	h.addDevice(t, "vdb", 0x1234, want) // corrupt magic -> skipped
	h.addDevice(t, "vdc", ext4SuperMagic, want)
	shortPath := filepath.Join(h.env.devDir, "vdd")
	if err := os.MkdirAll(filepath.Join(h.env.sysBlockDir, "vdd"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(shortPath, make([]byte, ext4SuperblockOffset+32), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := parseExt4SuperblockUUID(make([]byte, 64)); err == nil {
		t.Fatal("short superblock accepted")
	}
	if _, err := readExt4SuperblockUUID(filepath.Join(h.env.devDir, "vdb")); err == nil {
		t.Fatal("corrupt magic accepted")
	}
	if got, err := readExt4SuperblockUUID(filepath.Join(h.env.devDir, "vdc")); err != nil || got != want {
		t.Fatalf("got %q (%v), want %q", got, err, want)
	}

	// Missing /dev/vde triggers mknod using major:minor from /sys/block/vde/dev.
	if err := os.MkdirAll(filepath.Join(h.env.sysBlockDir, "vde"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.env.sysBlockDir, "vde", "dev"), []byte("254:64\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out := h.callMount([]VolumeSpec{{FSUUID: strings.ToUpper(want), Mounts: []VolumeMountTarget{{MountPath: "/mnt/ok"}}}}, false); out.Error != "" {
		t.Fatalf("mount failed: %s", out.Error)
	}
	wantMknod := fmt.Sprintf("vde:060660:%d", unix.Mkdev(254, 64))
	if !slices.Contains(h.mknods, wantMknod) {
		t.Fatalf("mknods = %v, want %q", h.mknods, wantMknod)
	}

	// Duplicate fsUuid across two block devices must fail closed.
	hDup := newVolHarness(t)
	hDup.addDevice(t, "vdb", ext4SuperMagic, want)
	hDup.addDevice(t, "vdc", ext4SuperMagic, want)
	if out := hDup.callMount([]VolumeSpec{{FSUUID: want, Mounts: []VolumeMountTarget{{MountPath: "/mnt/dup"}}}}, false); !strings.Contains(out.Error, "duplicate ext4 fsUuid") {
		t.Fatalf("expected duplicate uuid error, got %q", out.Error)
	}

	// Failed mknod error is surfaced on timeout.
	hErr := newVolHarness(t)
	if err := os.MkdirAll(filepath.Join(hErr.env.sysBlockDir, "vdb"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hErr.env.sysBlockDir, "vdb", "dev"), []byte("254:16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hErr.env.mknod = func(string, uint32, int) error { return unix.EPERM }
	if out := hErr.callMount([]VolumeSpec{{FSUUID: want, Mounts: []VolumeMountTarget{{MountPath: "/mnt/fail"}}}}, false); !strings.Contains(out.Error, "last block node error") {
		t.Fatalf("expected surfaced mknod error, got %q", out.Error)
	}

	// FIFO and symlink nodes at /dev/vdX must be rejected immediately without blocking.
	hBadDev := newVolHarness(t)
	for _, name := range []string{"vdb", "vdc"} {
		if err := os.MkdirAll(filepath.Join(hBadDev.env.sysBlockDir, name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(hBadDev.env.sysBlockDir, name, "dev"), []byte("254:16\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fifoDev := filepath.Join(hBadDev.env.devDir, "vdb")
	if err := unix.Mkfifo(fifoDev, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/dev/vda", filepath.Join(hBadDev.env.devDir, "vdc")); err != nil {
		t.Fatal(err)
	}
	if _, err := readExt4SuperblockUUID(fifoDev); err == nil {
		t.Fatal("readExt4SuperblockUUID accepted FIFO")
	}
	if out := hBadDev.callMount([]VolumeSpec{{FSUUID: want, Mounts: []VolumeMountTarget{{MountPath: "/mnt/baddev"}}}}, false); !strings.Contains(out.Error, "unexpected node type") {
		t.Fatalf("expected unexpected node type error, got %q", out.Error)
	}
}

func TestMountVolumesNeedsRecoveryE2fsckExitCodes(t *testing.T) {
	const uuid1 = "22222222-2222-5222-8222-222222222222"
	for _, tc := range []struct {
		code     int
		readOnly bool
		wantErr  bool
	}{
		{code: 0}, {code: 1}, {code: 2}, {code: 3},
		{code: 4, wantErr: true}, {code: 8, wantErr: true},
		{code: 8, readOnly: true, wantErr: false}, // ROX skips e2fsck
	} {
		t.Run(fmt.Sprintf("code_%d_ro_%t", tc.code, tc.readOnly), func(t *testing.T) {
			h := newVolHarness(t)
			h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
			script := filepath.Join(t.TempDir(), "e2fsck")
			body := fmt.Sprintf("#!/bin/sh\n[ \"$1\" = \"-fp\" ] || exit 99\nexit %d\n", tc.code)
			if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
				t.Fatal(err)
			}
			h.env.e2fsckPaths = []string{script}
			out := h.callMount([]VolumeSpec{{
				FSUUID: uuid1, ReadOnly: tc.readOnly, NeedsRecovery: true,
				Mounts: []VolumeMountTarget{{MountPath: "/mnt/work"}},
			}}, false)
			if (out.Error != "") != tc.wantErr {
				t.Fatalf("error = %q, wantErr = %t", out.Error, tc.wantErr)
			}
			if tc.wantErr && len(h.mounts) != 0 {
				t.Fatalf("mount proceeded after e2fsck failure: %v", h.mounts)
			}
		})
	}

	t.Run("aggregate_recovery_budget", func(t *testing.T) {
		const uuid2 = "22222222-2222-5222-8222-222222222223"
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.env.mountBudget = 160 * time.Millisecond
		script := filepath.Join(t.TempDir(), "e2fsck")
		if err := os.WriteFile(script, []byte("#!/bin/sh\nsleep 0.12\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		h.env.e2fsckPaths = []string{script}
		out := h.callMount([]VolumeSpec{
			{FSUUID: uuid1, NeedsRecovery: true, Mounts: []VolumeMountTarget{{MountPath: "/mnt/a"}}},
			{FSUUID: uuid2, NeedsRecovery: true, Mounts: []VolumeMountTarget{{MountPath: "/mnt/b"}}},
		}, false)
		if out.Error == "" || len(h.openFDs) != 0 || len(h.service.volumes.fds) != 0 {
			t.Fatalf("expected cumulative budget timeout + rollback, got err=%q open=%v fds=%v", out.Error, h.openFDs, h.service.volumes.fds)
		}
	})

	t.Run("bounded_output_truncation", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		dir := t.TempDir()
		blob := filepath.Join(dir, "blob.txt")
		if err := os.WriteFile(blob, bytes.Repeat([]byte("corrupt inode\n"), 1200), 0o600); err != nil {
			t.Fatal(err)
		}
		script := filepath.Join(dir, "e2fsck")
		body := fmt.Sprintf("#!/bin/sh\ncat %q\ncat %q >&2\nexit 4\n", blob, blob)
		if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		h.env.e2fsckPaths = []string{script}
		out := h.callMount([]VolumeSpec{{
			FSUUID: uuid1, NeedsRecovery: true,
			Mounts: []VolumeMountTarget{{MountPath: "/mnt/work"}},
		}}, false)
		_, diag, ok := strings.Cut(out.Error, "exit status 4 (")
		if !ok || !strings.HasSuffix(diag, "...(truncated))") || len(diag) > maxE2fsckOutputBytes+len("...(truncated))") {
			t.Fatalf("unexpected bounded e2fsck error (diag len=%d): %q", len(diag), out.Error)
		}
	})
}

func TestMountVolumesTier1DetachAndQuiesceLifecycle(t *testing.T) {
	const uuidRW = "33333333-3333-5333-8333-333333333333"
	const uuidRO = "44444444-4444-5444-8444-444444444444"
	h := newVolHarness(t)
	h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
	h.addDevice(t, "vdc", ext4SuperMagic, uuidRO)
	// Existing /.fast 0755 must not be tightened while /.fast/volumes is enforced 0700.
	fastDir := filepath.Dir(h.env.stagingBase)
	if err := os.MkdirAll(fastDir, 0o755); err != nil {
		t.Fatal(err)
	}

	if out := h.callMount([]VolumeSpec{
		{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/work"}, {MountPath: "/mnt/work/sub", SubPath: "sub"}}},
		{FSUUID: uuidRO, ReadOnly: true, Mounts: []VolumeMountTarget{{MountPath: "/mnt/ro"}}},
	}, false); out.Error != "" {
		t.Fatalf("mount failed: %s", out.Error)
	}
	if info, err := os.Stat(h.env.stagingBase); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("staging base perm = %v (%v), want 0700", info, err)
	}
	if info, err := os.Stat(fastDir); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("/.fast perm changed to %v (%v)", info, err)
	}
	if len(h.unmounts) != 2 || !strings.HasSuffix(h.unmounts[0], fmt.Sprintf(":%d", unix.MNT_DETACH)) {
		t.Fatalf("expected immediate Tier-1 MNT_DETACH, got %v", h.unmounts)
	}

	rwFD := h.service.volumes.fds[uuidRW].fd

	// Freeze rejects huge leaseMillis (must not overflow int64 duration).
	if out := h.callQuiesce(VolumeQuiesceFreeze, math.MaxInt64); out.Error == "" {
		t.Fatal("int64-overflowing leaseMillis accepted")
	}

	// Freeze -> stale timer from gen 1 must not thaw gen 2; auto-thaw works when not superseded.
	if out := h.callQuiesce(VolumeQuiesceFreeze, 35); out.Error != "" {
		t.Fatalf("freeze 1: %s", out.Error)
	}
	if !slices.Equal(h.freezes, []int{rwFD}) {
		t.Fatalf("freezes = %v, want [%d] (RW only)", h.freezes, rwFD)
	}
	if out := h.callQuiesce(VolumeQuiesceThaw, 0); out.Error != "" {
		t.Fatalf("thaw 1: %s", out.Error)
	}
	if out := h.callQuiesce(VolumeQuiesceFreeze, 5000); out.Error != "" {
		t.Fatalf("freeze 2: %s", out.Error)
	}
	time.Sleep(70 * time.Millisecond)
	h.service.volumes.mu.Lock()
	stillFrozen := h.service.volumes.fds[uuidRW].frozen
	h.service.volumes.mu.Unlock()
	if !stillFrozen {
		t.Fatal("stale timer thawed newer freeze")
	}

	// Thaw ignores EINVAL (already thawed) and auto-thaw fires after short lease.
	if out := h.callQuiesce(VolumeQuiesceThaw, 0); out.Error != "" {
		t.Fatalf("thaw 2: %s", out.Error)
	}
	if out := h.callQuiesce(VolumeQuiesceFreeze, 25); out.Error != "" {
		t.Fatalf("short freeze: %s", out.Error)
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		h.service.volumes.mu.Lock()
		frozen := h.service.volumes.fds[uuidRW].frozen
		h.service.volumes.mu.Unlock()
		if !frozen {
			break
		}
	}
	h.service.volumes.mu.Lock()
	if h.service.volumes.fds[uuidRW].frozen {
		h.service.volumes.mu.Unlock()
		t.Fatal("auto-thaw did not fire")
	}
	h.service.volumes.mu.Unlock()

	// Overlapping freeze/thaw fencing with OperationID + auto-thaw retry on FITHAW error.
	if out := h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-a"); out.Error != "" {
		t.Fatalf("freeze op-a: %s", out.Error)
	}
	if h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-b").Error == "" || h.callQuiesce(VolumeQuiesceFreeze, 5000).Error == "" ||
		h.callQuiesceOp(VolumeQuiesceThaw, 0, "op-b").Error == "" || h.callQuiesce(VolumeQuiesceThaw, 0).Error == "" ||
		h.callQuiesceOp(VolumeQuiesceUnmount, 0, "op-a").Error == "" {
		t.Fatal("overlapping freeze, mismatched thaw, or unmount with operationId accepted")
	}
	if h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-a").Error != "" || h.callQuiesceOp(VolumeQuiesceThaw, 0, "op-a").Error != "" {
		t.Fatal("same-owner refresh or thaw failed")
	}
	h.env.thawRetryInterval = 15 * time.Millisecond
	origIoctl, attempts, failUntil := h.env.ioctlInt, 0, 2
	h.env.ioctlInt = func(fd int, req uint, val int) error {
		if req == fsThaw {
			h.mu.Lock()
			attempts++
			fail := attempts <= failUntil
			h.mu.Unlock()
			if fail {
				return unix.EIO
			}
		}
		return origIoctl(fd, req, val)
	}
	waitUnfrozen := func(label string, minAttempts int) {
		for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			h.service.volumes.mu.Lock()
			done := !h.service.volumes.fds[uuidRW].frozen && h.service.volumes.freezeOwner == ""
			h.service.volumes.mu.Unlock()
			if done {
				break
			}
		}
		h.service.volumes.mu.Lock()
		frozen, owner := h.service.volumes.fds[uuidRW].frozen, h.service.volumes.freezeOwner
		h.service.volumes.mu.Unlock()
		h.mu.Lock()
		gotAttempts := attempts
		h.mu.Unlock()
		if frozen || owner != "" || gotAttempts < minAttempts {
			t.Fatalf("%s failed: frozen=%t owner=%q attempts=%d", label, frozen, owner, gotAttempts)
		}
	}
	if out := h.callQuiesce(VolumeQuiesceFreeze, 15); out.Error != "" {
		t.Fatalf("retry auto-thaw freeze: %s", out.Error)
	}
	waitUnfrozen("auto-thaw retry", 3)

	// Explicit thaw failure also re-arms retry instead of leaving the volume frozen indefinitely.
	h.mu.Lock()
	attempts, failUntil = 0, 1
	h.mu.Unlock()
	if out := h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-r"); out.Error != "" {
		t.Fatalf("explicit-thaw retry freeze: %s", out.Error)
	}
	if out := h.callQuiesceOp(VolumeQuiesceThaw, 0, "op-r"); !strings.Contains(out.Error, "thaw volume") {
		t.Fatalf("expected explicit thaw error, got %q", out.Error)
	}
	waitUnfrozen("explicit-thaw retry", 2)
	h.env.ioctlInt = origIoctl

	// Partial-freeze + rollback-thaw failure: same-owner retry must freeze remaining writable drives before succeeding.
	hPartialFreeze := newVolHarness(t)
	hPartialFreeze.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
	hPartialFreeze.addDevice(t, "vdc", ext4SuperMagic, uuidRO)
	if out := hPartialFreeze.callMount([]VolumeSpec{
		{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/rw1"}}},
		{FSUUID: uuidRO, Mounts: []VolumeMountTarget{{MountPath: "/mnt/rw2"}}},
	}, false); out.Error != "" {
		t.Fatalf("mount partial-freeze fixture: %s", out.Error)
	}
	fd1, fd2 := hPartialFreeze.service.volumes.fds[uuidRW].fd, hPartialFreeze.service.volumes.fds[uuidRO].fd
	hPartialFreeze.env.thawRetryInterval = time.Hour // keep partial state intact until explicit retry
	origPF, failFD2 := hPartialFreeze.env.ioctlInt, true
	hPartialFreeze.env.ioctlInt = func(fd int, req uint, val int) error {
		if req == fsFreeze && fd == fd2 && failFD2 {
			return unix.EIO
		}
		if req == fsThaw && fd == fd1 && failFD2 {
			return unix.EIO
		}
		return origPF(fd, req, val)
	}
	if out := hPartialFreeze.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-partial"); !strings.Contains(out.Error, "rollback thaw") {
		t.Fatalf("expected freeze + rollback thaw error, got %q", out.Error)
	}
	// Retry while fd2 still fails must remain failed (never acknowledge partial freeze).
	if out := hPartialFreeze.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-partial"); out.Error == "" {
		t.Fatal("same-owner retry succeeded while second volume was still unfrozen")
	}
	// Once fd2 recovers, same-owner retry freezes fd2 and leaves both drives frozen.
	failFD2 = false
	if out := hPartialFreeze.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-partial"); out.Error != "" {
		t.Fatalf("same-owner retry after recovery failed: %s", out.Error)
	}
	hPartialFreeze.service.volumes.mu.Lock()
	bothFrozen := hPartialFreeze.service.volumes.fds[uuidRW].frozen && hPartialFreeze.service.volumes.fds[uuidRO].frozen
	hPartialFreeze.service.volumes.mu.Unlock()
	if !bothFrozen {
		t.Fatal("same-owner retry did not freeze remaining writable volume")
	}

	// Unmount: syncfs RW fd, unmount deepest-first, EBUSY freezes via still-open fd + MNT_DETACH, ignores /dev/vda.
	h.setMountInfo(t,
		"10 1 254:0 / / rw - ext4 /dev/vda rw",
		"20 10 254:16 / /mnt/work rw - ext4 /dev/vdb rw,commit=30",
		"21 20 254:16 /sub /mnt/work/sub rw - ext4 /dev/vdb rw,commit=30",
		"22 10 254:32 / /mnt/ro ro - ext4 /dev/vdc ro,noload",
	)
	h.unmounts, h.freezes = nil, nil
	busyPath := hostPathUnderRoot(h.env.guestRoot, "/mnt/work")
	h.env.unmount = func(target string, flags int) error {
		h.mu.Lock()
		h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
		h.mu.Unlock()
		if target == busyPath && flags == 0 {
			return unix.EBUSY
		}
		return nil
	}
	out := h.callQuiesce(VolumeQuiesceUnmount, 0)
	if out.Error != "" {
		t.Fatalf("unmount failed: %s", out.Error)
	}
	wantUnmounts := []string{
		hostPathUnderRoot(h.env.guestRoot, "/mnt/work/sub") + ":0",
		busyPath + ":0",
		fmt.Sprintf("%s:%d", busyPath, unix.MNT_DETACH),
		hostPathUnderRoot(h.env.guestRoot, "/mnt/ro") + ":0",
	}
	if !slices.Equal(h.syncs, []int{rwFD}) || !slices.Equal(h.freezes, []int{rwFD}) || !slices.Equal(h.unmounts, wantUnmounts) ||
		!slices.Equal(out.NeedsRecoveryVolumes, []string{uuidRW}) || out.VolumeRecoveryRequired ||
		len(h.openFDs) != 1 || h.openFDs[rwFD] == "" || !h.service.volumes.fds[uuidRW].frozen {
		t.Fatalf("unmount mismatch: syncs=%v freezes=%v unmounts=%v recovery=%v/%t open=%v fds=%+v",
			h.syncs, h.freezes, h.unmounts, out.NeedsRecoveryVolumes, out.VolumeRecoveryRequired, h.openFDs, h.service.volumes.fds)
	}
	h.service.Close()
	if len(h.openFDs) != 0 {
		t.Fatalf("Service.Close leaked retained frozen volume fd: %v", h.openFDs)
	}
}

func TestMountVolumesOpenRootSymlinkEscapeAndReservedPaths(t *testing.T) {
	const uuid1 = "55555555-5555-5555-8555-555555555555"
	outside := t.TempDir()

	// 1. Escaping, intra-volume, and dangling subPath symlinks inside stagingDir.
	h1 := newVolHarness(t)
	h1.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	h1.env.mount = func(_, target, fstype string, _ uintptr, _ string) error {
		if fstype != ext4FSType {
			return nil
		}
		if err := os.MkdirAll(filepath.Join(target, "private"), 0o755); err != nil {
			return err
		}
		for name, linkTarget := range map[string]string{
			"escape":  outside,
			"public":  "private",
			"dangled": "other/missing",
		} {
			_ = os.Remove(filepath.Join(target, name))
			if err := os.Symlink(linkTarget, filepath.Join(target, name)); err != nil {
				return err
			}
		}
		return nil
	}
	for _, tc := range []struct {
		subPath  string
		readOnly bool
	}{
		{subPath: "escape"},
		{subPath: "a/../b"},
		{subPath: "public", readOnly: true},
		{subPath: "dangled/sub"},
	} {
		if out := h1.callMount([]VolumeSpec{{
			FSUUID: uuid1, ReadOnly: tc.readOnly,
			Mounts: []VolumeMountTarget{{MountPath: "/mnt/safe", SubPath: tc.subPath, ReadOnly: tc.readOnly}},
		}}, false); out.Error == "" {
			t.Fatalf("unsafe subPath %q (ro=%t) accepted", tc.subPath, tc.readOnly)
		}
	}
	if _, err := os.Stat(filepath.Join(h1.env.stagingBase, uuid1, "other")); !os.IsNotExist(err) {
		t.Fatalf("dangling in-volume subPath symlink created target dir: err=%v", err)
	}

	// 2. Escaping mountPath symlink outside guestRoot + in-root symlink to /opt/opensandbox.
	h2 := newVolHarness(t)
	h2.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	h2.mkdir(t, "mnt", "opt/opensandbox")
	h2.symlink(t, outside, "mnt/out")
	h2.symlink(t, "../opt/opensandbox", "mnt/hijack")
	h2.symlink(t, "opt", "optlink")
	for _, p := range []string{"/mnt/out", "/mnt/hijack", "/mnt/hijack/created", "/mnt/../etc", "/", "/opt", "/optlink", "/proc/x", "/sys", "/dev/x", "/run/x", "/opt/opensandbox", "/.fast/volumes"} {
		if out := h2.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: p}}}}, false); out.Error == "" {
			t.Fatalf("unsafe mountPath %q accepted", p)
		}
	}
	if _, err := os.Stat(filepath.Join(h2.env.guestRoot, "opt/opensandbox/created")); !os.IsNotExist(err) {
		t.Fatalf("symlinked mountPath mutated reserved directory before rejection: err=%v", err)
	}
	// Non-reserved sibling under /opt must remain mountable.
	if out := h2.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/opt/myapp/data"}}}}, false); out.Error != "" {
		t.Fatalf("legitimate /opt sibling rejected: %s", out.Error)
	}
	// Symlink to /opt (not itself reserved) projecting into /opt/opensandbox/sub,
	// and dangling relative symlinks into /opt/opensandbox (nested or top-level),
	// must all be rejected before MkdirAll creates any directory under /opt/opensandbox.
	if err := os.RemoveAll(filepath.Join(h2.env.guestRoot, "opt/opensandbox")); err != nil {
		t.Fatal(err)
	}
	h2.symlink(t, "../opt/opensandbox/hijack", "mnt/dangling")
	h2.symlink(t, "opt/opensandbox/hijack", "dangling-top")
	for _, p := range []string{"/optlink/opensandbox/sub", "/mnt/dangling/sub", "/dangling-top/sub"} {
		if out := h2.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: p}}}}, false); out.Error == "" {
			t.Fatalf("unsafe projected/dangling mountPath %q accepted", p)
		}
	}
	if _, err := os.Stat(filepath.Join(h2.env.guestRoot, "opt/opensandbox")); !os.IsNotExist(err) {
		t.Fatalf("projected/dangling mountPath created /opt/opensandbox before rejection: err=%v", err)
	}

	// 3. FIFOs at a read-only subPath or an existing mountPath/ancestor must fail
	// immediately with ENOTDIR (O_DIRECTORY) and cleanly roll back Tier-1 staging
	// rather than blocking openat indefinitely in the kernel.
	hFIFO := newVolHarness(t)
	hFIFO.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	hFIFO.env.mount = func(_, target, fstype string, _ uintptr, _ string) error {
		if fstype != ext4FSType {
			return nil
		}
		return unix.Mkfifo(filepath.Join(target, "fifo-sub"), 0o600)
	}
	if out := hFIFO.callMount([]VolumeSpec{{
		FSUUID: uuid1, ReadOnly: true,
		Mounts: []VolumeMountTarget{{MountPath: "/mnt/ro-fifo", SubPath: "fifo-sub", ReadOnly: true}},
	}}, false); out.Error == "" {
		t.Fatal("read-only FIFO subPath accepted")
	}
	wantStageRollback := []string{filepath.Join(hFIFO.env.stagingBase, uuid1) + ":0"}
	if !slices.Equal(hFIFO.unmounts, wantStageRollback) || len(hFIFO.openFDs) != 0 {
		t.Fatalf("FIFO subPath failed without clean rollback: unmounts=%v open=%v", hFIFO.unmounts, hFIFO.openFDs)
	}

	hDstFIFO := newVolHarness(t)
	hDstFIFO.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	hDstFIFO.mkdir(t, "mnt")
	for _, rel := range []string{"mnt/fifo-dst", "mnt/fifo-anc"} {
		if err := unix.Mkfifo(filepath.Join(hDstFIFO.env.guestRoot, rel), 0o600); err != nil {
			t.Fatalf("mkfifo %s: %v", rel, err)
		}
	}
	for _, p := range []string{"/mnt/fifo-dst", "/mnt/fifo-anc/child"} {
		hDstFIFO.unmounts = nil
		if out := hDstFIFO.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: p}}}}, false); out.Error == "" {
			t.Fatalf("FIFO mountPath %q accepted", p)
		}
		if !slices.Equal(hDstFIFO.unmounts, []string{filepath.Join(hDstFIFO.env.stagingBase, uuid1) + ":0"}) {
			t.Fatalf("FIFO mountPath %q rollback mismatch: %v", p, hDstFIFO.unmounts)
		}
	}
}

func TestMountVolumesAtomicPerTargetROXAndLegacyFallback(t *testing.T) {
	const uuid1 = "66666666-6666-5666-8666-666666666666"
	h := newVolHarness(t)
	h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	h.env.mount = func(_, target, _ string, _ uintptr, _ string) error {
		return os.MkdirAll(filepath.Join(target, "ro-dir"), 0o755)
	}
	out := h.callMount([]VolumeSpec{{
		FSUUID: uuid1,
		Mounts: []VolumeMountTarget{
			{MountPath: "/mnt/rw", SubPath: "rw-created"},
			{MountPath: "/mnt/ro", SubPath: "ro-dir", ReadOnly: true},
		},
	}}, false)
	if out.Error != "" {
		t.Fatalf("per-target ROX failed: %s", out.Error)
	}
	wantRW := fmt.Sprintf("attr:%#x", uint64(unix.MOUNT_ATTR_NOSUID|unix.MOUNT_ATTR_NODEV))
	wantRO := fmt.Sprintf("attr:%#x", uint64(unix.MOUNT_ATTR_NOSUID|unix.MOUNT_ATTR_NODEV|unix.MOUNT_ATTR_RDONLY))
	if !slices.Contains(h.attaches, wantRW) || !slices.Contains(h.attaches, wantRO) {
		t.Fatalf("attaches = %v, want %s and %s", h.attaches, wantRW, wantRO)
	}

	// Nested targets supplied child-first (both same-volume and cross-volume) are
	// ordered parent-first so a parent mount cannot shadow a nested child mount.
	const uuid2 = "66666666-6666-5666-8666-666666666667"
	hOrder := newVolHarness(t)
	hOrder.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	hOrder.addDevice(t, "vdc", ext4SuperMagic, uuid2)
	if out := hOrder.callMount([]VolumeSpec{
		{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/work/sub/leaf", SubPath: "leaf"}}},
		{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/work/sub", SubPath: "sub"}, {MountPath: "/mnt/work"}}},
	}, false); out.Error != "" {
		t.Fatalf("nested targets mount failed: %s", out.Error)
	}
	moveRoot := "move:" + hostPathUnderRoot(hOrder.env.guestRoot, "/mnt/work")
	moveMid := "move:" + hostPathUnderRoot(hOrder.env.guestRoot, "/mnt/work/sub")
	moveLeaf := "move:" + hostPathUnderRoot(hOrder.env.guestRoot, "/mnt/work/sub/leaf")
	ri, mi, li := slices.Index(hOrder.attaches, moveRoot), slices.Index(hOrder.attaches, moveMid), slices.Index(hOrder.attaches, moveLeaf)
	if ri < 0 || mi < 0 || li < 0 || !(ri < mi && mi < li) {
		t.Fatalf("expected parent->mid->leaf mount order across volumes, attaches=%v", hOrder.attaches)
	}

	// Symlinked short parent (/s -> a/b/c) with not-yet-created child (/s/sub)
	// still sorts after /a/b/c so /a/b/c cannot shadow /a/b/c/sub.
	hSymOrder := newVolHarness(t)
	hSymOrder.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	hSymOrder.addDevice(t, "vdc", ext4SuperMagic, uuid2)
	hSymOrder.mkdir(t, "a/b/c")
	hSymOrder.symlink(t, "a/b/c", "s")
	if out := hSymOrder.callMount([]VolumeSpec{
		{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/s/sub", SubPath: "sub"}}},
		{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/a/b/c"}}},
	}, false); out.Error != "" {
		t.Fatalf("symlinked nested targets mount failed: %s", out.Error)
	}
	moveParent := "move:" + hostPathUnderRoot(hSymOrder.env.guestRoot, "/a/b/c")
	moveChild := "move:" + hostPathUnderRoot(hSymOrder.env.guestRoot, "/a/b/c/sub")
	if pi, ci := slices.Index(hSymOrder.attaches, moveParent), slices.Index(hSymOrder.attaches, moveChild); pi < 0 || ci < 0 || pi > ci {
		t.Fatalf("expected /a/b/c before /a/b/c/sub, attaches=%v", hSymOrder.attaches)
	}

	// Same-request symlink-aliased duplicate canonical mountPath fails closed.
	hAlias := newVolHarness(t)
	hAlias.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	hAlias.addDevice(t, "vdc", ext4SuperMagic, uuid2)
	hAlias.mkdir(t, "mnt/real")
	hAlias.symlink(t, "real", "mnt/alias")
	if out := hAlias.callMount([]VolumeSpec{
		{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/alias"}}},
		{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/real"}}},
	}, false); !strings.Contains(out.Error, "duplicate canonical mountPath") {
		t.Fatalf("expected duplicate canonical mountPath error, got %q", out.Error)
	}

	// Older kernel ENOSYS falls back to MS_BIND + post-bind reopen + MS_BIND|MS_REMOUNT preserving noatime/nodiratime.
	h2 := newVolHarness(t)
	h2.addDevice(t, "vdb", ext4SuperMagic, uuid1)
	h2.env.openTree = func(int, string, uint) (int, error) { return -1, unix.ENOSYS }
	if out := h2.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/legacy", ReadOnly: true}}}}, false); out.Error != "" {
		t.Fatalf("legacy bind+remount fallback failed: %s", out.Error)
	}
	wantRemount := fmt.Sprintf(":%x:", uintptr(unix.MS_BIND|unix.MS_REMOUNT|unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOATIME|unix.MS_NODIRATIME|unix.MS_RDONLY))
	if !slices.ContainsFunc(h2.mounts, func(s string) bool { return strings.Contains(s, wantRemount) }) {
		t.Fatalf("expected MS_BIND|MS_REMOUNT|MS_NOATIME|MS_NODIRATIME|MS_RDONLY fallback, got %v", h2.mounts)
	}
}

func TestMountVolumesProcCollisionCheck(t *testing.T) {
	const uuid1 = "77777777-7777-5777-8777-777777777777"
	type proc struct {
		pid, ppid int
		exe, cwd  string
		args, env []string
		fd3       string
	}
	for _, tc := range []struct {
		name          string
		procs         []proc
		expectRestart bool
		wantErr       bool
	}{
		{
			name: "entrypointPolicy=keep rejects execd --init child",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--init"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: false, wantErr: true,
		},
		{
			name: "classic non---init execd child rejected",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--port", "44772"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", fd3: "/mnt/work/app.py"},
			},
			expectRestart: true, wantErr: true,
		},
		{
			name: "execd --init exempts supervised grandchild with deleted fd",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--init"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/"},
				{pid: 21, ppid: 20, exe: "/usr/bin/python3", fd3: "/mnt/work/a.tmp (deleted)"},
			},
			expectRestart: true, wantErr: false,
		},
		{
			name: "EXECD_INIT=true env fallback exempts child only when cmdline is unreadable",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, env: []string{"EXECD_INIT=true"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work/sub"},
			},
			expectRestart: true, wantErr: false,
		},
		{
			name: "classic execd with readable cmdline without --init rejects even when EXECD_INIT=1",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--port", "44772"}, env: []string{"EXECD_INIT=1"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work/sub"},
			},
			expectRestart: true, wantErr: true,
		},
		{
			name: "child --init after -- does not exempt classic execd",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--port", "44772", "--", "/bin/sh", "--init"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: true,
		},
		{
			name: "explicit --init=false overrides earlier --init and EXECD_INIT env",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--init", "--init=false"}, env: []string{"EXECD_INIT=1"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: true,
		},
		{
			name: "strconv.ParseBool --init=TRUE with --runtime-init exempts child",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--runtime-init", "--init=TRUE"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: false,
		},
		{
			name: "--init as value of --access-token does not exempt child",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--access-token", "--init"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: true,
		},
		{
			name: "positional arg before --init stops flag parsing",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "subcmd", "--init"}, cwd: "/"},
				{pid: 20, ppid: 10, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: true,
		},
		{
			name: "PID 1 execd --init exempts supervised child",
			procs: []proc{
				{pid: 1, ppid: 0, exe: execdBinaryPath, args: []string{execdBinaryPath, "--init"}, cwd: "/"},
				{pid: 20, ppid: 1, exe: "/bin/sh", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: false,
		},
		{
			name: "unrelated PID under PID 1 rejected",
			procs: []proc{
				{pid: 10, ppid: 1, exe: execdBinaryPath, args: []string{execdBinaryPath, "--init"}, cwd: "/"},
				{pid: 30, ppid: 1, exe: "/usr/sbin/sshd", cwd: "/mnt/work"},
			},
			expectRestart: true, wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newVolHarness(t)
			h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
			for _, p := range tc.procs {
				dir := filepath.Join(h.env.procRoot, strconv.Itoa(p.pid))
				if err := os.MkdirAll(filepath.Join(dir, "fd"), 0o755); err != nil {
					t.Fatal(err)
				}
				_ = os.WriteFile(filepath.Join(dir, "status"), []byte(fmt.Sprintf("PPid:\t%d\n", p.ppid)), 0o600)
				if p.exe != "" {
					_ = os.Symlink(p.exe, filepath.Join(dir, "exe"))
				}
				if len(p.args) > 0 {
					_ = os.WriteFile(filepath.Join(dir, "cmdline"), []byte(strings.Join(p.args, "\x00")+"\x00"), 0o600)
				}
				if len(p.env) > 0 {
					_ = os.WriteFile(filepath.Join(dir, "environ"), []byte(strings.Join(p.env, "\x00")+"\x00"), 0o600)
				}
				if p.cwd != "" {
					_ = os.Symlink(p.cwd, filepath.Join(dir, "cwd"))
				}
				if p.fd3 != "" {
					_ = os.Symlink(p.fd3, filepath.Join(dir, "fd/3"))
				}
			}
			out := h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/work"}}}}, tc.expectRestart)
			if (out.Error != "") != tc.wantErr {
				t.Fatalf("error = %q, wantErr = %t", out.Error, tc.wantErr)
			}
		})
	}
}

func TestMountVolumesIdempotencyRollbackAndBarrier(t *testing.T) {
	const uuid1 = "88888888-8888-5888-8888-888888888881"
	const uuid2 = "88888888-8888-5888-8888-888888888882"

	t.Run("idempotency_symlink_and_barrier", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.mkdir(t, "home/user/already", "mnt")
		h.symlink(t, "../home/user/already", "mnt/already")
		h.setMountInfo(t, "20 10 254:16 /sub /home/user/already rw shared:1 - ext4 /dev/vdb rw,commit=30")
		h.setCmdline(t, "console=ttyS0 root=/dev/vda rw fsb.vol_init=1\n")
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/already", SubPath: "sub"}}},
			{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/new"}}},
		}, false); out.Error != "" {
			t.Fatalf("idempotent mount failed: %s", out.Error)
		}
		wantPrivate := fmt.Sprintf(":%s:%x:", filepath.Join(h.env.stagingBase, uuid2), unix.MS_PRIVATE)
		if len(h.mounts) != 2 || !strings.HasPrefix(h.mounts[0], "ext4:") || h.mounts[1] != wantPrivate {
			t.Fatalf("expected only second volume ext4 + MS_PRIVATE mounts, got %v", h.mounts)
		}
		if info, err := os.Stat(h.env.bootReadyPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("cold-boot barrier missing or wrong mode: %v (%v)", info, err)
		}
	})

	t.Run("conflict_and_partial_retry", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.mkdir(t, "mnt/ro-existing", "mnt/rw-sb-ro-bind", "mnt/occluded", "mnt/a")

		h.setMountInfo(t, "20 10 254:16 / /mnt/ro-existing ro - ext4 /dev/vdb ro,noload")
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/ro-existing"}}}}, false); out.Error == "" {
			t.Fatal("existing RO mount satisfied RW request")
		}
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/ro-existing", ReadOnly: true}}}}, false); out.Error == "" {
			t.Fatal("RO superblock satisfied RW VolumeSpec with per-target ROX")
		}
		h.setMountInfo(t, "20 10 254:16 / /mnt/rw-sb-ro-bind ro - ext4 /dev/vdb rw,commit=30")
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid1, ReadOnly: true, Mounts: []VolumeMountTarget{{MountPath: "/mnt/rw-sb-ro-bind", ReadOnly: true}}}}, false); out.Error == "" {
			t.Fatal("RW superblock with RO bind satisfied drive-level ReadOnly request")
		}
		h.setMountInfo(t,
			"20 10 254:16 / /mnt/occluded rw - ext4 /dev/vdb rw,commit=30",
			"21 20 0:30 / /mnt/occluded rw - tmpfs tmpfs rw",
		)
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/occluded"}}}}, false); out.Error == "" {
			t.Fatal("occluded mount satisfied idempotency")
		}

		// Slot reuse: matching /dev/vdb pathname with mismatched mounted UUID or major:minor must fail closed.
		h.mkdir(t, "mnt/reused")
		h.setMountInfo(t, "20 10 254:16 / /mnt/reused rw - ext4 /dev/vdb rw,commit=30")
		h.env.readMountUUID = func(int) (string, error) { return uuid2, nil }
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/reused"}}}}, false); !strings.Contains(out.Error, "conflicting volume configuration") {
			t.Fatalf("mismatched mounted UUID satisfied idempotency: %q", out.Error)
		}
		h.env.readMountUUID = func(int) (string, error) { return "", unix.ENOTTY }
		h.env.devMajorMinor = func(string) (string, bool) { return "254:32", true }
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/reused"}}}}, false); !strings.Contains(out.Error, "conflicting volume configuration") {
			t.Fatalf("mismatched block major:minor satisfied idempotency: %q", out.Error)
		}
		h.env.devMajorMinor = blockDevMajorMinor

		e2fsckFail := filepath.Join(t.TempDir(), "e2fsck")
		if err := os.WriteFile(e2fsckFail, []byte("#!/bin/sh\nexit 8\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		h.env.e2fsckPaths = []string{e2fsckFail}
		h.setMountInfo(t, "20 10 254:16 /a /mnt/a rw - ext4 /dev/vdb rw,commit=30")
		if out := h.callMount([]VolumeSpec{{
			FSUUID: uuid1, NeedsRecovery: true,
			Mounts: []VolumeMountTarget{{MountPath: "/mnt/a", SubPath: "a"}, {MountPath: "/mnt/b", SubPath: "b"}},
		}}, false); out.Error != "" {
			t.Fatalf("partial retry failed (or ran e2fsck on mounted device): %s", out.Error)
		}
		if slices.Contains(h.attaches, "move:"+hostPathUnderRoot(h.env.guestRoot, "/mnt/a")) ||
			!slices.Contains(h.attaches, "move:"+hostPathUnderRoot(h.env.guestRoot, "/mnt/b")) {
			t.Fatalf("partial retry should attach only /mnt/b, got %v", h.attaches)
		}

		// Adding a pending ancestor mount while a descendant volume is already mounted must fail closed.
		hParent := newVolHarness(t)
		hParent.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hParent.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		hParent.mkdir(t, "workspace/models")
		hParent.setMountInfo(t, "20 10 254:16 /models /workspace/models ro - ext4 /dev/vdb ro,noload")
		if out := hParent.callMount([]VolumeSpec{
			{FSUUID: uuid1, ReadOnly: true, Mounts: []VolumeMountTarget{{MountPath: "/workspace/models", SubPath: "models", ReadOnly: true}}},
			{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/workspace"}}},
		}, false); !strings.Contains(out.Error, "would shadow existing mounted volume") {
			t.Fatalf("expected shadowing error for pending parent over mounted child, got %q", out.Error)
		}
	})

	t.Run("reverse_order_rollback", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.setCmdline(t, "root=/dev/vda rw fsb.vol_init=1\n")
		failDst := hostPathUnderRoot(h.env.guestRoot, "/mnt/d")
		h.env.moveMount = func(_ int, _ string, dstFD int, _ string, _ int) error {
			if dst, _ := os.Readlink("/proc/self/fd/" + strconv.Itoa(dstFD)); dst == failDst {
				return errors.New("injected move_mount error")
			}
			return nil
		}
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/a"}, {MountPath: "/mnt/b"}}},
			{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/c"}, {MountPath: "/mnt/d"}}},
		}, false); out.Error == "" {
			t.Fatal("expected rollback error")
		}
		wantUnmounts := []string{
			hostPathUnderRoot(h.env.guestRoot, "/mnt/c") + ":0",
			hostPathUnderRoot(h.env.guestRoot, "/mnt/b") + ":0",
			hostPathUnderRoot(h.env.guestRoot, "/mnt/a") + ":0",
			filepath.Join(h.env.stagingBase, uuid2) + ":0",
			filepath.Join(h.env.stagingBase, uuid1) + ":0",
		}
		if !slices.Equal(h.unmounts, wantUnmounts) || len(h.openFDs) != 0 || len(h.service.volumes.fds) != 0 {
			t.Fatalf("rollback mismatch: unmounts=%v open=%v tracked=%v", h.unmounts, h.openFDs, h.service.volumes.fds)
		}
		if _, err := os.Stat(h.env.bootReadyPath); !os.IsNotExist(err) {
			t.Fatal("barrier must not exist after failed mount")
		}
	})

	t.Run("rehydrated_unmount_ebusy", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.setMountInfo(t, "20 10 254:16 / /mnt/rehydrated rw - ext4 /dev/vdb rw,commit=30")
		rehydratedHost := hostPathUnderRoot(h.env.guestRoot, "/mnt/rehydrated")
		var closedBeforeClean bool
		h.env.unmount = func(target string, flags int) error {
			if target == rehydratedHost && flags == 0 {
				h.mu.Lock()
				closedBeforeClean = len(h.openFDs) == 0
				h.mu.Unlock()
				return unix.EBUSY
			}
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("rehydrated unmount failed: %s", out.Error)
		}
		if !closedBeforeClean || len(h.thaws) != 1 || len(h.syncs) != 1 || len(h.freezes) != 1 ||
			!slices.Equal(out.NeedsRecoveryVolumes, []string{uuid1}) || out.VolumeRecoveryRequired ||
			len(h.openFDs) != 1 || !h.service.volumes.fds[uuid1].frozen {
			t.Fatalf("rehydration mismatch: closedBeforeClean=%t thaws=%v syncs=%v freezes=%v recovery=%v/%t open=%v",
				closedBeforeClean, h.thaws, h.syncs, h.freezes, out.NeedsRecoveryVolumes, out.VolumeRecoveryRequired, h.openFDs)
		}
	})

	t.Run("rehydrated_unmount_thaw_error_detach_only", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.setMountInfo(t, "20 10 254:16 / /mnt/rehydrated rw - ext4 /dev/vdb rw,commit=30")
		h.env.ioctlInt = func(_ int, req uint, _ int) error {
			if req == fsThaw {
				return unix.EIO
			}
			return nil
		}
		wantDetachOnly := []string{fmt.Sprintf("%s:%d", hostPathUnderRoot(h.env.guestRoot, "/mnt/rehydrated"), unix.MNT_DETACH)}
		if out := h.callQuiesce(VolumeQuiesceUnmount, 0); !strings.Contains(out.Error, "thaw volume") || len(h.syncs) != 0 || len(h.freezes) != 0 || !slices.Equal(h.unmounts, wantDetachOnly) {
			t.Fatalf("expected thaw error with detach-only unmount, got err=%q syncs=%v freezes=%v unmounts=%v", out.Error, h.syncs, h.freezes, h.unmounts)
		}
	})

	t.Run("rehydrated_skips_occluded_and_staging", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.setMountInfo(t,
			"19 10 254:16 / /.fast/volumes/"+uuid1+" rw - ext4 /dev/vdb rw,commit=30",
			"20 10 254:16 / /mnt/occluded rw - ext4 /dev/vdb rw,commit=30",
			"21 20 0:30 / /mnt/occluded rw - tmpfs tmpfs rw",
			"22 10 254:16 /sub /mnt/live rw - ext4 /dev/vdb rw,commit=30",
		)
		var openedDirs []string
		origOpenDir := h.env.openDirFD
		h.env.openDirFD = func(dir string) (int, error) {
			openedDirs = append(openedDirs, dir)
			return origOpenDir(dir)
		}
		if out := h.callQuiesce(VolumeQuiesceFreeze, 100); out.Error != "" {
			t.Fatalf("rehydrated freeze failed: %s", out.Error)
		}
		wantLive := []string{hostPathUnderRoot(h.env.guestRoot, "/mnt/live")}
		if !slices.Equal(openedDirs, wantLive) || len(h.freezes) != 1 {
			t.Fatalf("rehydration opened wrong dir: opened=%v want=%v freezes=%v", openedDirs, wantLive, h.freezes)
		}
	})

	t.Run("unmount_overmount_and_stacked_volumes", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.setMountInfo(t,
			"20 10 254:16 / /mnt/occluded rw - ext4 /dev/vdb rw,commit=30",
			"21 20 0:30 / /mnt/occluded rw - tmpfs tmpfs rw",
			"22 10 254:16 / /mnt/stacked rw - ext4 /dev/vdb rw,commit=30",
			"23 22 254:32 / /mnt/stacked rw - ext4 /dev/vdc rw,commit=30",
		)
		stacked := hostPathUnderRoot(h.env.guestRoot, "/mnt/stacked") + ":0"
		if out := h.callQuiesce(VolumeQuiesceUnmount, 0); !strings.Contains(out.Error, "occluded by tmpfs overmount") || !slices.Equal(h.unmounts, []string{stacked, stacked}) {
			t.Fatalf("unexpected overmount unmount result: err=%q unmounts=%v", out.Error, h.unmounts)
		}
	})

	t.Run("unmount_ebusy_freeze_detaches_sibling_mounts", func(t *testing.T) {
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.setMountInfo(t,
			"20 10 254:16 / /mnt/work rw - ext4 /dev/vdb rw,commit=30",
			"21 20 254:16 /sub /mnt/work/sub rw - ext4 /dev/vdb rw,commit=30",
		)
		subHost := hostPathUnderRoot(h.env.guestRoot, "/mnt/work/sub")
		rootHost := hostPathUnderRoot(h.env.guestRoot, "/mnt/work")
		h.env.unmount = func(target string, flags int) error {
			h.mu.Lock()
			h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
			h.mu.Unlock()
			if target == subHost && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		wantUnmounts := []string{
			subHost + ":0",
			fmt.Sprintf("%s:%d", subHost, unix.MNT_DETACH),
			fmt.Sprintf("%s:%d", rootHost, unix.MNT_DETACH),
		}
		if out := h.callQuiesce(VolumeQuiesceUnmount, 0); out.Error != "" || len(h.freezes) != 1 || !slices.Equal(h.unmounts, wantUnmounts) ||
			!slices.Equal(out.NeedsRecoveryVolumes, []string{uuid1}) || out.VolumeRecoveryRequired {
			t.Fatalf("sibling detach mismatch: err=%q freezes=%v unmounts=%v want=%v recovery=%v/%t",
				out.Error, h.freezes, h.unmounts, wantUnmounts, out.NeedsRecoveryVolumes, out.VolumeRecoveryRequired)
		}
	})

	t.Run("unmount_ebusy_per_volume_recovery_rox_and_unattributed_fallback", func(t *testing.T) {
		const uuid3 = "77777777-7777-5777-8777-777777777777"

		// 1. Clean RWO (/dev/vdb) + busy RWO (/dev/vdc) + busy ROX (/dev/vdd):
		// only the busy RWO fsUuid is flagged for recovery and keeps its frozen sbFD.
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.addDevice(t, "vdd", ext4SuperMagic, uuid3)
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/clean"}}},
			{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/busy"}}},
			{FSUUID: uuid3, ReadOnly: true, Mounts: []VolumeMountTarget{{MountPath: "/mnt/ro", ReadOnly: true}}},
		}, false); out.Error != "" {
			t.Fatalf("mount multi-volume fixture: %s", out.Error)
		}
		h.setMountInfo(t,
			"20 10 254:16 / /mnt/clean rw - ext4 /dev/vdb rw,commit=30",
			"21 10 254:32 / /mnt/busy rw - ext4 /dev/vdc rw,commit=30",
			"22 10 254:48 / /mnt/ro ro - ext4 /dev/vdd ro,noload",
		)
		busyRW := hostPathUnderRoot(h.env.guestRoot, "/mnt/busy")
		busyRO := hostPathUnderRoot(h.env.guestRoot, "/mnt/ro")
		h.unmounts, h.freezes, h.syncs = nil, nil, nil
		h.env.unmount = func(target string, flags int) error {
			h.mu.Lock()
			h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
			h.mu.Unlock()
			if (target == busyRW || target == busyRO) && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("multi-volume unmount failed: %s", out.Error)
		}
		if !slices.Equal(out.NeedsRecoveryVolumes, []string{uuid2}) || out.VolumeRecoveryRequired {
			t.Fatalf("expected only busy RWO %s in NeedsRecoveryVolumes, got %v (allRequired=%t)",
				uuid2, out.NeedsRecoveryVolumes, out.VolumeRecoveryRequired)
		}
		if len(h.freezes) != 1 || len(h.openFDs) != 1 || len(h.service.volumes.fds) != 1 || !h.service.volumes.fds[uuid2].frozen || !h.service.volumes.fds[uuid2].busyDetached {
			t.Fatalf("expected only busy RWO fd retained frozen+busyDetached, freezes=%v open=%v fds=%+v",
				h.freezes, h.openFDs, h.service.volumes.fds)
		}

		// Retry after VMM.Stop failure when all Tier-2 mounts are already absent from
		// mountinfo: the busy-detached handle must stay frozen (never thawed) and keep
		// reporting uuid2 for recovery.
		h.setMountInfo(t, "10 1 254:0 / / rw - ext4 /dev/vda rw")
		h.thaws, h.syncs, h.freezes, h.unmounts = nil, nil, nil, nil
		retryOut := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if retryOut.Error != "" || !slices.Equal(retryOut.NeedsRecoveryVolumes, []string{uuid2}) || retryOut.VolumeRecoveryRequired {
			t.Fatalf("unmount retry lost dirty UUID after MNT_DETACH: %+v", retryOut)
		}
		if len(h.thaws) != 0 || len(h.syncs) != 0 || len(h.openFDs) != 1 || !h.service.volumes.fds[uuid2].frozen {
			t.Fatalf("unmount retry must not thaw or close lazy-detached handle: thaws=%v syncs=%v open=%v",
				h.thaws, h.syncs, h.openFDs)
		}

		// 2. Rehydrated busy RWO mount whose fsUuid cannot be resolved falls back to VolumeRecoveryRequired=true across retries.
		hNoUUID := newVolHarness(t)
		hNoUUID.env.readMountUUID = func(int) (string, error) { return "", unix.ENOTTY }
		hNoUUID.setMountInfo(t, "20 10 254:16 / /mnt/unidentified rw - ext4 /dev/vdb rw,commit=30")
		unidHost := hostPathUnderRoot(hNoUUID.env.guestRoot, "/mnt/unidentified")
		hNoUUID.env.unmount = func(target string, flags int) error {
			if target == unidHost && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		outNoUUID := hNoUUID.callQuiesce(VolumeQuiesceUnmount, 0)
		if outNoUUID.Error != "" || len(outNoUUID.NeedsRecoveryVolumes) != 0 || !outNoUUID.VolumeRecoveryRequired {
			t.Fatalf("expected VolumeRecoveryRequired fallback when fsUuid is unavailable, got %+v", outNoUUID)
		}
		hNoUUID.setMountInfo(t, "10 1 254:0 / / rw - ext4 /dev/vda rw")
		hNoUUID.thaws = nil
		retryNoUUID := hNoUUID.callQuiesce(VolumeQuiesceUnmount, 0)
		if retryNoUUID.Error != "" || len(retryNoUUID.NeedsRecoveryVolumes) != 0 || !retryNoUUID.VolumeRecoveryRequired || len(hNoUUID.thaws) != 0 {
			t.Fatalf("unmount retry lost VolumeRecoveryRequired fallback or thawed frozen mount: out=%+v thaws=%v", retryNoUUID, hNoUUID.thaws)
		}
	})

	t.Run("unmount_freeze_error_keeps_mount_and_occluded_keeps_sbfd", func(t *testing.T) {
		// 1. Failed FIFREEZE on EBUSY must NOT MNT_DETACH or mark device frozenBusy.
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.setMountInfo(t,
			"20 10 254:16 / /mnt/work rw - ext4 /dev/vdb rw,commit=30",
			"21 20 254:16 /sub /mnt/work/sub rw - ext4 /dev/vdb rw,commit=30",
		)
		subHost := hostPathUnderRoot(h.env.guestRoot, "/mnt/work/sub")
		rootHost := hostPathUnderRoot(h.env.guestRoot, "/mnt/work")
		h.env.unmount = func(target string, flags int) error {
			h.mu.Lock()
			h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
			h.mu.Unlock()
			if target == subHost && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		h.env.ioctlInt = func(_ int, req uint, _ int) error {
			if req == fsFreeze {
				return unix.EIO
			}
			return nil
		}
		if out := h.callQuiesce(VolumeQuiesceUnmount, 0); !strings.Contains(out.Error, "freeze busy volume") ||
			!slices.Equal(h.unmounts, []string{subHost + ":0", rootHost + ":0"}) {
			t.Fatalf("failed busy freeze should not detach busy mount or skip clean sibling: err=%q unmounts=%v", out.Error, h.unmounts)
		}

		// 2. Occluded frozen volume retains Tier-1 sbFD so subsequent thaw can recover it.
		hOcc := newVolHarness(t)
		hOcc.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		if out := hOcc.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/a"}, {MountPath: "/mnt/b"}}}}, false); out.Error != "" {
			t.Fatalf("mount occluded fixture: %s", out.Error)
		}
		hOcc.setMountInfo(t,
			"20 10 254:16 / /mnt/a rw - ext4 /dev/vdb rw,commit=30",
			"21 10 254:16 / /mnt/b rw - ext4 /dev/vdb rw,commit=30",
			"22 21 0:30 / /mnt/b rw - tmpfs tmpfs rw",
		)
		aHost := hostPathUnderRoot(hOcc.env.guestRoot, "/mnt/a")
		hOcc.env.unmount = func(target string, flags int) error {
			if target == aHost && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		if out := hOcc.callQuiesce(VolumeQuiesceUnmount, 0); !strings.Contains(out.Error, "occluded by tmpfs overmount") {
			t.Fatalf("expected occluded error, got %q", out.Error)
		}
		if len(hOcc.service.volumes.fds) != 1 || !hOcc.service.volumes.fds[uuid1].frozen {
			t.Fatalf("expected retained frozen sbFD after occluded unmount, got %+v", hOcc.service.volumes.fds)
		}
		if out := hOcc.callQuiesce(VolumeQuiesceThaw, 0); out.Error != "" || len(hOcc.thaws) != 1 || hOcc.service.volumes.fds[uuid1].frozen {
			t.Fatalf("thaw via retained sbFD failed: err=%q thaws=%v", out.Error, hOcc.thaws)
		}
	})

	t.Run("incremental_rehydrate_and_rehydrated_thaw_retry", func(t *testing.T) {
		// Pre-existing volume A + incremental mount of volume B: freeze must rehydrate & freeze BOTH.
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.setMountInfo(t, "20 10 254:16 / /mnt/a rw - ext4 /dev/vdb rw,commit=30")
		if out := h.callMount([]VolumeSpec{{FSUUID: uuid2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/b"}}}}, false); out.Error != "" {
			t.Fatalf("incremental mount failed: %s", out.Error)
		}
		if out := h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-inc"); out.Error != "" || len(h.freezes) != 2 {
			t.Fatalf("incremental rehydrate freeze missed pre-existing volume: err=%q freezes=%v", out.Error, h.freezes)
		}
		if out := h.callQuiesceOp(VolumeQuiesceThaw, 0, "op-inc"); out.Error != "" {
			t.Fatalf("thaw incremental: %s", out.Error)
		}

		// Rehydrated handle FITHAW EIO must arm background retry instead of dropping thaw.
		hRetry := newVolHarness(t)
		hRetry.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hRetry.setMountInfo(t, "20 10 254:16 / /mnt/a rw - ext4 /dev/vdb rw,commit=30")
		hRetry.env.thawRetryInterval = 15 * time.Millisecond
		origIoctl, attempts := hRetry.env.ioctlInt, 0
		hRetry.env.ioctlInt = func(fd int, req uint, val int) error {
			if req == fsThaw {
				hRetry.mu.Lock()
				attempts++
				first := attempts == 1
				hRetry.mu.Unlock()
				if first {
					return unix.EIO
				}
			}
			return origIoctl(fd, req, val)
		}
		if out := hRetry.callQuiesceOp(VolumeQuiesceThaw, 0, "op-r"); !strings.Contains(out.Error, "thaw volume") {
			t.Fatalf("expected rehydrated thaw error, got %q", out.Error)
		}
		for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			hRetry.service.volumes.mu.Lock()
			done := !hRetry.service.volumes.fds[uuid1].frozen && hRetry.service.volumes.freezeOwner == ""
			hRetry.service.volumes.mu.Unlock()
			if done {
				break
			}
		}
		hRetry.service.volumes.mu.Lock()
		frozen := hRetry.service.volumes.fds[uuid1].frozen
		hRetry.service.volumes.mu.Unlock()
		if frozen {
			t.Fatal("rehydrated thaw EIO did not auto-retry")
		}
	})

	t.Run("freeze_fails_closed_on_occluded_writable_volume_after_restart", func(t *testing.T) {
		// Helper restarted with no Tier-1 handles; /dev/vdb's only mount is
		// occluded by a tmpfs overmount while /dev/vdc is visible. Freeze must
		// fail closed without freezing /dev/vdc.
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		h.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		h.setMountInfo(t,
			"20 10 254:16 / /mnt/a rw - ext4 /dev/vdb rw,commit=30",
			"21 20 0:30 / /mnt/a rw - tmpfs tmpfs rw",
			"22 10 254:32 / /mnt/b rw - ext4 /dev/vdc rw,commit=30",
		)
		out := h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-occ-rw")
		if !strings.Contains(out.Error, "occluded") || !strings.Contains(out.Error, "/dev/vdb") {
			t.Fatalf("expected occluded writable volume freeze error, got %q", out.Error)
		}
		if len(h.freezes) != 0 {
			t.Fatalf("freeze must fail before freezing any volume when an occluded writable volume has no handle, got freezes=%v", h.freezes)
		}

		// Occluded read-only volume does not need FIFREEZE and must not block freeze.
		hRO := newVolHarness(t)
		hRO.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hRO.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		hRO.setMountInfo(t,
			"20 10 254:16 / /mnt/a ro - ext4 /dev/vdb ro,noload",
			"21 20 0:30 / /mnt/a rw - tmpfs tmpfs rw",
			"22 10 254:32 / /mnt/b rw - ext4 /dev/vdc rw,commit=30",
		)
		if out := hRO.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-occ-ro"); out.Error != "" || len(hRO.freezes) != 1 {
			t.Fatalf("occluded read-only volume must not block freeze: err=%q freezes=%v", out.Error, hRO.freezes)
		}
		if out := hRO.callQuiesceOp(VolumeQuiesceThaw, 0, "op-occ-ro"); out.Error != "" {
			t.Fatalf("thaw after occluded RO freeze: %s", out.Error)
		}
	})

	t.Run("freeze_fails_closed_on_ancestor_overmount_and_fd_device_mismatch", func(t *testing.T) {
		// Helper restarted; writable /dev/vdb at /mnt/data is hidden by an ext4
		// rootfs bind mount over ancestor /mnt. Freeze must fail closed rather
		// than freezing the covering filesystem.
		hAnc := newVolHarness(t)
		hAnc.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hAnc.addDevice(t, "vdc", ext4SuperMagic, uuid2)
		hAnc.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/data rw - ext4 /dev/vdb rw,commit=30",
			"21 10 254:0 / /mnt rw - ext4 /dev/vda rw",
			"22 10 254:32 / /other rw - ext4 /dev/vdc rw,commit=30",
		)
		out := hAnc.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-anc-rw")
		if !strings.Contains(out.Error, "occluded") || !strings.Contains(out.Error, "/dev/vdb") {
			t.Fatalf("expected ancestor-occluded writable volume error, got %q", out.Error)
		}
		if len(hAnc.freezes) != 0 {
			t.Fatalf("ancestor-occluded writable volume must fail before freezing any volume, got freezes=%v", hAnc.freezes)
		}

		// Stacked ancestor overmount: /mnt (15) -> /mnt/data (20, /dev/vdb),
		// then another mount covers /mnt (25, parent=15). /mnt/data is now
		// transitively occluded and must fail closed.
		hStack := newVolHarness(t)
		hStack.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hStack.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"15 10 0:30 / /mnt rw - tmpfs tmpfs rw",
			"20 15 254:16 / /mnt/data rw - ext4 /dev/vdb rw,commit=30",
			"25 15 254:0 / /mnt rw - ext4 /dev/vda rw",
		)
		out = hStack.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-stack-anc")
		if !strings.Contains(out.Error, "occluded") || !strings.Contains(out.Error, "/dev/vdb") {
			t.Fatalf("expected stacked ancestor-occluded error, got %q", out.Error)
		}
		if len(hStack.freezes) != 0 {
			t.Fatalf("stacked ancestor-occluded volume must not freeze any fd, got freezes=%v", hStack.freezes)
		}

		// Concurrent overmount race: mountinfo shows /mnt/data unoccluded, but
		// fstat(fd) reports the covering rootfs device (254:0 != 254:16).
		// rehydrateLocked must reject and close the fd so freeze fails closed.
		hRace := newVolHarness(t)
		hRace.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hRace.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/data rw - ext4 /dev/vdb rw,commit=30",
		)
		hRace.env.fdMajorMinor = func(int) (string, error) { return "254:0", nil }
		out = hRace.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-fstat-mismatch")
		if !strings.Contains(out.Error, "no freeze handle") || !strings.Contains(out.Error, "/dev/vdb") {
			t.Fatalf("expected fd device mismatch freeze error, got %q", out.Error)
		}
		if len(hRace.freezes) != 0 {
			t.Fatalf("fd device mismatch must not freeze covering filesystem, got freezes=%v", hRace.freezes)
		}
		if len(hRace.openFDs) != 0 {
			t.Fatalf("rejected mismatched fd must be closed, got openFDs=%v", hRace.openFDs)
		}

		// Dual-mount fallback: /dev/vdb is occluded at /mnt/a/data by /mnt/a,
		// but remains visible at /mnt/b. Freeze must skip /mnt/a/data and
		// succeed via /mnt/b.
		hFallback := newVolHarness(t)
		hFallback.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		hFallback.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/a/data rw - ext4 /dev/vdb rw,commit=30",
			"21 10 254:0 / /mnt/a rw - ext4 /dev/vda rw",
			"22 10 254:16 / /mnt/b rw - ext4 /dev/vdb rw,commit=30",
		)
		if out := hFallback.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-dual-fallback"); out.Error != "" || len(hFallback.freezes) != 1 {
			t.Fatalf("expected freeze to fall back to unoccluded mount /mnt/b: err=%q freezes=%v", out.Error, hFallback.freezes)
		}
		if gotDir := hFallback.openFDs[hFallback.freezes[0]]; !strings.HasSuffix(gotDir, "/mnt/b") {
			t.Fatalf("expected freeze fd on /mnt/b, got %q", gotDir)
		}
		if out := hFallback.callQuiesceOp(VolumeQuiesceThaw, 0, "op-dual-fallback"); out.Error != "" {
			t.Fatalf("thaw dual-fallback: %s", out.Error)
		}
	})

	t.Run("mountinfo_nbsp_and_nonblocking_capabilities_during_volume_op", func(t *testing.T) {
		entries := parseMountInfo([]byte("20 10 254:16 /sub\u00a0dir /mnt/a\u00a0-\u00a0b ro - ext4 /dev/vdb ro,noload\n"))
		if len(entries) != 1 || entries[0].root != "/sub\u00a0dir" || entries[0].mountPoint != "/mnt/a\u00a0-\u00a0b" || entries[0].mountOpts != "ro" {
			t.Fatalf("parseMountInfo corrupted Unicode whitespace entry: %+v", entries)
		}

		// Blocking mount_volumes must not starve concurrent capabilities calls on Service.mu.
		h := newVolHarness(t)
		h.addDevice(t, "vdb", ext4SuperMagic, uuid1)
		entered, release := make(chan struct{}), make(chan struct{})
		h.env.mount = func(_, _, fstype string, _ uintptr, _ string) error {
			if fstype == ext4FSType {
				close(entered)
				<-release
			}
			return nil
		}
		mountDone := make(chan Response, 1)
		go func() {
			mountDone <- h.callMount([]VolumeSpec{{FSUUID: uuid1, Mounts: []VolumeMountTarget{{MountPath: "/mnt/slow"}}}}, false)
		}()
		<-entered
		capsDone := make(chan Response, 1)
		go func() {
			capsDone <- h.service.Handle(Request{Protocol: Protocol, Method: methodCapabilities})
		}()
		select {
		case resp := <-capsDone:
			if resp.Error != "" || resp.Epoch != h.service.epoch {
				t.Fatalf("unexpected capabilities response: %+v", resp)
			}
		case <-time.After(time.Second):
			close(release)
			t.Fatal("capabilities blocked behind slow mount_volumes")
		}
		close(release)
		if resp := <-mountDone; resp.Error != "" {
			t.Fatalf("slow mount failed: %s", resp.Error)
		}
	})
}

func TestUnmountVolumesBusyRetryAndHolderDiagnostics(t *testing.T) {
	const uuidRW = "77777777-7777-5777-8777-777777777777"

	defEnv := defaultVolumeEnv()
	if defEnv.unmountBusyRetryTimeout != defaultUnmountBusyRetryTimeout || defEnv.unmountBusyRetryInterval != defaultUnmountBusyRetryInterval {
		t.Fatalf("default busy retry config = (%v, %v), want (%v, %v)",
			defEnv.unmountBusyRetryTimeout, defEnv.unmountBusyRetryInterval,
			defaultUnmountBusyRetryTimeout, defaultUnmountBusyRetryInterval)
	}

	t.Run("transient_ebusy_clears_without_recovery_flag", func(t *testing.T) {
		h := newVolHarness(t)
		h.env.unmountBusyRetryTimeout = 200 * time.Millisecond
		h.env.unmountBusyRetryInterval = 5 * time.Millisecond
		h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/bench"}}},
		}, false); out.Error != "" {
			t.Fatalf("mount failed: %s", out.Error)
		}
		h.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/bench rw - ext4 /dev/vdb rw,commit=30",
		)
		h.unmounts, h.freezes = nil, nil
		targetPath := hostPathUnderRoot(h.env.guestRoot, "/mnt/bench")
		attempts := 0
		h.env.unmount = func(target string, flags int) error {
			h.mu.Lock()
			h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
			attempts++
			n := attempts
			h.mu.Unlock()
			if target == targetPath && flags == 0 && n <= 2 {
				return unix.EBUSY
			}
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("unmount failed: %s", out.Error)
		}
		if attempts != 3 || len(h.freezes) != 0 || len(out.NeedsRecoveryVolumes) != 0 || out.VolumeRecoveryRequired || len(out.BusyMountDiagnostics) != 0 || len(h.openFDs) != 0 {
			t.Fatalf("unexpected transient EBUSY result: attempts=%d freezes=%v out=%+v openFDs=%v",
				attempts, h.freezes, out, h.openFDs)
		}
	})

	t.Run("persistent_ebusy_reports_proc_holder_and_falls_back", func(t *testing.T) {
		h := newVolHarness(t)
		h.env.unmountBusyRetryTimeout = 25 * time.Millisecond
		h.env.unmountBusyRetryInterval = 5 * time.Millisecond
		h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/bench"}}},
		}, false); out.Error != "" {
			t.Fatalf("mount failed: %s", out.Error)
		}
		h.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/bench rw - ext4 /dev/vdb rw,commit=30",
		)
		pidDir := filepath.Join(h.env.procRoot, "4242")
		if err := os.MkdirAll(filepath.Join(pidDir, "fd"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "comm"), []byte("python3\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/mnt/bench/files/f-00001.bin", filepath.Join(pidDir, "fd", "3")); err != nil {
			t.Fatal(err)
		}
		h.unmounts, h.freezes = nil, nil
		targetPath := hostPathUnderRoot(h.env.guestRoot, "/mnt/bench")
		busyAttempts := 0
		h.env.unmount = func(target string, flags int) error {
			h.mu.Lock()
			h.unmounts = append(h.unmounts, fmt.Sprintf("%s:%d", target, flags))
			if target == targetPath && flags == 0 {
				busyAttempts++
				h.mu.Unlock()
				return unix.EBUSY
			}
			h.mu.Unlock()
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("unmount failed: %s", out.Error)
		}
		wantDiag := []string{"/mnt/bench:pid=4242(python3):fd/3:/mnt/bench/files/f-00001.bin"}
		if busyAttempts < 2 || len(h.freezes) != 1 || !slices.Equal(out.NeedsRecoveryVolumes, []string{uuidRW}) ||
			!slices.Equal(out.BusyMountDiagnostics, wantDiag) {
			t.Fatalf("unexpected persistent EBUSY result: busyAttempts=%d freezes=%v out=%+v",
				busyAttempts, h.freezes, out)
		}
		h.service.Close()
	})

	t.Run("persistent_ebusy_without_proc_holder_reports_no_holder", func(t *testing.T) {
		h := newVolHarness(t)
		h.env.unmountBusyRetryTimeout = 15 * time.Millisecond
		h.env.unmountBusyRetryInterval = 5 * time.Millisecond
		h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/bench"}}},
		}, false); out.Error != "" {
			t.Fatalf("mount failed: %s", out.Error)
		}
		h.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/bench rw - ext4 /dev/vdb rw,commit=30",
		)
		targetPath := hostPathUnderRoot(h.env.guestRoot, "/mnt/bench")
		h.env.unmount = func(target string, flags int) error {
			if target == targetPath && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("unmount failed: %s", out.Error)
		}
		wantDiag := []string{"/mnt/bench:no_proc_holder_found"}
		if !slices.Equal(out.NeedsRecoveryVolumes, []string{uuidRW}) || !slices.Equal(out.BusyMountDiagnostics, wantDiag) {
			t.Fatalf("unexpected no-holder diagnostics: %+v", out)
		}
		h.service.Close()
	})

	t.Run("long_paths_and_escaping_stay_within_response_budget", func(t *testing.T) {
		h := newVolHarness(t)
		h.env.unmountBusyRetryTimeout = 10 * time.Millisecond
		h.env.unmountBusyRetryInterval = 5 * time.Millisecond
		h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/bench"}}},
		}, false); out.Error != "" {
			t.Fatalf("mount failed: %s", out.Error)
		}
		h.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/bench rw - ext4 /dev/vdb rw,commit=30",
		)
		// Build 10 processes whose open fd targets are ~2.4 KiB each and include
		// characters that expand under encoding/json (<, >, &, quotes, control bytes).
		longTail := strings.Repeat("/seg<>&\"中文", 200)
		for i := range 10 {
			pidDir := filepath.Join(h.env.procRoot, strconv.Itoa(5000+i))
			if err := os.MkdirAll(filepath.Join(pidDir, "fd"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(pidDir, "comm"), []byte("worker\t<1>\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("/mnt/bench"+longTail, filepath.Join(pidDir, "fd", "7")); err != nil {
				t.Fatal(err)
			}
		}
		targetPath := hostPathUnderRoot(h.env.guestRoot, "/mnt/bench")
		h.env.unmount = func(target string, flags int) error {
			if target == targetPath && flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("unmount failed: %s", out.Error)
		}
		if len(out.BusyMountDiagnostics) != maxBusyMountDiagnostics {
			t.Fatalf("len(BusyMountDiagnostics) = %d, want %d", len(out.BusyMountDiagnostics), maxBusyMountDiagnostics)
		}
		for i, entry := range out.BusyMountDiagnostics {
			if !strings.HasSuffix(entry, busyDiagnosticEllipsis) {
				t.Fatalf("entry[%d] not truncated: %q", i, entry)
			}
			if strings.ContainsAny(entry, "\t\r\n") {
				t.Fatalf("entry[%d] contains unsanitized control char: %q", i, entry)
			}
			encodedEntry, err := json.Marshal(entry)
			if err != nil {
				t.Fatalf("marshal entry[%d]: %v", i, err)
			}
			if len(encodedEntry) > maxBusyMountDiagnosticEntryBytes {
				t.Fatalf("entry[%d] JSON len = %d > %d", i, len(encodedEntry), maxBusyMountDiagnosticEntryBytes)
			}
		}
		encodedList, err := json.Marshal(out.BusyMountDiagnostics)
		if err != nil {
			t.Fatalf("marshal BusyMountDiagnostics: %v", err)
		}
		if len(encodedList) > maxBusyMountDiagnosticTotalBytes+2 {
			t.Fatalf("BusyMountDiagnostics JSON len = %d > %d", len(encodedList), maxBusyMountDiagnosticTotalBytes+2)
		}
		encodedResp, err := json.Marshal(out)
		if err != nil {
			t.Fatalf("marshal response: %v", err)
		}
		if len(encodedResp)+1 > MaxRequestBytes {
			t.Fatalf("response JSON len = %d exceeds MaxRequestBytes (%d)", len(encodedResp)+1, MaxRequestBytes)
		}
		h.service.Close()
	})

	t.Run("scan_budget_caps_proc_work_and_still_freezes_and_detaches", func(t *testing.T) {
		const uuidRW2 = "88888888-8888-5888-8888-888888888888"
		h := newVolHarness(t)
		h.env.unmountBusyRetryTimeout = 10 * time.Millisecond
		h.env.unmountBusyRetryInterval = 5 * time.Millisecond
		h.env.busyDiagScanSteps = 6
		h.env.busyDiagScanTimeout = time.Second
		h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
		h.addDevice(t, "vdc", ext4SuperMagic, uuidRW2)
		if out := h.callMount([]VolumeSpec{
			{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/one"}}},
			{FSUUID: uuidRW2, Mounts: []VolumeMountTarget{{MountPath: "/mnt/two"}}},
		}, false); out.Error != "" {
			t.Fatalf("mount failed: %s", out.Error)
		}
		h.setMountInfo(t,
			"10 1 254:0 / / rw - ext4 /dev/vda rw",
			"20 10 254:16 / /mnt/one rw - ext4 /dev/vdb rw,commit=30",
			"21 10 254:32 / /mnt/two rw - ext4 /dev/vdc rw,commit=30",
		)
		// Populate a process with many unrelated fds so the shared step cap is
		// exhausted without scanning all descriptors or re-scanning on mount 2.
		pidDir := filepath.Join(h.env.procRoot, "6001")
		if err := os.MkdirAll(filepath.Join(pidDir, "fd"), 0o755); err != nil {
			t.Fatal(err)
		}
		for fd := range 32 {
			if err := os.Symlink("/dev/null", filepath.Join(pidDir, "fd", strconv.Itoa(fd))); err != nil {
				t.Fatal(err)
			}
		}
		h.freezes = nil
		h.env.unmount = func(_ string, flags int) error {
			if flags == 0 {
				return unix.EBUSY
			}
			return nil
		}
		out := h.callQuiesce(VolumeQuiesceUnmount, 0)
		if out.Error != "" {
			t.Fatalf("unmount failed: %s", out.Error)
		}
		wantDiag := []string{
			"/mnt/two:proc_scan_budget_exceeded",
			"/mnt/one:proc_scan_budget_exceeded",
		}
		if len(h.freezes) != 2 || !slices.Equal(out.BusyMountDiagnostics, wantDiag) {
			t.Fatalf("unexpected budget-exceeded result: freezes=%v diag=%v out=%+v", h.freezes, out.BusyMountDiagnostics, out)
		}
		h.service.Close()
	})
}
