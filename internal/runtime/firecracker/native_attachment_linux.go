//go:build linux

package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	actionapi "fast-sandbox/internal/protocol/action"
	"fast-sandbox/internal/runtime/directvm"
)

const resolveAnchoredSafe = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS

var _ directvm.VMMNativeAttachment = (*VMMEngine)(nil)

// CaptureProcessIdentity records the boot_id+starttime identity of the live
// Firecracker VMM owning the control socket for Actions v2 sandboxes.
func (e *VMMEngine) CaptureProcessIdentity(ctx context.Context, vm directvm.VMRef, pid int) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return "", err
	}
	dir := e.resolveVMDir(vm)
	tracked, _ := e.getTracked(sandboxID)
	var persisted *SandboxState
	if dir != "" {
		if st, err := loadState(dir); err == nil {
			persisted = st
		}
	}
	apiAddr := e.resolveControlEndpoint(vm, dir, persisted, tracked)
	if e.cfg.CaptureProcessIdentity != nil {
		return e.cfg.CaptureProcessIdentity(ctx, apiAddr, pid)
	}
	if _, realProc := e.cfg.Launcher.(ExecProcessRunner); !realProc {
		if apiAddr == "" || pid <= 0 {
			return "", nil
		}
		procID, _ := captureProcessIdentity(ctx, apiAddr, pid)
		return procID, nil
	}
	if apiAddr == "" || pid <= 0 {
		return "", errors.New("capture Firecracker VMM process identity: missing API socket or PID")
	}
	return captureVMMProcessIdentity(ctx, apiAddr, pid, firecrackerSocketWaitTimeout)
}

func captureVMMProcessIdentity(ctx context.Context, socket string, pid int, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for interval := socketPollInitialInterval; ; interval = min(interval*2, socketPollMaxInterval) {
		procID, err := captureProcessIdentity(ctx, socket, pid)
		if err == nil || errors.Is(err, errCaptureIdentityMismatch) {
			return procID, err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return "", fmt.Errorf("capture Firecracker VMM process identity: %w", err)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(min(interval, rem)):
		}
	}
}

// ResolveNativeAttachment verifies the live Firecracker VMM, vsock UDS, and
// network namespace against the recorded process identity and bound slot.
func (e *VMMEngine) ResolveNativeAttachment(
	ctx context.Context,
	vm directvm.VMRef,
	pid int,
	expectedProcessID string,
	slot *fastletnetwork.Slot,
) (*actionapi.NativeAttachment, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return nil, err
	}
	if pid <= 0 || expectedProcessID == "" || slot == nil {
		return nil, errors.New("incomplete Firecracker runtime state for native attachment")
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, firecrackerSocketWaitTimeout)
		defer cancel()
	}
	stateRoot := e.cfg.Config.StateRoot
	dir := e.resolveVMDir(vm)
	if stateRoot == "" || dir == "" || !isPathWithinDir(dir, stateRoot) {
		return nil, errors.New("Firecracker sandbox directory escapes runtime state root")
	}
	if err := checkCaptureFenceInDir(dir, sandboxID); err != nil {
		return nil, err
	}
	if vm.ControlEndpoint != "" && !apiSocketWithinStateRoot(vm.ControlEndpoint, stateRoot) {
		return nil, errors.New("Firecracker API socket escapes sandbox runtime root")
	}
	tracked, _ := e.getTracked(sandboxID)
	var persisted *SandboxState
	if st, err := loadState(dir); err == nil {
		persisted = st
	}
	rawAPI := e.resolveControlEndpoint(vm, dir, persisted, tracked)
	if rawAPI == "" {
		return nil, errors.New("Firecracker API socket path is empty")
	}
	if !apiSocketWithinStateRoot(rawAPI, stateRoot) {
		return nil, errors.New("Firecracker API socket escapes sandbox runtime root")
	}
	apiAddr := filepath.Clean(rawAPI)
	baseDir := filepath.Dir(apiAddr)
	procID, nat, err := verifyVMMAPIAndVsock(ctx, stateRoot, dir, baseDir, filepath.Base(apiAddr), pid)
	if err != nil {
		return nil, err
	}
	if procID != expectedProcessID {
		return nil, errors.New("Firecracker VMM process identity changed")
	}
	nsIno, err := verifyVMMNetNS(slot.NetNSPath, pid)
	if err != nil {
		return nil, err
	}
	if afterID, err := capturePIDIdentity(pid); err != nil || afterID != procID {
		return nil, errors.New("Firecracker VMM process exited during native attachment verification")
	}
	nat.NetNSPath, nat.NetNSInode, nat.GuestIP = slot.NetNSPath, nsIno, slot.GuestIP
	return nat, nil
}

func verifyVMMNetNS(netnsPath string, pid int) (uint64, error) {
	base := filepath.Base(netnsPath)
	if base == "" || base == "." || base == "/" || base == ".." {
		return 0, errors.New("invalid slot netns path")
	}
	parentFD, err := unix.Open(filepath.Dir(netnsPath), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, fmt.Errorf("open netns root: %w", err)
	}
	defer unix.Close(parentFD)
	pathFD, err := unix.Openat2(parentFD, base, &unix.OpenHow{Flags: unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC, Resolve: resolveAnchoredSafe})
	if err != nil {
		return 0, fmt.Errorf("pin slot netns: %w", err)
	}
	defer unix.Close(pathFD)
	var pathSt, nsSt, procNS unix.Stat_t
	var fsSt unix.Statfs_t
	if err := unix.Fstat(pathFD, &pathSt); err != nil || pathSt.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, errors.New("slot netns entry is not a regular nsfs file")
	} else if err := unix.Fstatfs(pathFD, &fsSt); err != nil || fsSt.Type != unix.NSFS_MAGIC {
		return 0, errors.New("slot netns entry is not nsfs")
	}
	nsFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", pathFD), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, fmt.Errorf("open slot netns: %w", err)
	}
	defer unix.Close(nsFD)
	if err := unix.Fstat(nsFD, &nsSt); err != nil || nsSt.Dev != pathSt.Dev || nsSt.Ino != pathSt.Ino {
		return 0, errors.New("slot netns identity changed while opening")
	} else if nsType, err := unix.IoctlRetInt(nsFD, unix.NS_GET_NSTYPE); err != nil || nsType != unix.CLONE_NEWNET {
		return 0, errors.New("slot namespace entry is not a network namespace")
	} else if err := unix.Stat(fmt.Sprintf("/proc/%d/ns/net", pid), &procNS); err != nil || procNS.Dev != nsSt.Dev || procNS.Ino != nsSt.Ino {
		return 0, errors.New("Firecracker VMM is not running in the Sandbox network namespace")
	}
	return nsSt.Ino, nil
}

func openPinnedSocket(baseFD int, rel string) (int, unix.Stat_t, error) {
	var st unix.Stat_t
	if rel == "" || rel == "." || rel == "/" || rel == ".." {
		return -1, st, errors.New("invalid relative socket path")
	}
	fd, err := unix.Openat2(baseFD, rel, &unix.OpenHow{Flags: unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC, Resolve: resolveAnchoredSafe})
	if err != nil {
		return -1, st, err
	}
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		_ = unix.Close(fd)
		return -1, st, errors.New("path is not a Unix socket")
	}
	return fd, st, nil
}

func verifyVMMAPIAndVsock(ctx context.Context, stateRoot, sandboxDir, baseDir, apiBase string, pid int) (string, *actionapi.NativeAttachment, error) {
	baseFD, err := unix.Open(baseDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", nil, fmt.Errorf("open VMM runtime dir: %w", err)
	}
	defer unix.Close(baseFD)
	apiFD, _, err := openPinnedSocket(baseFD, apiBase)
	if err != nil {
		return "", nil, fmt.Errorf("pin VMM API socket: %w", err)
	}
	defer unix.Close(apiFD)
	dials := 0
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			if dials >= 1 {
				return nil, errors.New("unexpected redial on Firecracker API socket")
			}
			dials++
			conn, err := (&net.Dialer{}).DialContext(dialCtx, "unix", fmt.Sprintf("/proc/self/fd/%d", apiFD))
			if err != nil {
				return nil, err
			}
			var cred *unix.Ucred
			var credErr error
			if raw, err := conn.(*net.UnixConn).SyscallConn(); err != nil || raw.Control(func(fd uintptr) { cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }) != nil || credErr != nil || cred == nil || int(cred.Pid) != pid {
				_ = conn.Close()
				return nil, errors.New("Firecracker API socket peer PID does not match recorded VMM")
			}
			return conn, nil
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/vm/config", nil)
	if err != nil {
		return "", nil, fmt.Errorf("query Firecracker VM config: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("query Firecracker VM config: %w", err)
	}
	defer resp.Body.Close()
	var cfg struct {
		VSock *VSockRequest `json:"vsock"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&cfg) != nil {
		return "", nil, fmt.Errorf("query Firecracker VM config: status %d", resp.StatusCode)
	}
	if dials != 1 {
		return "", nil, errors.New("unexpected Firecracker API dial count")
	}
	procID, err := capturePIDIdentity(pid)
	if err != nil {
		return "", nil, fmt.Errorf("capture Firecracker VMM process identity: %w", err)
	}
	if cfg.VSock == nil || cfg.VSock.GuestCID < 3 || cfg.VSock.GuestCID == ^uint32(0) || cfg.VSock.UDSPath == "" {
		return "", nil, errors.New("Firecracker VMM has no valid virtio-vsock device")
	}
	vsockPath, rel, err := resolveVMMVsockPath(baseDir, stateRoot, cfg.VSock.UDSPath, baseDir != filepath.Clean(sandboxDir))
	if err != nil {
		return "", nil, err
	}
	vsockFD, st, err := openPinnedSocket(baseFD, rel)
	if err != nil {
		return "", nil, fmt.Errorf("pin VMM vsock socket: %w", err)
	}
	defer unix.Close(vsockFD)
	if peerPID, err := captureSocketPID(ctx, fmt.Sprintf("/proc/self/fd/%d", vsockFD)); err != nil || peerPID != pid {
		return "", nil, errors.New("Firecracker vsock socket peer PID does not match recorded VMM")
	}
	return procID, &actionapi.NativeAttachment{VsockUDSPath: vsockPath, VsockUDSDev: uint64(st.Dev), VsockUDSInode: st.Ino, VsockCID: cfg.VSock.GuestCID}, nil
}

func apiSocketWithinStateRoot(rawPath, stateRoot string) bool {
	cleaned := filepath.Clean(rawPath)
	baseDir := filepath.Dir(cleaned)
	return filepath.IsAbs(cleaned) && isPathWithinDir(baseDir, stateRoot) && baseDir != filepath.Clean(stateRoot)
}

func resolveVMMVsockPath(baseDir, stateRoot, rawPath string, jailed bool) (string, string, error) {
	if rawPath == "" || strings.ContainsRune(rawPath, 0) || slices.Contains(strings.Split(rawPath, "/"), "..") {
		return "", "", errors.New("invalid Firecracker vsock socket path")
	}
	hostPath := filepath.Clean(rawPath)
	if !filepath.IsAbs(rawPath) {
		hostPath = filepath.Join(baseDir, rawPath)
	} else if jailed {
		hostPath = filepath.Join(baseDir, strings.TrimPrefix(hostPath, "/"))
	}
	rel, err := filepath.Rel(baseDir, hostPath)
	if err != nil || !isPathWithinDir(hostPath, stateRoot) || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", "", errors.New("Firecracker vsock socket escapes sandbox runtime root")
	}
	return hostPath, rel, nil
}
