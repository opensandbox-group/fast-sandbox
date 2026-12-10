package dragonball

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

const (
	launchFile    = "launch.json"
	launchLog     = "launcher.log"
	startTimeout  = 30 * time.Second
	statusTimeout = 250 * time.Millisecond
	stopTimeout   = 5 * time.Second
)

type cgroupProcesses interface {
	SandboxProcesses(uid string) ([]int, bool, error)
	ConfirmAbsent(uid string) error
}

type vmm struct {
	launcher string
	cidr     string
	store    directvm.InstanceStore
	cgroups  cgroupProcesses
}

var _ directvm.VMM = (*vmm)(nil)

type fileIdentity struct {
	Device uint64
	Inode  uint64
}

type launchRecord struct {
	Identity   fastletapi.SandboxIdentity
	Token      string
	Executable fileIdentity
	CgroupPath string
	Cgroup     fileIdentity
}

func identityOf(path string) (fileIdentity, error) {
	var stat unix.Stat_t
	if err := unix.Stat(path, &stat); err != nil {
		return fileIdentity{}, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	return fileIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

func (v *vmm) instance(ctx context.Context, vm directvm.VMRef) (*directvm.InstanceRecord, error) {
	record, err := v.store.FindExact(ctx, vm.Identity)
	if err != nil {
		return nil, err
	}
	if record == nil || record.Attempt != vm {
		return nil, directvm.ErrIdentityMismatch
	}
	return record, nil
}

func readLaunch(record *directvm.InstanceRecord) (*launchRecord, error) {
	path := filepath.Join(record.Attempt.Dir, launchFile)
	var launch launchRecord
	if err := readJSON(path, &launch); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	decoded, err := hex.DecodeString(launch.Token)
	if err != nil || len(decoded) != 32 || launch.Executable.Inode == 0 || launch.Cgroup.Inode == 0 ||
		launch.CgroupPath == "" || launch.CgroupPath != record.CgroupPath ||
		!runtimecontract.SameRuntimeIdentity(launch.Identity, record.Attempt.Identity) {
		return nil, fmt.Errorf("%w: invalid Dragonball launch record %q", directvm.ErrIdentityMismatch, path)
	}
	return &launch, nil
}

func (v *vmm) Start(ctx context.Context, spec directvm.VMStartSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	record, err := v.instance(ctx, spec.VM)
	if err != nil {
		return err
	}
	prior, err := readLaunch(record)
	if err != nil {
		return err
	}
	if prior != nil {
		return v.awaitStart(ctx, spec)
	}

	guest := spec.Boot.GuestNetwork
	if record.Phase != directvm.InstancePhaseStarting || spec.Boot.Kind != directvm.BootKindCold || guest == nil ||
		spec.CgroupPath == "" || spec.CgroupPath != record.CgroupPath || spec.Slot.PrivateCIDR != v.cidr ||
		spec.Slot.Gateway != guest.Gateway || spec.Slot.NetNSPath == "" || spec.Slot.GuestTap == "" ||
		record.SeparateDisk == nil || spec.Disk.ReadOnly || spec.Disk.Path == "" || spec.Disk.Path != record.SeparateDisk.Path ||
		len(spec.VM.ControlEndpoint) > 107 {
		return fmt.Errorf("%w: invalid Dragonball VM, disk, socket or network allocation", runtimecontract.ErrInvalidConfig)
	}
	if err := v.cgroups.ConfirmAbsent(spec.VM.Identity.SandboxUID); err != nil {
		return fmt.Errorf("Dragonball requires an empty launch cgroup: %w", err)
	}
	executable, err := identityOf(v.launcher)
	if err != nil {
		return err
	}
	cgroup, err := identityOf(spec.CgroupPath)
	if err != nil {
		return err
	}
	if err := os.Chmod(spec.VM.Dir, 0700); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(spec.VM.Dir)); err != nil {
		return err
	}
	var token [32]byte
	_, _ = rand.Read(token[:])
	launch := launchRecord{
		Identity: spec.VM.Identity, Token: hex.EncodeToString(token[:]),
		Executable: executable, CgroupPath: spec.CgroupPath, Cgroup: cgroup,
	}
	if err := writeJSON(filepath.Join(spec.VM.Dir, launchFile), launch); err != nil {
		return fmt.Errorf("persist Dragonball launch identity: %w", err)
	}

	log, err := os.OpenFile(filepath.Join(spec.VM.Dir, launchLog), os.O_CREATE|os.O_WRONLY|os.O_APPEND|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	guestIP := fmt.Sprintf("%s::%s:%s::%s:off", guest.IP, guest.Gateway, guest.Netmask, guest.Iface)
	// The launcher stays alive if the request or the Fastlet process goes away.
	cmd := exec.Command(v.launcher, launch.Token, spec.VM.ControlEndpoint, spec.Slot.NetNSPath, spec.Slot.GuestTap,
		spec.Boot.KernelPath, spec.Disk.Path, strconv.Itoa(spec.Boot.VCPUCount), strconv.FormatInt(spec.Boot.MemoryMiB, 10), guestIP)
	cmd.Stdout, cmd.Stderr = log, log
	if err := podcgroup.StartCommandInCgroup(cmd, spec.CgroupPath); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return v.awaitStart(ctx, spec)
}

func (v *vmm) awaitStart(ctx context.Context, spec directvm.VMStartSpec) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		obs, err := v.Inspect(ctx, spec.VM, spec.Boot)
		if err == nil {
			switch obs.State {
			case directvm.VMProcessRunning:
				return nil
			case directvm.VMProcessExited:
				path := filepath.Join(spec.VM.Dir, launchLog)
				if log, err := os.Open(path); err == nil {
					defer log.Close()
					if output, err := io.ReadAll(io.LimitReader(log, 4096)); err == nil && len(output) != 0 {
						return fmt.Errorf("Dragonball exited during launch: %s", output)
					}
				}
				return fmt.Errorf("Dragonball exited during launch (%s)", path)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: Dragonball startup was not confirmed: %w", directvm.ErrBootRecoveryPending, errors.Join(ctx.Err(), err))
		case <-ticker.C:
		}
	}
}

type ownedProcess struct {
	pid   int
	fd    int
	token string
}

func (v *vmm) process(ctx context.Context, vm directvm.VMRef) (*ownedProcess, error) {
	record, err := v.instance(ctx, vm)
	if err != nil {
		return nil, err
	}
	launch, err := readLaunch(record)
	if err != nil {
		return nil, err
	}
	if launch != nil {
		current, err := identityOf(launch.CgroupPath)
		if err != nil || current != launch.Cgroup {
			return nil, fmt.Errorf("cannot verify Dragonball launch cgroup %q: %w", launch.CgroupPath, errors.Join(directvm.ErrExitUnconfirmed, err))
		}
	}
	pids, exists, err := v.cgroups.SandboxProcesses(vm.Identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	if len(pids) == 0 {
		if !exists && launch != nil {
			return nil, fmt.Errorf("%w: Dragonball launch cgroup is missing", directvm.ErrExitUnconfirmed)
		}
		return nil, v.cgroups.ConfirmAbsent(vm.Identity.SandboxUID)
	}
	if !exists || launch == nil || len(pids) != 1 || (record.PID != 0 && pids[0] != record.PID) {
		return nil, fmt.Errorf("%w: unexpected Dragonball cgroup processes %v", directvm.ErrExitUnconfirmed, pids)
	}
	return v.openProcess(vm.Identity.SandboxUID, pids[0], launch)
}

func (v *vmm) openProcess(uid string, pid int, launch *launchRecord) (*ownedProcess, error) {
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return nil, fmt.Errorf("pin Dragonball PID %d: %w", pid, err)
	}
	process := &ownedProcess{pid: pid, fd: fd, token: launch.Token}
	if err := v.verifyProcess(uid, process, launch); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return process, nil
}

func (v *vmm) verifyProcess(uid string, process *ownedProcess, launch *launchRecord) error {
	proc := filepath.Join("/proc", strconv.Itoa(process.pid))
	executable, err := identityOf(filepath.Join(proc, "exe"))
	if err != nil {
		return err
	}
	cmdline, err := os.ReadFile(filepath.Join(proc, "cmdline"))
	if err != nil {
		return err
	}
	args := bytes.SplitN(cmdline, []byte{0}, 3)
	if executable != launch.Executable || len(args) != 3 || string(args[1]) != launch.Token {
		return fmt.Errorf("%w: PID %d does not belong to this Dragonball attempt", directvm.ErrExitUnconfirmed, process.pid)
	}
	pids, exists, err := v.cgroups.SandboxProcesses(uid)
	if err != nil {
		return err
	}
	if !exists || !slices.Equal(pids, []int{process.pid}) {
		return fmt.Errorf("%w: PID %d changed Dragonball cgroup membership", directvm.ErrExitUnconfirmed, process.pid)
	}
	exited, err := process.exited(0)
	if err == nil && exited {
		err = fmt.Errorf("Dragonball PID %d exited while verifying ownership", process.pid)
	}
	return err
}

func (p *ownedProcess) exited(timeout int) (bool, error) {
	fds := []unix.PollFd{{Fd: int32(p.fd), Events: unix.POLLIN}}
	_, err := unix.Poll(fds, timeout)
	if err != nil {
		return false, err
	}
	if fds[0].Revents&(unix.POLLIN|unix.POLLHUP) != 0 {
		return true, nil
	}
	if fds[0].Revents != 0 {
		return false, fmt.Errorf("unexpected pidfd events: %d", fds[0].Revents)
	}
	return false, nil
}

func (v *vmm) Inspect(ctx context.Context, vm directvm.VMRef, _ directvm.BootParameters) (directvm.VMObservation, error) {
	p, err := v.process(ctx, vm)
	if err != nil {
		return directvm.VMObservation{State: directvm.VMProcessUnknown}, fmt.Errorf("%w: %w", directvm.ErrBootRecoveryPending, err)
	}
	if p == nil {
		return directvm.VMObservation{State: directvm.VMProcessExited}, nil
	}
	defer unix.Close(p.fd)
	state, err := p.status(ctx, vm.ControlEndpoint)
	if err != nil {
		return directvm.VMObservation{State: directvm.VMProcessUnknown, PID: p.pid}, fmt.Errorf("%w: %w", directvm.ErrBootRecoveryPending, err)
	}
	return directvm.VMObservation{State: state, PID: p.pid, BootVerified: state == directvm.VMProcessRunning}, nil
}

func (p *ownedProcess) status(ctx context.Context, endpoint string) (directvm.VMProcessState, error) {
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", endpoint)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetReadDeadline(deadline); err != nil {
		return "", err
	}
	raw, err := conn.(*net.UnixConn).SyscallConn()
	if err != nil {
		return "", err
	}
	var peer *unix.Ucred
	var peerErr error
	if err := raw.Control(func(fd uintptr) { peer, peerErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return "", err
	}
	if peerErr != nil {
		return "", peerErr
	}
	if int(peer.Pid) != p.pid {
		return "", fmt.Errorf("Dragonball socket belongs to PID %d, expected %d", peer.Pid, p.pid)
	}
	var status struct {
		Token string
		PID   int
		State directvm.VMProcessState
	}
	if err := json.NewDecoder(io.LimitReader(conn, 1024)).Decode(&status); err != nil {
		return "", err
	}
	if status.Token != p.token || status.PID != p.pid {
		return "", errors.New("Dragonball socket reported a different process identity")
	}
	if exited, err := p.exited(0); err != nil || exited {
		return "", errors.Join(errors.New("cannot verify Dragonball process after status response"), err)
	}
	switch status.State {
	case directvm.VMProcessStarting, directvm.VMProcessRunning, directvm.VMProcessUnknown:
		return status.State, nil
	default:
		return "", fmt.Errorf("unexpected Dragonball startup state %q", status.State)
	}
}

func (v *vmm) Stop(ctx context.Context, vm directvm.VMRef) error {
	p, err := v.process(ctx, vm)
	if err != nil || p == nil {
		return err
	}
	defer unix.Close(p.fd)
	if err := unix.PidfdSendSignal(p.fd, unix.SIGKILL, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, stopTimeout)
	defer cancel()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		exited, err := p.exited(25)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if exited {
			return v.cgroups.ConfirmAbsent(vm.Identity.SandboxUID)
		}
	}
}

func (v *vmm) Cleanup(ctx context.Context, vm directvm.VMRef) error {
	p, err := v.process(ctx, vm)
	if err != nil {
		return err
	}
	if p != nil {
		_ = unix.Close(p.fd)
		return directvm.ErrExitUnconfirmed
	}
	entries, err := os.ReadDir(vm.Dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == filepath.Base(vm.ControlEndpoint) || name == "tty.sock" || name == launchLog ||
			strings.HasPrefix(name, "."+launchFile+".tmp-") {
			if err := os.Remove(filepath.Join(vm.Dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	// Keep the launch anchor until all other engine-private files are removed.
	if err := os.Remove(filepath.Join(vm.Dir, launchFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDir(vm.Dir)
}
