package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"k8s.io/klog/v2"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
)

const infraUnmountTimeout = 10 * time.Second

// GuestInfraDeliverer mounts an offline guest rootfs and copies prepared Infra
// artifacts into it using kernel-journaled writes (which survive the guest's
// later read-write mount, unlike non-journaled debugfs writes). It has no
// VMM-driver state so DirectVM engines can share it directly.
type GuestInfraDeliverer struct {
	runner            fastletnetwork.CommandRunner
	ensureLoopDevices func() error
	mkTempDir         func() (string, error)
}

// NewGuestInfraDeliverer returns an offline guest Infra deliverer backed by runner.
func NewGuestInfraDeliverer(runner fastletnetwork.CommandRunner) *GuestInfraDeliverer {
	return &GuestInfraDeliverer{
		runner:            runner,
		ensureLoopDevices: ensureLoopDevices,
		mkTempDir:         defaultInfraMountpoint,
	}
}

func defaultInfraMountpoint() (string, error) {
	return os.MkdirTemp("", "fc-infra")
}

// ensureLoopDevices creates the loop device nodes required for file-backed
// rootfs mounts inside a privileged CRI Pod whose /dev is not populated from
// the host. Existing nodes are left untouched.
func ensureLoopDevices() error {
	devices := []struct {
		path  string
		kind  string
		major int
		minor int
	}{
		{"/dev/loop-control", "c", 10, 237},
		{"/dev/loop0", "b", 7, 0},
		{"/dev/loop1", "b", 7, 1},
		{"/dev/loop2", "b", 7, 2},
		{"/dev/loop3", "b", 7, 3},
		{"/dev/loop4", "b", 7, 4},
		{"/dev/loop5", "b", 7, 5},
		{"/dev/loop6", "b", 7, 6},
		{"/dev/loop7", "b", 7, 7},
	}
	for _, device := range devices {
		if _, err := os.Stat(device.path); err == nil {
			continue
		}
		// mknod must not fail the mount on read-only /dev: the mount below
		// reports the authoritative error if a loop device is missing.
		_ = exec.Command("mknod", device.path, device.kind,
			strconv.Itoa(device.major), strconv.Itoa(device.minor)).Run()
	}
	return nil
}

// Deliver mounts rootfsPath (directly for block devices, via loop mount for
// file images) and copies every prepared Infra artifact into its guest
// destination.
func (d *GuestInfraDeliverer) Deliver(ctx context.Context, rootfsPath string, instance fastletinfra.PreparedInstance, blockDevice bool) (resultErr error) {
	if d == nil || d.runner == nil {
		return fmt.Errorf("%w: command runner is required for Infra delivery", ErrInvalidConfig)
	}
	if len(instance.Mounts) == 0 {
		return nil
	}
	if strings.TrimSpace(rootfsPath) == "" {
		return fmt.Errorf("%w: rootfs path is required for Infra delivery", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	mountpoint, err := d.createMountpoint()
	if err != nil {
		return err
	}

	mounted := false
	keepMountpoint := false
	defer func() {
		if cleanupErr := d.cleanupMount(ctx, rootfsPath, mountpoint, blockDevice, mounted, keepMountpoint); cleanupErr != nil {
			resultErr = errors.Join(resultErr, cleanupErr)
		}
	}()

	args, err := d.mountArgs(rootfsPath, mountpoint, blockDevice)
	if err != nil {
		return err
	}
	if _, err := d.runner.Run(ctx, "mount", args...); err != nil {
		return fmt.Errorf("mount guest rootfs for Infra delivery: %w", err)
	}
	mounted = true

	if err := d.copyMounts(ctx, rootfsPath, mountpoint, instance.Mounts, blockDevice); err != nil {
		return err
	}

	if _, err := d.runner.Run(ctx, "umount", mountpoint); err != nil {
		// If ctx is still active, unmount failed for a real host reason (e.g. EBUSY):
		// retain mountpoint instead of retrying blindly or calling RemoveAll on a
		// mounted guest filesystem. If ctx was canceled, let defer attempt one
		// uncanceled unmount before deciding whether mountpoint is safe to remove.
		if ctx.Err() == nil {
			mounted = false
			keepMountpoint = true
			klog.FromContext(ctx).Error(err, "unmount guest rootfs failed after Infra delivery; retaining mountpoint to protect guest filesystem",
				"rootfs", rootfsPath, "mountpoint", mountpoint, "blockDevice", blockDevice)
		}
		return fmt.Errorf("unmount guest rootfs after Infra delivery: %w", err)
	}
	mounted = false
	return nil
}

func (d *GuestInfraDeliverer) createMountpoint() (string, error) {
	mkTempDir := d.mkTempDir
	if mkTempDir == nil {
		mkTempDir = defaultInfraMountpoint
	}
	return mkTempDir()
}

func (d *GuestInfraDeliverer) mountArgs(rootfsPath, mountpoint string, blockDevice bool) ([]string, error) {
	args := []string{rootfsPath, mountpoint}
	if blockDevice {
		return args, nil
	}
	ensureLoops := d.ensureLoopDevices
	if ensureLoops == nil {
		ensureLoops = ensureLoopDevices
	}
	if err := ensureLoops(); err != nil {
		return nil, fmt.Errorf("prepare loop devices for Infra delivery: %w", err)
	}
	return append([]string{"-o", "loop"}, args...), nil
}

func (d *GuestInfraDeliverer) copyMounts(ctx context.Context, rootfsPath, mountpoint string, mounts []fastletinfra.Mount, blockDevice bool) error {
	for _, mount := range mounts {
		// The runner executes on the Fastlet's container filesystem: prefer the
		// container-visible path (GuestSource, e.g. /opt/fast-sandbox/infra)
		// and fall back to Source when GuestSource is unset.
		source := mount.GuestSource
		if source == "" {
			source = mount.Source
		}
		if source == "" || mount.Destination == "" {
			continue
		}
		target := filepath.Join(mountpoint, mount.Destination)
		if _, err := d.runner.Run(ctx, "mkdir", "-p", filepath.Dir(target)); err != nil {
			klog.FromContext(ctx).V(2).Info("prepare guest infra destination failed",
				"rootfs", rootfsPath, "mountpoint", mountpoint, "destination", mount.Destination, "blockDevice", blockDevice, "err", err)
			return fmt.Errorf("prepare Infra destination %s: %w", mount.Destination, err)
		}
		if _, err := d.runner.Run(ctx, "cp", "-a", source, target); err != nil {
			klog.FromContext(ctx).V(2).Info("copy guest infra artifact failed",
				"rootfs", rootfsPath, "mountpoint", mountpoint, "destination", mount.Destination, "blockDevice", blockDevice, "err", err)
			return fmt.Errorf("copy Infra artifact to %s: %w", mount.Destination, err)
		}
	}
	return nil
}

func (d *GuestInfraDeliverer) cleanupMount(ctx context.Context, rootfsPath, mountpoint string, blockDevice, mounted, keepMountpoint bool) error {
	if mounted {
		unmountCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), infraUnmountTimeout)
		defer cancel()
		if _, unmountErr := d.runner.Run(unmountCtx, "umount", mountpoint); unmountErr != nil {
			// Never RemoveAll a still-mounted directory: doing so would traverse
			// into and delete files inside the guest rootfs.
			klog.FromContext(ctx).Error(unmountErr, "unmount guest rootfs failed during cleanup; retaining mountpoint to protect guest filesystem",
				"rootfs", rootfsPath, "mountpoint", mountpoint, "blockDevice", blockDevice)
			return fmt.Errorf("unmount guest rootfs during cleanup: %w", unmountErr)
		}
	}
	if keepMountpoint {
		return nil
	}
	if removeErr := os.RemoveAll(mountpoint); removeErr != nil {
		klog.FromContext(ctx).V(2).Info("remove guest infra mountpoint failed",
			"rootfs", rootfsPath, "mountpoint", mountpoint, "blockDevice", blockDevice, "err", removeErr)
	}
	return nil
}
