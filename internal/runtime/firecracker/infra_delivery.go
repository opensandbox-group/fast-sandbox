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
	"fast-sandbox/internal/hostmount"
)

const infraUnmountTimeout = 10 * time.Second

// GuestInfraDeliverer mounts an offline guest rootfs and copies prepared Infra
// artifacts into it using kernel-journaled writes (which survive the guest's
// later read-write mount, unlike non-journaled debugfs writes). It has no
// VMM-driver state so DirectVM engines can share it directly.
type GuestInfraDeliverer struct {
	runner             fastletnetwork.CommandRunner
	ensureLoopDevices  func() error
	mkTempDir          func() (string, error)
	syncFilesystem     func(mountpoint string) error
	waitDeviceReleased func(ctx context.Context, device string) error
}

// NewGuestInfraDeliverer returns an offline guest Infra deliverer backed by runner.
func NewGuestInfraDeliverer(runner fastletnetwork.CommandRunner) *GuestInfraDeliverer {
	return &GuestInfraDeliverer{
		runner:             runner,
		ensureLoopDevices:  ensureLoopDevices,
		mkTempDir:          defaultInfraMountpoint,
		syncFilesystem:     hostmount.Sync,
		waitDeviceReleased: hostmount.WaitReleased,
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
		// mknod must not fail the delivery on read-only /dev: losetup reports
		// the authoritative error if a loop device is missing.
		_ = exec.Command("mknod", device.path, device.kind,
			strconv.Itoa(device.major), strconv.Itoa(device.minor)).Run()
	}
	return nil
}

// Deliver mounts rootfsPath (directly for block devices, via a loop device for
// file images) and copies every prepared Infra artifact into its guest
// destination. It succeeds only once the copies are written back and the host
// has let go of the device, so the caller may boot a guest from it.
func (d *GuestInfraDeliverer) Deliver(ctx context.Context, rootfsPath string, instance fastletinfra.PreparedInstance, blockDevice bool) error {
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

	device := rootfsPath
	if !blockDevice {
		loop, err := d.attachLoopDevice(ctx, rootfsPath)
		if err != nil {
			return err
		}
		defer loop.Close()
		device = loop.Name()
	}

	mountpoint, err := d.createMountpoint()
	if err != nil {
		return err
	}
	if _, err := d.runner.Run(ctx, "mount", device, mountpoint); err != nil {
		removeMountpoint(ctx, rootfsPath, mountpoint)
		return fmt.Errorf("mount guest rootfs for Infra delivery: %w", err)
	}

	err = d.copyMounts(ctx, rootfsPath, mountpoint, instance.Mounts, blockDevice)
	if err == nil {
		err = d.syncFilesystem(mountpoint)
	}
	return errors.Join(err, d.releaseMount(ctx, rootfsPath, device, mountpoint))
}

func (d *GuestInfraDeliverer) createMountpoint() (string, error) {
	mkTempDir := d.mkTempDir
	if mkTempDir == nil {
		mkTempDir = defaultInfraMountpoint
	}
	return mkTempDir()
}

// attachLoopDevice attaches imagePath to a loop device that stays attached
// until the returned file is closed. Holding it open keeps the kernel from
// giving the device to another image while Deliver waits for its release.
func (d *GuestInfraDeliverer) attachLoopDevice(ctx context.Context, imagePath string) (*os.File, error) {
	ensureLoops := d.ensureLoopDevices
	if ensureLoops == nil {
		ensureLoops = ensureLoopDevices
	}
	if err := ensureLoops(); err != nil {
		return nil, fmt.Errorf("prepare loop devices for Infra delivery: %w", err)
	}
	// Killing losetup on cancellation could leave the image attached for good.
	ctx = context.WithoutCancel(ctx)
	output, err := d.runner.Run(ctx, "losetup", "--find", "--show", "--nooverlap", imagePath)
	if err != nil {
		return nil, fmt.Errorf("attach guest rootfs to a loop device: %w", err)
	}
	device := strings.TrimSpace(string(output))
	loop, openErr := os.Open(device)
	// Detaching a loop device that is in use takes effect on its last close, so
	// the kernel also cleans up if Fastlet dies during the delivery.
	_, detachErr := d.runner.Run(ctx, "losetup", "--detach", device)
	if err := errors.Join(openErr, detachErr); err != nil {
		if loop != nil {
			_ = loop.Close()
		}
		return nil, fmt.Errorf("hold loop device %q for Infra delivery: %w", device, err)
	}
	return loop, nil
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

// releaseMount unmounts the guest rootfs and waits until no mount namespace
// uses device anymore. The unmount ignores cancellation of ctx, because a
// canceled delivery must not leave the rootfs mounted.
func (d *GuestInfraDeliverer) releaseMount(ctx context.Context, rootfsPath, device, mountpoint string) error {
	unmountCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), infraUnmountTimeout)
	defer cancel()
	if _, err := d.runner.Run(unmountCtx, "umount", mountpoint); err != nil {
		klog.FromContext(ctx).Error(err, "unmount guest rootfs failed after Infra delivery; retaining mountpoint to protect guest filesystem",
			"rootfs", rootfsPath, "mountpoint", mountpoint, "device", device)
		return fmt.Errorf("unmount guest rootfs after Infra delivery: %w", err)
	}
	// Remove the mountpoint before waiting: that makes the kernel detach copies of
	// the mount in other namespaces, except where a process still uses one.
	removeMountpoint(ctx, rootfsPath, mountpoint)
	if err := d.waitDeviceReleased(unmountCtx, device); err != nil {
		return fmt.Errorf("release guest rootfs after Infra delivery: %w", err)
	}
	return nil
}

// removeMountpoint removes only an empty directory: an interrupted mount(8) may
// have mounted the guest rootfs, and RemoveAll would delete the files in it.
func removeMountpoint(ctx context.Context, rootfsPath, mountpoint string) {
	if err := os.Remove(mountpoint); err != nil {
		klog.FromContext(ctx).V(2).Info("remove guest infra mountpoint failed",
			"rootfs", rootfsPath, "mountpoint", mountpoint, "err", err)
	}
}
