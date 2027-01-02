// Package main: build-flow Firecracker cold boot and snapshot capture.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fast-sandbox/internal/firecrackerconfig"
)

// This file encapsulates the build-flow Firecracker phase: inject an init
// script into the writable rootfs device, cold-boot a 1-shot microVM, wait
// for the guest workload to report readiness on the serial log, then pause
// and capture a Full snapshot (vmstate.bin + memfile).

const (
	// defaultBootArgs boots the first virtio-blk drive as / and hands control
	// to the injected init script. console=ttyS0 routes guest logs (including
	// the redis ready line) to the serial log file.
	defaultBootArgs = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw"

	// defaultInitPath is where the init script is written inside the rootfs.
	defaultInitPath = "/fsb-vm-init"

	// defaultReadyPattern is the redis-server readiness line on stdout.
	defaultReadyPattern = "Ready to accept connections"

	// buildVMID is the Firecracker --id of the one-shot build VM.
	buildVMID               = "fsb-vm-build"
	buildGuestControlSocket = "guest-control.sock"
)

func (options *buildOptions) kernelCmdline() string {
	if strings.TrimSpace(options.bootArgs) != "" {
		return options.bootArgs
	}
	args := defaultBootArgs
	if options.pciEnabled {
		args = strings.Replace(args, " pci=off", "", 1)
	}
	return args + " init=" + options.initPath
}

// defaultInitScript renders the init script baked into the rootfs for the
// redis sample: it mounts /proc and /sys, reports guest FPR kernel support,
// enters the image workdir and execs redis-server. --init-script-file replaces
// it for other images.
func defaultInitScript() string {
	return `#!/bin/sh
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
mount -t proc proc /proc 2>/dev/null
mount -t sysfs sysfs /sys 2>/dev/null
` + firecrackerconfig.RenderFreePageReportingCheck() + `cd /data 2>/dev/null
exec /usr/local/bin/redis-server --protected-mode no
`
}

// injectInitScript mounts the writable rootfs device, writes initPath (an
// absolute guest path) with mode 0755, syncs and unmounts. The script
// becomes part of the committed rootfs upper layer. The mount joins the
// rollback so the device is never detached while still mounted.
func injectInitScript(ctx context.Context, rootfsDevPath, mountPoint, initPath string, script []byte, undo *rollback) error {
	mounted, err := mountWritable(rootfsDevPath, mountPoint, mountReadWrite, undo)
	if err != nil {
		return err
	}
	if err := writeGuestFile(mountPoint, initPath, script, 0o755); err != nil {
		return err
	}
	syncFilesystem(mountPoint)
	return mounted.release(ctx)
}

// validateInitPath requires a clean absolute guest path that can be passed
// as a single init= kernel argument.
func validateInitPath(initPath string) error {
	if !filepath.IsAbs(initPath) || filepath.Clean(initPath) != initPath || initPath == "/" ||
		strings.ContainsAny(initPath, " \t\r\n") {
		return fmt.Errorf("--init-path must be a clean absolute guest file path without whitespace, got %q", initPath)
	}
	return nil
}

// writeGuestFile writes payload to guestPath inside the mounted guest
// filesystem at rootDir. The image is untrusted: every lookup goes through
// os.Root, so a symlink in the image (e.g. /init -> /host/etc/passwd or an
// absolute link) can never redirect the write onto the host. Whatever the
// image left at the final component (a symlink, a device node or FIFO that
// would route the write to host I/O, a hard link shared with another guest
// file) is unlinked and a fresh regular file is created with O_EXCL, so the
// script is only ever written into a new inode of the guest filesystem.
func writeGuestFile(rootDir, guestPath string, payload []byte, mode os.FileMode) error {
	if err := validateInitPath(guestPath); err != nil {
		return err
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return fmt.Errorf("open guest root %s: %w", rootDir, err)
	}
	defer root.Close()
	name := strings.TrimPrefix(guestPath, "/")
	if dir := filepath.Dir(name); dir != "." {
		if err := root.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create guest directory %s: %w", dir, err)
		}
	}
	if info, err := root.Lstat(name); err == nil {
		if info.IsDir() {
			return fmt.Errorf("guest path %s is a directory", guestPath)
		}
		if err := root.Remove(name); err != nil {
			return fmt.Errorf("replace guest %s %s: %w", info.Mode().Type(), guestPath, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect guest file %s: %w", guestPath, err)
	}
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("create guest file %s: %w", guestPath, err)
	}
	if _, err := file.Write(payload); err != nil {
		_ = file.Close()
		return fmt.Errorf("write guest file %s: %w", guestPath, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close guest file %s: %w", guestPath, err)
	}
	// The create mode is filtered by the umask.
	if err := root.Chmod(name, mode); err != nil {
		return fmt.Errorf("chmod guest file %s: %w", guestPath, err)
	}
	return nil
}

// coldBootAndSnapshot launches a 1-shot Firecracker on rootfsDevPath, waits
// for the ready pattern in the serial log, pauses the VM and captures a Full
// snapshot into snapDir. The drive is attached through the relative
// rootfs.dev link inside the Firecracker working directory, so the vmstate
// records no host device path. The Firecracker process is always stopped
// before returning; it also joins the rollback, so a VMM that could not be
// stopped keeps the rootfs device it holds attached. The produced file
// paths are returned.
func coldBootAndSnapshot(ctx context.Context, options *buildOptions, workDir, rootfsDevPath string, undo *rollback, progress *buildProgress) (vmstatePath, memfilePath string, err error) {
	progress.start("starting guest VM")
	runtimeDir := filepath.Join(workDir, "fc")
	if err := os.MkdirAll(runtimeDir, 0o750); err != nil {
		return "", "", fmt.Errorf("create firecracker runtime dir: %w", err)
	}
	apiSocket := filepath.Join(runtimeDir, apiSocketName)
	serialLog := filepath.Join(runtimeDir, serialLogName)
	if _, err := linkRootfsDrive(runtimeDir, rootfsDevPath); err != nil {
		return "", "", err
	}

	pinnedKernel := filepath.Join(runtimeDir, "boot-kernel")
	options.kernelSHA256, err = firecrackerconfig.PinKernel(options.kernel, pinnedKernel)
	if err != nil {
		return "", "", err
	}
	process, err := launchFirecracker(global.firecrackerBin, runtimeDir, apiSocket, buildVMID, serialLog, options.pciEnabled)
	if err != nil {
		return "", "", err
	}
	// The build VM never outlives this function, success or failure.
	undo.push(fmt.Sprintf("build VM (pid %d)", process.PID), func() error {
		return terminateProcess(process, firecrackerStopGrace)
	})
	defer func() {
		if stopErr := terminateProcess(process, firecrackerStopGrace); stopErr != nil && err == nil {
			err = fmt.Errorf("stop build VM: %w", stopErr)
		}
	}()

	client := newFirecrackerClient(apiSocket)
	defer client.close()
	readyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.waitReady(readyCtx); err != nil {
		return "", "", err
	}
	if err := configureBuildVM(ctx, client, options, pinnedKernel); err != nil {
		return "", "", err
	}

	progress.start("waiting for guest readiness")
	if err := waitSerialFor(ctx, serialLog, options.readyPattern, options.readyTimeout); err != nil {
		return "", "", err
	}
	freePageReporting, err := firecrackerconfig.ReadFreePageReportingSupport(serialLog)
	if err != nil {
		return "", "", err
	}
	options.freePageReporting = freePageReporting
	if !freePageReporting {
		fmt.Fprintln(os.Stderr, "warning:", firecrackerconfig.FreePageReportingUnavailableWarning)
	}

	if options.guestControlPort != 0 {
		progress.start("probing guest-control helper")
		options.guestControlVersion, err = probeRootfsHelper(ctx, filepath.Join(runtimeDir, buildGuestControlSocket), options.guestControlPort)
		if err != nil {
			return "", "", err
		}
	}
	progress.start("capturing VM snapshot")
	snapDir := filepath.Join(workDir, "snapshot")
	if err := os.MkdirAll(snapDir, 0o750); err != nil {
		return "", "", fmt.Errorf("create snapshot dir: %w", err)
	}
	vmstatePath = filepath.Join(snapDir, inDiskVMState)
	memfilePath = filepath.Join(snapDir, inDiskMemfile)
	if err := client.pause(ctx); err != nil {
		return "", "", fmt.Errorf("pause VM: %w", err)
	}
	if err := client.createSnapshot(ctx, snapshotCreateRequest{
		SnapshotType: "Full",
		SnapshotPath: vmstatePath,
		MemFilePath:  memfilePath,
	}); err != nil {
		return "", "", fmt.Errorf("create full snapshot: %w", err)
	}
	return vmstatePath, memfilePath, nil
}

func configureBuildVM(ctx context.Context, client *firecrackerClient, options *buildOptions, pinnedKernel string) error {
	vsockPath := ""
	if options.guestControlPort != 0 {
		vsockPath = buildGuestControlSocket
	}
	ops := firecrackerconfig.BuildBoot(firecrackerconfig.BuildBootSpec{
		KernelPath:    pinnedKernel,
		BootArgs:      options.kernelCmdline(),
		VCPUCount:     options.vcpu,
		MemoryMiB:     int64(options.memoryMB),
		RootfsDriveID: options.rootfsDriveID,
		RootfsPath:    rootfsDriveLink,
		TapName:       options.tapName,
		GuestIface:    "eth0",
		GuestMAC:      options.guestMAC,
		VsockUDSPath:  vsockPath,
	})
	for _, op := range ops {
		if err := client.do(ctx, "PUT", op.Path, op.Body, nil); err != nil {
			return firecrackerconfig.WrapBuildOpError(op.Path, err)
		}
	}
	if err := client.startInstance(ctx); err != nil {
		return fmt.Errorf("start instance: %w", err)
	}
	return nil
}

// waitSerialFor polls the serial log incrementally until pattern appears,
// ctx is canceled, or timeout expires; on timeout the log tail is included in
// the error for diagnosis.
func waitSerialFor(ctx context.Context, logPath, pattern string, timeout time.Duration) error {
	if strings.TrimSpace(pattern) == "" {
		return fmt.Errorf("ready pattern must not be empty")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	patternBytes := []byte(pattern)
	overlap := len(patternBytes)
	var offset int64
	var previousTail []byte

	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		chunk, newOffset, ok := readSerialSince(logPath, offset)
		if ok {
			if newOffset < offset {
				previousTail = nil
			}
			offset = newOffset
			if len(chunk) > 0 {
				window := chunk
				if len(previousTail) > 0 {
					window = make([]byte, 0, len(previousTail)+len(chunk))
					window = append(window, previousTail...)
					window = append(window, chunk...)
				}
				if bytes.Contains(window, patternBytes) {
					return nil
				}
				if len(window) >= overlap {
					previousTail = append(previousTail[:0], window[len(window)-overlap:]...)
				} else {
					previousTail = append(previousTail[:0], window...)
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("guest did not report %q within %s; serial log tail:\n%s",
				pattern, timeout, readSerialLogTail(logPath, 4096))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func readSerialSince(logPath string, offset int64) ([]byte, int64, bool) {
	file, err := os.Open(logPath)
	if err != nil {
		return nil, offset, false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, offset, false
	}
	if info.Size() < offset {
		offset = 0
	}
	if info.Size() == offset {
		return nil, offset, true
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return nil, offset, false
	}
	chunk, err := io.ReadAll(file)
	if err != nil {
		return nil, offset, false
	}
	return chunk, offset + int64(len(chunk)), true
}

func readSerialLogTail(logPath string, limit int) string {
	if limit <= 0 {
		return ""
	}
	file, err := os.Open(logPath)
	if err != nil {
		return ""
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return ""
	}
	window := int64(limit) + 1
	if info.Size() > window {
		if _, err := file.Seek(info.Size()-window, io.SeekStart); err != nil {
			return ""
		}
	}
	payload, err := io.ReadAll(file)
	if err != nil {
		return ""
	}
	return logTail(payload, limit)
}

// logTail returns the last limit bytes of payload for error messages.
func logTail(payload []byte, limit int) string {
	if len(payload) <= limit {
		return string(payload)
	}
	return "...\n" + string(payload[len(payload)-limit:])
}
