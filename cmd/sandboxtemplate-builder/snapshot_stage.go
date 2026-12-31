package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackerconfig"
)

const (
	// Snapshot create/load of multi-GiB memory images can take minutes.
	apiTimeout          = 5 * time.Minute
	snapshotReportName  = "snapshot-phases.json"
	consoleLogTailBytes = 4096
)

var errInstanceStart = errors.New("instance start failed")

type snapshotPhaseTimings struct {
	PCIEnabled           bool                      `json:"pciEnabled,omitempty"`
	KernelSHA256         string                    `json:"kernelSHA256,omitempty"`
	KernelCmdline        string                    `json:"kernelCmdline,omitempty"`
	GuestControl         *artifacts.VMGuestControl `json:"guestControl,omitempty"`
	BootToReadyMs        int64                     `json:"bootToReadyMs"`
	SnapshotCreateMs     int64                     `json:"snapshotCreateMs"`
	RestoreToHeartbeatMs int64                     `json:"restoreToHeartbeatMs"`
	CPUTemplate          string                    `json:"cpuTemplate"`
	FreePageReporting    bool                      `json:"freePageReporting"`
}

type snapshotStageInputs struct {
	kernel, rootfs, vmstate, memory, workdir string
	spec                                     apiv1alpha2.SandboxTemplateSpec
}

func stageBootAndSnapshot(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir, kernel, rootfs string) (string, string, snapshotPhaseTimings, error) {
	vmstate := filepath.Join(workdir, vmstateFileName)
	memory := filepath.Join(workdir, memoryFileName)
	specJSON, err := json.Marshal(spec)
	if err != nil {
		return "", "", snapshotPhaseTimings{}, err
	}
	executable, err := os.Executable()
	if err != nil {
		return "", "", snapshotPhaseTimings{}, err
	}
	command := exec.CommandContext(ctx, executable, "snapshot-stage", kernel, rootfs, vmstate, memory)
	command.Env = append(os.Environ(), specEnv+"="+string(specJSON), "FAST_SANDBOX_SELECTED_FIRECRACKER="+firecrackerBin)
	var output bytes.Buffer
	command.Stdout = io.MultiWriter(os.Stdout, &output)
	command.Stderr = io.MultiWriter(os.Stderr, &output)
	if err := command.Run(); err != nil {
		return "", "", snapshotPhaseTimings{}, fmt.Errorf("snapshot stage: %w: %s", err, output.String())
	}
	payload, err := os.ReadFile(filepath.Join(workdir, snapshotReportName))
	if err != nil {
		return "", "", snapshotPhaseTimings{}, fmt.Errorf("snapshot stage report: %w", err)
	}
	var phases snapshotPhaseTimings
	if err := json.Unmarshal(payload, &phases); err != nil {
		return "", "", snapshotPhaseTimings{}, fmt.Errorf("decode snapshot stage report: %w", err)
	}
	if phases.CPUTemplate == "" {
		return "", "", snapshotPhaseTimings{}, errors.New("snapshot stage report carries no CPU template")
	}
	return vmstate, memory, phases, nil
}

func loadSnapshotStageInputs(args []string) (snapshotStageInputs, error) {
	if len(args) != 4 {
		return snapshotStageInputs{}, fmt.Errorf("usage: sandbox-snapshot-stage <kernel> <rootfs> <vmstate> <memory>")
	}
	spec, err := loadSpec()
	if err != nil {
		return snapshotStageInputs{}, err
	}
	return snapshotStageInputs{
		kernel:  args[0],
		rootfs:  args[1],
		vmstate: args[2],
		memory:  args[3],
		workdir: resolveWorkdir(),
		spec:    spec,
	}, nil
}

func runSnapshotStage(ctx context.Context, args []string) error {
	if err := selectBuildVMM(ctx); err != nil {
		return err
	}
	in, err := loadSnapshotStageInputs(args)
	if err != nil {
		return err
	}
	if err := ensureBuildTapContext(ctx); err != nil {
		return err
	}
	defer deleteBuildTap()

	cleanupDrive, err := prepareSnapshotDrive(ctx, in)
	if err != nil {
		return err
	}
	defer cleanupDrive()

	vm, phases, err := runPreparationBoot(ctx, in)
	if err != nil {
		return err
	}
	if in.spec.Output.Mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		vm.stop()
		return writeSnapshotReport(in.workdir, in.spec, phases)
	}
	if err := captureAndValidateSnapshot(ctx, in, vm, &phases); err != nil {
		return err
	}
	return writeSnapshotReport(in.workdir, in.spec, phases)
}

// Stage the root drive under the relative snapshotDriveName ("rootfs.img") in
// workdir so vmstate records the same relative path consumers restore against.
func prepareSnapshotDrive(ctx context.Context, in snapshotStageInputs) (func(), error) {
	driveLink := filepath.Join(in.workdir, snapshotDriveName)
	_ = os.Remove(driveLink)
	if in.spec.Output.Mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		// Boot a private sparse copy so the published rootfs stays untouched.
		if err := copyVerificationDisk(ctx, in.rootfs, driveLink); err != nil {
			return nil, err
		}
		return func() { _ = os.Remove(driveLink) }, nil
	}
	if err := os.Symlink(in.rootfs, driveLink); err != nil {
		return nil, fmt.Errorf("link snapshot drive %s: %w", driveLink, err)
	}
	return func() {}, nil
}

func runPreparationBoot(ctx context.Context, in snapshotStageInputs) (*vmm, snapshotPhaseTimings, error) {
	bootLog := filepath.Join(in.workdir, "boot.console.log")
	bootSocket := filepath.Join(in.workdir, "boot.sock")
	phaseStarted := time.Now()

	pciEnabled := buildPCIEnabled(in.spec)
	bootArgs, err := buildGuestBootArgs(in.spec, pciEnabled)
	if err != nil {
		return nil, snapshotPhaseTimings{}, err
	}
	// Pin and hash the private kernel copy the VMM loads, not a mutable node path.
	pinnedKernel := filepath.Join(in.workdir, "boot-kernel")
	kernelSHA256, err := firecrackerconfig.PinKernel(in.kernel, pinnedKernel)
	if err != nil {
		return nil, snapshotPhaseTimings{}, err
	}
	defer os.Remove(pinnedKernel)

	vm, cpuTemplate, err := bootPreparationVM(ctx, bootSocket, bootLog, in.workdir, pinnedKernel, bootArgs, in.spec, pciEnabled)
	if err != nil {
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "boot", "durationMs", time.Since(phaseStarted).Milliseconds())
		return nil, snapshotPhaseTimings{}, err
	}
	marker, err := waitForAnyMarker(ctx, bootLog, readinessTimeout(in.spec), readyMarker, startupFailedMarker)
	if err != nil {
		vm.stop()
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "readiness", "durationMs", time.Since(phaseStarted).Milliseconds())
		return nil, snapshotPhaseTimings{}, err
	}
	if marker == startupFailedMarker {
		vm.stop()
		startupErr := formatStartupFailureError(bootLog)
		klog.ErrorS(startupErr, "snapshot stage phase failed", "phase", "readiness", "durationMs", time.Since(phaseStarted).Milliseconds())
		return nil, snapshotPhaseTimings{}, startupErr
	}
	bootToReadyMs := time.Since(phaseStarted).Milliseconds()

	freePageReporting, err := firecrackerconfig.ReadFreePageReportingSupport(bootLog)
	if err != nil {
		vm.stop()
		return nil, snapshotPhaseTimings{}, err
	}
	if !freePageReporting {
		klog.Warning(firecrackerconfig.FreePageReportingUnavailableWarning)
	}
	probeStarted := time.Now()
	control, err := probeNativeGuestControl(in.workdir)
	if err != nil {
		vm.stop()
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "guest-control-probe", "durationMs", time.Since(probeStarted).Milliseconds())
		return nil, snapshotPhaseTimings{}, err
	}
	return vm, snapshotPhaseTimings{
		PCIEnabled:        pciEnabled,
		KernelSHA256:      kernelSHA256,
		KernelCmdline:     bootArgs,
		GuestControl:      control,
		BootToReadyMs:     bootToReadyMs,
		CPUTemplate:       compatibilityCPUTemplate(cpuTemplate),
		FreePageReporting: freePageReporting,
	}, nil
}

func captureAndValidateSnapshot(ctx context.Context, in snapshotStageInputs, vm *vmm, phases *snapshotPhaseTimings) error {
	snapshotStarted := time.Now()
	if err := api(vm.socket, "PATCH", "/vm", map[string]string{"state": "Paused"}); err != nil {
		vm.stop()
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "snapshot-create", "durationMs", time.Since(snapshotStarted).Milliseconds())
		return err
	}
	if err := api(vm.socket, "PUT", "/snapshot/create", map[string]any{
		"snapshot_type": "Full",
		"snapshot_path": in.vmstate,
		"mem_file_path": in.memory,
	}); err != nil {
		vm.stop()
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "snapshot-create", "durationMs", time.Since(snapshotStarted).Milliseconds())
		return err
	}
	vm.stop()
	phases.SnapshotCreateMs = time.Since(snapshotStarted).Milliseconds()

	restoreStarted := time.Now()
	// Remove the preparation VMM's UDS before restore rebinds the same relative path.
	if phases.GuestControl != nil {
		if err := os.Remove(filepath.Join(in.workdir, guestControlSocketName)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	restoreLog := filepath.Join(in.workdir, "restore.console.log")
	restoreSocket := filepath.Join(in.workdir, "restore.sock")
	restored, err := startNativeVMM(ctx, restoreSocket, restoreLog, in.workdir, phases.PCIEnabled)
	if err != nil {
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "restore", "durationMs", time.Since(restoreStarted).Milliseconds())
		return err
	}
	defer restored.stop()

	if err := api(restored.socket, "PUT", "/snapshot/load", map[string]any{
		"snapshot_path": in.vmstate,
		"mem_backend": map[string]any{
			"backend_type": "File",
			"backend_path": in.memory,
		},
		"resume_vm": true,
	}); err != nil {
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "restore", "durationMs", time.Since(restoreStarted).Milliseconds())
		return err
	}
	// Init does not re-run after restore; verify liveness via the heartbeat loop.
	if _, err := waitForAnyMarker(ctx, restoreLog, restoreTimeout(in.spec), heartbeatMarker); err != nil {
		klog.ErrorS(err, "snapshot stage phase failed", "phase", "restore-heartbeat", "durationMs", time.Since(restoreStarted).Milliseconds())
		return err
	}
	if phases.GuestControl != nil {
		if err := verifyRestoredHelper(in.workdir, phases.GuestControl); err != nil {
			klog.ErrorS(err, "snapshot stage phase failed", "phase", "restore-probe", "durationMs", time.Since(restoreStarted).Milliseconds())
			return err
		}
	}
	phases.RestoreToHeartbeatMs = time.Since(restoreStarted).Milliseconds()
	return nil
}

func writeSnapshotReport(workdir string, spec apiv1alpha2.SandboxTemplateSpec, phases snapshotPhaseTimings) error {
	payload, err := json.Marshal(phases)
	if err != nil {
		return fmt.Errorf("marshal snapshot stage report: %w", err)
	}
	if err := os.WriteFile(filepath.Join(workdir, snapshotReportName), payload, 0o644); err != nil { //nolint:gosec // published stage report, world-readable like every staged artifact
		return fmt.Errorf("write snapshot stage report: %w", err)
	}
	mode := effectiveSnapshotMode(spec.Output.Mode)
	fields := []any{
		"format", spec.Output.Format,
		"mode", mode,
		"cpuTemplate", phases.CPUTemplate,
		"freePageReporting", phases.FreePageReporting,
		"bootToReadyMs", phases.BootToReadyMs,
		"snapshotCreateMs", phases.SnapshotCreateMs,
		"restoreToHeartbeatMs", phases.RestoreToHeartbeatMs,
	}
	if phases.GuestControl != nil {
		fields = append(fields, "guestControlVersion", phases.GuestControl.HelperVersion)
	}
	klog.InfoS("snapshot stage phases", fields...)
	return nil
}

type vmm struct {
	socket  string
	log     string
	process *exec.Cmd
}

func startNativeVMM(ctx context.Context, socketPath, logPath, workdir string, pciEnabled bool) (*vmm, error) {
	_ = os.Remove(socketPath)
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	defer func() { _ = logFile.Close() }()
	args := []string{"--api-sock", socketPath}
	if pciEnabled {
		args = append(args, "--enable-pci")
	}
	command := exec.CommandContext(ctx, firecrackerBin, args...)
	command.Dir = workdir
	command.Stdout = logFile
	command.Stderr = logFile
	if err := command.Start(); err != nil {
		return nil, err
	}
	vm := &vmm{socket: socketPath, log: logPath, process: command}
	if err := waitForFile(ctx, socketPath, 15*time.Second); err != nil {
		vm.stop()
		return nil, err
	}
	return vm, nil
}

func (vm *vmm) stop() {
	if vm.process != nil && vm.process.Process != nil {
		_ = vm.process.Process.Kill()
		_ = vm.process.Wait()
	}
}

func (vm *vmm) start() error {
	return api(vm.socket, "PUT", "/actions", map[string]string{"action_type": "InstanceStart"})
}

func cpuTemplateForVendor(vendor string) string {
	switch vendor {
	case artifacts.VendorGenuineIntel:
		return artifacts.CPUTemplateT2
	case artifacts.VendorAuthenticAMD:
		return artifacts.CPUTemplateT2A
	default:
		return ""
	}
}

// Try the vendor-native static CPU template first; if InstanceStart rejects it
// on an unlisted CPU model, retry with raw host CPUID ("").
func bootPreparationVM(ctx context.Context, socket, logPath, workdir, kernel, bootArgs string, spec apiv1alpha2.SandboxTemplateSpec, pciEnabled bool) (*vmm, string, error) {
	cpuVendor := artifacts.HostCPUIdentity().Vendor
	cpuTemplate := cpuTemplateForVendor(cpuVendor)
	vm, err := bootVMM(ctx, socket, logPath, workdir, kernel, bootArgs, spec, cpuTemplate, pciEnabled)
	if err == nil {
		return vm, cpuTemplate, nil
	}
	if !errors.Is(err, errInstanceStart) {
		return nil, "", err
	}
	klog.InfoS("InstanceStart failed with pinned static CPU template; retrying with host CPUID",
		"cpuTemplate", cpuTemplate, "cpuVendor", cpuVendor, "err", err)
	vm, err = bootVMM(ctx, socket, logPath, workdir, kernel, bootArgs, spec, "", pciEnabled)
	if err != nil {
		return nil, "", err
	}
	return vm, "", nil
}

func bootVMM(ctx context.Context, socket, logPath, workdir, kernel, bootArgs string, spec apiv1alpha2.SandboxTemplateSpec, cpuTemplate string, pciEnabled bool) (*vmm, error) {
	vm, err := startNativeVMM(ctx, socket, logPath, workdir, pciEnabled)
	if err != nil {
		return nil, err
	}
	if err := configureVM(vm, kernel, bootArgs, spec, cpuTemplate); err != nil {
		vm.stop()
		return nil, err
	}
	if spec.Output.Format == apiv1alpha2.ArtifactFormatNative {
		// Relative uds_path survives restore into a different per-instance cwd.
		_ = os.Remove(filepath.Join(workdir, guestControlSocketName))
		if err := api(vm.socket, "PUT", "/vsock", map[string]any{"guest_cid": 3, "uds_path": guestControlSocketName}); err != nil {
			vm.stop()
			return nil, err
		}
	}
	if err := vm.start(); err != nil {
		vm.stop()
		return nil, fmt.Errorf("%w: %w", errInstanceStart, err)
	}
	return vm, nil
}

func configureVM(vm *vmm, kernel, bootArgs string, spec apiv1alpha2.SandboxTemplateSpec, cpuTemplate string) error {
	vcpuCount, memSize, err := parseMachineResources(spec.Machine)
	if err != nil {
		return err
	}
	ops := firecrackerconfig.BuildBoot(firecrackerconfig.BuildBootSpec{
		KernelPath:    kernel,
		BootArgs:      bootArgs,
		VCPUCount:     vcpuCount,
		MemoryMiB:     memSize,
		SMT:           new(false),
		CPUTemplate:   cpuTemplate,
		RootfsDriveID: rootfsDirName,
		RootfsPath:    snapshotDriveName,
		TapName:       buildTap,
		GuestIface:    bakedGuestIface,
		GuestMAC:      bakedGuestMAC,
	})
	for _, op := range ops {
		if err := api(vm.socket, "PUT", op.Path, op.Body); err != nil {
			return firecrackerconfig.WrapBuildOpError(op.Path, err)
		}
	}
	return nil
}

func api(socketPath, method, path string, body any) error {
	var payload []byte
	var err error
	if body != nil {
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	connection, err := net.DialTimeout("unix", socketPath, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dial firecracker socket: %w", err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(apiTimeout)); err != nil {
		return err
	}
	request, err := http.NewRequest(method, "http://localhost"+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	if err := request.Write(connection); err != nil {
		return fmt.Errorf("firecracker API request %s %s: %w", method, path, err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), request)
	if err != nil {
		return fmt.Errorf("firecracker API response %s %s: %w", method, path, err)
	}
	defer response.Body.Close()
	content, _ := io.ReadAll(response.Body)
	if response.StatusCode >= 400 {
		return fmt.Errorf("firecracker API failed: %s %s -> %d: %s", method, path, response.StatusCode, strings.TrimSpace(string(content)))
	}
	return nil
}

func waitForFile(ctx context.Context, path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s", path)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func waitForAnyMarker(ctx context.Context, logPath string, timeout time.Duration, markers ...string) (string, error) {
	deadline := time.Now().Add(timeout)
	var offset int64
	var previousTail []byte
	overlap := 4096
	for _, marker := range markers {
		if len(marker) > overlap {
			overlap = len(marker)
		}
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if payload, newOffset, ok := readSince(logPath, offset); ok {
			offset = newOffset
			window := payload
			if len(previousTail) > 0 {
				window = append(append([]byte{}, previousTail...), payload...)
			}
			if matched := matchMarker(window, markers); matched != "" {
				return matched, nil
			}
			if len(payload) >= overlap {
				previousTail = payload[len(payload)-overlap:]
			} else {
				previousTail = append(previousTail, payload...)
				if len(previousTail) > overlap {
					previousTail = previousTail[len(previousTail)-overlap:]
				}
			}
		}
		if time.Now().After(deadline) {
			tail := readConsoleLogTail(logPath, consoleLogTailBytes)
			return "", fmt.Errorf("timed out waiting for %q in %s\n%s", strings.Join(markers, "|"), logPath, tail)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

func matchMarker(window []byte, markers []string) string {
	for _, marker := range markers {
		if bytes.Contains(window, []byte(marker)) {
			return marker
		}
	}
	return ""
}

func formatStartupFailureError(bootLog string) error {
	markerLine := lastMarkerLine(bootLog, startupFailedMarker)
	tail := readConsoleLogTail(bootLog, consoleLogTailBytes)
	if tail == "" || tail == markerLine {
		return fmt.Errorf("guest init startup failed: %s", markerLine)
	}
	return fmt.Errorf("guest init startup failed: %s\nconsole tail (%s):\n%s", markerLine, bootLog, tail)
}

func readConsoleLogTail(logPath string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	payload, err := os.ReadFile(logPath)
	if err != nil {
		return ""
	}
	if len(payload) > maxBytes {
		payload = payload[len(payload)-maxBytes:]
	}
	return strings.TrimSpace(string(payload))
}

func lastMarkerLine(logPath, marker string) string {
	payload, err := os.ReadFile(logPath)
	if err != nil {
		return marker
	}
	found := ""
	for _, line := range strings.Split(string(payload), "\n") {
		if strings.Contains(line, marker) {
			found = line
		}
	}
	if found == "" {
		return marker
	}
	return strings.TrimSpace(found)
}

func readSince(path string, offset int64) ([]byte, int64, bool) {
	handle, err := os.Open(path)
	if err != nil {
		return nil, offset, false
	}
	defer handle.Close()
	if stat, err := handle.Stat(); err == nil && stat.Size() < offset {
		offset = 0
	}
	if _, err := handle.Seek(offset, io.SeekStart); err != nil {
		return nil, 0, false
	}
	payload, err := io.ReadAll(handle)
	if err != nil {
		return nil, offset, false
	}
	return payload, offset + int64(len(payload)), true
}

func readinessTimeout(spec apiv1alpha2.SandboxTemplateSpec) time.Duration {
	if spec.Readiness.WarmupSeconds > 0 {
		return time.Duration(spec.Readiness.WarmupSeconds+60) * time.Second
	}
	return 300 * time.Second
}

// Scale restore wait with guest memory (~50 MB/s read speed + 2m margin, 5m floor).
func restoreTimeout(spec apiv1alpha2.SandboxTemplateSpec) time.Duration {
	timeout := 300 * time.Second
	if miB, err := parseMemoryMiB(spec.Machine.Memory); err == nil {
		if scaled := time.Duration(miB/50)*time.Second + 120*time.Second; scaled > timeout {
			timeout = scaled
		}
	}
	return timeout
}

func copyVerificationDisk(ctx context.Context, rootfs, destination string) error {
	if err := runCmdContext(ctx, "cp", "--reflink=auto", "--sparse=always", "--", rootfs, destination); err != nil {
		return fmt.Errorf("copy template disk for boot verification: %w", err)
	}
	return nil
}
