package firecracker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/firecracker/agent/hostready"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

const (
	// defaultRuntimeDrainMarkerTTL bounds how long a preStop drain marker
	// alone can fence a node if a pod is killed before completing termination.
	// Once sockets actually close, the socket probes maintain the fence.
	defaultRuntimeDrainMarkerTTL = 60 * time.Second
	runtimeDrainFileEnv          = "FAST_SANDBOX_RUNTIME_DRAIN_FILE"
)

func runtimeDrainMarkerPaths(agentSocket, ociSocket, explicitPath string, ociEnabled bool) []string {
	if explicitPath != "" {
		return []string{explicitPath}
	}
	if envPath := strings.TrimSpace(os.Getenv(runtimeDrainFileEnv)); envPath != "" {
		return []string{envPath}
	}
	var paths []string
	if agentSocket != "" {
		paths = append(paths, filepath.Join(filepath.Dir(agentSocket), agentprotocol.DrainMarkerFileName))
	}
	if ociEnabled && ociSocket != "" {
		ociMarker := filepath.Join(filepath.Dir(ociSocket), agentprotocol.DrainMarkerFileName)
		if len(paths) == 0 || paths[0] != ociMarker {
			paths = append(paths, ociMarker)
		}
	}
	return paths
}

func checkRuntimeDrainMarkers(paths []string, now time.Time) error {
	for _, path := range paths {
		if path == "" {
			continue
		}
		info, err := os.Stat(path)
		if err != nil || info == nil {
			continue
		}
		if now.Sub(info.ModTime()) <= defaultRuntimeDrainMarkerTTL {
			return fmt.Errorf("node runtime is draining (%s)", path)
		}
	}
	return nil
}

// bootPollInterval is the VM state polling interval after start/resume.
const bootPollInterval = 250 * time.Millisecond

func isPathWithinDir(target, dir string) bool {
	if target == "" || dir == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(target))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// defaultImageGCInterval bounds the image cache by usage without coupling GC
// to Sandbox lifecycle events.
const defaultImageGCInterval = time.Hour

func validateConfig(config runtimecatalog.FirecrackerConfig) error {
	if config.VMMDir != "" && (!filepath.IsAbs(config.VMMDir) || filepath.Base(config.BinaryPath) != "firecracker") {
		return fmt.Errorf("%w: managed VMMs require an absolute vmmDir and binary basename firecracker", ErrInvalidConfig)
	}
	// KernelPath is optional (#84): only direct-boot operators pin it.
	if config.BinaryPath == "" || config.RootfsPath == "" || config.StateRoot == "" {
		return fmt.Errorf("%w: firecracker binary, rootfs, and state root are required", ErrInvalidConfig)
	}
	if config.DefaultVCPUs < 1 || config.DefaultMemory == "" || config.BootTimeoutSeconds < 1 {
		return fmt.Errorf("%w: firecracker boot profile requires vCPUs, memory, and boot timeout", ErrInvalidConfig)
	}
	return nil
}

func probeFirecrackerCapabilities(
	ctx context.Context,
	profile runtimecatalog.RuntimeProfile,
	config runtimecatalog.FirecrackerConfig,
	stat func(string) (os.FileInfo, error),
	agentClientFn func() (AgentClient, error),
	drainPaths []string,
	now time.Time,
) CapabilityReport {
	if stat == nil {
		stat = os.Stat
	}
	report := CapabilityReport{Runtime: profile.Name, ProfileHash: profile.ProfileHash, State: runtimecatalog.CapabilityReady}
	if profile.Capabilities.DefaultState == runtimecatalog.CapabilityUnsupported {
		report.State = runtimecatalog.CapabilityUnsupported
		report.Reason = profile.Capabilities.Reason
		report.Message = "firecracker runtime profile is registered but its production capability gate is not enabled"
		return report
	}
	checks := []struct {
		path   string
		reason string
	}{
		{"/dev/kvm", "KVMUnavailable"},
		{"/dev/net/tun", "TapDeviceUnavailable"},
		{config.BinaryPath, "RuntimeBinaryUnavailable"},
	}
	// Probe only standalone operator-pinned kernel paths; a managed subdir
	// under VMMDir (e.g. {vmmDir}/kernels) is optional for Full restores and
	// checked on rootfs-only cold boots so rolling upgrades do not degrade nodes.
	if config.KernelPath != "" && !isPathWithinDir(config.KernelPath, config.VMMDir) {
		checks = append(checks, struct {
			path   string
			reason string
		}{config.KernelPath, "RuntimeKernelUnavailable"})
	}
	if config.JailerPath != "" {
		checks = append(checks, struct {
			path   string
			reason string
		}{config.JailerPath, "RuntimeJailerUnavailable"})
	}
	for _, check := range checks {
		if _, err := stat(check.path); err != nil {
			report.Missing = append(report.Missing, check.path)
			if report.Reason == "" {
				report.Reason = check.reason
			}
		}
	}
	if len(report.Missing) > 0 {
		report.State = runtimecatalog.CapabilityDegraded
		report.Message = fmt.Sprintf("firecracker runtime dependencies are unavailable: %v", report.Missing)
		return report
	}
	if err := checkRuntimeDrainMarkers(drainPaths, now); err != nil {
		report.State = runtimecatalog.CapabilityDegraded
		report.Reason = "RuntimeDraining"
		report.Message = err.Error()
		return report
	}
	if agentClientFn != nil {
		agent, err := agentClientFn()
		if err != nil {
			report.State = runtimecatalog.CapabilityDegraded
			report.Reason = "AgentUnavailable"
			report.Message = fmt.Sprintf("firecracker runtime-agent client error: %v", err)
			return report
		}
		if agent != nil {
			healthCtx, cancel := context.WithTimeout(ctx, agentHealthTimeout)
			defer cancel()
			if err := agent.Health(healthCtx); err != nil {
				report.State = runtimecatalog.CapabilityDegraded
				report.Reason = "AgentUnavailable"
				report.Message = err.Error()
				return report
			}
		}
	}
	if os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled {
		healthCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := hostready.CheckOCI(healthCtx); err != nil {
			report.State = runtimecatalog.CapabilityDegraded
			report.Reason = "OCIRuntimeUnavailable"
			report.Message = err.Error()
			return report
		}
	}
	report.Reason = "RuntimeDriverReady"
	report.Message = "firecracker runtime host dependencies are ready"
	return report
}

func startStage(ctx context.Context, name string) (context.Context, func(error)) {
	stageContext, span := observability.Start(ctx, "fastlet.firecracker."+name)
	return stageContext, func(err error) { observability.End(span, err) }
}

// firecrackerSocketWaitTimeout bounds the time between process launch and API
// socket readiness.
const firecrackerSocketWaitTimeout = 5 * time.Second

// validateManifestGuestNetwork checks the baked guest network of a template
// against the slot data plane it is restored into. The guest address,
// gateway, and netmask are frozen in the snapshot while the runtime CIDR
// comes from the environment: on a mismatch the guest keeps a half-working
// data plane (its frozen gateway no longer terminates DNS, the baked
// address escapes the IPAM reservation and can shadow another slot), so the
// restore must fail loudly instead.
func validateManifestGuestNetwork(slot *fastletnetwork.Slot, network manifestGuestNetwork) error {
	prefix, err := netip.ParsePrefix(slot.PrivateCIDR)
	if err != nil {
		return fmt.Errorf("%w: parse slot private CIDR %q: %w", ErrInvalidConfig, slot.PrivateCIDR, err)
	}
	address, err := netip.ParseAddr(network.IP)
	if err != nil || !address.Is4() {
		return fmt.Errorf("%w: invalid baked guest IP %q", ErrInvalidConfig, network.IP)
	}
	if !prefix.Contains(address) {
		return fmt.Errorf("%w: baked guest IP %s is outside the private CIDR %s", ErrInvalidConfig, network.IP, slot.PrivateCIDR)
	}
	// The guest-VM IPAM reserves exactly gateway + 2; any other baked
	// address can be handed to another slot and shadowed by its netns.
	conventional, err := fastletnetwork.BakedGuestIP(slot)
	if err != nil {
		return fmt.Errorf("%w: derive reserved guest address: %w", ErrInvalidConfig, err)
	}
	if network.IP != conventional {
		return fmt.Errorf("%w: baked guest IP %s does not match the reserved address %s (gateway + 2); rebuild the template or align FAST_SANDBOX_NETWORK_CIDR", ErrInvalidConfig, network.IP, conventional)
	}
	if network.Gateway != "" && network.Gateway != slot.Gateway {
		return fmt.Errorf("%w: baked guest gateway %s does not match the runtime gateway %s (guest DNS and proxy-ARP termination break)", ErrInvalidConfig, network.Gateway, slot.Gateway)
	}
	if network.Netmask != "" {
		bits, ok := netmaskBits(network.Netmask)
		if !ok {
			return fmt.Errorf("%w: invalid baked guest netmask %q", ErrInvalidConfig, network.Netmask)
		}
		if bits != prefix.Bits() {
			return fmt.Errorf("%w: baked guest netmask %s (/%d) does not match the private CIDR %s (/%d)", ErrInvalidConfig, network.Netmask, bits, slot.PrivateCIDR, prefix.Bits())
		}
	}
	return nil
}

// netmaskBits converts a dotted IPv4 netmask to its prefix length; it
// reports false for malformed or non-contiguous masks.
func netmaskBits(mask string) (int, bool) {
	address := net.ParseIP(mask)
	if address == nil || address.To4() == nil {
		return 0, false
	}
	ones, bits := net.IPMask(address.To4()).Size()
	if ones == 0 || bits != 32 {
		return 0, false
	}
	return ones, true
}

func removeJailRootDir(stateRoot, binaryPath, jailerPath, sandboxID string) error {
	if jailerPath == "" || stateRoot == "" || binaryPath == "" || sandboxID == "" {
		return nil
	}
	root := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), filepath.Base(binaryPath), truncatedSandboxID(sandboxID))
	// Release the spill bind before recursive removal: RemoveAll would
	// otherwise descend into the SHARED spill root and delete other
	// sandboxes' dumps.
	_ = unmountPath(filepath.Join(root, jailerSpillDirName))
	// alignJailKVM installs a bind mount after the jailer has prepared dev/kvm.
	// A memcg OOM can kill the VMM before the jailer tears that mount down, so
	// detach it explicitly before RemoveAll or the otherwise-dead jail leaks.
	_ = unmountPath(jailedKVMDevicePath(root))
	for _, target := range []string{rootfsDeviceName, rootfsImageName, jailerRootfsKernelName, filepath.Join(jailerChrootSnapshotsDir, vmstateSnapshotName), filepath.Join(jailerChrootSnapshotsDir, memorySnapshotName)} {
		_ = unmountPath(filepath.Join(root, target))
	}
	detachJailVolumeMounts(root)
	if err := os.RemoveAll(filepath.Dir(root)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

const (
	// socketPollInitialInterval and socketPollMaxInterval bound the exponential
	// backoff while waiting for Firecracker to listen on its API Unix socket.
	socketPollInitialInterval = 2 * time.Millisecond
	socketPollMaxInterval     = 20 * time.Millisecond
	bootPollInitialInterval   = 5 * time.Millisecond
)

// Firecracker creates the socket path at bind time. The first API request
// can still get ECONNREFUSED until the VMM calls listen.
func waitForAPISocket(ctx context.Context, socketPath string, timeout time.Duration) error {
	dialer := net.Dialer{Deadline: time.Now().Add(timeout)}
	interval := socketPollInitialInterval
	for {
		conn, err := dialer.DialContext(ctx, "unix", socketPath)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		remaining := time.Until(dialer.Deadline)
		if remaining <= 0 {
			return fmt.Errorf("socket %s not ready within %s: %w", socketPath, timeout, err)
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED) {
			return err
		}
		wait := min(interval, remaining)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		interval = min(interval*2, socketPollMaxInterval)
	}
}

// readProcessLog returns the tail of the firecracker process log, or an empty
// string when no log is available.
func readProcessLog(stateDir string) string {
	payload, err := os.ReadFile(filepath.Join(stateDir, processLogName))
	if err != nil {
		return ""
	}
	tail := payload
	if len(tail) > 4096 {
		tail = tail[len(tail)-4096:]
	}
	return "\nfirecracker process log:\n" + string(tail)
}

// resumeVM resumes a microVM restored from a snapshot and waits until it is
// Running. v1.16 does not allow InstanceStart after snapshot/load ("the
// requested operation is not supported after starting the microVM"); the
// restore leaves the VM Paused and PATCH /vm {"state":"Resumed"} resumes it.
func resumeVM(ctx context.Context, client *Client, timeoutSeconds int32) (int, error) {
	if err := client.Resume(ctx); err != nil {
		return 0, fmt.Errorf("resume Firecracker instance: %w", err)
	}
	return waitVMRunning(ctx, client, timeoutSeconds)
}

// waitVMRunning polls the VM state until it reports Running, backing off
// exponentially from 5 ms to bootPollInterval.
func waitVMRunning(ctx context.Context, client *Client, timeoutSeconds int32) (int, error) {
	deadline := time.Now().Add(time.Duration(timeoutSeconds) * time.Second)
	polls := 0
	interval := bootPollInitialInterval
	for {
		state, err := client.VMState(ctx)
		if err != nil {
			return polls, fmt.Errorf("query Firecracker VM state: %w", err)
		}
		polls++
		if state == vmRunning {
			return polls, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return polls, fmt.Errorf("%w: Firecracker VM did not reach Running within %ds (state %q)", ErrRuntimeNotInitialized, timeoutSeconds, state)
		}
		timer := time.NewTimer(min(interval, remaining))
		select {
		case <-ctx.Done():
			timer.Stop()
			return polls, ctx.Err()
		case <-timer.C:
		}
		interval = min(interval*2, bootPollInterval)
	}
}

// resolveMachineConfig maps the Sandbox resource profile to Firecracker
// machine configuration, falling back to runtime defaults.
func resolveMachineConfig(spec fastletapi.SandboxRuntimeLimits, config runtimecatalog.FirecrackerConfig) (MachineConfigRequest, error) {
	request := MachineConfigRequest{VCPUs: int(config.DefaultVCPUs), MemSizeMiB: defaultMemoryMiB(config.DefaultMemory)}
	if spec.CPU != "" {
		quantity, err := resource.ParseQuantity(spec.CPU)
		if err != nil {
			return MachineConfigRequest{}, fmt.Errorf("%w: invalid CPU %q", ErrInvalidConfig, spec.CPU)
		}
		millis := quantity.MilliValue()
		request.VCPUs = int(math.Ceil(float64(millis) / 1000.0))
		if request.VCPUs < 1 {
			return MachineConfigRequest{}, fmt.Errorf("%w: CPU %q yields no vCPU", ErrInvalidConfig, spec.CPU)
		}
	}
	if spec.Memory != "" {
		quantity, err := resource.ParseQuantity(spec.Memory)
		if err != nil {
			return MachineConfigRequest{}, fmt.Errorf("%w: invalid memory %q", ErrInvalidConfig, spec.Memory)
		}
		request.MemSizeMiB = int(math.Ceil(float64(quantity.Value()) / (1024.0 * 1024.0)))
		if request.MemSizeMiB < 1 {
			return MachineConfigRequest{}, fmt.Errorf("%w: memory %q yields no MiB", ErrInvalidConfig, spec.Memory)
		}
	}
	return request, nil
}

func defaultMemoryMiB(memory string) int {
	quantity, err := resource.ParseQuantity(memory)
	if err != nil {
		return 512
	}
	mib := int(math.Ceil(float64(quantity.Value()) / (1024.0 * 1024.0)))
	if mib < 1 {
		return 512
	}
	return mib
}

func killPID(pid int) error {
	if pid <= 0 {
		return nil
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return process.Kill()
}

// pidAlive probes process existence with signal 0.
func pidAlive(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return process.Signal(syscall.Signal(0))
}

func prepareSnapshotSpillAt(jailRoot, spillRoot string) {
	if spillRoot == "" {
		return
	}
	spillMount := filepath.Join(jailRoot, jailerSpillDirName)
	// The bind target must exist before MS_BIND (the jail root only
	// carries snapshots/ from prepareJailRoot).
	if err := os.MkdirAll(spillRoot, 0o750); err != nil {
		klog.InfoS("prepare snapshot spill root failed; spilling disabled", "spillRoot", spillRoot, "err", err)
	} else if err := os.MkdirAll(spillMount, 0o750); err != nil {
		klog.InfoS("create the jail spill mount point failed; spilling disabled", "err", err)
	} else if err := bindMount(spillRoot, spillMount); err != nil {
		klog.InfoS("bind the snapshot spill root into the jail root failed; spilling disabled", "err", err)
	}
}
