package network

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	execRunnerWaitDelay              = 2 * time.Second
	defaultMaxConcurrentNetNSDestroy = 16
)

// Shared iproute2 literals used to build `ip` command lines.
const (
	// netDevFlag is the `ip` argument naming the target device.
	netDevFlag = "dev"
	// linkSubcommand is the `ip link` object subcommand.
	linkSubcommand = "link"
	// ipObjectNetns is the `ip netns` object name.
	ipObjectNetns = "netns"
	// execSubcommand is the `ip netns exec` subcommand.
	execSubcommand = "exec"
	// ipSetSubcommand is the `ip link set` device configuration subcommand.
	ipSetSubcommand = "set"
	// ipAddSubcommand is the `ip ... add` creation subcommand.
	ipAddSubcommand = "add"
	// ipMTUArg is the `ip link ... mtu` argument.
	ipMTUArg = "mtu"
	// eth0Name is the in-namespace name of the sandbox interface.
	eth0Name = "eth0"
)

type CommandRunner interface {
	Run(ctx context.Context, command string, args ...string) ([]byte, error)
}

// inputCommandRunner can send a restore transaction without a shell or a
// temporary file. Existing injected runners can retain the legacy path.
type inputCommandRunner interface {
	RunInput(ctx context.Context, input []byte, command string, args ...string) ([]byte, error)
}

type ExecRunner struct{}

func (ExecRunner) Run(ctx context.Context, command string, args ...string) ([]byte, error) {
	return ExecRunner{}.RunInput(ctx, nil, command, args...)
}

func (ExecRunner) RunInput(ctx context.Context, input []byte, command string, args ...string) ([]byte, error) {
	process := exec.CommandContext(ctx, command, args...)
	// Isolate subprocesses in their own process group and bound pipe drain so
	// canceled commands kill descendants and never hang Wait on leaked FDs.
	process.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	process.Cancel = func() error {
		if process.Process == nil {
			return nil
		}
		if err := syscall.Kill(-process.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	process.WaitDelay = execRunnerWaitDelay
	if input != nil {
		process.Stdin = bytes.NewReader(input)
	}
	output, err := process.CombinedOutput()
	if err != nil {
		return output, fmt.Errorf("%s %s: %w: %s", command, strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
	return output, nil
}

type LinuxDriverConfig struct {
	Runner                 CommandRunner
	ResolverPath           string
	IPCommand              string
	IPTablesCommand        string
	IPTablesRestoreCommand string
	SysctlCommand          string
}

type LinuxNetNSDriver struct {
	runner                 CommandRunner
	inputRunner            inputCommandRunner
	restoreRunner          inputCommandRunner
	resolverPath           string
	ipCommand              string
	iptablesCommand        string
	iptablesRestoreCommand string
	sysctlCommand          string

	hostMu           sync.Mutex
	readyBridge      string
	readyGatewayCIDR string
	readyPrivateCIDR string
	readyEgress      string

	// destroySem bounds concurrent iproute2 subprocess teardowns so burst
	// sandbox deletions do not storm the kernel's global rtnl_lock / cleanup_net.
	destroySem chan struct{}
}

func NewLinuxNetNSDriver(config LinuxDriverConfig) *LinuxNetNSDriver {
	if config.Runner == nil {
		config.Runner = ExecRunner{}
	}
	if config.ResolverPath == "" {
		config.ResolverPath = "/etc/resolv.conf"
	}
	if config.IPCommand == "" {
		config.IPCommand = "ip"
	}
	if config.IPTablesCommand == "" {
		config.IPTablesCommand = "iptables"
	}
	if config.IPTablesRestoreCommand == "" {
		config.IPTablesRestoreCommand = config.IPTablesCommand + "-restore"
	}
	if config.SysctlCommand == "" {
		config.SysctlCommand = "sysctl"
	}
	inputRunner, _ := config.Runner.(inputCommandRunner)
	restoreRunner := inputRunner
	switch config.Runner.(type) {
	case ExecRunner, *ExecRunner:
		if _, err := exec.LookPath(config.IPTablesRestoreCommand); err != nil {
			restoreRunner = nil
		}
	}
	return &LinuxNetNSDriver{
		runner: config.Runner, inputRunner: inputRunner, restoreRunner: restoreRunner,
		resolverPath: config.ResolverPath, ipCommand: config.IPCommand,
		iptablesCommand: config.IPTablesCommand, iptablesRestoreCommand: config.IPTablesRestoreCommand,
		sysctlCommand: config.SysctlCommand,
		destroySem:    make(chan struct{}, defaultMaxConcurrentNetNSDestroy),
	}
}

func (d *LinuxNetNSDriver) runIPBatch(ctx context.Context, netns string, commands [][]string) error {
	if len(commands) == 0 {
		return nil
	}
	if d.inputRunner != nil {
		var buf bytes.Buffer
		for _, args := range commands {
			buf.WriteString(strings.Join(args, " "))
			buf.WriteByte('\n')
		}
		batchArgs := []string{"-batch", "-"}
		if netns != "" {
			batchArgs = []string{"-n", netns, "-batch", "-"}
		}
		_, err := d.inputRunner.RunInput(ctx, buf.Bytes(), d.ipCommand, batchArgs...)
		return err
	}
	for _, args := range commands {
		runArgs := args
		if netns != "" {
			runArgs = append([]string{"-n", netns}, args...)
		}
		if _, err := d.runner.Run(ctx, d.ipCommand, runArgs...); err != nil {
			return err
		}
	}
	return nil
}

func (d *LinuxNetNSDriver) restoreIPTables(ctx context.Context, netns, payload string) error {
	if d.restoreRunner == nil {
		return fmt.Errorf("iptables batch restore requires a stdin command runner")
	}
	_, err := d.restoreRunner.RunInput(ctx, []byte(payload), d.ipCommand,
		ipObjectNetns, execSubcommand, netns, d.iptablesRestoreCommand, "--noflush")
	return err
}

func (d *LinuxNetNSDriver) prepareBaseNetwork(ctx context.Context, slot *Slot, extraNSCommands [][]string) error {
	if err := validateLinuxSlot(slot); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(slot.NetNSPath), 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(slot.DNSPath), 0o750); err != nil {
		return err
	}
	resolver, err := os.ReadFile(d.resolverPath)
	if err != nil {
		return fmt.Errorf("read resolver configuration: %w", err)
	}
	if err := os.WriteFile(slot.DNSPath, resolver, 0o644); err != nil { //nolint:gosec // resolv.conf is bind-mounted into sandboxes and read by the guest init
		return fmt.Errorf("write slot resolver configuration: %w", err)
	}

	if err := d.ensureHostNetwork(ctx, slot); err != nil {
		return err
	}
	if _, err := d.runner.Run(ctx, d.ipCommand, ipObjectNetns, ipAddSubcommand, slot.NetNSName); err != nil {
		return err
	}
	hostCommands := [][]string{
		{linkSubcommand, ipAddSubcommand, slot.HostVeth, ipMTUArg, strconv.Itoa(slot.MTU), "type", "veth", "peer", "name", slot.PeerVeth},
		{linkSubcommand, ipSetSubcommand, slot.HostVeth, "master", slot.Bridge},
		{linkSubcommand, ipSetSubcommand, slot.HostVeth, "up"},
		{linkSubcommand, ipSetSubcommand, slot.PeerVeth, ipObjectNetns, slot.NetNSName},
	}
	if err := d.runIPBatch(ctx, "", hostCommands); err != nil {
		return err
	}
	nsCommands := make([][]string, 0, 6+len(extraNSCommands))
	nsCommands = append(nsCommands,
		[]string{linkSubcommand, ipSetSubcommand, "lo", "up"},
		[]string{linkSubcommand, ipSetSubcommand, slot.PeerVeth, "name", eth0Name},
		[]string{linkSubcommand, ipSetSubcommand, eth0Name, ipMTUArg, strconv.Itoa(slot.MTU)},
		[]string{"addr", ipAddSubcommand, slot.Address, netDevFlag, eth0Name},
		[]string{linkSubcommand, ipSetSubcommand, eth0Name, "up"},
		[]string{"route", ipAddSubcommand, "default", "via", slot.Gateway, netDevFlag, eth0Name},
	)
	nsCommands = append(nsCommands, extraNSCommands...)
	return d.runIPBatch(ctx, slot.NetNSName, nsCommands)
}

func (d *LinuxNetNSDriver) Prepare(ctx context.Context, slot *Slot) error {
	if err := d.prepareBaseNetwork(ctx, slot, nil); err != nil {
		return err
	}
	// A Sandbox cannot reach a sibling private IP. The gateway remains
	// reachable for egress, and Fastlet Proxy ingress is unaffected.
	if d.restoreRunner != nil {
		payload := fmt.Sprintf(
			"*filter\n-A OUTPUT -d %s/32 -j ACCEPT\n-A OUTPUT -d %s -j REJECT\nCOMMIT\n",
			slot.Gateway, slot.PrivateCIDR,
		)
		return d.restoreIPTables(ctx, slot.NetNSName, payload)
	}
	if _, err := d.runner.Run(ctx, d.ipCommand, ipObjectNetns, execSubcommand, slot.NetNSName,
		d.iptablesCommand, "-A", "OUTPUT", "-d", slot.Gateway+"/32", "-j", "ACCEPT"); err != nil {
		return err
	}
	if _, err := d.runner.Run(ctx, d.ipCommand, ipObjectNetns, execSubcommand, slot.NetNSName,
		d.iptablesCommand, "-A", "OUTPUT", "-d", slot.PrivateCIDR, "-j", "REJECT"); err != nil {
		return err
	}
	return nil
}

func (d *LinuxNetNSDriver) Validate(ctx context.Context, slot *Slot) error {
	if err := validateLinuxSlot(slot); err != nil {
		return err
	}
	if _, err := os.Stat(slot.NetNSPath); err != nil {
		return fmt.Errorf("network namespace mount: %w", err)
	}
	if _, err := os.Stat(slot.DNSPath); err != nil {
		return fmt.Errorf("resolver state: %w", err)
	}
	if _, err := d.runner.Run(ctx, d.ipCommand, linkSubcommand, "show", netDevFlag, slot.HostVeth); err != nil {
		return err
	}
	if _, err := d.runner.Run(ctx, d.ipCommand, "-n", slot.NetNSName, "addr", "show", netDevFlag, eth0Name); err != nil {
		return err
	}
	return nil
}

func (d *LinuxNetNSDriver) Destroy(ctx context.Context, slot *Slot) error {
	if slot == nil {
		return nil
	}
	if d.destroySem != nil {
		select {
		case d.destroySem <- struct{}{}:
			defer func() { <-d.destroySem }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var result error
	// Delete the host-side veth BEFORE the namespace: its peer lives inside
	// the netns, and deleting the namespace while the veth pair is still
	// attached can fail with EBUSY, leaving a stale namespace on the shared
	// bridge that still owns the slot IP (it then answers ARP/pings for the
	// slot and shadows the live netns). Removing the host end tears the peer
	// out of the namespace first.
	if slot.HostVeth != "" {
		if _, err := d.runner.Run(ctx, d.ipCommand, linkSubcommand, "delete", slot.HostVeth); err != nil && !isMissingNetworkResource(err) {
			result = errors.Join(result, err)
		}
	}
	// The host-side neighbour entry for the slot IP survives the veth: with
	// the next owner of the reused private address it stays STALE and points
	// at the dead veth MAC, so frames are flooded to a gone port and dropped
	// until ARP re-resolves. Remove it eagerly (best-effort: a missing entry
	// or an unresolvable device is not a destroy failure).
	if slot.IP != "" && slot.Bridge != "" {
		_, _ = d.runner.Run(ctx, d.ipCommand, "neigh", "del", slot.IP, netDevFlag, slot.Bridge)
	}
	if slot.NetNSName != "" {
		if err := d.deleteSlotNetNS(ctx, slot); err != nil && !isMissingNetworkResource(err) {
			result = errors.Join(result, err)
		}
	}
	if slot.DNSPath != "" {
		if err := os.Remove(slot.DNSPath); err != nil && !os.IsNotExist(err) {
			result = errors.Join(result, err)
		}
	}
	return result
}

// ensureHostNetwork serializes and caches one-time host bridge and MASQUERADE
// setup so parallel slot preparations neither race on bridge/iptables creation
// nor repeat six host-namespace execs on every slot.
func (d *LinuxNetNSDriver) ensureHostNetwork(ctx context.Context, slot *Slot) error {
	d.hostMu.Lock()
	defer d.hostMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	gwPrefix := gatewayPrefix(slot)
	if d.readyBridge == slot.Bridge &&
		d.readyGatewayCIDR == gwPrefix &&
		d.readyPrivateCIDR == slot.PrivateCIDR &&
		d.readyEgress != "" &&
		(slot.EgressDevice == "" || slot.EgressDevice == d.readyEgress) {
		if slot.EgressDevice == "" {
			slot.EgressDevice = d.readyEgress
		}
		return nil
	}
	if err := d.ensureBridge(ctx, slot); err != nil {
		return err
	}
	if err := d.ensureEgress(ctx, slot); err != nil {
		return err
	}
	d.readyBridge = slot.Bridge
	d.readyGatewayCIDR = gwPrefix
	d.readyPrivateCIDR = slot.PrivateCIDR
	d.readyEgress = slot.EgressDevice
	return nil
}

func (d *LinuxNetNSDriver) ensureBridge(ctx context.Context, slot *Slot) error {
	if _, err := d.runner.Run(ctx, d.ipCommand, linkSubcommand, "show", netDevFlag, slot.Bridge); err != nil {
		// Without an explicit MAC, Linux can change the gateway address when a
		// slot veth leaves the bridge, stranding other slots' neighbour entries.
		mac := net.HardwareAddr{0x02, 0, 0, 0, 0, 0}
		_, _ = rand.Read(mac[1:])
		if _, addErr := d.runner.Run(ctx, d.ipCommand, linkSubcommand, ipAddSubcommand, slot.Bridge, "address", mac.String(), "type", "bridge"); addErr != nil && !isAlreadyExistsNetworkError(addErr) {
			return addErr
		}
		if _, addrErr := d.runner.Run(ctx, d.ipCommand, "addr", ipAddSubcommand, gatewayPrefix(slot), netDevFlag, slot.Bridge); addrErr != nil && !isAlreadyExistsNetworkError(addrErr) {
			return addrErr
		}
	}
	_, err := d.runner.Run(ctx, d.ipCommand, linkSubcommand, ipSetSubcommand, slot.Bridge, "up")
	if err != nil {
		return err
	}
	// Disable multicast snooping on the shared bridge to reduce rtnl_lock work
	// across hundreds of churning veth ports. Best-effort: tuning must never
	// fail slot preparation.
	_, _ = d.runner.Run(ctx, d.ipCommand, linkSubcommand, ipSetSubcommand, slot.Bridge, "type", "bridge", "mcast_snooping", "0")
	// Faster ARP re-resolution on the shared bridge (default retransmit is
	// 1 s; a stale neighbour entry then stalls first packets for seconds).
	// Best-effort: the tuning is a latency optimization and must never fail
	// slot preparation.
	_, _ = d.runner.Run(ctx, d.sysctlCommand, "-w", "net.ipv4.neigh."+slot.Bridge+".retrans_time_ms=100")
	return nil
}

func (d *LinuxNetNSDriver) ensureEgress(ctx context.Context, slot *Slot) error {
	if _, err := d.runner.Run(ctx, d.sysctlCommand, "-w", "net.ipv4.ip_forward=1"); err != nil {
		return err
	}
	egress := slot.EgressDevice
	if egress == "" {
		output, err := d.runner.Run(ctx, d.ipCommand, "-4", "route", "show", "default")
		if err != nil {
			return err
		}
		egress = defaultRouteDevice(string(output))
		if egress == "" {
			return fmt.Errorf("default IPv4 route has no egress device")
		}
		slot.EgressDevice = egress
	}
	check := []string{"-t", "nat", "-C", "POSTROUTING", "-s", slot.PrivateCIDR, "!", "-d", slot.PrivateCIDR, "-o", egress, "-j", "MASQUERADE"}
	if _, err := d.runner.Run(ctx, d.iptablesCommand, check...); err == nil {
		return nil
	}
	add := append([]string(nil), check...)
	add[2] = "-A"
	_, err := d.runner.Run(ctx, d.iptablesCommand, add...)
	return err
}

func validateLinuxSlot(slot *Slot) error {
	if slot == nil || slot.NetNSName == "" || slot.NetNSPath == "" || slot.HostNetNSPath == "" ||
		slot.HostVeth == "" || slot.PeerVeth == "" || slot.Bridge == "" || slot.Address == "" ||
		slot.IP == "" || slot.Gateway == "" || slot.PrivateCIDR == "" || slot.DNSPath == "" || slot.MTU <= 0 {
		return fmt.Errorf("incomplete Linux network slot")
	}
	return nil
}

func gatewayPrefix(slot *Slot) string {
	parts := strings.SplitN(slot.Address, "/", 2)
	if len(parts) != 2 {
		return slot.Gateway
	}
	return slot.Gateway + "/" + parts[1]
}

func defaultRouteDevice(output string) string {
	fields := strings.Fields(output)
	for index := 0; index+1 < len(fields); index++ {
		if fields[index] == netDevFlag {
			return fields[index+1]
		}
	}
	return ""
}

func isMissingNetworkResource(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "cannot find device") || strings.Contains(message, "no such file") ||
		strings.Contains(message, "no such device") || strings.Contains(message, "cannot open network namespace")
}

func isAlreadyExistsNetworkError(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "file exists")
}

// deleteSlotNetNS also handles copies of a slot mount inherited through the
// containerd state directory when a Fastlet container restarts.
func (d *LinuxNetNSDriver) deleteSlotNetNS(ctx context.Context, slot *Slot) error {
	if slot.NetNSPath != "" {
		_, err := d.runner.Run(ctx, d.ipCommand, ipObjectNetns, "delete", slot.NetNSName)
		if err == nil || isMissingNetworkResource(err) {
			return nil
		}
		if strings.Contains(err.Error(), "Device or resource busy") {
			if detachErr := detachNetNSAliases(slot.NetNSPath); detachErr != nil {
				return errors.Join(err, detachErr)
			}
		}
	}
	return deleteNetNSWithRetry(ctx, d.runner, d.ipCommand, slot.NetNSName)
}

// deleteNetNSWithRetry removes a slot network namespace. The deletion races
// a VMM that is still exiting and returns EBUSY, which would otherwise leak
// the namespace (and its private addresses) onto the shared bridge — a
// stale namespace still owning a slot IP answers ARP and shadows the live
// netns. Missing namespaces return immediately so failed preparations never
// stall on retry sleeps.
func deleteNetNSWithRetry(ctx context.Context, runner CommandRunner, ipCommand, name string) error {
	const maxAttempts = 5
	var err error
	for attempt := range maxAttempts {
		_, err = runner.Run(ctx, ipCommand, ipObjectNetns, "delete", name)
		if err == nil || isMissingNetworkResource(err) {
			return nil
		}
		if attempt == maxAttempts-1 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return err
}
