package network

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"time"

	"fast-sandbox/internal/guestnetwork"
)

// arpWarmupDialTimeout bounds the warm-up datagram dial in ApplyGuest.
const arpWarmupDialTimeout = 300 * time.Millisecond

// guestVMDefaultTapName is the fixed tap name of the guest-VM (Firecracker)
// data plane. The tap lives inside the slot network namespace (the VMM
// enters it via the jailer --netns), so the name is unique per namespace
// and carries no Pod identity. Slot.GuestTap keeps the field with this
// value so the runtime driver can reference the tap in the restore
// network_overrides without coupling to the network driver.
const (
	guestVMDefaultTapName = "vmtap0"
	guestDNATChain        = "FSB_GUEST_DNAT"
	guestSNATChain        = "FSB_GUEST_SNAT"
	guestNATChains        = "*nat\n:" + guestDNATChain + " - [0:0]\n:" + guestSNATChain + " - [0:0]\n"
	guestNATPrepareRules  = guestNATChains +
		"-A PREROUTING -j " + guestDNATChain + "\n" +
		"-A POSTROUTING -j " + guestSNATChain + "\nCOMMIT\n"
	guestNATPrepareAndApplyRules = guestNATChains +
		"-A PREROUTING -j " + guestDNATChain + "\n" +
		"-A POSTROUTING -j " + guestSNATChain + "\n" +
		"-A " + guestDNATChain + " -d %s/32 -j DNAT --to-destination %s\n" +
		"-A " + guestSNATChain + " -s %s/32 -j SNAT --to-source %s\nCOMMIT\n"
	guestNATApplyRules = guestNATChains +
		"-A " + guestDNATChain + " -d %s/32 -j DNAT --to-destination %s\n" +
		"-A " + guestSNATChain + " -s %s/32 -j SNAT --to-source %s\nCOMMIT\n"
)

// GuestVMNetNSDriver extends LinuxNetNSDriver with the per-clone netns data
// plane for guest-VM runtimes (Firecracker). The VMM process enters the slot
// network namespace via the jailer; the tap (vmtap0, fixed name) is created
// inside the namespace and carries the baked guest address; ingress DNAT
// (slot IP -> guest IP), egress source NAT (guest IP -> slot IP), reply
// acceptance, and sibling isolation all live inside the namespace. Clones
// sharing the snapshot's baked guest MAC/IP therefore never collide on ARP
// and every instance is uniquely addressed by its slot IP. Container
// runtimes keep using LinuxNetNSDriver and never see the tap or the rules.
type GuestVMNetNSDriver struct {
	LinuxNetNSDriver
}

// NewGuestVMNetNSDriver wraps a LinuxNetNSDriver with the guest-VM additions.
func NewGuestVMNetNSDriver(config LinuxDriverConfig) *GuestVMNetNSDriver {
	return &GuestVMNetNSDriver{LinuxNetNSDriver: *NewLinuxNetNSDriver(config)}
}

// Prepare runs the standard Linux preparation, then builds the static
// in-namespace data plane: the guest tap (fixed name), the forward rules,
// proxy ARP and netns ip_forward. When iptables-restore batching is available,
// all fresh-netns filter (OUTPUT + FORWARD) and NAT rules are committed in a
// single iptables-restore --noflush transaction and the default BakedGuestIP
// is pre-warmed so ApplyGuest hits its fast path.
func (d *GuestVMNetNSDriver) Prepare(ctx context.Context, slot *Slot) error {
	if err := validateLinuxSlot(slot); err != nil {
		return err
	}
	if slot.GuestTap == "" {
		slot.GuestTap = guestVMDefaultTapName
	}
	var prewarmBakedIP string
	if d.restoreRunner != nil {
		if bakedIP, err := BakedGuestIP(slot); err == nil && slot.IP != "" && bakedIP != slot.IP {
			prewarmBakedIP = bakedIP
		}
	}
	extraNSCommands := [][]string{
		{"tuntap", ipAddSubcommand, netDevFlag, guestVMDefaultTapName, "mode", "tap"},
		{linkSubcommand, ipSetSubcommand, guestVMDefaultTapName, "address", guestnetwork.GatewayMAC},
		{linkSubcommand, ipSetSubcommand, guestVMDefaultTapName, ipMTUArg, strconv.Itoa(slot.MTU)},
		{linkSubcommand, ipSetSubcommand, guestVMDefaultTapName, "up"},
	}
	if prewarmBakedIP != "" {
		extraNSCommands = append(extraNSCommands,
			[]string{"route", "replace", prewarmBakedIP + "/32", netDevFlag, guestVMDefaultTapName},
		)
	}
	if err := d.prepareBaseNetwork(ctx, slot, extraNSCommands); err != nil {
		return err
	}
	// Combine required in-namespace sysctls into one exec:
	// - Proxy ARP on the TAP only, so the guest can resolve its baked gateway
	//   (the host bridge address, absent on the tap segment). The all-interfaces
	//   knob MUST NOT be set: it would make eth0 proxy-answer the whole private
	//   CIDR, poisoning the host neighbour cache.
	// - proxy_delay=0 on the TAP avoids the default 800ms proxy ARP stall on
	//   the guest's first egress packet after restore.
	// - ip_forward=1 enables forwarding between eth0 and vmtap0.
	if _, err := d.runner.Run(ctx, d.ipCommand, ipObjectNetns, execSubcommand, slot.NetNSName,
		d.sysctlCommand, "-w",
		"net.ipv4.conf."+guestVMDefaultTapName+".proxy_arp=1",
		"net.ipv4.neigh."+guestVMDefaultTapName+".proxy_delay=0",
		"net.ipv4.ip_forward=1",
	); err != nil {
		return fmt.Errorf("prepare guest-VM namespace tap: %w", err)
	}
	// Faster ARP re-resolution inside the namespace: after Firecracker snapshot
	// restore, ~1-2% of first inbound frames on vmtap0 are dropped while the
	// guest virtio-net RX ring wakes. Keeping dynamic ARP (rather than a
	// permanent neighbour entry) absorbs that drop in the ARP queue instead of
	// exposing the first TCP SYN to a 1s RTO; retrans_time_ms=15 with
	// mcast_solicit=20 keeps the same 300ms total solicitation budget as
	// 100ms*3 while cutting recovery from 100ms to 15ms. Best-effort: tuning
	// is a latency optimization and must never fail preparation.
	_, _ = d.runner.Run(ctx, d.ipCommand, ipObjectNetns, execSubcommand, slot.NetNSName,
		d.sysctlCommand, "-w",
		"net.ipv4.neigh."+guestVMDefaultTapName+".retrans_time_ms=15",
		"net.ipv4.neigh."+guestVMDefaultTapName+".mcast_solicit=20",
		"net.ipv4.neigh."+eth0Name+".retrans_time_ms=100",
	)
	if d.restoreRunner != nil {
		natSection := guestNATPrepareRules
		if prewarmBakedIP != "" {
			natSection = fmt.Sprintf(guestNATPrepareAndApplyRules, slot.IP, prewarmBakedIP, prewarmBakedIP, slot.IP)
		}
		payload := fmt.Sprintf(
			"*filter\n"+
				"-A OUTPUT -d %s/32 -j ACCEPT\n"+
				"-A OUTPUT -d %s -j REJECT\n"+
				"-A FORWARD -d %s/32 -j ACCEPT\n"+
				"-A FORWARD -i %s -o %s -d %s -j REJECT\n"+
				"-A FORWARD -i %s -o %s -j ACCEPT\n"+
				"-A FORWARD -i %s -o %s -j ACCEPT\n"+
				"-A FORWARD -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT\n"+
				"COMMIT\n"+
				"%s",
			slot.Gateway,
			slot.PrivateCIDR,
			slot.Gateway,
			guestVMDefaultTapName, eth0Name, slot.PrivateCIDR,
			guestVMDefaultTapName, eth0Name,
			eth0Name, guestVMDefaultTapName,
			natSection,
		)
		if err := d.restoreGuestNAT(ctx, slot, payload); err != nil {
			return fmt.Errorf("prepare guest NAT chains: %w", err)
		}
		slot.GuestNATBatch = true
		if prewarmBakedIP != "" {
			slot.GuestIP = prewarmBakedIP
		}
		return nil
	}
	nsIPTables := func(arguments ...string) []string {
		return append([]string{ipObjectNetns, execSubcommand, slot.NetNSName, d.iptablesCommand}, arguments...)
	}
	rules := [][]string{
		nsIPTables("-A", "OUTPUT", "-d", slot.Gateway+"/32", "-j", "ACCEPT"),
		nsIPTables("-A", "OUTPUT", "-d", slot.PrivateCIDR, "-j", "REJECT"),
		// The namespace gateway (bridge address) stays reachable (DNS proxy
		// and gateway traffic); siblings are isolated before any generic
		// forward accept.
		nsIPTables("-A", "FORWARD", "-d", slot.Gateway+"/32", "-j", "ACCEPT"),
		// Sibling isolation: only traffic ORIGINATING from the guest and
		// destined to the private CIDR is rejected. Ingress and reply
		// packets arrive from eth0 (out vmtap0) and are not affected.
		nsIPTables("-A", "FORWARD", "-i", guestVMDefaultTapName, "-o", eth0Name, "-d", slot.PrivateCIDR, "-j", "REJECT"),
		// Guest egress through the namespace veth.
		nsIPTables("-A", "FORWARD", "-i", guestVMDefaultTapName, "-o", eth0Name, "-j", "ACCEPT"),
		// Ingress and replies (DNATed or direct guest address).
		nsIPTables("-A", "FORWARD", "-i", eth0Name, "-o", guestVMDefaultTapName, "-j", "ACCEPT"),
		// Established connections (reply path).
		nsIPTables("-A", "FORWARD", "-m", "conntrack", "--ctstate", "ESTABLISHED,RELATED", "-j", "ACCEPT"),
	}
	for _, arguments := range rules {
		if _, err := d.runner.Run(ctx, d.ipCommand, arguments...); err != nil {
			return fmt.Errorf("prepare guest-VM namespace rules: %w", err)
		}
	}
	return nil
}

// ApplyGuest installs the per-restore guest data plane for the baked guest
// address (manifest guestNetwork): the /32 delivery route via the tap and
// the ingress DNAT (slot IP -> guest IP) / egress source NAT (guest IP ->
// slot IP) rules. Every slot translates its slot IP to the SAME baked guest
// address (per-clone clone model); slot.IP+1 is NOT the guest address
// except for the first slot. When Prepare has already pre-warmed the slot
// with the same guestIP in batch mode, ApplyGuest skips redundant route and
// iptables subprocesses and only runs the ARP warm-up.
func (d *GuestVMNetNSDriver) ApplyGuest(ctx context.Context, slot *Slot, guestIP string) error {
	if slot == nil || slot.NetNSName == "" || slot.IP == "" {
		return fmt.Errorf("incomplete guest-VM slot")
	}
	address, err := netip.ParseAddr(guestIP)
	if err != nil || !address.Is4() {
		return fmt.Errorf("invalid baked guest IP %q", guestIP)
	}
	slotAddress, err := netip.ParseAddr(slot.IP)
	if err != nil || !slotAddress.Is4() {
		return fmt.Errorf("invalid slot IP %q", slot.IP)
	}
	if slot.IP == guestIP {
		// The slot netns eth0 owns the slot IP; if it equals the guest
		// address the netns kernel would shadow the guest (answer for it
		// locally and refuse TCP). The guest-VM IPAM reserves the baked
		// address, so this indicates a misconfigured template or CIDR.
		return fmt.Errorf("baked guest IP %q collides with the slot IP", guestIP)
	}
	// Fast path: Prepare (or a prior ApplyGuest) already installed the /32
	// delivery route and DNAT/SNAT rules for this exact guestIP.
	if !slot.GuestNATBatch || slot.GuestIP != guestIP {
		// Ingress delivery: the baked guest address is routed via the tap. The
		// address is deliberately NOT assigned to the tap: a local address
		// would shadow the guest (the netns kernel would answer for the guest
		// IP itself and refuse TCP with no listener).
		finishRoute := observeGuestApplyStage("route_replace")
		_, err = d.runner.Run(ctx, d.ipCommand, "-n", slot.NetNSName, "route", "replace", guestIP+"/32", netDevFlag, guestVMDefaultTapName)
		finishRoute(err)
		if err != nil {
			return fmt.Errorf("apply guest delivery route: %w", err)
		}
		if slot.GuestNATBatch {
			finishNAT := observeGuestApplyStage("nat_apply")
			payload := fmt.Sprintf(guestNATApplyRules, slot.IP, guestIP, guestIP, slot.IP)
			err := d.restoreGuestNAT(ctx, slot, payload)
			finishNAT(err)
			if err != nil {
				return fmt.Errorf("apply guest NAT batch: %w", err)
			}
		} else if err := d.applyLegacyGuestNAT(ctx, slot, guestIP); err != nil {
			return err
		}
		slot.GuestIP = guestIP
	}
	// ARP warm-up: one datagram to the slot IP forces the host bridge to
	// resolve the address against the netns eth0 (which owns it) right
	// away, instead of letting the first business packet hit a stale or
	// incomplete neighbour entry. The netns answers ARP independently of
	// the VM state; the DNATed datagram itself is dropped until the guest
	// resumes, which is harmless. Best-effort.
	finishARP := observeGuestApplyStage("arp_warmup")
	conn, dialErr := net.DialTimeout("udp", net.JoinHostPort(slot.IP, "9"), arpWarmupDialTimeout)
	if dialErr == nil {
		_, dialErr = conn.Write([]byte{0})
		_ = conn.Close()
	}
	finishARP(dialErr)
	return nil
}

func (d *GuestVMNetNSDriver) restoreGuestNAT(ctx context.Context, slot *Slot, payload string) error {
	if d.restoreRunner == nil {
		return fmt.Errorf("guest NAT batch requires a stdin command runner")
	}
	_, err := d.restoreRunner.RunInput(ctx, []byte(payload), d.ipCommand,
		ipObjectNetns, execSubcommand, slot.NetNSName, d.iptablesRestoreCommand, "--noflush")
	return err
}

func (d *GuestVMNetNSDriver) applyLegacyGuestNAT(ctx context.Context, slot *Slot, guestIP string) error {
	nsIPTables := func(arguments ...string) []string {
		return append([]string{ipObjectNetns, execSubcommand, slot.NetNSName, d.iptablesCommand}, arguments...)
	}
	rules := [][]string{
		// Ingress: the uniquely addressed slot IP is DNATed to the baked
		// guest address before the namespace routing decision.
		nsIPTables("-t", "nat", "-A", "PREROUTING", "-d", slot.IP+"/32", "-j", "DNAT", "--to-destination", guestIP),
		// Egress source address: the shared baked guest IP becomes the
		// unique slot IP so upstream source-IP dispatch keeps working.
		nsIPTables("-t", "nat", "-A", "POSTROUTING", "-s", guestIP+"/32", "-j", "SNAT", "--to-source", slot.IP),
	}
	for index, arguments := range rules {
		stage := "dnat"
		if index == 1 {
			stage = "snat"
		}
		finishNAT := observeGuestApplyStage(stage)
		err := checkThenAdd(ctx, d.runner, d.ipCommand, arguments)
		finishNAT(err)
		if err != nil {
			return fmt.Errorf("apply guest NAT rules: %w", err)
		}
	}
	return nil
}

// BakedGuestIP returns the baked guest address convention of the templates:
// the address directly after the first slot (gateway + 2). The builder and
// the E2E prep bake this static address into the snapshot; the authoritative
// per-template value is the manifest guestNetwork (applied via ApplyGuest).
func BakedGuestIP(slot *Slot) (string, error) {
	if slot == nil || slot.Gateway == "" {
		return "", fmt.Errorf("slot gateway is required")
	}
	gateway, err := netip.ParseAddr(slot.Gateway)
	if err != nil || !gateway.Is4() {
		return "", fmt.Errorf("invalid slot gateway %q", slot.Gateway)
	}
	guest := gateway.Next().Next()
	if !guest.IsValid() || !guest.Is4() || guest == gateway {
		return "", fmt.Errorf("no guest address after gateway %q", slot.Gateway)
	}
	return guest.String(), nil
}

// Validate checks the TAP identity before recovered slots become available.
// The manager rebuilds invalid Clean slots and rejects invalid Bound slots;
// validation must never change an active interface's MAC.
func (d *GuestVMNetNSDriver) Validate(ctx context.Context, slot *Slot) error {
	if err := d.LinuxNetNSDriver.Validate(ctx, slot); err != nil {
		return err
	}
	if slot.GuestTap == "" {
		return fmt.Errorf("guest-VM slot has no tap name")
	}
	output, err := d.runner.Run(ctx, d.ipCommand, "-j", "-n", slot.NetNSName, linkSubcommand, "show", netDevFlag, guestVMDefaultTapName)
	if err != nil {
		return fmt.Errorf("guest tap %s: %w", guestVMDefaultTapName, err)
	}
	var links []struct {
		Address string `json:"address"`
	}
	if err := json.Unmarshal(output, &links); err != nil {
		return fmt.Errorf("decode guest tap %s: %w", guestVMDefaultTapName, err)
	}
	if len(links) != 1 || links[0].Address != guestnetwork.GatewayMAC {
		return fmt.Errorf("guest tap %s must use gateway MAC %s: %s", guestVMDefaultTapName, guestnetwork.GatewayMAC, output)
	}
	if slot.GuestNATBatch {
		for _, hook := range []struct{ chain, target string }{{"PREROUTING", guestDNATChain}, {"POSTROUTING", guestSNATChain}} {
			if _, err := d.runner.Run(ctx, d.ipCommand, ipObjectNetns, execSubcommand, slot.NetNSName,
				d.iptablesCommand, "-t", "nat", "-C", hook.chain, "-j", hook.target); err != nil {
				return fmt.Errorf("guest NAT hook %s: %w", hook.chain, err)
			}
		}
	}
	return nil
}

// Destroy deletes the slot veth and network namespace via LinuxNetNSDriver.
// All guest-VM tap and iptables state lives inside the slot namespace and is
// reclaimed atomically by the kernel when the namespace is removed, avoiding
// redundant per-rule iptables -D calls that contend on global netfilter locks.
func (d *GuestVMNetNSDriver) Destroy(ctx context.Context, slot *Slot) error {
	return d.LinuxNetNSDriver.Destroy(ctx, slot)
}

// checkThenAdd installs an iptables rule only when it is not present yet.
func checkThenAdd(ctx context.Context, runner CommandRunner, command string, add []string) error {
	check := append([]string(nil), add...)
	for index, argument := range check {
		if argument == "-A" {
			check[index] = "-C"
			break
		}
	}
	if _, err := runner.Run(ctx, command, check...); err == nil {
		return nil
	}
	_, err := runner.Run(ctx, command, add...)
	return err
}

// GuestVMIP returns the guest address directly after the slot IP.
func GuestVMIP(slot *Slot) (string, error) {
	if slot == nil || slot.IP == "" || slot.PrivateCIDR == "" {
		return "", fmt.Errorf("slot IP and private CIDR are required")
	}
	address, err := netip.ParseAddr(slot.IP)
	if err != nil || !address.Is4() {
		return "", fmt.Errorf("invalid slot IP %q", slot.IP)
	}
	prefix, err := netip.ParsePrefix(slot.PrivateCIDR)
	if err != nil || !prefix.Contains(address) {
		return "", fmt.Errorf("slot IP %q is outside private CIDR %q", slot.IP, slot.PrivateCIDR)
	}
	guest := address.Next()
	if !prefix.Contains(guest) {
		return "", fmt.Errorf("no guest address after %q in %q", slot.IP, slot.PrivateCIDR)
	}
	return guest.String(), nil
}
