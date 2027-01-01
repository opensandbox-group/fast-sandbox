package main

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strings"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/guestnetwork"
)

const (
	networkCIDREnv    = "FAST_SANDBOX_NETWORK_CIDR"
	buildTap          = "fc-build-tap"
	bakedGuestIface   = "eth0"
	bakedGuestMAC     = "02:00:00:00:00:01"
	bakedGuestIP      = "172.30.0.3"
	bakedGuestGateway = "172.30.0.1"
	bakedGuestNetmask = "255.255.255.0"
	bakedGuestMTU     = 1500
)

type bakedGuestNetwork struct {
	MAC     string
	IP      string
	Gateway string
	Netmask string
	MTU     int
}

func resolveBakedGuestNetwork() (bakedGuestNetwork, error) {
	return resolveBakedGuestNetworkFromCIDR(os.Getenv(networkCIDREnv))
}

func resolveBakedGuestNetworkFromCIDR(raw string) (bakedGuestNetwork, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return bakedGuestNetwork{
			MAC:     bakedGuestMAC,
			IP:      bakedGuestIP,
			Gateway: bakedGuestGateway,
			Netmask: bakedGuestNetmask,
			MTU:     bakedGuestMTU,
		}, nil
	}
	prefix, err := netip.ParsePrefix(raw)
	if err != nil {
		return bakedGuestNetwork{}, fmt.Errorf("parse %s %q: %w", networkCIDREnv, raw, err)
	}
	if !prefix.Addr().Is4() {
		return bakedGuestNetwork{}, fmt.Errorf("%s %q must be an IPv4 CIDR", networkCIDREnv, raw)
	}
	bits := prefix.Bits()
	if bits < 8 || bits > 29 {
		return bakedGuestNetwork{}, fmt.Errorf("%s %q prefix length /%d must be between /8 and /29", networkCIDREnv, raw, bits)
	}
	base := prefix.Masked().Addr().As4()
	gw := base
	gw[3]++
	guest := base
	guest[3] += 3
	mask := net.CIDRMask(bits, 32)
	return bakedGuestNetwork{
		MAC:     bakedGuestMAC,
		IP:      netip.AddrFrom4(guest).String(),
		Gateway: netip.AddrFrom4(gw).String(),
		Netmask: fmt.Sprintf("%d.%d.%d.%d", mask[0], mask[1], mask[2], mask[3]),
		MTU:     bakedGuestMTU,
	}, nil
}

func buildGuestBootArgs(spec apiv1alpha2.SandboxTemplateSpec, pciEnabled bool) (string, error) {
	args := "console=ttyS0 reboot=k panic=1"
	if !pciEnabled {
		args += " pci=off"
	}
	// Trust CPU entropy during the bake boot so getrandom callers can initialize.
	// BuildBoot also attaches virtio-rng. Neither this boot argument nor an
	// initialized CRNG in the snapshot guarantees reseeding before restored
	// applications run; VMGenID notification processing is asynchronous.
	args += " nomodules net.ifnames=0 biosdevname=0 random.trust_cpu=on root=/dev/vda rw"
	return bakedNetworkBootArgs(args + " init=" + guestInitPath(spec))
}

func bakedNetworkBootArgs(base string) (string, error) {
	if strings.Contains(base, " ip=") {
		return base, nil
	}
	netCfg, err := resolveBakedGuestNetwork()
	if err != nil {
		return "", err
	}
	return base + " ip=" + netCfg.IP + "::" + netCfg.Gateway + ":" + netCfg.Netmask + "::" + bakedGuestIface + ":off", nil
}

// ensureBuildTap creates the transient host TAP and brings it up so guest TX
// does not fail with EIO while the build VM runs.
func ensureBuildTap() error {
	return ensureBuildTapContext(context.Background())
}

func ensureBuildTapContext(ctx context.Context) error {
	if err := runCmdContext(ctx, "ip", "tuntap", "add", "dev", buildTap, "mode", "tap"); err != nil {
		return fmt.Errorf("create build tap %s: %w", buildTap, err)
	}
	if err := runCmdContext(ctx, "ip", "link", "set", "dev", buildTap, "address", guestnetwork.GatewayMAC); err != nil {
		return fmt.Errorf("set build tap %s gateway MAC: %w", buildTap, err)
	}
	if err := runCmdContext(ctx, "ip", "link", "set", "dev", buildTap, "up"); err != nil {
		return fmt.Errorf("bring build tap %s up: %w", buildTap, err)
	}
	return nil
}

func deleteBuildTap() {
	_, _ = exec.Command("ip", "link", "del", buildTap).CombinedOutput()
}
