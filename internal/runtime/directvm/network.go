package directvm

import (
	"context"
	"fmt"
	"net"
	"net/netip"

	"k8s.io/klog/v2"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type NetworkSlots interface {
	Acquire(context.Context, fastletnetwork.Owner) (*fastletnetwork.Slot, error)
	ApplyGuest(context.Context, fastletnetwork.Owner, string) error
	Lookup(string) (*fastletnetwork.Slot, bool)
	Release(context.Context, fastletnetwork.Owner) error
	Replenish(context.Context) error
	Reconcile(context.Context, []fastletnetwork.Owner) error
	Snapshot() fastletnetwork.Snapshot
}

type GuestNetwork struct {
	IP, Gateway, Netmask string
	MTU                  int
	UseSlotDefault       bool
}

// ValidateGuestNetwork checks the baked guest network of a template
// against the slot data plane it is restored into. The guest address,
// gateway, and netmask are frozen in the snapshot while the runtime CIDR
// comes from the environment: on a mismatch the guest keeps a half-working
// data plane (its frozen gateway no longer terminates DNS, the baked
// address escapes the IPAM reservation and can shadow another slot), so the
// restore must fail loudly instead.
func ValidateGuestNetwork(slot *fastletnetwork.Slot, guest GuestNetwork) error {
	prefix, err := netip.ParsePrefix(slot.PrivateCIDR)
	if err != nil {
		return fmt.Errorf("%w: parse slot private CIDR %q: %w", runtimecontract.ErrInvalidConfig, slot.PrivateCIDR, err)
	}
	address, err := netip.ParseAddr(guest.IP)
	if err != nil || !address.Is4() {
		return fmt.Errorf("%w: invalid baked guest IP %q", runtimecontract.ErrInvalidConfig, guest.IP)
	}
	if !prefix.Contains(address) {
		return fmt.Errorf("%w: baked guest IP %s is outside the private CIDR %s", runtimecontract.ErrInvalidConfig, guest.IP, slot.PrivateCIDR)
	}
	// The guest-VM IPAM reserves exactly gateway + 2; any other baked
	// address can be handed to another slot and shadowed by its netns.
	conventional, err := fastletnetwork.BakedGuestIP(slot)
	if err != nil {
		return fmt.Errorf("%w: derive reserved guest address: %w", runtimecontract.ErrInvalidConfig, err)
	}
	if guest.IP != conventional {
		return fmt.Errorf("%w: baked guest IP %s does not match the reserved address %s (gateway + 2); rebuild the template or align FAST_SANDBOX_NETWORK_CIDR", runtimecontract.ErrInvalidConfig, guest.IP, conventional)
	}
	if guest.Gateway != "" && guest.Gateway != slot.Gateway {
		return fmt.Errorf("%w: baked guest gateway %s does not match the runtime gateway %s (guest DNS and proxy-ARP termination break)", runtimecontract.ErrInvalidConfig, guest.Gateway, slot.Gateway)
	}
	if guest.Netmask != "" {
		bits, ok := netmaskBits(guest.Netmask)
		if !ok {
			return fmt.Errorf("%w: invalid baked guest netmask %q", runtimecontract.ErrInvalidConfig, guest.Netmask)
		}
		if bits != prefix.Bits() {
			return fmt.Errorf("%w: baked guest netmask %s (/%d) does not match the private CIDR %s (/%d)", runtimecontract.ErrInvalidConfig, guest.Netmask, bits, slot.PrivateCIDR, prefix.Bits())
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

// ResolveGuestNetwork checks the guest configuration against the allocated slot.
func ResolveGuestNetwork(slot *fastletnetwork.Slot, guest GuestNetwork) (string, error) {
	if guest.UseSlotDefault {
		ip, err := fastletnetwork.BakedGuestIP(slot)
		if err != nil {
			return "", fmt.Errorf("%w: derive baked guest IP: %w", runtimecontract.ErrInvalidConfig, err)
		}
		return ip, nil
	}
	if err := ValidateGuestNetwork(slot, guest); err != nil {
		return "", err
	}
	return guest.IP, nil
}

func (d *DirectVM[Record, BootInputs]) applyGuestNetwork(ctx context.Context, owner fastletnetwork.Owner, slot *fastletnetwork.Slot, guest *GuestNetwork) error {
	if guest == nil {
		return nil
	}
	ip, err := ResolveGuestNetwork(slot, *guest)
	if err != nil {
		return err
	}
	if guest.MTU > 0 && guest.MTU != slot.MTU {
		klog.FromContext(ctx).Info("template guest MTU differs from the network slot MTU", "guestMTU", guest.MTU, "slotMTU", slot.MTU)
	}
	if err := d.Network.ApplyGuest(ctx, owner, ip); err != nil {
		return fmt.Errorf("%w: apply guest network: %w", runtimecontract.ErrNetworkUnavailable, err)
	}
	return nil
}
