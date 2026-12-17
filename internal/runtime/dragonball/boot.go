//go:build linux

package dragonball

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"

	"fast-sandbox/internal/artifacts"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

const (
	LocalImage      = "dragonball-local:ext4"
	localProvider   = "dragonball-local"
	mib             = 1 << 20
	maxVCPUs        = 254
	memoryAlignment = 2 * mib
	maxMemory       = 1 << 40
)

type bootStore struct {
	kernel, rootfs pinnedAsset
	cidr           string
	guest          directvm.GuestNetworkSpec
}

type pinnedAsset struct {
	path   string
	sha256 string
}

func newBootStore(cfg Config) (*bootStore, error) {
	ipam, err := fastletnetwork.NewGuestVMIPAM(cfg.PrivateCIDR)
	if err != nil {
		return nil, err
	}
	guestIP, err := fastletnetwork.BakedGuestIP(&fastletnetwork.Slot{Gateway: ipam.Gateway()})
	if err != nil {
		return nil, err
	}
	bits := netip.MustParsePrefix(ipam.CIDR()).Bits()
	return &bootStore{
		kernel: pinnedAsset{cfg.KernelPath, cfg.KernelSHA256},
		rootfs: pinnedAsset{cfg.RootfsPath, cfg.RootfsSHA256},
		cidr:   ipam.CIDR(),
		guest: directvm.GuestNetworkSpec{
			Iface: "eth0", IP: guestIP, Gateway: ipam.Gateway(),
			Netmask: net.IP(net.CIDRMask(bits, 32)).String(),
		},
	}, nil
}

func (s *bootStore) ResolveBoot(ctx context.Context, cfg fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	desired := cfg.Desired
	switch {
	case desired.Restore != nil:
		return directvm.ArtifactRef{}, unavailable("checkpoint restore")
	case desired.RootfsBootDigest != "":
		return directvm.ArtifactRef{}, unavailable("RootfsOnly boot")
	case desired.Image != LocalImage:
		return directvm.ArtifactRef{}, fmt.Errorf("%w: Dragonball only accepts %q", runtimecontract.ErrInvalidConfig, LocalImage)
	case len(desired.Command) != 0 || len(desired.Args) != 0 || len(desired.Env) != 0 || desired.WorkingDir != "":
		return directvm.ArtifactRef{}, fmt.Errorf("%w: Dragonball uses the fixed guest init", runtimecontract.ErrInvalidConfig)
	}
	if _, err := s.bootParameters(cfg.Limits); err != nil {
		return directvm.ArtifactRef{}, err
	}
	size, err := s.verifyAssets(ctx)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	return directvm.ArtifactRef{Ref: s.rootfs.path, Digest: "sha256:" + s.rootfs.sha256, Provider: localProvider, SizeBytes: size}, nil
}

func (s *bootStore) verifyAssets(ctx context.Context) (int64, error) {
	if _, err := s.kernel.verify(ctx, 0, "\x7fELF\x02\x01"); err != nil {
		return 0, fmt.Errorf("Dragonball kernel: %w", err)
	}
	size, err := s.rootfs.verify(ctx, 1024+56, "\x53\xef")
	if err != nil {
		return 0, fmt.Errorf("Dragonball ext4 rootfs: %w", err)
	}
	return size, nil
}

func (s *bootStore) PrepareBoot(_ context.Context, _ directvm.VMRef, source directvm.ArtifactRef, cfg fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot, error) {
	boot, err := s.bootParameters(cfg.Limits)
	return directvm.PreparedBoot{Source: source, RootfsSource: source, Boot: boot}, err
}

func (s *bootStore) bootParameters(limits fastletapi.SandboxRuntimeLimits) (directvm.BootParameters, error) {
	cpu, err := resource.ParseQuantity(limits.CPU)
	if err != nil || cpu.Sign() <= 0 || cpu.CmpInt64(maxVCPUs) > 0 {
		return directvm.BootParameters{}, fmt.Errorf("%w: invalid Dragonball CPU limit %q", runtimecontract.ErrInvalidConfig, limits.CPU)
	}
	memory, err := resource.ParseQuantity(limits.Memory)
	if err != nil || memory.CmpInt64(memoryAlignment) < 0 || memory.CmpInt64(maxMemory) > 0 ||
		memory.Value()%memoryAlignment != 0 || memory.CmpInt64(memory.Value()) != 0 {
		return directvm.BootParameters{}, fmt.Errorf("%w: Dragonball memory limit %q must be a multiple of 2 MiB between 2 MiB and 1 TiB", runtimecontract.ErrInvalidConfig, limits.Memory)
	}
	guest := s.guest
	return directvm.BootParameters{
		Kind: directvm.BootKindCold, KernelPath: s.kernel.path, KernelSHA256: s.kernel.sha256,
		VCPUCount: int(cpu.Value()), MemoryMiB: memory.Value() / mib,
		RootfsDriveID: "rootfs", GuestNetwork: &guest,
	}, nil
}

func (*bootStore) RecoverBoot(context.Context, directvm.VMRef, directvm.ArtifactRef, *directvm.PreparedBoot) error {
	return nil
}

func (*bootStore) ReleaseBoot(context.Context, directvm.VMRef) error { return nil }

func (*bootStore) PublishTemplate(context.Context, string, directvm.BootArtifact) (directvm.ArtifactRef, error) {
	return directvm.ArtifactRef{}, unavailable("template publication")
}

func (*bootStore) PublishCheckpoint(context.Context, artifacts.CheckpointOwner, directvm.BootArtifact) (directvm.ArtifactRef, error) {
	return directvm.ArtifactRef{}, unavailable("checkpoint publication")
}

func unavailable(operation string) error {
	return fmt.Errorf("%w: Dragonball does not support %s", runtimecontract.ErrRuntimeCapabilityUnavailable, operation)
}

func (a pinnedAsset) verify(ctx context.Context, magicOffset int64, magic string) (int64, error) {
	digest, err := hex.DecodeString(a.sha256)
	if err != nil || len(digest) != sha256.Size || a.sha256 != strings.ToLower(a.sha256) {
		return 0, fmt.Errorf("%q requires a pinned lowercase SHA-256", a.path)
	}
	info, err := os.Lstat(a.path)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%q must be a regular file", a.path)
	}
	file, err := os.Open(a.path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	header := make([]byte, len(magic))
	if _, err := file.ReadAt(header, magicOffset); err != nil || string(header) != magic {
		return 0, fmt.Errorf("%q has an invalid format header", a.path)
	}
	hash := sha256.New()
	n, err := io.Copy(hash, assetReader{ctx, file})
	if err != nil {
		return 0, fmt.Errorf("hash %q: %w", a.path, err)
	}
	if hex.EncodeToString(hash.Sum(nil)) != a.sha256 {
		return 0, fmt.Errorf("SHA-256 mismatch for %q", a.path)
	}
	return n, nil
}

type assetReader struct {
	ctx  context.Context
	file *os.File
}

func (r assetReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.file.Read(p)
}
