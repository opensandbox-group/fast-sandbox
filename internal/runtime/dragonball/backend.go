//go:build linux

package dragonball

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/fastlet/podcgroup"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

// Config describes the node-local cold-boot fixture and Fastlet's shared resources.
type Config struct {
	PodUID, Namespace string
	StateRoot         string
	PrivateCIDR       string
	LauncherPath      string
	KernelPath        string
	KernelSHA256      string
	RootfsPath        string
	RootfsSHA256      string

	Network    directvm.NetworkManager
	Cgroups    *podcgroup.RuntimeManager
	Infra      directvm.InfraManager
	Storage    directvm.InstanceStorage
	GuestInfra directvm.GuestInfraDeliverer
}

// OpenBackend assembles the experimental backend for direct injection into Fastlet.
// Call the returned probe before starting or recovering sandboxes.
func OpenBackend(cfg Config) (runtimecontract.Backend, runtimecontract.ProbeFunc, error) {
	return openBackend(cfg, nil)
}

func openBackend(cfg Config, wrapVMM func(directvm.VMM) directvm.VMM) (runtimecontract.Backend, runtimecontract.ProbeFunc, error) {
	if cfg.PodUID == "" || cfg.Namespace == "" || cfg.Network == nil || cfg.Cgroups == nil ||
		cfg.Infra == nil || cfg.Storage == nil || cfg.GuestInfra == nil {
		return runtimecontract.Backend{}, nil, errors.New("Dragonball requires a Pod identity, network, cgroups, Infra and disk adapters")
	}
	for _, path := range []string{cfg.StateRoot, cfg.LauncherPath, cfg.KernelPath, cfg.RootfsPath} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
			return runtimecontract.Backend{}, nil, fmt.Errorf("Dragonball requires clean absolute node-local paths, got %q", path)
		}
	}
	assets, err := newBootStore(cfg)
	if err != nil {
		return runtimecontract.Backend{}, nil, err
	}
	store := &instanceStore{root: cfg.StateRoot, podUID: cfg.PodUID, namespace: cfg.Namespace}
	for _, dir := range []string{store.recordsDir(), filepath.Join(cfg.StateRoot, "sandboxes")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return runtimecontract.Backend{}, nil, err
		}
	}
	if err := syncDir(cfg.StateRoot); err != nil {
		return runtimecontract.Backend{}, nil, err
	}
	var engine directvm.VMM = &vmm{launcher: cfg.LauncherPath, cidr: assets.cidr, store: store, cgroups: cfg.Cgroups}
	if wrapVMM != nil {
		engine = wrapVMM(engine)
	}
	coordinator, err := directvm.New(directvm.Config{
		PodUID: cfg.PodUID, Namespace: cfg.Namespace, StateRoot: cfg.StateRoot,
		Artifacts: assets, Store: store, VMM: engine,
		Network: cfg.Network, Cgroups: cfg.Cgroups, Infra: cfg.Infra, Storage: cfg.Storage, GuestInfra: cfg.GuestInfra,
	})
	if err != nil {
		return runtimecontract.Backend{}, nil, err
	}
	probe := func(ctx context.Context) runtimecontract.CapabilityReport {
		report := runtimecontract.CapabilityReport{Runtime: "dragonball", State: runtimecatalog.CapabilityReady}
		if err := probeNode(ctx, cfg, assets); err != nil {
			report.State = runtimecatalog.CapabilityDegraded
			report.Reason = "DragonballHostNotReady"
			report.Message = err.Error()
		}
		return report
	}
	return coordinator.Backend(), probe, nil
}

const launcherVersion = "dragonball-launcher/1 kata/3.31.0 cec98e0d976bbf4cae016298ffea269f57294264"

func probeNode(ctx context.Context, cfg Config, assets *bootStore) error {
	if runtime.GOARCH != "amd64" {
		return errors.New("Dragonball cold boot requires Linux x86_64")
	}
	if err := probeKVM(); err != nil {
		return err
	}
	if err := probeTUN(); err != nil {
		return err
	}
	if err := probeCgroup(ctx, cfg.Cgroups.AggregateFilesystemPath()); err != nil {
		return fmt.Errorf("Dragonball cgroup v2: %w", err)
	}
	out, err := exec.CommandContext(ctx, cfg.LauncherPath, "--version").CombinedOutput()
	if err != nil {
		return fmt.Errorf("Dragonball launcher version: %w: %s", err, out)
	}
	if strings.TrimSpace(string(out)) != launcherVersion {
		return fmt.Errorf("unexpected Dragonball launcher version %q", strings.TrimSpace(string(out)))
	}
	_, err = assets.verifyAssets(ctx)
	return err
}

func probeKVM() error {
	device, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer device.Close()
	const (
		kvmGetAPIVersion = 0xae00
		kvmCreateVM      = 0xae01
	)
	version, _, errno := unix.Syscall(unix.SYS_IOCTL, device.Fd(), kvmGetAPIVersion, 0)
	if errno != 0 {
		return fmt.Errorf("/dev/kvm GET_API_VERSION: %w", errno)
	}
	if version != 12 {
		return fmt.Errorf("/dev/kvm: unsupported KVM API version %d", version)
	}
	fd, _, errno := unix.Syscall(unix.SYS_IOCTL, device.Fd(), kvmCreateVM, 0)
	if errno != 0 {
		return fmt.Errorf("/dev/kvm CREATE_VM: %w", errno)
	}
	return unix.Close(int(fd))
}

func probeTUN() error {
	device, err := os.OpenFile("/dev/net/tun", os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer device.Close()
	features, err := unix.IoctlGetInt(int(device.Fd()), unix.TUNGETFEATURES)
	if err != nil {
		return fmt.Errorf("/dev/net/tun GETFEATURES: %w", err)
	}
	if features&unix.IFF_TAP == 0 {
		return errors.New("/dev/net/tun does not support TAP")
	}
	return nil
}

func probeCgroup(ctx context.Context, path string) error {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return err
	}
	if stat.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("%q is not a cgroup v2 filesystem", path)
	}
	pidfd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return fmt.Errorf("open pidfd: %w", err)
	}
	defer unix.Close(pidfd)
	if err := unix.PidfdSendSignal(pidfd, 0, nil, 0); err != nil {
		return fmt.Errorf("signal via pidfd: %w", err)
	}
	leaf, err := os.MkdirTemp(path, ".launch-probe-")
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "/bin/true")
	err = podcgroup.StartCommandInCgroup(cmd, leaf)
	if err == nil {
		err = cmd.Wait()
	}
	return errors.Join(err, os.Remove(leaf))
}
