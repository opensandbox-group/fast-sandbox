package firecracker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackerconfig"
)

// Cold boot uses only a resolved rootfs of the same architecture; it does not reuse the source host CPU template or register state.
func checkRootfsBootCompatibility(m artifacts.VMManifest, version string) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if !m.IsRootfsOnly() || m.Compatibility.CPUArch != artifacts.HostCPUArch() {
		return fmt.Errorf("%w: RootfsOnly architecture mismatch", ErrIncompatibleArtifact)
	}
	if (version != rootfsFirecrackerVersion && version != managedRootfsCaptureVersion) || m.Compatibility.FirecrackerVersion != version {
		return fmt.Errorf("%w: RootfsOnly requires a supported, matching Firecracker version", ErrIncompatibleArtifact)
	}
	return nil
}

const (
	defaultSharedKernelDir   = "/opt/fast-sandbox/firecracker/kernels"
	legacyKernelDir          = "/usr/local/share/firecracker"
	jailerRootfsKernelName   = "rootfs-kernel"
	jailerChrootRootfsKernel = "/" + jailerRootfsKernelName
	defaultGuestIfaceID      = "eth0"
)

func rootfsKernelDirsForConfig(cfg runtimecatalog.FirecrackerConfig, extra ...string) []string {
	var dirs []string
	appendUnique := func(dir string) {
		if dir == "" {
			return
		}
		for _, existing := range dirs {
			if existing == dir {
				return
			}
		}
		dirs = append(dirs, dir)
	}
	for _, dir := range extra {
		appendUnique(dir)
	}
	if cfg.VMMDir != "" {
		appendUnique(filepath.Join(cfg.VMMDir, "kernels"))
	}
	appendUnique(defaultSharedKernelDir)
	appendUnique(legacyKernelDir)
	return dirs
}

func resolveRootfsKernelPath(cfg runtimecatalog.FirecrackerConfig, m artifacts.VMManifest) (string, error) {
	var override string
	var extraDirs []string
	if cfg.KernelPath != "" {
		info, err := os.Stat(cfg.KernelPath)
		if err != nil {
			// During rolling upgrades a managed subdir under VMMDir (e.g.
			// {vmmDir}/kernels) may not exist yet on older nodes; allow
			// falling through to legacy kernel dirs instead of failing early.
			if !errors.Is(err, os.ErrNotExist) || !isPathWithinDir(cfg.KernelPath, cfg.VMMDir) {
				return "", fmt.Errorf("configured kernelPath %s unavailable: %w", cfg.KernelPath, err)
			}
		} else if info.IsDir() {
			extraDirs = append(extraDirs, cfg.KernelPath)
		} else {
			override = cfg.KernelPath
		}
	}
	path, fellBack, err := firecrackerconfig.ResolveKernelWithFallback(rootfsKernelDirsForConfig(cfg, extraDirs...), m.Kernel.Version, override)
	if err != nil {
		return "", err
	}
	if fellBack {
		// FIXME(2.x): return ErrIncompatibleArtifact and refuse recovery when
		// the manifest's kernel.version is not present on the node.
		klog.Warningf("rootfs-only snapshot kernel version %q not found on node; falling back to %s (FIXME(2.x): will fail in 2.x)", m.Kernel.Version, path)
	}
	return path, nil
}
