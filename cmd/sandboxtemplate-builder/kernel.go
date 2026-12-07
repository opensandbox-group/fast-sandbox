package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"k8s.io/klog/v2"
)

const (
	defaultKernelDir = "/opt/fast-sandbox/firecracker/kernels"
	legacyKernelDir  = "/usr/local/share/firecracker"
	kernelDirEnv     = "FAST_SANDBOX_KERNEL_DIR"
)

func resolveKernel(name string) (string, error) {
	return resolveKernelInDirs(name, kernelSearchDirs())
}

func kernelVersion(kernelPath string) string {
	return strings.TrimPrefix(filepath.Base(kernelPath), "vmlinux-")
}

func kernelSearchDirs() []string {
	primary := strings.TrimSpace(os.Getenv(kernelDirEnv))
	if primary == "" {
		primary = defaultKernelDir
	}
	dirs := []string{primary}
	if primary != legacyKernelDir {
		dirs = append(dirs, legacyKernelDir)
	}
	return dirs
}

func resolveKernelInDirs(name string, dirs []string) (string, error) {
	if name == "" {
		return "", errors.New("spec.kernel is required")
	}
	base := filepath.Base(name)
	if base == "." || base == ".." || base != name || strings.ContainsAny(name, "\x00\\/") {
		return "", fmt.Errorf("invalid spec.kernel %q", name)
	}
	candidates := []string{base}
	if base != "vmlinux.bin" && !strings.HasPrefix(base, "vmlinux-") {
		candidates = append(candidates, "vmlinux-"+base)
	}
	var tried []string
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		// Legacy firecracker.kernelPath may point directly to a single kernel file.
		if info, err := os.Stat(dir); err == nil && info.Mode().IsRegular() {
			if resolved, err := filepath.EvalSymlinks(dir); err == nil {
				return resolved, nil
			}
			return dir, nil
		}
		for _, candidate := range candidates {
			path := filepath.Join(dir, candidate)
			tried = append(tried, path)
			info, err := os.Stat(path)
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			if resolved, err := filepath.EvalSymlinks(path); err == nil {
				path = resolved
			}
			path = resolveHardLinkedVersionedKernel(path, info)
			if dir == legacyKernelDir && len(dirs) > 1 && dirs[0] != legacyKernelDir {
				// FIXME(2.x): remove embedded legacyKernelDir fallback once all nodes distribute kernels via firecracker-runtime.
				klog.Warningf("kernel %q not found in %s; falling back to legacy embedded path %s (FIXME(2.x): will fail in 2.x)", name, dirs[0], path)
			}
			return path, nil
		}
	}
	return "", fmt.Errorf("kernel %q not found (checked %s)", name, strings.Join(tried, ", "))
}

// Recover the versioned sibling filename when vmlinux.bin is hard-linked
// (used by the 1.x fallback image so `docker cp` extracts a regular file).
func resolveHardLinkedVersionedKernel(path string, info os.FileInfo) string {
	if filepath.Base(path) != "vmlinux.bin" || info == nil {
		return path
	}
	matches, err := filepath.Glob(filepath.Join(filepath.Dir(path), "vmlinux-*"))
	if err != nil || len(matches) == 0 {
		return path
	}
	sort.Sort(sort.Reverse(sort.StringSlice(matches)))
	for _, match := range matches {
		if siblingInfo, statErr := os.Stat(match); statErr == nil && os.SameFile(info, siblingInfo) {
			return match
		}
	}
	return path
}
