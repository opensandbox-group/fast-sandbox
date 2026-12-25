package podcgroup

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// VerifySandboxProcessesAbsent checks the kernel hierarchy independently of
// containerd and its shim. standalonePath is the OCI cgroup outside Kubernetes.
func VerifySandboxProcessesAbsent(root, podUID, sandboxID, standalonePath string) error {
	_, err := os.Stat(filepath.Join(root, "cgroup.controllers"))
	unified := err == nil
	if !unified {
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		root, err = resolveV1PidsRoot(root)
		if err != nil {
			return fmt.Errorf("verify host pids hierarchy: %w", err)
		}
	} else if _, err := os.Stat(filepath.Join(root, "cgroup.procs")); err != nil {
		return fmt.Errorf("verify host unified hierarchy: %w", err)
	}

	if podUID == "" {
		return verifyCgroupEmpty(cgroupFilesystemPath(root, standalonePath), unified)
	}
	if err := validatePodUID(podUID); err != nil {
		return err
	}
	podPath, err := discoverInHierarchy(root, podUID, true)
	if errors.Is(err, fs.ErrNotExist) {
		return verifyLiteralCgroupEmpty(root, podUID, sandboxID, unified)
	}
	if err != nil {
		return err
	}
	layout := Layout{PodPath: podPath}
	path, err := layout.SandboxPath(sandboxID)
	if err != nil {
		return err
	}
	if err := verifyCgroupEmpty(cgroupFilesystemPath(root, path), unified); err != nil {
		return err
	}
	if slice := filepath.Base(podPath); strings.HasSuffix(slice, ".slice") {
		// runc expands slice:prefix:name into <slice>/<prefix>-<name>.scope.
		scope := "fast-sandbox-" + filepath.Base(path) + ".scope"
		if err := verifyCgroupEmpty(cgroupFilesystemPath(root, filepath.Join(podPath, scope)), unified); err != nil {
			return err
		}
		// runc's filesystem driver can also take the colon-form string
		// literally, as a relative path under its parent cgroup.
		return verifyLiteralCgroupEmpty(root, podUID, sandboxID, unified)
	}
	return nil
}

func verifyLiteralCgroupEmpty(root, podUID, sandboxID string, unified bool) error {
	suffix := ":fast-sandbox:" + sandboxCgroupName(sandboxID)
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if path != root && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		slice, found := strings.CutSuffix(entry.Name(), suffix)
		if entry.IsDir() && found && matchesPodDirectory(slice, podUID) {
			if err := verifyCgroupEmpty(path, unified); err != nil {
				return err
			}
			return fs.SkipDir
		}
		return nil
	})
}

func verifyCgroupEmpty(path string, unified bool) error {
	file := "pids.current"
	if unified {
		file = "cgroup.events"
	}
	// pids.current includes descendants and does not filter through the reader's PID namespace.
	data, err := os.ReadFile(filepath.Join(path, file))
	if err != nil {
		// Re-stat on ENOENT so a cgroup deleted concurrently (e.g. systemd removing a .scope)
		// counts as empty, while a live directory missing its control file still fails closed.
		if errors.Is(err, fs.ErrNotExist) {
			if _, statErr := os.Stat(path); errors.Is(statErr, fs.ErrNotExist) {
				return nil
			}
		}
		return err
	}
	if unified {
		if strings.Contains("\n"+string(data)+"\n", "\npopulated 0\n") {
			return nil
		}
		return fmt.Errorf("cgroup %q is populated or its population is unknown", path)
	}
	if strings.TrimSpace(string(data)) != "0" {
		return fmt.Errorf("cgroup %q still contains processes or its population is unknown", path)
	}
	return nil
}

// resolveV1PidsRoot locates the cgroup v1 pids hierarchy below root, including
// co-mounted controller hierarchies such as cpu,pids without a pids symlink.
func resolveV1PidsRoot(root string) (string, error) {
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	entries, err := os.ReadDir(resolvedRoot)
	if err != nil {
		return "", err
	}
	// Prefer real co-mounted directories (e.g. cpu,pids) over symlinks such as
	// pids, which on hosts often point to absolute paths outside the mounted root.
	for _, symlinks := range []bool{false, true} {
		if match, found, err := selectV1PidsCandidate(root, resolvedRoot, entries, symlinks); err != nil || found {
			return match, err
		}
	}
	return "", fmt.Errorf("locate pids hierarchy below %q: %w", root, fs.ErrNotExist)
}

func selectV1PidsCandidate(root, resolvedRoot string, entries []os.DirEntry, symlinks bool) (string, bool, error) {
	var match string
	var matchInfo os.FileInfo
	for _, entry := range entries {
		if !slices.Contains(strings.Split(entry.Name(), ","), "pids") || (entry.Type()&os.ModeSymlink != 0) != symlinks {
			continue
		}
		target := filepath.Join(resolvedRoot, entry.Name())
		if symlinks {
			var err error
			if target, err = resolveV1PidsSymlink(resolvedRoot, target); err != nil {
				return "", false, err
			}
		}
		info, ok, err := validateV1PidsDir(target)
		if err != nil {
			return "", false, err
		}
		if !ok {
			continue
		}
		if matchInfo != nil && !os.SameFile(matchInfo, info) {
			return "", false, fmt.Errorf("multiple cgroup v1 pids hierarchies below %q: %q and %q", root, match, target)
		}
		match, matchInfo = target, info
	}
	return match, match != "", nil
}

func validateV1PidsDir(candidate string) (os.FileInfo, bool, error) {
	info, err := os.Stat(candidate)
	if err != nil || !info.IsDir() {
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, false, err
		}
		return nil, false, nil
	}
	if _, err := os.Stat(filepath.Join(candidate, "cgroup.procs")); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return info, true, nil
}

// resolveV1PidsSymlink rejects any symlink whose resolved target leaves
// resolvedRoot so an absolute host symlink (e.g. /host/sys/fs/cgroup/pids ->
// /sys/fs/cgroup/cpu,pids) cannot escape into a private container cgroup
// namespace and cause a silent false-negative empty check.
func resolveV1PidsSymlink(resolvedRoot, candidate string) (string, error) {
	target, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(resolvedRoot, target)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("cgroup v1 pids symlink %q escapes root %q", candidate, resolvedRoot)
	}
	return target, nil
}
