package podcgroup

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// SandboxPopulated reads the kernel's recursive process count flag. The Pod
// must still be visible in the hierarchy for a missing Sandbox leaf to count
// as empty.
func (l Layout) SandboxPopulated(root, sandboxID string) (bool, error) {
	if l.Version != VersionV2 {
		return false, errors.New("Sandbox process observation requires cgroup v2")
	}
	path, err := l.SandboxPath(sandboxID)
	if err != nil {
		return false, err
	}
	podPath := cgroupFilesystemPath(root, l.PodPath)
	if _, err := cgroupPopulated(podPath); err != nil {
		return false, err
	}
	candidates := []string{path, filepath.Join(filepath.Dir(path), "kata_"+filepath.Base(path))}
	if l.Systemd {
		candidates = append(candidates, filepath.Join(l.PodPath, "fast-sandbox-"+filepath.Base(path)+".scope"))
	}
	for _, candidate := range candidates {
		cgroup := cgroupFilesystemPath(root, candidate)
		if _, err := os.Stat(cgroup); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return false, err
		}
		populated, err := cgroupPopulated(cgroup)
		if err != nil || populated {
			return populated, err
		}
	}
	// The Pod could have disappeared between reading its controls and the leaves.
	_, err = cgroupPopulated(podPath)
	return false, err
}

func cgroupPopulated(path string) (bool, error) {
	data, err := os.ReadFile(filepath.Join(path, "cgroup.events"))
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		switch line {
		case "populated 0":
			return false, nil
		case "populated 1":
			return true, nil
		}
	}
	return false, fmt.Errorf("cgroup %q does not report population", path)
}
