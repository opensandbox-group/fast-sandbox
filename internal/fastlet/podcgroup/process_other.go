//go:build !linux

package podcgroup

import (
	"fmt"
	"os/exec"
)

// StartCommandInCgroup starts a process without cgroup placement on non-Linux hosts.
func StartCommandInCgroup(command *exec.Cmd, cgroupPath string) error {
	if cgroupPath != "" {
		return fmt.Errorf("cgroup process placement is only supported on Linux")
	}
	return command.Start()
}
