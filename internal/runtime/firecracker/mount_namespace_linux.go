//go:build linux

package firecracker

import (
	"os/exec"
	"syscall"
)

// isolateMountNamespace starts command in a private mount namespace. Go's fork
// path remounts / as MS_REC|MS_PRIVATE after unshare, so the child's mounts
// never enter the shared Fastlet namespace where concurrent helpers that call
// unshare(CLONE_NEWNS) (iproute2 `ip -n` / `ip netns exec`) would clone them
// and defer ext4_put_super past the ublk device detach.
func isolateMountNamespace(command *exec.Cmd) {
	if command.SysProcAttr == nil {
		command.SysProcAttr = &syscall.SysProcAttr{}
	}
	command.SysProcAttr.Unshareflags |= syscall.CLONE_NEWNS
}
