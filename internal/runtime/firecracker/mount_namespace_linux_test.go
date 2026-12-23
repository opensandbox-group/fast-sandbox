//go:build linux

package firecracker

import (
	"context"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsolateMountNamespaceAddsCloneNewNS(t *testing.T) {
	cmd := newFSBVMCommand(context.Background(), []string{"pack"})
	cmd.SysProcAttr = &syscall.SysProcAttr{Unshareflags: syscall.CLONE_NEWNET}
	isolateMountNamespace(cmd)
	require.Equal(t, uintptr(syscall.CLONE_NEWNET|syscall.CLONE_NEWNS), cmd.SysProcAttr.Unshareflags)

	fresh := newFSBVMCommand(context.Background(), []string{"pack"})
	isolateMountNamespace(fresh)
	require.Equal(t, uintptr(syscall.CLONE_NEWNS), fresh.SysProcAttr.Unshareflags)
}
