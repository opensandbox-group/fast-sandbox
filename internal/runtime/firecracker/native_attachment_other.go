//go:build !linux

package firecracker

import (
	"context"
	"errors"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	actionapi "fast-sandbox/internal/protocol/action"
	"fast-sandbox/internal/runtime/directvm"
)

var _ directvm.VMMNativeAttachment = (*VMMEngine)(nil)

func (e *VMMEngine) CaptureProcessIdentity(ctx context.Context, vm directvm.VMRef, pid int) (string, error) {
	if e.cfg.CaptureProcessIdentity != nil {
		dir := e.resolveVMDir(vm)
		tracked, _ := e.getTracked(vm.Identity.SandboxUID)
		var persisted *SandboxState
		if dir != "" {
			if st, err := loadState(dir); err == nil {
				persisted = st
			}
		}
		return e.cfg.CaptureProcessIdentity(ctx, e.resolveControlEndpoint(vm, dir, persisted, tracked), pid)
	}
	if _, realProc := e.cfg.Launcher.(ExecProcessRunner); !realProc {
		return "", nil
	}
	return "", errors.New("Firecracker VMM process identity capture requires Linux")
}

func (e *VMMEngine) ResolveNativeAttachment(context.Context, directvm.VMRef, int, string, *fastletnetwork.Slot) (*actionapi.NativeAttachment, error) {
	return nil, errors.New("Firecracker native attachment requires Linux")
}
