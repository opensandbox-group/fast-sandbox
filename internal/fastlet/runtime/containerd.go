package runtime

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// ContainerdRuntime 展示现有 containerd 实现直接满足 SandboxRuntime 后的形状。
// 实际接线时，在现有 containerd 包里改方法签名，复用镜像、OCI spec、snapshotter 和 task 逻辑。
type ContainerdRuntime struct{}

func (r *ContainerdRuntime) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*Sandbox, error) {
	// 按身份核对已有 task。为新尝试领取网络 slot、准备镜像和 Infra，再经所选 shim 启动 task。
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*Sandbox, error) {
	// 查询 containerd task，并用归属标签核对完整身份，避免把同 UID 的新尝试返回给旧请求。
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error {
	// 在同一个归属保护范围内完成身份核验、停止 task 和清理旧尝试的资源。
	return ErrNotImplemented
}

func (r *ContainerdRuntime) ListSandboxes(context.Context) ([]*Sandbox, error) {
	// 从 containerd namespace 枚举归属当前 Fastlet 的实例；保持只读。
	return nil, ErrNotImplemented
}

func (r *ContainerdRuntime) Recover(context.Context, runtimecontract.ResourceRecoveryOwnerRetirer) ([]*Sandbox, error) {
	// 以 containerd 库存为依据对账网络 slot，并把恢复后的库存交还 SandboxManager。
	return nil, ErrNotImplemented
}

var _ SandboxRuntime = (*ContainerdRuntime)(nil)
