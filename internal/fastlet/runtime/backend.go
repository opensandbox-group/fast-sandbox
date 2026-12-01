package runtime

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// Sandbox 是运行时观察到的实例。迁移时沿用现有数据，避免新旧路径各维护一份状态。
type Sandbox = runtimecontract.Metadata

// SandboxRuntime 是 SandboxManager 使用的运行时契约。单实例操作以完整运行尝试为准。
type SandboxRuntime interface {
	EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*Sandbox, error)
	InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*Sandbox, error)
	DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error
	ListSandboxes(ctx context.Context) ([]*Sandbox, error)
	// Recover 返回可交给 Fastlet 的库存。归属未确认的实例须保留记录和资源，并带上恢复栅栏。
	Recover(ctx context.Context, retireOwner runtimecontract.ResourceRecoveryOwnerRetirer) ([]*Sandbox, error)
}

// Capabilities 关联后端提供的操作。Fastlet 结合节点和配置判断哪些操作可接收，再生成心跳声明。
type Capabilities struct {
	Snapshots          runtimecontract.Snapshotter
	Cache              runtimecontract.ArtifactCache
	ImageDelivery      runtimecontract.ImageDelivery
	CheckpointDelivery runtimecontract.CheckpointDelivery
	Access             runtimecontract.AccessDescriptorProvider
	ResourceAdmission  runtimecontract.ResourceAdmission
}

// Backend 是装配完成后交给 SandboxManager 的运行时及其可选操作。
type Backend struct {
	Runtime      SandboxRuntime
	Capabilities Capabilities
}
