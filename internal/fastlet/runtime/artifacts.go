package runtime

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// ArtifactRef 用引用和摘要固定启动来源。恢复从已记录的内容继续，不重新解析可变镜像名。
type ArtifactRef struct {
	Reference string
	Digest    string
}

// BootParameters 是已验证的启动参数。带引擎状态的产物须有固定清单，用于校验格式及兼容性。
type BootParameters struct {
	Machine  Machine
	Kernel   Kernel
	Manifest *ArtifactRef
}

// BootArtifact 同时表达冷启动、RootfsOnly 和 Full。StateBundle 包含后端私有的内存与设备状态。
type BootArtifact struct {
	RootFS      ArtifactRef
	StateBundle *ArtifactRef
	Boot        BootParameters
	GuestIP     string
	GuestMAC    string
}

// ArtifactStore 管理模板和私有 Checkpoint 的查找、兼容性校验及发布。
// 装配时绑定目标后端的格式和兼容性规则。后端之间仍可共享索引、缓存和发布实现。
type ArtifactStore interface {
	// 从创建请求解析镜像、固定模板或指定实例的 Checkpoint。校验失败须早于宿主副作用。
	ResolveBoot(ctx context.Context, config fastletapi.RuntimeSandboxConfig) (BootArtifact, error)
	PublishTemplate(ctx context.Context, templateName string, artifact BootArtifact) (ArtifactRef, error)
	PublishCheckpoint(ctx context.Context, source fastletapi.SandboxIdentity, artifact BootArtifact) (ArtifactRef, error)
}
