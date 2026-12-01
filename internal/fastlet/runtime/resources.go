package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// DiskRef 先于实例磁盘创建而提交，允许准备响应丢失后按原身份找回资源。
type DiskRef struct {
	Identity fastletapi.SandboxIdentity
	WorkDir  string
}

// DiskAttachment 是 VMM 可以挂接的实例可写文件或块设备。
type DiskAttachment struct {
	Path        string
	BlockDevice bool
}

// InstanceStorage 管理实例可写磁盘。文件克隆和块设备挂接沿用各自的归属和清理语义。
type InstanceStorage interface {
	Prepare(ctx context.Context, disk DiskRef, source ArtifactRef) (DiskAttachment, error)
	// 恢复只查找已拥有的附件。无法确定挂接结果时返回错误并保留归属。
	Recover(ctx context.Context, disk DiskRef) (DiskAttachment, error)
	// 调用方确认 VMM 停止并完成私有卸载后才能释放实例磁盘。
	Release(ctx context.Context, disk DiskRef) error
}

// GuestInfraDelivery 安装已准备好的组件。探活、诊断和路由继续由 Fastlet 持有。
type GuestInfraDelivery func(context.Context, DiskAttachment, fastletinfra.PreparedInstance) error
