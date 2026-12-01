package runtime

import "context"

// LocalFileStorage 从固定的只读产物克隆实例可写盘，按 DiskRef 对账和清理。
type LocalFileStorage struct{}

func (s *LocalFileStorage) Prepare(context.Context, DiskRef, ArtifactRef) (DiskAttachment, error) {
	// 固定缓存源摘要，优先使用写时复制。仅在确认已存在文件属于同一次尝试时才可复用。
	return DiskAttachment{}, ErrNotImplemented
}

func (s *LocalFileStorage) Recover(context.Context, DiskRef) (DiskAttachment, error) {
	// 核对磁盘与已提交归属。未知结果不能当成磁盘不存在。
	return DiskAttachment{}, ErrNotImplemented
}

func (s *LocalFileStorage) Release(context.Context, DiskRef) error {
	// 依据归属删除可写实例文件，保留共享缓存源。
	return ErrNotImplemented
}

var _ InstanceStorage = (*LocalFileStorage)(nil)

// OverlayBDStorage 展示如何把现有挂接流程放在同一个存储边界后面。
type OverlayBDStorage struct{}

func (s *OverlayBDStorage) Prepare(context.Context, DiskRef, ArtifactRef) (DiskAttachment, error) {
	// 通过现有 fsb-vm 创建实例设备并记录挂接归属。响应丢失时继续对账原设备。
	return DiskAttachment{}, ErrNotImplemented
}

func (s *OverlayBDStorage) Recover(context.Context, DiskRef) (DiskAttachment, error) {
	// 使用已记录的设备配置和生命周期状态找回附件。未知结果不能作为设备已消失的证据。
	return DiskAttachment{}, ErrNotImplemented
}

func (s *OverlayBDStorage) Release(context.Context, DiskRef) error {
	// 在 VMM 完成卸载后，通过现有清理流程撤销实例挂接，再归还可写上层。
	return ErrNotImplemented
}

var _ InstanceStorage = (*OverlayBDStorage)(nil)
