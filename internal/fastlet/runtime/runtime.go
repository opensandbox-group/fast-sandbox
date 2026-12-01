// Package runtime 是 FSEP-0006 的可编译草案，展示 Fastlet 和各运行时之间的契约。
package runtime

import (
	"context"
	"errors"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

var (
	// ErrNotImplemented 表示尚未接入真实宿主操作。
	ErrNotImplemented = errors.New("运行时草案尚未实现")
	// ErrIdentityMismatch 表示存储返回了请求身份以外的记录，不能据此操作宿主资源。
	ErrIdentityMismatch = errors.New("运行实例的归属不匹配")
)

// InstancePhase 是本地持久化阶段。运行中表示整条启动链已经提交。
type InstancePhase string

const (
	InstancePreparing InstancePhase = "preparing"
	InstanceStarting  InstancePhase = "starting"
	InstanceRunning   InstancePhase = "running"
	InstanceDeleting  InstancePhase = "deleting"
	InstanceFailed    InstancePhase = "failed"
)

// InstanceRecord 记录本次运行尝试及其资源。即使没有 PID，也能按 VM 和 Disk 的归属对账。
type InstanceRecord struct {
	Config     fastletapi.RuntimeSandboxConfig
	Phase      InstancePhase
	VM         VMRef
	Disk       DiskRef
	Artifact   BootArtifact
	Allocation fastletapi.RuntimeAllocation
	PID        int
}

// InstanceStore 由直连协调层使用。写入和删除在同一个 Sandbox UID 的串行化操作中进行。
type InstanceStore interface {
	// List 枚举当前 Fastlet 有权对账的记录。读到部分结果时返回错误，避免把未读取的资源当成已消失。
	List(ctx context.Context) ([]InstanceRecord, error)
	// Current 查找这个 UID 当前尚需协调的记录，供启动恢复和旧实例接管使用。
	Current(ctx context.Context, sandboxUID string) (*InstanceRecord, error)
	// FindExact 按完整身份查询。只有确认该尝试没有遗留，才可返回 nil, nil。
	// 读取失败、归属不明或旧数据迁移未确认时返回错误。出现新实例本身不足以证明旧资源已清理。
	FindExact(ctx context.Context, identity fastletapi.SandboxIdentity) (*InstanceRecord, error)
	// Commit 在下一个不可逆副作用前提交足以恢复的记录。同一 UID 的旧归属未清理前不得覆盖。
	Commit(ctx context.Context, record InstanceRecord) error
	// Forget 只删除预期身份的记录。调用前须确认资源已释放，且应保留的终态已被确认。
	Forget(ctx context.Context, identity fastletapi.SandboxIdentity) error
}
