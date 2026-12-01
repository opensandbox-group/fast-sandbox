package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// DirectVMDependencies 复用 Fastlet 的宿主管理器。网络模型在 Network 装配时确定。
type DirectVMDependencies struct {
	Instances InstanceStore
	Network   *network.Manager
	Infra     *fastletinfra.Manager
	Cgroups   *podcgroup.RuntimeManager
	Storage   InstanceStorage
}

// DirectVM 是 Firecracker 和 Dragonball 的共用生命周期协调层，负责实例资源和后端能力的编排。
type DirectVM struct {
	Dependencies DirectVMDependencies
	VMM          VMM
	State        VMMState
	Artifacts    ArtifactStore
	GuestInfra   GuestInfraDelivery
}

func (d *DirectVM) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*Sandbox, error) {
	// 先核对身份并解析产物，再提交归属。通过共用管理器准备 slot、磁盘、Infra 和 cgroup。
	// 冷启动和 RootfsOnly 调用 VMM.Start。Full 模板和私有 Checkpoint 使用 VMMState.Restore。
	// 只有启动已核实才提交 Running。结果不明时保留记录和资源，供同一尝试继续对账。
	return nil, ErrNotImplemented
}

func (d *DirectVM) InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*Sandbox, error) {
	// 查找这次尝试并结合 VMM 观测返回运行时事实，保留归属未确认的状态。
	return nil, ErrNotImplemented
}

func (d *DirectVM) DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error {
	// 调用方先过路由和 Action 栅栏。实例锁内按精确归属确认退出，再清理私有资源和共享资源。
	return ErrNotImplemented
}

func (d *DirectVM) ListSandboxes(context.Context) ([]*Sandbox, error) {
	// 按当前 Fastlet 的库存枚举，不执行接管或清理。
	return nil, ErrNotImplemented
}

func (d *DirectVM) Recover(context.Context, runtimecontract.ResourceRecoveryOwnerRetirer) ([]*Sandbox, error) {
	// 对持久库存逐一确认接管、暂缓或清理。先按现有契约处理终态和归属栅栏，再交还资源。
	return nil, ErrNotImplemented
}

func (d *DirectVM) CreateSnapshot(context.Context, *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	// 按完整身份和模式调用 VMMState.Capture。源实例恢复后，由 ArtifactStore 发布模板或私有 Checkpoint。
	// 公开 Pause 在 Checkpoint 持久化后走原有删除流程。
	return nil, ErrNotImplemented
}

func (d *DirectVM) DeleteSnapshot(context.Context, string) error {
	// 回收该任务的本地暂存，保留已发布产物及其独立生命周期。
	return ErrNotImplemented
}

var _ SandboxRuntime = (*DirectVM)(nil)
var _ runtimecontract.Snapshotter = (*DirectVM)(nil)

// PlanRecovery 只读持久记录及其对应的 VM。执行接管或清理时，要在同一把实例锁内重验这个决定。
func (d *DirectVM) PlanRecovery(ctx context.Context, sandboxUID string) (RecoveryAction, error) {
	record, err := d.Dependencies.Instances.Current(ctx, sandboxUID)
	if err != nil {
		return RecoveryHold, err
	}
	if record == nil {
		return RecoveryNoWork, nil
	}
	if record.Config.Identity.SandboxUID != sandboxUID ||
		!runtimecontract.SameRuntimeIdentity(record.Config.Identity, record.VM.Identity) ||
		!runtimecontract.SameRuntimeIdentity(record.Config.Identity, record.Disk.Identity) {
		return RecoveryHold, ErrIdentityMismatch
	}
	observation, err := d.VMM.Inspect(ctx, record.VM, record.Artifact.Boot)
	if err != nil {
		return RecoveryHold, err
	}
	return decideRecovery(record.Phase, observation), nil
}

// PlanDelete 只处理请求身份。确认旧尝试已经收尾时允许幂等完成；归属不明时保留记录并延后清理。
func (d *DirectVM) PlanDelete(ctx context.Context, identity fastletapi.SandboxIdentity) (DeleteAction, error) {
	record, err := d.Dependencies.Instances.FindExact(ctx, identity)
	if err != nil {
		return DeleteHold, err
	}
	if record == nil {
		return DeleteAlreadyAbsent, nil
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) ||
		!runtimecontract.SameRuntimeIdentity(record.VM.Identity, identity) ||
		!runtimecontract.SameRuntimeIdentity(record.Disk.Identity, identity) {
		return DeleteHold, ErrIdentityMismatch
	}
	return DeleteOwned, nil
}

// RecoveryAction 描述重新观测之后可执行的下一步。
type RecoveryAction string

const (
	RecoveryNoWork RecoveryAction = "no-work"
	RecoveryHold   RecoveryAction = "hold"
	RecoveryAdopt  RecoveryAction = "adopt"
	// RecoveryCleanup 先确认退出，再处理终态和所需的 Action 归属撤销，最后清理资源。
	RecoveryCleanup RecoveryAction = "cleanup"
)

func decideRecovery(phase InstancePhase, vm VMObservation) RecoveryAction {
	switch phase {
	case InstanceRunning:
		if vm.State == VMRunning && vm.BootVerified {
			return RecoveryAdopt
		}
		if vm.State == VMAbsent {
			return RecoveryCleanup
		}
	case InstancePreparing, InstanceStarting, InstanceDeleting, InstanceFailed:
		if vm.State == VMAbsent || vm.State == VMStarting || vm.State == VMRunning {
			return RecoveryCleanup
		}
	}
	return RecoveryHold
}

// DeleteAction 描述完整身份核对的结果，实际清理仍须确认进程退出。
type DeleteAction string

const (
	DeleteAlreadyAbsent DeleteAction = "already-absent"
	DeleteOwned         DeleteAction = "delete-owned"
	DeleteHold          DeleteAction = "hold"
)
