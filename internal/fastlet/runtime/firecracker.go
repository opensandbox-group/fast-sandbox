package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// FirecrackerVMMConfig 描述已有的 VMM 安装。旧版产物兼容和二进制版本选择由现有 Firecracker 实现负责。
type FirecrackerVMMConfig struct {
	BinaryPath string
	JailerPath string
	VMMDir     string
}

// NewFirecrackerDirectVM 展示现有后端如何逐步迁入共用协调层。
func NewFirecrackerDirectVM(config FirecrackerVMMConfig, deps DirectVMDependencies, artifacts ArtifactStore) *DirectVM {
	vmm := &FirecrackerVMM{Config: config}
	return &DirectVM{
		Dependencies: deps,
		VMM:          vmm,
		State:        vmm,
		Artifacts:    artifacts,
		GuestInfra:   vmm.DeliverGuestInfra,
	}
}

// FirecrackerVMM 管理 Firecracker API socket、进程和 jail 私有资源。
type FirecrackerVMM struct {
	Config FirecrackerVMMConfig
}

func (v *FirecrackerVMM) Start(context.Context, VMStartSpec) error {
	// 复用既有内核固定、设备配置及 jailer 流程。清单中设备、guest-control 和版本语义由适配器解释。
	// 使用已记录的叶 cgroup 原子启动子进程，再通过实例控制 socket 下发配置并验证冷启动。
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Inspect(context.Context, VMRef, BootParameters) (VMObservation, error) {
	// 用叶 cgroup 核对实例进程。只有控制 socket 可达、进程归属和启动配置都核实后，才报告可接管。
	return VMObservation{State: VMUnknown}, ErrNotImplemented
}

func (v *FirecrackerVMM) Stop(context.Context, VMRef) error {
	// 只停止归属已经核实的进程，等到叶 cgroup 确认清空。恢复会在此后处理终态和 Action 归属。
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Cleanup(context.Context, VMRef) error {
	// 进程退出且所需的归属撤销确认后，卸载 jail 内的私有挂载，尤其是共享 spill 的绑定点。
	// 卸载未确认时保留现场，不允许共享层递归删除 jail 或提前归还磁盘。
	return ErrNotImplemented
}

func (v *FirecrackerVMM) Capture(context.Context, VMRef, fastletapi.SnapshotMode, string) (BootArtifact, error) {
	// Full 复用现有暂停和状态转储。RootfsOnly 复用 guest 文件系统冻结和磁盘切点。
	return BootArtifact{}, ErrNotImplemented
}

func (v *FirecrackerVMM) Restore(context.Context, VMStartSpec, ArtifactRef) error {
	// 复用现有状态加载和网络覆盖，选用与产物兼容的 Firecracker 二进制。
	return ErrNotImplemented
}

func (v *FirecrackerVMM) DeliverGuestInfra(context.Context, DiskAttachment, fastletinfra.PreparedInstance) error {
	// 复用现有 guest 文件系统交付，平台的组件解析和探活仍由 Fastlet 管理。
	return ErrNotImplemented
}
