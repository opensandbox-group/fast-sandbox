package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// DragonballConfig 描述直连运行时的启动配置。LauncherPath 指向拟议的独立 Rust 启动器。
type DragonballConfig struct {
	LauncherPath string
}

// NewDragonball 使用和直连 Firecracker 相同的协调层，包括模板和 Checkpoint 的入口。
// 引擎方法仍为草案。通过真实宿主验证之后，再装配和声明对应能力。
func NewDragonball(config DragonballConfig, deps DirectVMDependencies, artifacts ArtifactStore) *DirectVM {
	vmm := &DragonballVMM{LauncherPath: config.LauncherPath}
	return &DirectVM{
		Dependencies: deps,
		VMM:          vmm,
		State:        vmm,
		Artifacts:    artifacts,
		GuestInfra:   vmm.DeliverGuestInfra,
	}
}

// DragonballVMM 通过实例级控制连接调用独立进程。该进程内嵌 Dragonball 并使用上层准备好的资源。
type DragonballVMM struct {
	LauncherPath string
}

func (v *DragonballVMM) Start(context.Context, VMStartSpec) error {
	// 在指定 cgroup 原子启动 Rust 启动器。其控制端点和归属从 VMRef 派生。
	// 消费选定网络模型的接入信息，配置内核、磁盘和 guest 硬件，确认 VM 运行后返回。
	return ErrNotImplemented
}

func (v *DragonballVMM) Inspect(context.Context, VMRef, BootParameters) (VMObservation, error) {
	// 重启后核对 cgroup 与控制端点返回的实例身份；半启动实例不能当成已提交的运行实例。
	return VMObservation{State: VMUnknown}, ErrNotImplemented
}

func (v *DragonballVMM) Stop(context.Context, VMRef) error {
	// 请求归属已核实的启动器停机，等待叶 cgroup 清空。
	return ErrNotImplemented
}

func (v *DragonballVMM) Cleanup(context.Context, VMRef) error {
	// 在确认退出且所需的归属撤销完成后，按实例身份回收启动器的 socket 和私有文件。
	return ErrNotImplemented
}

func (v *DragonballVMM) Capture(context.Context, VMRef, fastletapi.SnapshotMode, string) (BootArtifact, error) {
	// 按模式产出 Dragonball 的 Full 状态或 RootfsOnly 磁盘切点。验证捕获失败后源实例可继续服务。
	return BootArtifact{}, ErrNotImplemented
}

func (v *DragonballVMM) Restore(context.Context, VMStartSpec, ArtifactRef) error {
	// 加载通过兼容性校验的 Dragonball 状态，使用本次实例的磁盘和网络资源。
	return ErrNotImplemented
}

func (v *DragonballVMM) DeliverGuestInfra(context.Context, DiskAttachment, fastletinfra.PreparedInstance) error {
	// 将 Fastlet 已准备好的 Infra 交付给 guest。按实际启动方式选择磁盘交付或 guest 安装。
	return ErrNotImplemented
}
