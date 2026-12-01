package runtime

import (
	"context"

	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// VMRef 在启动前提交。工作目录和 cgroup 路径是当前实例尝试的定位信息，PID 可以在启动后补写。
type VMRef struct {
	Identity   fastletapi.SandboxIdentity
	WorkDir    string
	CgroupPath string
}

// Machine 是 guest 看见的硬件规格。宿主 cgroup 的命额和预算由直连协调层单独设置。
type Machine struct {
	VCPUs     int
	MemoryMiB int64
}

// Kernel 记录本次启动固定的内核内容和参数。适配器在启动前校验所用文件的摘要。
type Kernel struct {
	Path   string
	Args   string
	SHA256 string
}

// VMStartSpec 供冷启动和状态恢复共用。适配器从只读 slot 获取所选网络模型准备好的接入信息。
type VMStartSpec struct {
	VM       VMRef
	Boot     BootParameters
	RootDisk DiskAttachment
	Network  network.Slot
	GuestMAC string
}

// VMState 是对指定实例归属的观测。控制连接或归属观测有歧义时返回 Unknown。
type VMState string

const (
	VMUnknown  VMState = "unknown"
	VMAbsent   VMState = "absent"
	VMStarting VMState = "starting"
	VMRunning  VMState = "running"
)

// VMObservation 中的 Absent 表示已确认该实例没有可继续运行的进程。BootVerified 还要求身份及启动参数核对通过。
type VMObservation struct {
	State        VMState
	BootVerified bool
	PID          int
}

// VMM 控制 VM 进程。共享协调层决定是否启动、接管或清理。
type VMM interface {
	// 原子地在已记录的 cgroup 内启动。调用结果丢失后，协调层先 Inspect，再决定下一步。
	Start(ctx context.Context, spec VMStartSpec) error
	// 归属明确时才报告进程状态，并按启动前提交的参数核对可接管的 VM。
	Inspect(ctx context.Context, vm VMRef, expected BootParameters) (VMObservation, error)
	// 幂等地确认所属进程已经退出。恢复时需要先确认退出，再撤销归属或释放资源。
	Stop(ctx context.Context, vm VMRef) error
	// 在确认退出并完成所需归属撤销后清理私有资源，包括任何仍存在的 jail 挂载。
	// 私有清理失败时保留磁盘、槽位和记录，以便重试。
	Cleanup(ctx context.Context, vm VMRef) error
}

// VMMState 操作引擎自己的 VM 状态。共享层管理模板索引、发布和私有 Checkpoint 的归属。
type VMMState interface {
	// Capture 生成待发布产物。无论发布是否成功，都须按捕获契约恢复或隔离源实例。
	Capture(ctx context.Context, vm VMRef, mode fastletapi.SnapshotMode, stagingDir string) (BootArtifact, error)
	// Restore 从已验证的 Full 状态启动，使用本次尝试的磁盘、网络和进程归属。
	Restore(ctx context.Context, spec VMStartSpec, state ArtifactRef) error
}
