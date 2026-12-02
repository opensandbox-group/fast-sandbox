package runtime

import (
	"context"

	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// VMRef pins the attempt's work directory and cgroup before launch. The PID can be recorded afterward.
type VMRef struct {
	Identity   fastletapi.SandboxIdentity
	WorkDir    string
	CgroupPath string
}

// Machine describes guest hardware. The coordinator sets host cgroup limits and budgets separately.
type Machine struct {
	VCPUs     int
	MemoryMiB int64
}

// Kernel pins the kernel file and arguments. The adapter verifies the file digest before boot.
type Kernel struct {
	Path   string
	Args   string
	SHA256 string
}

// VMStartSpec serves cold boot and restore. The adapter reads the prepared attachment from the network slot.
type VMStartSpec struct {
	VM       VMRef
	Boot     BootParameters
	RootDisk DiskAttachment
	Network  network.Slot
}

// CaptureSpec supplies an owned disk cut for RootfsOnly while the engine holds the capture fence.
type CaptureSpec struct {
	VM         VMRef
	Mode       fastletapi.SnapshotMode
	StagingDir string
	CutRootFS  func(context.Context) (ArtifactRef, error)
}

// VMState describes the observed attempt. An ambiguous control endpoint or owner yields VMUnknown.
type VMState string

const (
	VMUnknown  VMState = "unknown"
	VMAbsent   VMState = "absent"
	VMStarting VMState = "starting"
	VMRunning  VMState = "running"
)

// VMObservation reports VM state. VMAbsent requires proof of absence. BootVerified requires matching identity and boot parameters.
type VMObservation struct {
	State        VMState
	BootVerified bool
	PID          int
}

// VMM controls VM processes. The coordinator decides when to start, adopt, or clean up an instance.
type VMM interface {
	// Start launches atomically in the recorded cgroup. After a lost response, the coordinator calls Inspect first.
	Start(ctx context.Context, spec VMStartSpec) error
	// Inspect reports process state for a verified owner and checks adoption against the recorded boot parameters.
	Inspect(ctx context.Context, vm VMRef, expected BootParameters) (VMObservation, error)
	// Stop idempotently confirms the owned process has exited before recovery retires ownership or releases resources.
	Stop(ctx context.Context, vm VMRef) error
	// Cleanup releases private resources, including jail mounts, after confirmed exit and required owner retirement.
	// On failure, keep the disk, slot, and record for retry.
	Cleanup(ctx context.Context, vm VMRef) error
}

// VMMState handles engine state. The coordinator indexes and publishes templates and tracks checkpoint ownership.
type VMMState interface {
	// Capture stages artifacts for publication. Always resume or fence the source according to the capture contract.
	// For RootfsOnly, invoke CutRootFS only after the guest and VMM are quiesced.
	Capture(ctx context.Context, spec CaptureSpec) (BootArtifact, error)
	// RecoverCapture resolves a paused or frozen source using engine evidence and the existing capture journal.
	RecoverCapture(ctx context.Context, vm VMRef) error
	// Restore boots verified Full state using the new attempt's disk, network, and process ownership.
	Restore(ctx context.Context, spec VMStartSpec, state VMStateFiles) error
}
