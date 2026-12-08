// Package directvm implements the engine-neutral direct-VMM coordinator and
// its lower-level pluggable contracts defined by FSEP-0006.
//
// The package deliberately contains no Firecracker, Dragonball, containerd, or
// host-daemon concrete implementations. Concrete engines plug into VMM and
// VMMState, artifact backends plug into ArtifactStore, writable-disk backends
// plug into InstanceStorage and RootfsCutter, and durable per-Pod ownership
// plugs into InstanceStore.
//
// Core invariants preserved by Coordinator:
//   - Durable ownership before side effects: ResolveBoot is side-effect-free,
//     and InstanceStore.Commit records the exact SandboxIdentity and resolved
//     source before PrepareBoot or any shared resource allocation runs.
//   - Exact identity fencing: EnsureSandbox, InspectSandbox, DeleteSandbox,
//     GetAccessDescriptor, ReconcileSandbox, RecordTerminalFailure, and
//     CleanupTerminalFailure verify the full SandboxIdentity before acting.
//   - Complete inventory gating: an unreadable InstanceStore inventory aborts
//     Recover before destructive network slot reconciliation can run.
//   - Exit confirmation before retirement and cleanup: VMM.Stop proves exit,
//     RetireOwner runs before VMM.Cleanup and resource release, and failed
//     releases keep the durable record for retry.
//   - Fence-aware traffic eligibility: GetAccessDescriptor requires an
//     unfenced, verified-running attempt whose bound network slot belongs to
//     the exact same identity.
package directvm
