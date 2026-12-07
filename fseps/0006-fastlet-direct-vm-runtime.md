---
title: "Fastlet Runtime Interfaces"
authors:
  - "fengjianhui.fjh"
creation-date: 2026-12-01
last-updated: 2026-12-03
status: draft
---

# FSEP-0006: Fastlet Runtime Interfaces

## Problem and goals

The previous Fastlet Driver combined Sandbox operations with runtime construction, node checks, and shutdown. The direct Firecracker driver also coordinated network, disk, guest Infra, artifact handling, VM control, and recovery. Adding a second direct VMM through that boundary either reproduces those responsibilities or requires another special case in Fastlet.

The target has a common Sandbox contract for Fastlet, independent resource managers and capability providers, and two integration paths organized by lifecycle ownership. Direct Firecracker is the first production implementation of the shared direct-runtime architecture and the reference for direct Dragonball. Use two acceptance cases to judge the abstraction. Adding a containerd shim exercises the containerd profile and its existing runtime driver. Adding direct Dragonball exercises the same lifecycle and artifact contracts as direct Firecracker, including Full and RootfsOnly templates and a separate private Checkpoint workflow.

## Proposed architecture

```mermaid
flowchart TD
    F[Fastlet startup assembly] --> S[SandboxManager]
    F --> P[Runtime checks and shutdown]
    S --> R[SandboxRuntime]
    S --> C[Optional runtime capabilities]
    R --> D[Containerd adapter]
    R --> M[Direct VM coordinator]
    D --> H[Containerd daemon]
    H --> HI[Images and rootfs snapshotter]
    H --> HS[Tasks and selected shim]
    D --> O[OCI spec and Pod cgroup layout]
    D --> N[Network Manager]
    M --> N
    N --> T[Selected network model]
    D --> I[Infra Manager]
    M --> I
    M --> K[Instance store, writable disk, and direct runtime cgroups]
    M --> A[Template and Checkpoint artifacts]
    M --> V[VMM lifecycle and state]
    V --> FC[Direct Firecracker]
    V --> DB[Direct Dragonball]
```

| Boundary | Contract and responsibility |
| --- | --- |
| **Fastlet Sandbox lifecycle** | [`SandboxRuntime`](#fastlet-facing-contract) defines `EnsureSandbox`, `InspectSandbox`, `DeleteSandbox`, `ListSandboxes`, and `Recover`. Single-instance operations use the full runtime identity. List is a scoped, read-only inventory. Recover reconciles that inventory and preserves recovery fences. Fastlet owns local admission, Actions, Infra readiness, route publication, and externally visible state. |
| **Assembly and capabilities** | [`Backend`](#fastlet-facing-contract) carries the configured Sandbox runtime, optional operations, and the effective capabilities of the node and runtime profile. Fastlet maps the effective capabilities to the existing heartbeat tokens and checks individual requests at admission. |
| **Network** | [`network.Manager`](../internal/fastlet/network/manager.go) owns slots, capacity, assignment, reconciliation, and release. The [network driver](../internal/fastlet/network/types.go) prepares and tears down the selected model. Assembly selects and validates the model independently of the runtime family, and an existing allocation retains its selected model for recovery. A backend reads the attachment details it needs from the slot. For example, current Firecracker uses a TAP inside the prepared namespace. |
| **Storage, Infra, and cgroups** | [`InstanceStorage`](#boot-inputs-and-writable-storage) manages separately prepared writable disks by owner. Local file clones and OverlayBD retain their backing-specific transactions. Containerd uses its snapshotter for rootfs storage and its OCI spec for resource limits and Pod cgroup placement. Both paths use Fastlet's Infra preparation. Containerd delivers Infra through OCI mounts, and the direct path delivers it to the guest. |
| **Templates and Checkpoints** | [`ArtifactStore`](#boot-inputs-and-writable-storage) resolves the source, prepares verified local inputs under durable ownership, and publishes reusable templates or private Checkpoints. The backend binds its format and compatibility rules. Backends can share the index, cache, and publisher. |
| **Direct VMM execution** | The [VMM lifecycle and state contracts](#vmm-lifecycle-and-state) provide process control and engine state operations. `DirectVM` sequences shared resources, state writes, lifecycle recovery, and capture publication. |

### Core contracts

The signatures below describe the internal Go boundaries. `fastletapi`, `runtimecontract`, `dataplane`, and `artifacts` refer to existing repository packages. The surrounding sections define the ownership and failure guarantees that implementations must preserve.

#### Fastlet-facing contract

```go
type SandboxRuntime interface {
    CheckCreateOwner(ctx context.Context, instance SandboxInstanceRef) error
    GetAccessDescriptor(ctx context.Context, instance SandboxInstanceRef) (dataplane.AccessDescriptor, error)
    EnsureSandbox(ctx context.Context, spec SandboxSpec) (*RuntimeSnapshot, error)
    InspectSandbox(ctx context.Context, instance SandboxInstanceRef) (*RuntimeSnapshot, error)
    DeleteSandbox(ctx context.Context, instance SandboxInstanceRef) error
    ListSandboxes(ctx context.Context) (Inventory, error)
    Recover(ctx context.Context, retire RetireActionBindings) (Inventory, error)
}

type RetireActionBindings func(ctx context.Context, sandbox RecoveredSandbox) error

type RecoveredSandbox struct {
    Config     fastletapi.RuntimeSandboxConfig
    Allocation fastletapi.RuntimeAllocation
}

type Inventory struct {
    Sandboxes []*RuntimeSnapshot
    Complete  bool
}

type SnapshotCapability interface {
    runtimecontract.Snapshotter
    CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error
}

type NodeCapabilities struct {
    RootfsOnlySnapshots       bool
    NativeRootfsOnlySnapshots bool
    RootfsBootCreate          bool
    PublishingLocalConsume    bool
}

type Capabilities struct {
    Node               NodeCapabilities
    Snapshots          SnapshotCapability
    Cache              runtimecontract.ArtifactCache
    ImageDelivery      runtimecontract.ImageDelivery
    CheckpointDelivery runtimecontract.CheckpointDelivery
    ResourceAdmission  runtimecontract.ResourceAdmission
    LiveRecovery       runtimecontract.RecoveryReconciler
    TerminalFailure    runtimecontract.TerminalFailureHandler
    ProcessExit        runtimecontract.ProcessExitObserver
}

type Backend struct {
    Runtime      SandboxRuntime
    Capabilities Capabilities
}
```

`SandboxSpec` carries the desired configuration and the durable instance reference. The instance reference is independent of route generation. The spec retains the original binding route generation for Actions. `RuntimeSnapshot` reports the runtime's observation, allocation, and recovery fence. `SandboxManager` owns admission, readiness, route publication, and its mutable lifecycle state. An incomplete inventory cannot authorize destructive reconciliation.

Fastlet supplies `RetireActionBindings` only during startup recovery. After confirming exit, the runtime invokes it before releasing the slot or disk. Fastlet reconstructs the original Action owner from the recovered configuration, including its persisted route generation and the attachment ID derived from that identity. For Actions v2, Fastlet requires acknowledged deletion or a matching read-back before recovery can release the resources. Normal Delete uses Fastlet's existing Action cleanup path.

**Heartbeat declaration.** The configured backend and the node and runtime profile determine the effective `NodeCapabilities`. Fastlet maps them to `CapabilityRootfsOnlySnapshots`, `CapabilityNativeRootfsOnlySnapshots`, `CapabilityRootfsBootCreate`, and `CapabilityPublishingLocalConsume`. RootfsOnly capture and creation from a RootfsOnly artifact are separate capabilities. Publishing local consumption requires a prepared, pinned artifact in the node cache and supports a local-only restore. Heartbeats use this node-scoped view without an instance or snapshot request. The control plane uses the existing tokens to gate dispatch to the assigned Fastlet, including during version skew. See [current heartbeat capability selection](../internal/fastlet/sandbox/snapshot.go#L76) and [snapshot dispatch](../internal/controlplane/orchestrator/snapshot.go#L144).

**Request admission.** The existing `CreateSnapshot` endpoint validates Sandbox identity and lifecycle state. Within that request, Fastlet invokes `CheckSnapshot` on the configured backend before registering a new task. DirectVM checks the exact attempt, live Running observation, and fences. The backend checks mode, kind, backing, and node eligibility. The worker repeats both checks under the attempt lock before cleaning staging or persisting the capture fence. See [current snapshot admission](../internal/fastlet/sandbox/snapshot.go#L146).

#### Boot inputs and writable storage

```go
type ArtifactStore[BootInputs any] interface {
    Source(config fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
    ResolveBoot(ctx context.Context, config fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
    PrepareBoot(ctx context.Context, attempt VMRef, source ArtifactRef, config fastletapi.RuntimeSandboxConfig) (PreparedBoot[BootInputs], error)
    RecoverBoot(ctx context.Context, attempt VMRef, source ArtifactRef) (PlatformState, error)
    ReleaseBoot(ctx context.Context, attempt VMRef, source ArtifactRef) error
    ConfirmPreviousOwnerAbsent(ctx context.Context, attempt VMRef) error
}

type SnapshotPublisher[Publication any] interface {
    PublishTemplate(ctx context.Context, input *runtimecontract.SnapshotInput, artifact BootArtifact[Publication]) (*runtimecontract.SnapshotResult, error)
    PublishCheckpoint(ctx context.Context, input *runtimecontract.SnapshotInput, artifact BootArtifact[Publication]) (*runtimecontract.SnapshotResult, error)
}

type InstanceStorage interface {
    Prepare(ctx context.Context, disk DiskRef, source ArtifactRef) (DiskAttachment, error)
    Recover(ctx context.Context, disk DiskRef) (DiskAttachment, error)
    Release(ctx context.Context, disk DiskRef) error
}

type RootfsCutter interface {
    Cut(ctx context.Context, stagingDir string) error
    Close()
}

type OwnedInstance interface {
    Lifecycle() *InstanceRecord
}

type InstanceStore[Record OwnedInstance] interface {
    NewInstance(config fastletapi.RuntimeSandboxConfig) (Record, error)
    LockLifecycle(ctx context.Context, identity fastletapi.SandboxIdentity) (func(), error)
    List(ctx context.Context) ([]Record, error)
    Current(ctx context.Context, sandboxUID string) (Record, error)
    FindExact(ctx context.Context, identity fastletapi.SandboxIdentity) (Record, error)
    Commit(ctx context.Context, record Record) error
    Forget(ctx context.Context, identity fastletapi.SandboxIdentity) error
}
```

`ArtifactRef` identifies a source by reference and digest. `PreparedBoot[BootInputs]` carries an explicit cold-boot or restore mode, the typed inputs for the selected engine, and the shared network, storage, and platform state inputs. The provider returns one ready writable disk for either backing. Engine inputs can carry a manifest, kernel selection, or restore files without exposing their layouts to DirectVM. `BootArtifact` describes staged capture inputs for publication. `VMRef` and `DiskRef` carry the exact attempt identity. The engine and storage provider resolve their local paths from that identity. `DiskAttachment` identifies the file or block device presented to the VMM. `InstanceRecord` keeps the attempt, phase, source, prepared inputs when known, and allocation through verified cleanup. `InstanceStore` scopes the inventory to the current Fastlet Pod and namespace and serializes writes and forget operations by Sandbox UID.

#### VMM lifecycle and state

```go
type VMMEngine[Record OwnedInstance, BootInputs any] interface {
    PrepareLaunch(ctx context.Context, input LaunchInputs[Record, BootInputs]) (LaunchSession, error)
    InspectAttempt(ctx context.Context, record Record) MachineEvidence
    VerifyRunning(ctx context.Context, record Record, requested *fastletapi.RuntimeSandboxConfig) error
    VerifyBoot(ctx context.Context, record Record) error
    AttachProcess(record Record) error
    Resume(ctx context.Context, record Record) error
    PublishAdoption(record Record)
    Stop(ctx context.Context, record Record) error
    ClearRuntimeHandles(record Record) bool
    Cleanup(ctx context.Context, record Record) error
    CleanupPrevious(record Record) error
}

type LaunchSession interface {
    Start(ctx context.Context, spec VMStartSpec) error
    Restore(ctx context.Context, spec VMStartSpec) error
    InspectBoot(ctx context.Context) (VMObservation, error)
    Abort(ctx context.Context) error
    FinishBoot(ctx context.Context, infraDuration time.Duration)
    DidStart(ctx context.Context)
    Close()
}

type CaptureWindow interface {
    Enter(ctx context.Context) error
    Release(ctx context.Context) error
}

type SnapshotEngine[Publication any] interface {
    PrepareCapture(ctx context.Context, input *runtimecontract.SnapshotInput) error
    Capture(ctx context.Context, input *runtimecontract.SnapshotInput, window CaptureWindow) (BootArtifact[Publication], error)
}

type SnapshotControl interface {
    CheckSnapshotBacking(ctx context.Context, input *runtimecontract.SnapshotInput, config fastletapi.RuntimeSandboxConfig) error
    DeleteSnapshot(ctx context.Context, snapshotID string) error
}

type CaptureRecovery[Record OwnedInstance] interface {
    LegacyCaptureFence(ctx context.Context, record Record) (CaptureFence, error)
    ResolveCapture(ctx context.Context, record Record, fence CaptureFence) (CaptureVerdict, error)
    InspectCaptureSource(ctx context.Context, record Record) (VMObservation, error)
}
```

`LaunchSession` is bound to one prepared attempt. `VMStartSpec` carries its identity, slot, cgroup, and the coordinator's callback for persisting runtime handles. The engine retains the private boot inputs and prepared disk from launch preparation. The coordinator keeps the abort guard active through the durable Running commit. A successful `Abort` proves exit before create rollback can release host resources. `VMObservation` reports the attempt's process state and whether its boot was verified. An ambiguous control endpoint or failed read yields an unknown observation. A successful `Stop` proves the owned VM has exited, and `Cleanup` removes engine-private resources after any required Action retirement. For RootfsOnly, the engine invokes the provider’s cut for the verified disk while the guest and VMM are quiesced. `ResolveCapture` uses engine-owned durable evidence to recover the source for the named operation.

### How the interfaces compose across the Sandbox lifecycle

`SandboxManager` uses [`SandboxRuntime` and the capabilities in `Backend`](#fastlet-facing-contract) for either runtime family. The containerd implementation composes OCI tasks and snapshotter operations with Fastlet's shared managers. For direct Firecracker and Dragonball, `DirectVM` coordinates the same lifecycle using independent artifact, ownership, resource, and engine interfaces. Firecracker stores the flattened lifecycle and engine state in `<StateRoot>/sandboxes/<uid>/meta.json` on the node. Its existing durable phase encoding remains in use. The runtime profile selects Fastlet network slots and the network model, declares support for Fastlet-managed runtime cgroups, and supplies the residual-process cleanup hint.

| Lifecycle | Fastlet-facing entry | Containerd | DirectVM |
| --- | --- | --- | --- |
| Create | `EnsureSandbox` | Uses `network.Manager` and `infra.Manager` to prepare the OCI spec, then creates the rootfs and task through containerd. | Resolves the source, commits ownership, and prepares verified local inputs. The coordinator prepares the remaining resources and calls `LaunchSession.Start` or `LaunchSession.Restore`. |
| Observe | `InspectSandbox`, `ListSandboxes` | Reads the owned containerd inventory and task state. An incomplete inventory blocks cleanup. | Reads `InstanceStore` and uses the engine adapter to observe an exact attempt. |
| Recover | `Recover` | Reconciles slots once there is a healthy daemon probe and a complete inventory. | Adopts verified attempts and preserves the allocations of identified, fenced attempts. Confirmed exits can be cleaned up. Terminal records that still need acknowledgement survive resource release. |
| Delete | `DeleteSandbox` | Removes the owned task and rootfs snapshot, then releases its Fastlet resources. | Uses the engine adapter to confirm exit and clean up engine-private resources, releases the owned resources through their managers, then updates `InstanceStore`. |
| Route access | `SandboxRuntime.GetAccessDescriptor` | Checks the exact running task and its slot. | Requires verified runtime eligibility and matching slot ownership. Both paths verify the same Pod, namespace, attempt, and persisted slot ID before Fastlet publishes the route. |
| Capture | `Capabilities.Snapshots` | Unavailable in the current adapter. | Uses `SnapshotEngine.Capture` and `ArtifactStore` to publish a template or a private Checkpoint. |
| Pause and resume | Checkpoint capture and `DeleteSandbox`, then `EnsureSandbox` with `RestoreSpec` | Requires the Sandbox Checkpoint capability. | The control plane orchestrates pause and resume. `ArtifactStore` resolves the private Checkpoint and `LaunchSession.Restore` starts the new attempt. |

#### Create with containerd

```mermaid
sequenceDiagram
    participant F as SandboxManager
    participant C as Containerd runtime
    participant M as Shared managers
    participant T as Containerd and selected shim

    F->>C: SandboxRuntime.EnsureSandbox
    C->>M: network.Manager.Acquire
    C->>T: Prepare OCI image
    C->>M: infra.Manager.PrepareInstance
    C->>C: Build OCI spec from slot and PreparedInstance
    C->>T: Create writable snapshot and start the task
    T-->>C: Task observation
    C-->>F: Sandbox instance and allocation
```

Containerd owns image, rootfs, and task operations. The shared managers supply the slot and prepared Infra that the adapter maps into OCI. See [slot acquisition](../internal/runtime/containerd/driver.go#L388) and [OCI spec preparation](../internal/runtime/containerd/driver.go#L476).

#### Create with DirectVM

```mermaid
sequenceDiagram
    participant F as SandboxManager
    participant D as DirectVM
    participant A as ArtifactStore
    participant S as InstanceStore
    participant H as Shared resource components
    participant V as Engine adapter

    F->>D: SandboxRuntime.EnsureSandbox
    D->>A: ResolveBoot
    A-->>D: Resolved source reference
    D->>S: Commit Preparing with attempt ownership
    D->>A: PrepareBoot for this attempt
    A-->>D: Verified local inputs and owned writable disk
    D->>H: Prepare slot, cgroup, and Infra
    H-->>D: Attachments and PreparedInstance
    D->>S: Commit Starting
    alt Cold boot or RootfsOnly
        D->>H: Deliver offline guest Infra
        D->>V: LaunchSession.Start
    else Full template or private Checkpoint
        D->>V: LaunchSession.Restore
    end
    D->>V: LaunchSession.InspectBoot
    V-->>D: Ownership and boot observation
    D->>S: Commit Running after verification
    D-->>F: Sandbox instance and allocation
```

The resource lane groups [`network.Manager`](../internal/fastlet/network/manager.go), [`InstanceStorage`](#boot-inputs-and-writable-storage), [`podcgroup.RuntimeManager`](../internal/fastlet/podcgroup/runtime_manager.go), and [`infra.Manager`](../internal/fastlet/infra/instance.go#L71). The selected network model can apply guest address rules through `ApplyGuest` before boot. It receives the verified guest network description separately from the slot's host-side attachment.

[`ResolveBoot` and `PrepareBoot`](#boot-inputs-and-writable-storage) have separate failure boundaries. Resolve checks the request and selects a source without creating instance resources. Before preparing resources, `DirectVM` records the exact attempt and enough source information to recover the selected provider. The [shared create transaction](../internal/runtime/directvm/create.go#L51) records ownership before attaching the rootfs and snapshot devices, then reads and validates the full manifest. Prepare retains that ordering and returns local disk and state inputs. For a native cached source, the provider protects in-use files until cleanup. The VMM receives local inputs, and Firecracker persists its selected VMM binary and version in backend-owned state and verifies the actual version before use. See [FSEP-0002](0002-firecracker-multi-version-delivery.md).

**Joint OverlayBD attachments.** A single provider owns the rootfs and snapfiles transaction. `fsb-vm` persists the attachment owner token before allocating devices. Its storage-only release verifies the token under the same per-Sandbox lock used by capture. Firecracker continues to read verified attachment metadata through the shared `ocistorage` package. That provider prepares and recovers the attachment, supplies `RootfsCutter` for its writable disk, and releases the attempt's private rootfs and snapfiles lease after confirmed VM exit and private cleanup. The provider reclaims shared snapfiles generations under its cache policy after their leases are released. `InstanceStorage` manages only separately prepared disks and supplies the cut for disks it owns. For example, a RootfsOnly capture of a VM restored from an OCI Full template uses the joint attachment provider's cut. The same ownership applies when the provider delegates device operations to a node daemon. The implementation review determines which operations move to `firecracker-runtime`.

When `PrepareBoot` attaches devices but its result is lost, the recorded attempt and source still identify the provider. `RecoverBoot` reconciles the provider's durable attachment record by attempt and source. `ReleaseBoot` uses the same identity to release resources idempotently after the usual cleanup gates. `AttachedRootfs` describes a successful preparation result. Recovery and cleanup are keyed by the recorded attempt and provider, including when that result was never committed.

The shared offline Infra delivery implementation is for cold boot and RootfsOnly. Full and Checkpoint restore require a qualified strategy for an already initialized guest, such as an already compatible guest image or a validated in-guest delivery mechanism. Validate the strategy before mutating the restored disk or starting the VM. Existing Firecracker currently calls [host-side GuestCopy](../internal/runtime/firecracker/create_attempt.go#L301) in the common launch path. Firecracker explicitly supplies its existing GuestCopy behavior through RestoreInfraDelivery for compatibility. DirectVM rejects a nonempty copy plan during restore when the engine has no delivery policy. Import carried platform state before returning the runtime instance for readiness reconciliation.

#### Recover and delete share owned resource cleanup

An attempt still in Starting uses the same boot evidence on Ensure retry, startup recovery, and live reconciliation. A verified boot can be adopted. An incomplete launch can be stopped when the engine can attribute it to that owner, and release follows confirmed exit. An already running VMM with an unverified boot and no Running commit stays fenced with its original resources until the outcome can be established.

```mermaid
flowchart TD
    R["SandboxRuntime.Recover"] --> Inventory["Read the complete owner inventory"]
    Inventory -->|Incomplete or owner unreadable| Abort["Return error before destructive reconciliation"]
    Inventory -->|Complete| Observe["Inspect attempts and recover interrupted captures"]
    Observe -->|Committed, verified, and unfenced| Adopt["Restore protection and adopt"]
    Observe -->|Known owner, still fenced or uncertain| Hold["Restore protection and keep the attempt fenced"]
    Observe -->|Owned teardown required| Cleanup["Confirm exit and clean up by owner"]
    Cleanup -->|Exit uncertain| Hold
    Cleanup -->|Complete| Reconcile
    Adopt --> Reconcile["Reconcile all verified bound slot owners"]
    Hold --> Reconcile
    Reconcile --> Return["Return inventory, including RecoveryRequired attempts"]
```

**Incomplete owner inventory.** When an unreadable record or an unverified owner prevents a complete inventory, `Recover` returns an error before any destructive slot reconciliation. A missing entry in that inventory cannot establish that a bound slot is an orphan. Fastlet keeps recovery pending. See [slot reconciliation](../internal/fastlet/network/manager.go#L232).

**Known owner behind a fence.** When there is evidence of interrupted capture, use `CaptureRecovery.ResolveCapture` and recheck the exact attempt and operation. If an identified attempt remains fenced and may still be alive, restore applicable artifact protection through `RecoverBoot`, retain any separately managed disk, and include its verified bound slot owner in reconciliation. Return the attempt as active with `RecoveryRequired` so Fastlet preserves active image protection and the CPU and memory commitment while access stays fenced. If recovery cannot verify ownership or safely preserve protection, keep recovery pending and retain the resources. See [Fastlet's recovered inventory and cache protection](../internal/fastlet/sandbox/admission.go#L856) and [Firecracker capture recovery](../internal/runtime/firecracker/capture_recovery.go#L56).

For recovery cleanup, confirm exit, persist any required terminal state, and complete required Action retirement before engine-private cleanup and resource release. Explicit deletion checks the exact attempt after the caller's route and Action fences, then uses the same exit and ownership checks. Release the prepared boot inputs, any separately owned disk, slot, and cgroup through their owners. A failed release preserves the record for retry. Keep terminal records until controller acknowledgement when required, including some interrupted starts. See [Firecracker terminal record retention](../internal/runtime/firecracker/driver.go#L620).

Containerd needs a durable owner anchor through teardown of UID-keyed resources after its container labels disappear. Serialize replacement and deletion for the same UID and commit the replacement only after verified cleanup. Both backends distinguish confirmed absence from an incomplete or failed observation. Containerd checks every record and task read before treating inventory as complete. Slot reconciliation can treat a missing owner as an orphan only after a complete inventory and a separate healthy probe. Keep changes to the existing caller's behavior independently testable.

#### Route eligibility comes from the runtime

```mermaid
flowchart LR
    F["SandboxManager with exact identity"] --> Access["SandboxRuntime.GetAccessDescriptor"]
    Access --> Fence["Check instance, verified boot, and capture or recovery fence"]
    Fence --> Slot["Verify slot belongs to the same attempt"]
    Slot --> Publish["Fastlet revalidates and publishes the route"]
```

The access provider is bound to the runtime. Slot acquisition supplies a network descriptor that the runtime exposes after verifying the attempt can serve traffic. Fastlet still checks Infra readiness. Route publication and fence changes share a per-Sandbox lifecycle guard. Fastlet revalidates the exact attempt and fence while holding that guard, and capture and recovery withdraw or suppress any existing route when they fence an attempt. Keep the current suspended-route behavior while boot recovery is pending.

#### Captured artifacts feed create and resume

```mermaid
flowchart TD
    C["Capabilities.Snapshots checks mode, backing, and node profile"] --> Capture["SnapshotEngine.Capture"]
    Capture --> Publish["SnapshotPublisher"]
    Publish -->|PublishTemplate| Root["RootfsOnly template"]
    Publish -->|PublishTemplate| Full["Full template"]
    Publish -->|PublishCheckpoint| Checkpoint["Private Checkpoint"]
    Root --> Resolve["ResolveBoot and PrepareBoot in EnsureSandbox"]
    Full --> Resolve
    Checkpoint --> Resolve
    Resolve -->|Cold boot from disk| Start["LaunchSession.Start"]
    Resolve -->|Full VM state| Restore["LaunchSession.Restore"]
```

The engine controls quiescence and recovery. For RootfsOnly, the coordinator binds the owned storage cut and the engine calls it inside the capture fence. Before pausing or freezing the source, DirectVM durably records a capture fence keyed by the exact runtime attempt and operation ID, including the capture mode. The engine retains its recovery journal and returns `SourceRecovered`, `SourceExited`, or `Unresolved` for that operation. DirectVM clears the matching fence after a fresh verified running observation, or commits a terminal record after confirmed exit. An unresolved operation retains the fence and the source resources. Online capacity checks and pre-flush run before `CaptureWindow.Enter`. Enter requires Fastlet to withdraw the route and then persists the fence before guest mutation. Once recovery is verified, `CaptureWindow.Release` clears the fence and Fastlet can restore routing. The source lifecycle lock covers the remaining source-dependent staging. The publisher receives independent staging and performs hashing, manifest assembly, and packaging outside the lock. `OnPublishing` still identifies the upload stage. Local cache population remains best effort. Full restore retains the engine's root drive layout and existing best-effort clock synchronization. For Pause, the control plane persists the Checkpoint reference before asking Fastlet to delete the old attempt. Resume passes that reference in a new `EnsureSandbox` call. See [Checkpoint persistence before release](../internal/controlplane/reconciler/sandbox_pause.go#L162).

### What changes in the Fastlet-facing interface

Fastlet's assembly supplies [`SandboxRuntime` and its capabilities](#fastlet-facing-contract) to `SandboxManager`. These Go signatures are internal to the Fastlet binary. Initialize becomes construction with backend-specific configuration. The current `SetNamespace` argument carries the Fastlet Kubernetes namespace for ownership. Containerd's daemon namespace is a separate profile value. Fastlet startup performs node checks and supplies the probe separately to the recovery-readiness and diagnostics callers. The process assembly owns shutdown of the concrete runtime resources it opened.

The typed `Sandbox` reports runtime-owned facts, including verified running, confirmed exit, unknown state, and a recovery fence. Fastlet continues to own its admission, Actions, and readiness projections. Keep existing live reconciliation and terminal-failure operations explicit in `Capabilities`. Startup and diagnostics retain their separately wired probe, including the readiness gate before recovery can release resources. Assembly supplies the cgroup observation root and Fastlet applies its admission policy. Pass the exact identity already available to Fastlet's worker through the new delete signature, and check it inside the backend's deletion boundary before any side effects.

#### Who calls Close and when

The process assembly owns the concrete runtime handle and registers one close after startup. The factory closes failed opens. On orderly shutdown, Fastlet stops admission, cancels long-running preparatory work, and drains lifecycle workers before closing the runtime. If the drain times out, attempt records and resources remain available for recovery. Containerd's close releases its client. Firecracker's close stops tracked microVM processes and its cache-GC worker. Per-Sandbox teardown uses `DeleteSandbox` and its ownership checks.

### What each backend implements

| Backend | Reuse and implementation |
| --- | --- |
| **Containerd** | The [existing driver](../internal/runtime/containerd/driver.go) satisfies the target `SandboxRuntime` by reusing image preparation, OCI spec generation, rootfs storage, task operations, image cache, and network reconciliation. The existing shim profiles include runc, gVisor, `kata-fc`, and `kata-dragonball`. |
| **Direct Firecracker** | `DirectVM` owns lifecycle coordination, and the Firecracker adapter owns engine control, jail cleanup, and state capture and restore. Firecracker uses shared host Infra delivery for compatible boot paths and serves as the reference adapter for direct Dragonball. Existing templates, Checkpoints, and delivery paths retain their semantics. |
| **Direct Dragonball** | Uses the same direct coordinator and implements the VMM lifecycle and state boundaries. A standalone Rust launcher with an instance-scoped control endpoint is the proposed process model. Reuse qualified host Infra delivery. Template and Checkpoint operations are enabled only when the host implementation passes the corresponding acceptance cases. |

### Worked example: adding direct Dragonball

Use the production Firecracker implementation as the reference for integrating direct Dragonball. Assemble the Dragonball adapter and its artifact provider with the same `DirectVM` coordinator. The [VMM contracts](#vmm-lifecycle-and-state) establish the engine boundary, and the [boot and storage contracts](#boot-inputs-and-writable-storage) establish the provider boundary.

| Area | Add for Dragonball | Reuse |
| --- | --- | --- |
| **Engine and host lifecycle** | Provide the launcher and instance control endpoint. Implement `Start`, `Inspect`, `Stop`, and `Cleanup`. Add launcher checks, shutdown, and a NodeJanitor path with verified Pod and instance ownership. | `DirectVM` for ordering, ownership, retries, and reconciliation. Reuse the instance store and cgroup manager. |
| **Network, disk, and Infra** | Consume the chosen slot attachment and a compatible root disk. Qualify Infra delivery for the engine's restore path. | [`network.Manager`](../internal/fastlet/network/manager.go#L66), compatible `InstanceStorage`, [`infra.Manager`](../internal/fastlet/infra/instance.go#L71), and shared offline guest delivery. |
| **Templates and Checkpoints** | Implement Dragonball capture, capture recovery, and restore. Supply its artifact layout and compatibility checks. RootfsOnly uses `Start` and Full templates and private Checkpoints use `Restore`. | `ArtifactStore` for resolution and preparation lifetime. `SnapshotPublisher` for publication and Checkpoint ownership. |
| **Assembly and capabilities** | Supply launcher configuration, node checks, and the cgroup observation root. Register a direct runtime profile in a separate activation change. | `Backend`, the existing Fastlet lifecycle and protocol, and the current heartbeat mapping. Containerd retains its own shim integration, including `kata-dragonball`. |

Assembly supplies the shared managers, chosen storage, and the artifact service bound to Dragonball's compatibility rules. It binds `DirectVM` as `Backend.Runtime` and its fence-aware access provider as `SandboxRuntime.GetAccessDescriptor`. The startup probe remains an independent dependency. Node and profile eligibility determines the heartbeat declaration, and request-specific checks determine admission.

Bind the snapshot operation once the backend can serve the default Full contract. Use `CheckSnapshot` for admission by requested mode, artifact backing, and node profile. Derive existing heartbeat declarations from validated support. Cache and asynchronous delivery can be bound separately. Full and RootfsOnly templates and private Checkpoint restore remain part of the target capability set.

**Review in this order**

1. **Diff surface.** Adding an engine should mainly add its adapter, launcher, artifact compatibility, and assembly. Check that Fastlet's admission and routing, slot ownership, and Infra preparation still use their shared paths. Any change to the shared coordinator should express a requirement another direct engine can also use.
2. **One Sandbox through create and delete.** Follow the same identity from the persisted record through the slot, disk, cgroup, guest Infra readiness, and a working proxy request. Inject a lost launch response and then a stale delete. Confirm recovery rediscovers or fences the original attempt, deletion leaves a newer attempt untouched, and cleanup returns capacity only after verified exit.
3. **One artifact per mode.** Capture and launch a RootfsOnly template and a Full template, then pause and resume the same Sandbox through a private Checkpoint. Verify publication scope, rejection of an incompatible prepared artifact before launch or guest disk mutation, rollback of owned preparation, and a safe source outcome after failed capture.

### Decisions carried forward from the review

Keep ownership durable before effects and use the full runtime identity for retries. The use of a leaf cgroup and the per-instance control endpoint helps reconcile a direct launch even before the PID is saved. Keep adapter process exit and private cleanup separate to respect the Action retirement boundary. Preserve existing guest freeze, OverlayBD attachment, and Firecracker cleanup semantics as implementation requirements. The device configuration is recorded before attaching a device. When the response is lost, the storage provider must reconcile the request by config before removing its backing files, including during migration.

Bind [`StateMover`](../internal/runtime/contract/state.go#L66) when the profile carries platform state. Checkpoint export failure blocks checkpoint completion. Restore import failure keeps the existing degraded behavior and runs before the data plane is ready. Preserve the separate template state carry semantics. Add an authorized node orphan cleanup path for any new residual process kind before live activation.

Keep the implementation-neutral outer contracts in `internal/runtime/contract` when wiring the production backends. The shared direct coordinator and engine implementations depend on those contracts.

## Compatibility

The target is an internal Go refactor. Existing FastPath, Fastlet JSON, heartbeat, and CRD contracts, current readiness and Pause semantics, runtime plan revisions, and artifact formats are preserved for shipped runtimes.

Deploy the matching `fsb-vm` binary before enabling the new Firecracker runtime. New attachment records include an optional owner token. The current runtime can read legacy tokenless records. Drain the affected cohort before rolling back the storage CLI to a version that predates owner validation.

Existing capture journals keep their format. DirectVM imports an unresolved legacy journal into the optional `captureFence` field before recovery. A missing journal is only evidence of a capture that did not start when that engine and mode write a durable journal before any source effects. Previous binaries ignore the new field, so stop new captures and resolve all active fences with a compatible binary before downgrade. Drain affected instances when recovery cannot clear their fences. Verify that a new Fastlet process can adopt the same Sandbox attempt after a crash and restart within the same Pod. If a later release writes state that the previous binary cannot read, stop new placement and drain the affected cohort with a compatible binary before downgrading.

A future direct Dragonball profile needs a separately reviewed catalog and placement change. A node must advertise only operations it can serve for that profile. The first rollout preserves backend-specific state formats and does not assume that Full artifacts can move between engines. Existing containerd Kata profiles keep their current compatibility and deployment paths.

## Test plan

Run `make test SCOPE=unit` on implementation changes. Cover the heartbeat declaration independently of `CheckSnapshot` and confirm that an advertised operation can still reject an ineligible instance. Inject an unreadable inventory entry and verify recovery never reaches destructive slot reconciliation. Recover a known-owner fenced VM and verify its slot, capacity, and artifact protection survive. Confirm that a terminal record survives resource release until acknowledgement and a stale attempt cannot release another owner's resources. For a joint OverlayBD attachment, inject a lost `PrepareBoot` result before the prepared state is persisted and verify recovery finds the original devices. Capture RootfsOnly from an OCI Full restore and verify that the same attachment provider supplies the cut.

Before shipping the refactor, validate the existing containerd and Firecracker paths from FastPath on Linux. Exercise a containerd shim using existing storage, networking, and Infra paths. Exercise Firecracker through `DirectVM` for cold boot, Full and RootfsOnly template creation and boot, private Checkpoint and Pause/Resume, routing, and deletion. Inject a lost create response and a stale delete, and verify that every resource remains attributed to the original attempt until release. Check same-Pod restart and node orphan cleanup separately. Compare existing runtime plan bytes and revisions, and verify state and artifact readers across supported version combinations. Apply the same direct-runtime acceptance cases to Dragonball before enabling the corresponding capabilities. See the [testing guide](../docs/guides/testing.md).

Track two existing-behavior checks independently from the contract change. The Firecracker Infra fixture verifies the mount and copy sequence. Validate Full/Checkpoint restore with a nonempty Infra copy plan on Linux/KVM to establish whether disk consistency or guest readiness is affected. An in-process containerd diagnostic verified that a bound slot survives healthy recovery, then disappears after the same container's metadata read fails with `Unavailable` while its simulated task remains running. Repeat the injection against the live daemon to cover the deployed call path.

## Rollout and rollback

Land small, independently testable implementation PRs. The containerd inventory fix can land on its own. Extract shared behavior through the existing Firecracker path and verify each change with its callers. Coordinate the OverlayBD extraction with the node daemon work so a single provider owns each attachment. Switch Fastlet's outer wiring to `SandboxRuntime` once both existing paths satisfy the contract. The target keeps the containerd lifecycle in its adapter and runs direct Firecracker through `DirectVM` and the Firecracker adapter.

Roll out the integrated Firecracker path to a small cohort before widening deployment. Use that implementation as the reference for adding direct Dragonball. Gate each advertised capability on the corresponding test evidence. On rollback, stop new placement, reconcile in-flight owners with a compatible binary, and drain the cohort when required by the persisted state compatibility policy. Preserve runtime state and artifacts throughout.

Monitor ownership and recovery holds, slot/cgroup/OverlayBD release failures, and capture fence timeouts for the cohort. Stop new placement immediately after confirmed cross-attempt cleanup or route publication through an active fence. Establish a baseline for recurring holds, release failures, and capture timeouts before assigning warning and rollback thresholds.

## Related proposals

- [FSEP-0001: Rootfs-Only Snapshots on the OverlayBD Path](0001-rootfs-only-snapshots-overlaybd.md)
- [FSEP-0002: Firecracker Multi-Version Delivery and Selection](0002-firecracker-multi-version-delivery.md)
- [FSEP-0005: CPU and Memory Overrides for Rootfs-Only Sandbox Creation](0005-rootfs-only-create-overrides.md)
