---
title: "Fastlet Runtime Interfaces"
authors:
  - "fengjianhui.fjh"
creation-date: 2026-12-01
last-updated: 2026-12-01
status: draft
---

# FSEP-0006: Fastlet Runtime Interfaces

## Problem and goals

The [current Driver](../internal/runtime/contract/runtime.go#L48) combines Sandbox operations with runtime construction, node checks, and shutdown. The direct Firecracker driver also contains the shared and engine-specific portions of network, disk, guest Infra, artifact handling, VM control, and recovery. Adding a second direct VMM through that boundary either reproduces those responsibilities or requires another special case in Fastlet.

The target has a common Sandbox contract for Fastlet, independent resource managers and capability providers, and two integration paths organized by lifecycle ownership. Use two acceptance cases to judge the abstraction. Adding a containerd shim exercises the containerd profile and its existing runtime driver. Adding direct Dragonball exercises the same lifecycle and artifact contracts as direct Firecracker, including Full and RootfsOnly templates and a separate private Checkpoint workflow. Host integration can be implemented in stages.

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
| **Fastlet Sandbox lifecycle** | [`SandboxRuntime`](../internal/fastlet/runtime/backend.go) defines `EnsureSandbox`, `InspectSandbox`, `DeleteSandbox`, `ListSandboxes`, and `Recover`. Single-instance operations use the full runtime identity. List is a scoped, read-only inventory. Recover reconciles that inventory and preserves recovery fences. Fastlet owns local admission, Actions, Infra readiness, route publication, and externally visible state. |
| **Assembly and capabilities** | [`Backend`](../internal/fastlet/runtime/backend.go) carries the configured Sandbox runtime and the optional operations Fastlet can call. Common feature contracts reuse existing `Snapshotter`, image cache, and delivery interfaces. Fastlet uses the node and runtime profile to decide which requests it can serve and maps eligible features to the existing heartbeat tokens. |
| **Network** | [`network.Manager`](../internal/fastlet/network/manager.go) owns slots, capacity, assignment, reconciliation, and release. The [network driver](../internal/fastlet/network/types.go) prepares and tears down the selected model. Assembly selects and validates the model independently of the runtime family, and an existing allocation retains its selected model for recovery. A backend reads the attachment details it needs from the slot. For example, current Firecracker uses a TAP inside the prepared namespace. |
| **Storage, Infra, and cgroups** | [`InstanceStorage`](../internal/fastlet/runtime/resources.go) prepares, recovers, and releases direct-runtime writable disks by owner. Local file clones and OverlayBD retain their backing-specific transaction. Containerd uses its snapshotter for rootfs storage and its OCI spec for resource limits and Pod cgroup placement. Both paths use Fastlet's Infra preparation. Containerd delivers Infra through OCI mounts, and direct adapters install it in the guest. |
| **Templates and Checkpoints** | [`ArtifactStore`](../internal/fastlet/runtime/artifacts.go) resolves immutable boot inputs and publishes reusable templates or instance-private Checkpoints. Each backend is assembled with an artifact service that binds its format and compatibility rules. The underlying index, cache, and publishing code can be shared. A Full artifact carries a manifest and an engine-specific state bundle. RootfsOnly boots from its disk. |
| **Direct VMM execution** | [`VMM`](../internal/fastlet/runtime/vmm.go) starts, observes, stops, and cleans up an owned VM. [`VMMState`](../internal/fastlet/runtime/vmm.go) captures Full or RootfsOnly payloads and restores a verified Full state bundle. [`DirectVM`](../internal/fastlet/runtime/directvm.go) sequences shared resources, state writes, lifecycle recovery, and capture publication. |

### How the interfaces compose across the Sandbox lifecycle

`SandboxManager` uses [`SandboxRuntime` and the capabilities in `Backend`](../internal/fastlet/runtime/backend.go) for either runtime family. The containerd implementation composes OCI tasks and snapshotter operations with Fastlet's shared managers. For direct Firecracker and Dragonball, [`DirectVM`](../internal/fastlet/runtime/directvm.go#L23) coordinates the same lifecycle using independent artifact, ownership, resource, and engine interfaces.

| Lifecycle | Fastlet-facing entry | Containerd | DirectVM |
| --- | --- | --- | --- |
| Create | `EnsureSandbox` | Uses `network.Manager` and `infra.Manager` to prepare the OCI spec, then creates the rootfs and task through containerd. | Resolves boot through `ArtifactStore` and records ownership in `InstanceStore`. Prepares shared resources and guest Infra, then uses `VMM` or `VMMState` to start the instance. |
| Observe | `InspectSandbox`, `ListSandboxes` | Reads the owned containerd inventory and task state. | Reads `InstanceStore` for inventory and uses `VMM.Inspect` to observe an exact attempt. |
| Recover | `Recover` | Reconciles Fastlet network slots against the containerd inventory. | Reconciles `InstanceStore`, `VMM.Inspect`, and resource ownership. Adopts verified instances, cleans up confirmed exits, and keeps uncertain attempts fenced. |
| Delete | `DeleteSandbox` | Removes the owned task and rootfs snapshot, then releases its Fastlet resources. | Uses `VMM.Stop` and `VMM.Cleanup`, releases the owned resources through their managers, then updates `InstanceStore`. |
| Capture | `Capabilities.Snapshots` | Unavailable in the current adapter. | Uses `VMMState.Capture` and `ArtifactStore` to publish a template or a private Checkpoint. |
| Pause and resume | Checkpoint capture and `DeleteSandbox`, then `EnsureSandbox` with `RestoreSpec` | Requires the Sandbox Checkpoint capability. | The control plane orchestrates pause and resume. `ArtifactStore` resolves the private Checkpoint and `VMMState.Restore` starts the new attempt. |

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

Containerd owns image, rootfs, and task operations. The shared managers supply the slot and prepared Infra that the adapter maps into OCI. See [slot acquisition](../internal/runtime/containerd/driver.go#L300) and [OCI spec preparation](../internal/runtime/containerd/driver.go#L417).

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
    A-->>D: Compatible boot artifact
    D->>S: Commit Preparing with attempt ownership
    D->>H: Prepare slot, disk, cgroup, and Infra
    H-->>D: Attachments and PreparedInstance
    D->>V: GuestInfraDelivery
    D->>S: Commit Starting
    alt Cold boot or RootfsOnly
        D->>V: VMM.Start
    else Full template or private Checkpoint
        D->>V: VMMState.Restore
    end
    D->>V: VMM.Inspect
    V-->>D: Ownership and boot observation
    D->>S: Commit Running after verification
    D-->>F: Sandbox instance and allocation
```

The resource lane groups [`network.Manager`](../internal/fastlet/network/manager.go), [`InstanceStorage`](../internal/fastlet/runtime/resources.go#L23), [`podcgroup.RuntimeManager`](../internal/fastlet/podcgroup/runtime_manager.go), and [`infra.Manager`](../internal/fastlet/infra/instance.go#L72). The engine receives their prepared outputs. `SandboxManager` advances the returned runtime instance through [Infra readiness and route publication](../internal/fastlet/sandbox/infra_lifecycle.go#L238). Optional image and Checkpoint delivery can happen before `EnsureSandbox`.

#### Recover and delete share owned resource cleanup

```mermaid
flowchart TD
    R["SandboxRuntime.Recover"] --> Verify["Read InstanceStore and call VMM.Inspect"]
    Verify -->|Committed and verified| Adopt["Recover the owned disk and reconcile the slot"]
    Verify -->|Ownership or state uncertain| Hold["Retain the record and resources for reconciliation"]
    Verify -->|Owned attempt needs cleanup| Stop["VMM.Stop confirms exit"]

    Del["SandboxRuntime.DeleteSandbox"] --> Fence["Check exact identity after Fastlet route and Action fences"]
    Fence --> Stop

    Stop -->|Exit uncertain| Hold
    Stop -->|Recovery| Retire["Persist terminal state and retire Action owner when required"]
    Stop -->|Explicit delete| Clean["VMM.Cleanup releases private resources"]
    Retire --> Clean
    Clean --> Resources["Release disk, slot, and cgroup by owner"]
    Resources --> State["Update or remove the InstanceStore record"]
```

Recovery classifies the attempt before deciding between adoption and cleanup. Deletion starts with the already fenced attempt. Both operations run the shared cleanup sequence once the applicable gates pass. Failed cleanup keeps the record available for retry. See [direct recovery and deletion decisions](../internal/fastlet/runtime/directvm.go#L73).

#### Captured artifacts feed create and resume

```mermaid
flowchart TD
    C["Capabilities.Snapshots"] --> Capture["VMMState.Capture"]
    Capture --> Publish["ArtifactStore"]
    Publish -->|PublishTemplate| Root["RootfsOnly template"]
    Publish -->|PublishTemplate| Full["Full template"]
    Publish -->|PublishCheckpoint| Checkpoint["Private Checkpoint"]
    Root --> Resolve["ArtifactStore.ResolveBoot in EnsureSandbox"]
    Full --> Resolve
    Checkpoint --> Resolve
    Resolve -->|Cold boot from disk| Start["VMM.Start"]
    Resolve -->|Full VM state| Restore["VMMState.Restore"]
```

The artifact service connects capture and later boot. The engine supplies capture and restore, and the coordinator prepares the resources of the new attempt before launch. For Pause, the control plane persists the Checkpoint reference before asking Fastlet to delete the old attempt. Resume uses that reference in a new `EnsureSandbox` call. See [artifact interfaces](../internal/fastlet/runtime/artifacts.go#L33) and [Checkpoint persistence before release](../internal/controlplane/reconciler/sandbox_pause.go#L162).

### What changes in the Fastlet-facing interface

The Go draft shows the target interface. When wiring it into production, update Fastlet's assembly, `SandboxManager`, and both existing runtime implementations together. These Go signatures are internal to the Fastlet binary. Initialize becomes construction with backend-specific configuration. The current `SetNamespace` argument carries the Fastlet Kubernetes namespace for ownership. Containerd's daemon namespace is a separate profile value. Fastlet startup performs node checks and supplies the probe separately to the recovery-readiness and diagnostics callers. The process assembly owns shutdown of the concrete runtime resources it opened.

An Ensure result describes the runtime instance, and Fastlet advances it from runtime completion to user-visible readiness. The migration can reuse the current `Metadata` representation as `Sandbox`. Pass the exact identity already available to Fastlet's worker through the new delete signature, and check it inside the backend's deletion boundary before any side effects.

#### Who calls Close and when

In the shipped code the [factory](../internal/runtime/factory/factory.go#L42) calls `Driver.Close` if initialization fails or the initialized driver does not pass its capability check. After successful creation, [`cmd/fastlet`](../cmd/fastlet/main.go#L95) defers the driver's `Close`. It also defers [`SandboxManager.Close`](../cmd/fastlet/main.go#L184), which [forwards to the same driver](../internal/fastlet/sandbox/manager.go#L771). Both defers run on a normal return from that path. Startup paths that call `os.Exit` bypass deferred cleanup.

In the proposed wiring, the process assembly registers one close for the concrete runtime it opens. It closes already opened resources on startup failure, or closes them during orderly shutdown after stopping admission and letting workers finish. Containerd's close releases its client. Firecracker's close kills tracked microVM processes and stops its cache-GC worker. The draft preserves these backend-specific semantics. Per-Sandbox teardown still uses `DeleteSandbox` and its ownership checks. See [Containerd Close](../internal/runtime/containerd/driver.go#L891) and [Firecracker Close](../internal/runtime/firecracker/driver.go#L1602).

### What each backend implements

| Backend | Reuse and implementation |
| --- | --- |
| [Containerd](../internal/fastlet/runtime/containerd.go) | The target methods show how the [existing driver](../internal/runtime/containerd/driver.go) can satisfy `SandboxRuntime` directly. Reuse image preparation, OCI spec generation, rootfs storage, task operations, image cache, and network reconciliation in that package. The existing shim profiles include runc, gVisor, `kata-fc`, and `kata-dragonball`. |
| [Direct Firecracker](../internal/fastlet/runtime/firecracker.go) | The target entry shows how Firecracker process control, jail cleanup, capture/restore, and guest Infra fit under the shared coordinator. Update the existing Fastlet-facing entry points in place, and extract shared coordination in stages. Existing templates, Checkpoints, and delivery paths retain their semantics. |
| [Direct Dragonball](../internal/fastlet/runtime/dragonball.go) | Uses the same direct coordinator and implements the same VMM lifecycle, state, and guest Infra boundaries. A standalone Rust launcher with an instance-scoped control endpoint is the draft's process model. The Go methods indicate the required behavior. Template and Checkpoint operations are target capabilities and are enabled only when the host implementation passes the corresponding acceptance cases. |

### Worked example: adding direct Dragonball

Start with [`NewDragonball` and its adapter](../internal/fastlet/runtime/dragonball.go#L17), then compare [`NewFirecrackerDirectVM`](../internal/fastlet/runtime/firecracker.go#L18). Both assemble the same `DirectVM`. The code in this section illustrates the future Fastlet assembly. The current Go draft still contains host-operation stubs.

| Area | Add for Dragonball | Reuse |
| --- | --- | --- |
| **Engine and host lifecycle** | Provide the launcher and instance control endpoint. Implement `Start`, `Inspect`, `Stop`, and `Cleanup`. Add launcher and host checks, shutdown behavior, and an authorized node-orphan cleanup path. | [`DirectVM`](../internal/fastlet/runtime/directvm.go#L23) for ordering, ownership, retries, and reconciliation. Reuse the instance store and cgroup manager. |
| **Network, disk, and Infra** | Consume a supported network model's slot attachment and a compatible root disk. Implement the guest delivery hook for the prepared Infra plan. | [`network.Manager`](../internal/fastlet/network/manager.go#L68), an existing [`InstanceStorage`](../internal/fastlet/runtime/resources.go#L23) implementation when compatible, and [`infra.Manager`](../internal/fastlet/infra/instance.go#L72). Fastlet keeps readiness and route publication. Select the network model independently of the engine and choose storage for the artifact's backing. |
| **Templates and Checkpoints** | Implement Dragonball capture and state restore and supply its artifact layout and compatibility checks. RootfsOnly uses `Start`; Full templates and private Checkpoints use `Restore`. | [`ArtifactStore`](../internal/fastlet/runtime/artifacts.go#L33) for name and digest resolution, publication, and Checkpoint ownership. Reuse delivery where the transport and cache semantics match. |
| **Assembly and capabilities** | Supply launcher configuration and node checks, choose compatible resources, and register the direct backend in a later runtime profile change. Publish only capabilities the selected profile and node can serve. | [`Backend`](../internal/fastlet/runtime/backend.go#L34), the existing Fastlet lifecycle and protocol, and the current heartbeat mapping. Containerd retains its own shim integration, including `kata-dragonball`. |

The assembly code supplies the shared managers, chosen storage, artifact service bound to Dragonball's compatibility rules, and slot access provider. Dragonball supplies its engine adapter and control lifecycle. After the startup checks pass, assembly hands the configured runtime and its capabilities to Fastlet. `ResolveBoot` takes the Sandbox request. The bound artifact service validates the manifest and the target's compatibility before the coordinator allocates instance resources.

```go
direct := fastletruntime.NewDragonball(
	fastletruntime.DragonballConfig{LauncherPath: launcherPath},
	sharedDeps, // Instance store, network, Infra, cgroups, and storage.
	dragonballArtifacts,
)
backend := fastletruntime.Backend{
	Runtime: direct,
	Capabilities: fastletruntime.Capabilities{
		Access: slotAccess,
	},
}
```

Bind the shared snapshot operation with `backend.Capabilities.Snapshots = direct` once the backend can serve the existing default Full contract. Declare RootfsOnly modes separately after validating their complete capture, publication, and boot path. Cache and asynchronous delivery can be bound separately when supported. A cold-boot slice can validate host integration first. Full and RootfsOnly template creation and boot, and private Checkpoint restore, remain part of the target capability set.

**Review in this order**

1. **Diff surface.** Adding an engine should mainly add its adapter, launcher, artifact compatibility, and assembly. Check that Fastlet's admission and routing, slot ownership, and Infra preparation still use their shared paths. Any change to the shared coordinator should express a requirement another direct engine can also use.
2. **One Sandbox through create and delete.** Follow the same identity from the persisted record through the slot, disk, cgroup, guest Infra readiness, and a working proxy request. Inject a lost launch response and then a stale delete. Confirm recovery rediscovers or fences the original attempt, deletion leaves a newer attempt untouched, and cleanup returns capacity only after verified exit.
3. **One artifact per mode.** Capture and launch a RootfsOnly template and a Full template, then pause and resume the same Sandbox through a private Checkpoint. Verify publication reaches the correct scope, incompatible artifacts fail before allocating instance resources, and a failed capture leaves the source serving or fenced for recovery. Use these results to review each capability declaration.

### Decisions carried forward from the review

Keep ownership durable before effects and use the full runtime identity for retries. The use of a leaf cgroup and the per-instance control endpoint helps reconcile a direct launch even before the PID is saved. Keep adapter process exit and private cleanup separate to respect the Action retirement boundary. Preserve existing guest freeze, OverlayBD attachment, and Firecracker cleanup semantics as implementation requirements. In particular, OverlayBD's [`addOutcomeUnknown`](../cmd/fsb-vm/state.go#L50) is process-local. Device configuration and lifecycle state are persisted. A lost attachment response therefore needs the storage implementation's reconciliation, including during migration.

## Compatibility

The draft lives in `internal/fastlet/runtime` and remains outside the Fastlet executable dependency graph. The current interfaces and binaries continue serving existing workloads during design review. The target is an internal Go refactor. Existing FastPath, Fastlet JSON, heartbeat, and CRD contracts, current readiness and Pause semantics, runtime plan revisions, and artifact formats are preserved for shipped runtimes. Migrate persisted state with an old-reader check or drain the new cohort before downgrading.

A future direct Dragonball profile needs a separately reviewed catalog and placement change. A node must advertise only operations it can serve for that profile. The first rollout preserves backend-specific state formats and does not assume that Full artifacts can move between engines. Existing containerd Kata profiles keep their current compatibility and deployment paths.

## Test plan

For the draft, run `go test ./internal/fastlet/... ./internal/architecture`. The checks cover compilation, recovery and exact-identity decisions, and the dependency rules. Compare the target method outlines with the existing runtime packages. Host-facing methods in the containerd outline, direct coordinator, and direct engines are commented stubs.

For implementation, validate both acceptance cases from FastPath on Linux. Exercise a containerd shim using existing storage, networking, and Infra paths. Exercise both direct engines for cold boot, Full and RootfsOnly template creation and boot, private Checkpoint and Pause/Resume, routing, and deletion. Inject a lost create response and a stale delete, and verify that every resource remains attributed to the original attempt until release. Check same-Pod restart and node orphan cleanup separately. Compare existing runtime plan bytes and revisions, and verify state and artifact readers across supported version combinations. See the [testing guide](../docs/guides/testing.md).

## Rollout and rollback

Switch the Fastlet callers and both existing runtime implementations to the new outer contract in the same Fastlet change. Land shared direct-runtime behavior with a scoped Firecracker cohort, then reuse it for direct Dragonball. Cold boot can be the first implementation slice. The design and acceptance criteria also cover templates, Checkpoints, and recovery. Keep each advertised capability gated by the corresponding test evidence. On rollback, stop new placement and reconcile or drain in-flight owners with a compatible binary before reverting a cohort. Preserve current runtime state and artifacts throughout.

## Related proposals

- [FSEP-0001: Rootfs-Only Snapshots on the OverlayBD Path](0001-rootfs-only-snapshots-overlaybd.md)
- [FSEP-0002: Firecracker Multi-Version Delivery and Selection](0002-firecracker-multi-version-delivery.md)
- [FSEP-0005: CPU and Memory Overrides for Rootfs-Only Sandbox Creation](0005-rootfs-only-create-overrides.md)
