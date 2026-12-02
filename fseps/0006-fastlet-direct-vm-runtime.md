---
title: "Fastlet Runtime Interfaces"
authors:
  - "fengjianhui.fjh"
creation-date: 2026-12-01
last-updated: 2026-12-02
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
| **Templates and Checkpoints** | [`ArtifactStore`](../internal/fastlet/runtime/artifacts.go) resolves the source, prepares verified local inputs under durable ownership, and publishes reusable templates or private Checkpoints. The backend binds its format and compatibility rules. Backends can share the index, cache, and publisher. |
| **Direct VMM execution** | [`VMM`](../internal/fastlet/runtime/vmm.go) starts, observes, stops, and cleans up an owned VM. [`VMMState`](../internal/fastlet/runtime/vmm.go) captures Full or RootfsOnly payloads and restores a verified Full state bundle. [`DirectVM`](../internal/fastlet/runtime/directvm.go) sequences shared resources, state writes, lifecycle recovery, and capture publication. |

### How the interfaces compose across the Sandbox lifecycle

`SandboxManager` uses [`SandboxRuntime` and the capabilities in `Backend`](../internal/fastlet/runtime/backend.go) for either runtime family. The containerd implementation composes OCI tasks and snapshotter operations with Fastlet's shared managers. For direct Firecracker and Dragonball, [`DirectVM`](../internal/fastlet/runtime/directvm.go#L23) coordinates the same lifecycle using independent artifact, ownership, resource, and engine interfaces.

| Lifecycle | Fastlet-facing entry | Containerd | DirectVM |
| --- | --- | --- | --- |
| Create | `EnsureSandbox` | Uses `network.Manager` and `infra.Manager` to prepare the OCI spec, then creates the rootfs and task through containerd. | Resolves the source, commits ownership, and prepares verified local inputs. The coordinator prepares the remaining resources and calls `VMM` or `VMMState`. |
| Observe | `InspectSandbox`, `ListSandboxes` | Reads the owned containerd inventory and task state. An incomplete inventory blocks cleanup. | Reads `InstanceStore` and uses `VMM.Inspect` to observe an exact attempt. |
| Recover | `Recover` | Reconciles slots once there is a healthy daemon probe and a complete inventory. | Adopts verified attempts, holds uncertain attempts, or cleans up after exit. Terminal records that still need acknowledgement survive resource release. |
| Delete | `DeleteSandbox` | Removes the owned task and rootfs snapshot, then releases its Fastlet resources. | Uses `VMM.Stop` and `VMM.Cleanup`, releases the owned resources through their managers, then updates `InstanceStore`. |
| Route access | `Capabilities.Access` | Checks the exact running task and its slot. | Requires verified runtime eligibility and matching slot ownership. Fastlet publishes the route. |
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

Containerd owns image, rootfs, and task operations. The shared managers supply the slot and prepared Infra that the adapter maps into OCI. See [slot acquisition](../internal/runtime/containerd/driver.go#L340) and [OCI spec preparation](../internal/runtime/containerd/driver.go#L417).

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
    A-->>D: Verified local inputs and any jointly attached disk
    D->>H: Prepare slot, separately owned disk, cgroup, and Infra
    H-->>D: Attachments and PreparedInstance
    D->>S: Commit Starting
    alt Cold boot or RootfsOnly
        D->>H: Deliver offline guest Infra
        D->>V: VMM.Start
    else Full template or private Checkpoint
        D->>V: VMMState.Restore with local state files
    end
    D->>V: VMM.Inspect
    V-->>D: Ownership and boot observation
    D->>S: Commit Running after verification
    D-->>F: Sandbox instance and allocation
```

The resource lane groups [`network.Manager`](../internal/fastlet/network/manager.go), [`InstanceStorage`](../internal/fastlet/runtime/resources.go#L23), [`podcgroup.RuntimeManager`](../internal/fastlet/podcgroup/runtime_manager.go), and [`infra.Manager`](../internal/fastlet/infra/instance.go#L72). The selected network model can apply guest address rules through `ApplyGuest` before boot. It receives the verified guest network description separately from the slot's host-side attachment.

[`ResolveBoot` and `PrepareBoot`](../internal/fastlet/runtime/artifacts.go) have separate failure boundaries. Resolve checks the request and selects a source without creating instance resources. Firecracker's existing [OCI preparation](../internal/runtime/firecracker/oci.go#L197) records ownership before attaching the rootfs and snapshot devices, then reads and validates the full manifest. Prepare retains that ordering and returns local disk and state inputs. For a joint attachment, the same provider owns both devices and recovers and releases them together by exact attempt. For a native cached source, the provider preserves in-use files through cleanup and implements the applicable cache protection. The VMM receives local inputs without interpreting transport-specific paths. The Firecracker implementation persists its selected VMM binary and version in backend-owned state and verifies the actual version before use. See [FSEP-0002](0002-firecracker-multi-version-delivery.md).

The shared offline Infra delivery implementation is for cold boot and RootfsOnly. Full and Checkpoint restore require a qualified strategy for an already initialized guest, such as an already compatible guest image or a validated in-guest delivery mechanism. Validate the strategy before mutating the restored disk or starting the VM. Existing Firecracker currently calls [host-side GuestCopy](../internal/runtime/firecracker/driver.go#L814) in the common launch path. Measure affected profiles and verify restore consistency before changing the shipped behavior. Import carried platform state before returning the runtime instance for readiness reconciliation.

#### Recover and delete share owned resource cleanup

```mermaid
flowchart TD
    R["SandboxRuntime.Recover"] --> Verify["Read InstanceStore and call VMM.Inspect"]
    Verify -->|Committed, verified, and unfenced| Adopt["Recover prepared boot inputs and reconcile the owned resources"]
    Verify -->|Ownership or state uncertain| Hold["Retain the record and resources for reconciliation"]
    Verify -->|Owned attempt needs cleanup| Stop["VMM.Stop confirms exit"]

    Del["SandboxRuntime.DeleteSandbox"] --> Fence["Check exact identity after Fastlet route and Action fences"]
    Fence --> Stop

    Stop -->|Exit uncertain| Hold
    Stop -->|Recovery| Retire["Persist terminal state and retire Action owner when required"]
    Stop -->|Explicit delete| Clean["VMM.Cleanup releases private resources"]
    Retire --> Clean
    Clean --> Resources["Release prepared boot inputs, disk, slot, and cgroup by owner"]
    Resources -->|Terminal acknowledgement pending| Keep["Retain the terminal InstanceStore record"]
    Resources -->|No acknowledgement pending| Forget["Forget the exact owner record"]
```

Recovery classifies the attempt before deciding between adoption and cleanup. `ArtifactStore.RecoverBoot` verifies the prepared inputs of a surviving VM and reestablishes applicable cache protection. `InstanceStorage.Recover` checks any separately managed disk. Incomplete inventory, failed reads, and unverified ownership leave records and resources intact for retry. `InstanceStore` is scoped to the Fastlet Pod and namespace, and destructive operations recheck full ownership. A failed release preserves its record. Terminal acknowledgement follows the controller contract and can apply to some interrupted starts as well as previously running instances. See [direct recovery and deletion decisions](../internal/fastlet/runtime/directvm.go#L123) and [Firecracker terminal record retention](../internal/runtime/firecracker/driver.go#L1473).

Containerd needs a durable owner anchor through teardown of UID-keyed resources after its container labels disappear. Serialize replacement and deletion for the same UID and commit the replacement only after verified cleanup. Both backends distinguish confirmed absence from an incomplete or failed observation. The existing [containerd inventory](../internal/runtime/containerd/driver.go#L822) can skip per-container errors, while [slot reconciliation](../internal/fastlet/network/manager.go#L234) treats a missing owner as an orphan. The new contract gates destructive reconciliation on a complete inventory and separate healthy probe. Keep changes to the existing caller's behavior independently testable.

#### Route eligibility comes from the runtime

```mermaid
flowchart LR
    F["SandboxManager with exact identity"] --> Access["Capabilities.Access"]
    Access --> Fence["Check instance, verified boot, and capture or recovery fence"]
    Fence --> Slot["Verify slot belongs to the same attempt"]
    Slot --> Publish["Fastlet revalidates and publishes the route"]
```

The access provider is bound to the runtime. Slot acquisition supplies a network descriptor that the runtime exposes after verifying the attempt can serve traffic. Fastlet still checks Infra readiness. Route publication and fence changes share a per-Sandbox lifecycle guard. Fastlet revalidates the exact attempt and fence while holding that guard, and capture and recovery withdraw or suppress any existing route when they fence an attempt. Keep the current suspended-route behavior while boot recovery is pending. The Go draft implements the read-time [direct access check](../internal/fastlet/runtime/directvm.go#L83). Route publication wiring and synchronization stay in the Fastlet migration.

#### Captured artifacts feed create and resume

```mermaid
flowchart TD
    C["Capabilities.Snapshots checks mode, backing, and node profile"] --> Capture["VMMState.Capture"]
    Capture --> Publish["ArtifactStore"]
    Publish -->|PublishTemplate| Root["RootfsOnly template"]
    Publish -->|PublishTemplate| Full["Full template"]
    Publish -->|PublishCheckpoint| Checkpoint["Private Checkpoint"]
    Root --> Resolve["ResolveBoot and PrepareBoot in EnsureSandbox"]
    Full --> Resolve
    Checkpoint --> Resolve
    Resolve -->|Cold boot from disk| Start["VMM.Start"]
    Resolve -->|Full VM state| Restore["VMMState.Restore"]
```

The engine controls quiescence and recovery. For RootfsOnly, the coordinator binds the owned storage cut and the engine calls it inside the capture fence. Use `RecoverCapture` with the durable capture journal to verify recovery of a paused or frozen guest. The coordinator finishes state export and staging, signals `OnPublishing` once the source fence is resolved and before upload, then assembles `SnapshotResult` with the produced mode, size, admitted limits when available, and publication reference. Local cache population remains best effort. Full restore retains the engine's root drive layout and existing best-effort clock synchronization. For Pause, the control plane persists the Checkpoint reference before asking Fastlet to delete the old attempt. Resume passes that reference in a new `EnsureSandbox` call. See [Checkpoint persistence before release](../internal/controlplane/reconciler/sandbox_pause.go#L162).

### What changes in the Fastlet-facing interface

The Go draft shows the target interface. When wiring it into production, update Fastlet's assembly, `SandboxManager`, and both existing runtime implementations together. These Go signatures are internal to the Fastlet binary. Initialize becomes construction with backend-specific configuration. The current `SetNamespace` argument carries the Fastlet Kubernetes namespace for ownership. Containerd's daemon namespace is a separate profile value. Fastlet startup performs node checks and supplies the probe separately to the recovery-readiness and diagnostics callers. The process assembly owns shutdown of the concrete runtime resources it opened.

The typed `Sandbox` reports runtime-owned facts, including verified running, confirmed exit, unknown state, and a recovery fence. Fastlet continues to own its admission, Actions, and readiness projections. Keep existing live reconciliation and terminal-failure operations explicit in `Capabilities`. Startup and diagnostics retain their separately wired probe, including the readiness gate before recovery can release resources. Assembly supplies the cgroup observation root and Fastlet applies its admission policy. Pass the exact identity already available to Fastlet's worker through the new delete signature, and check it inside the backend's deletion boundary before any side effects.

#### Who calls Close and when

In the shipped code the [factory](../internal/runtime/factory/factory.go#L42) calls `Driver.Close` if initialization fails or the initialized driver does not pass its capability check. After successful creation, [`cmd/fastlet`](../cmd/fastlet/main.go#L95) defers the driver's `Close`. It also defers [`SandboxManager.Close`](../cmd/fastlet/main.go#L184), which [forwards to the same driver](../internal/fastlet/sandbox/manager.go#L771). Both defers run on a normal return from that path. Startup paths that call `os.Exit` bypass deferred cleanup.

In the proposed wiring, the process assembly registers one close for the concrete runtime it opens. It closes already opened resources on startup failure, or closes them during orderly shutdown after stopping admission and letting workers finish. Containerd's close releases its client. Firecracker's close kills tracked microVM processes and stops its cache-GC worker. The draft preserves these backend-specific semantics. Per-Sandbox teardown still uses `DeleteSandbox` and its ownership checks. See [Containerd Close](../internal/runtime/containerd/driver.go#L891) and [Firecracker Close](../internal/runtime/firecracker/driver.go#L1602).

### What each backend implements

| Backend | Reuse and implementation |
| --- | --- |
| [Containerd](../internal/fastlet/runtime/containerd.go) | The target methods show how the [existing driver](../internal/runtime/containerd/driver.go) can satisfy `SandboxRuntime` directly. Reuse image preparation, OCI spec generation, rootfs storage, task operations, image cache, and network reconciliation in that package. The existing shim profiles include runc, gVisor, `kata-fc`, and `kata-dragonball`. |
| [Direct Firecracker](../internal/fastlet/runtime/firecracker.go) | The target entry places engine control, jail cleanup, and state capture and restore under the shared coordinator. Reuse the shared host Infra delivery for compatible boot paths. Update existing Fastlet-facing entry points in place and extract shared coordination in stages. Existing templates, Checkpoints, and delivery paths retain their semantics. |
| [Direct Dragonball](../internal/fastlet/runtime/dragonball.go) | Uses the same direct coordinator and implements the VMM lifecycle and state boundaries. A standalone Rust launcher with an instance-scoped control endpoint is the draft's process model. Reuse qualified host Infra delivery. Template and Checkpoint operations are enabled only when the host implementation passes the corresponding acceptance cases. |

### Worked example: adding direct Dragonball

Start with [`NewDragonball` and its adapter](../internal/fastlet/runtime/dragonball.go#L12), then compare [`NewFirecrackerDirectVM`](../internal/fastlet/runtime/firecracker.go#L13). Both assemble the same `DirectVM`. The code in this section illustrates the future Fastlet assembly. The current Go draft still contains host-operation stubs.

| Area | Add for Dragonball | Reuse |
| --- | --- | --- |
| **Engine and host lifecycle** | Provide the launcher and instance control endpoint. Implement `Start`, `Inspect`, `Stop`, and `Cleanup`. Add launcher checks, shutdown, and a NodeJanitor path with verified Pod and instance ownership. | [`DirectVM`](../internal/fastlet/runtime/directvm.go) for ordering, ownership, retries, and reconciliation. Reuse the instance store and cgroup manager. |
| **Network, disk, and Infra** | Consume the chosen slot attachment and a compatible root disk. Qualify Infra delivery for the engine's restore path. | [`network.Manager`](../internal/fastlet/network/manager.go#L68), compatible [`InstanceStorage`](../internal/fastlet/runtime/resources.go#L23), [`infra.Manager`](../internal/fastlet/infra/instance.go#L72), and shared offline guest delivery. |
| **Templates and Checkpoints** | Implement Dragonball capture, capture recovery, and restore. Supply its artifact layout and compatibility checks. RootfsOnly uses `Start` and Full templates and private Checkpoints use `Restore`. | [`ArtifactStore`](../internal/fastlet/runtime/artifacts.go#L49) for name and digest resolution, preparation lifetime, publication, and Checkpoint ownership. |
| **Assembly and capabilities** | Supply launcher configuration, node checks, and the cgroup observation root. Register a direct runtime profile in a separate activation change. | [`Backend`](../internal/fastlet/runtime/backend.go), the existing Fastlet lifecycle and protocol, and the current heartbeat mapping. Containerd retains its own shim integration, including `kata-dragonball`. |

The assembly supplies shared managers, chosen storage, and the artifact service bound to Dragonball's compatibility rules. It gives Fastlet the runtime's access provider so slot data passes runtime fencing. The startup probe remains an independent dependency. Mode-specific checks and confirmed node eligibility determine which snapshot operations Fastlet admits and advertises.

```go
direct := fastletruntime.NewDragonball(
	fastletruntime.DragonballConfig{LauncherPath: launcherPath},
	sharedDeps, // Instance store, network, Infra, cgroups, and storage.
	dragonballArtifacts,
)
backend := fastletruntime.Backend{
	Runtime: direct,
	Capabilities: fastletruntime.Capabilities{
		Access: direct,
	},
}
```

Bind the snapshot operation once the backend can serve the default Full contract. Use `CheckSnapshot` for admission by requested mode, artifact backing, and node profile. Derive existing heartbeat declarations from validated support. Cache and asynchronous delivery can be bound separately. A cold-boot slice can validate host integration first. Full and RootfsOnly templates and private Checkpoint restore remain part of the target capability set.

**Review in this order**

1. **Diff surface.** Adding an engine should mainly add its adapter, launcher, artifact compatibility, and assembly. Check that Fastlet's admission and routing, slot ownership, and Infra preparation still use their shared paths. Any change to the shared coordinator should express a requirement another direct engine can also use.
2. **One Sandbox through create and delete.** Follow the same identity from the persisted record through the slot, disk, cgroup, guest Infra readiness, and a working proxy request. Inject a lost launch response and then a stale delete. Confirm recovery rediscovers or fences the original attempt, deletion leaves a newer attempt untouched, and cleanup returns capacity only after verified exit.
3. **One artifact per mode.** Capture and launch a RootfsOnly template and a Full template, then pause and resume the same Sandbox through a private Checkpoint. Verify publication scope, rejection of an incompatible prepared artifact before launch or guest disk mutation, rollback of owned preparation, and a safe source outcome after failed capture.

### Decisions carried forward from the review

Keep ownership durable before effects and use the full runtime identity for retries. The use of a leaf cgroup and the per-instance control endpoint helps reconcile a direct launch even before the PID is saved. Keep adapter process exit and private cleanup separate to respect the Action retirement boundary. Preserve existing guest freeze, OverlayBD attachment, and Firecracker cleanup semantics as implementation requirements. In particular, OverlayBD's [`addOutcomeUnknown`](../cmd/fsb-vm/state.go#L50) is process-local. Device configuration and lifecycle state are persisted. A lost attachment response therefore needs the storage implementation's reconciliation, including during migration.

Bind [`StateMover`](../internal/runtime/contract/state.go#L56) when the profile carries platform state. Checkpoint export failure blocks checkpoint completion. Restore import failure keeps the existing degraded behavior and runs before the data plane is ready. Preserve the separate template state carry semantics. Add an authorized node orphan cleanup path for any new residual process kind before live activation.

Keep the implementation-neutral outer contracts in `internal/runtime/contract` when wiring the production backends. Place the shared direct coordinator and engine implementations on the dependent side. The draft package remains a review prototype.

## Compatibility

The draft lives in `internal/fastlet/runtime` and remains outside the Fastlet executable dependency graph. The current interfaces and binaries continue serving existing workloads during design review. The target is an internal Go refactor. Existing FastPath, Fastlet JSON, heartbeat, and CRD contracts, current readiness and Pause semantics, runtime plan revisions, and artifact formats are preserved for shipped runtimes. Migrate persisted state with an old-reader check or drain the new cohort before downgrading.

A future direct Dragonball profile needs a separately reviewed catalog and placement change. A node must advertise only operations it can serve for that profile. The first rollout preserves backend-specific state formats and does not assume that Full artifacts can move between engines. Existing containerd Kata profiles keep their current compatibility and deployment paths.

## Test plan

For the draft, run `go test ./internal/fastlet/runtime ./internal/architecture`. Cover terminal-record retention after confirmed exit, an unverified or fenced VM, and a slot owned by another attempt. Compare the target controller and backend contracts with the existing runtime packages. Host preparation, capture, and production wiring remain implementation work.

For implementation, validate both acceptance cases from FastPath on Linux. Exercise a containerd shim using existing storage, networking, and Infra paths. Exercise both direct engines for cold boot, Full and RootfsOnly template creation and boot, private Checkpoint and Pause/Resume, routing, and deletion. Inject a lost create response and a stale delete, and verify that every resource remains attributed to the original attempt until release. Check same-Pod restart and node orphan cleanup separately. Compare existing runtime plan bytes and revisions, and verify state and artifact readers across supported version combinations. See the [testing guide](../docs/guides/testing.md).

Track two existing-behavior checks independently from the contract change. The Firecracker Infra fixture verifies the mount and copy sequence. Validate Full/Checkpoint restore with a nonempty Infra copy plan on Linux/KVM to establish whether disk consistency or guest readiness is affected. An in-process containerd diagnostic verified that a bound slot survives healthy recovery, then disappears after the same container's metadata read fails with `Unavailable` while its simulated task remains running. Repeat the injection against the live daemon to cover the deployed call path.

## Rollout and rollback

Switch the Fastlet callers and both existing runtime implementations to the new outer contract in the same Fastlet change. Land shared direct-runtime behavior with a scoped Firecracker cohort, then reuse it for direct Dragonball. Cold boot can be the first implementation slice. The design and acceptance criteria also cover templates, Checkpoints, and recovery. Keep each advertised capability gated by the corresponding test evidence. On rollback, stop new placement and reconcile or drain in-flight owners with a compatible binary before reverting a cohort. Preserve current runtime state and artifacts throughout.

Monitor ownership and recovery holds, slot/cgroup/OverlayBD release failures, and capture fence timeouts for the cohort. Stop new placement immediately after confirmed cross-attempt cleanup or route publication through an active fence. Establish a baseline for recurring holds, release failures, and capture timeouts before assigning warning and rollback thresholds.

## Related proposals

- [FSEP-0001: Rootfs-Only Snapshots on the OverlayBD Path](0001-rootfs-only-snapshots-overlaybd.md)
- [FSEP-0002: Firecracker Multi-Version Delivery and Selection](0002-firecracker-multi-version-delivery.md)
- [FSEP-0005: CPU and Memory Overrides for Rootfs-Only Sandbox Creation](0005-rootfs-only-create-overrides.md)
