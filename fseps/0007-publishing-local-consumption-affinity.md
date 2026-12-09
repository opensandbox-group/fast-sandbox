---
title: "Local Consumption and Affinity Scheduling for Publishing Snapshots and Checkpoints"
authors:
  - "@Pangjiping"
creation-date: 2026-12-07
last-updated: 2026-12-09
status: implemented
---

# FSEP-0007: Local Consumption and Affinity Scheduling for Publishing Snapshots and Checkpoints

## Problem and goals

On the OverlayBD (OCI) path, both `PauseSandbox` (instance-private checkpoints) and `CreateSandboxSnapshot` (reusable Full and RootfsOnly snapshots) execute two phases with vastly different latency profiles:

1. **Local capture and pack (`Creating`)**: millisecond-scale guest pause/dump (via online pre-flush + strict reflink for RootfsOnly, or Firecracker diff/full memory dump + upper reflink for Full/Checkpoint) followed by local `fsb-vm pack` to seal the new writable layer(s) into zfile blobs and build the OCI layout.
2. **Remote registry upload (`Publishing`)**: pushing newly created layer blobs and manifests to the OCI registry (`internal/ocitemplate/registry.go` `PushForCache`), which can take seconds to minutes depending on dirty upper/memory size and registry bandwidth.

Today, consumers are blocked on the remote upload even though the complete, immutable artifact already exists on the producing Fastlet right after `fsb-vm pack`:

- **Pause / Resume**: `Sandbox` has no `Publishing` runtime state (`api/v1alpha2/sandbox_types.go`). The source Sandbox stays in `Pausing`—occupying its Firecracker VMM, CPU/memory admission budget, and exclusive ublk device—until `ocitemplate.PushForCache` completes. Callers cannot release compute capacity early or resume during the upload window.
- **Snapshot consumption**: `SandboxSnapshotPhasePublishing` already exists (`api/v1alpha2/sandboxsnapshot_types.go`), and already releases the per-Sandbox pause fence, but `status.manifestRef` and `status.artifactDigest` are only populated after push finishes (`internal/runtime/firecracker/oci_checkpoint.go`). `CreateRootfsSandbox` explicitly requires `SandboxSnapshotPhaseSucceeded` (`internal/controlplane/fastpath/rootfs_create.go`), and ordinary `CreateSandbox` has no mechanism to recognize an in-flight `Publishing` snapshot or apply hard affinity to its producing Fastlet.
- **Soft affinity blind spot on completed artifacts**: `Orchestrator.AssignDeclarativePreferring` (`internal/controlplane/orchestrator/orchestrator.go`) reorders candidates only after `Registry.TopK(k=3)` truncates the pool, so the producing Fastlet is frequently dropped in multi-node pools; `CreateSandbox` and `CreateRootfsSandbox` do not apply soft affinity to a `Succeeded` snapshot's producing Fastlet at all, causing avoidable remote cold pulls when the producing node already holds warm local cache entries.

### Goals

- Introduce **local consumption during `Publishing`** on the OverlayBD (OCI) path for both `SandboxSnapshot` (Full and RootfsOnly) and `PauseSandbox` checkpoints.
- Extend local consumption during `Publishing` to the **Native/S3 artifact-store path** (Phase 3): deterministic pre-publish `ManifestRef`/`ArtifactDigest` addressing, pre-publish node-local image-cache commit with pinning, durable publishing-task recovery, and early source-VM release for native snapshots and pause checkpoints (tracked in [issue #392](https://github.com/opensandbox-group/fast-sandbox/issues/392)).
- Make **`CreateSandboxSnapshot` and `PauseSandbox` synchronously return at the consumable point** (eliminating mandatory client polling before creating or resuming):
  - `CreateSandboxSnapshot` blocks until the artifact reaches `Publishing` with `LocalConsumable=true` (or `Succeeded` on degraded/non-local paths) and persists the status, so callers can immediately pass the returned `manifest_ref` (or `snapshot_name`) to `CreateSandbox` / `CreateRootfsSandbox` without polling `GetSandboxSnapshot`.
  - `PauseSandbox` blocks until the checkpoint reaches the consumable point, the source Firecracker VM, ublk device, and Fastlet compute capacity are released, and `status.runtime.state` transitions to `RuntimePublishing` (or `RuntimePaused` on degraded/non-local paths), so callers can immediately invoke `ResumeSandbox` without polling `GetSandbox`.
- Add an explicit `RuntimePublishing` (`Publishing`) state to `Sandbox` (`api/v1alpha2` and `api/proto/v2/fastpath.proto`) while the OCI upload continues asynchronously in the background.
- Populate the final immutable `ManifestRef`, `ArtifactDigest`, `SizeBytes`, `Mode`, and `ResourceLimits` as soon as `Publishing` starts, without changing those identifiers when transitioning to `Succeeded` / `Paused`.
- Retain local artifacts on the producing Fastlet via **Pre-Publish Local Cache Commit + Hardlink Pinning** (`oci/blobs` and `oci/manifest-cache`) rather than keeping the source Sandbox's RW ublk device attached.
- Unify scheduling affinity inside `placement.InMemoryRegistry.TopK` with two strict tiers:
  - **`Publishing` artifacts → Hard affinity (`Required`)** to the exact producing `(FastletName, FastletPodUID)`: never fall back to another Fastlet; fail with explicit, structured errors when the target is unavailable, replaced, or full.
  - **`Succeeded` / `Paused` artifacts → Soft affinity (`Preferred`)** to `(FastletName, FastletPodUID)` evaluated before Top-K truncation: hit the producing node's warm local cache when eligible, and fall back seamlessly to other Fastlets via remote registry pull otherwise.
- Support `Publishing` and `Succeeded` snapshot affinity on ordinary `CreateSandbox` with **zero `CreateSandboxRequest` protobuf changes**, using a tenant-scoped in-memory `(namespace, status.manifestRef)` index on FastPath's `RouteCache`.

### Non-goals

- Remote verification of Native/S3 checkpoints after source Pod loss, by any mechanism; native `Publishing` checkpoints follow today's `CheckpointPublishLost` semantics without new endpoints, configuration, or credentials (section 5).
- Reusing a live Sandbox's writable ublk device across Sandboxes or keeping a Paused Sandbox's Firecracker VMM process running during `Publishing`.
- Eliminating the single-node durability window between `Publishing` and `Paused` for `PauseSandbox` (the explicit tradeoff is documented below).
- Multi-node peer-to-peer artifact replication before registry push finishes.

## Proposal and tradeoffs

### 1. Fastlet local artifact retention: Pre-Publish Cache Commit + Hardlink Pinning

#### Why not retain the source Sandbox's ublk device?

Keeping the source Sandbox's ublk device attached during `Publishing` was considered and rejected for four concrete reasons grounded in the current runtime layout:

1. **Impossible for live `SandboxSnapshot`**: After the pause window closes, the source VM immediately resumes writing to its exclusive RW rootfs ublk device (`mode=exclusive, writable=true`). A newly created consumer Sandbox cannot safely mount or read that live writable device.
2. **Directory and `SandboxUID` collision on `ResumeSandbox`**: `Driver.attachOCI` (`internal/runtime/firecracker/oci.go`) binds every instance's OCI home to `<ociRoot>/sandboxes/<sandboxUID>`, and `fsb-vm create` (`claimSandbox` in `cmd/fsb-vm/create.go`) requires that directory not to exist. Resuming the same Sandbox onto the same Fastlet requires releasing and removing the previous `<sandboxUID>` home first.
3. **Capacity and device-pool waste**: Keeping the source ublk attached holds a kernel ublk device outside `overlaybd-ublkd`'s warm pool, and for Full checkpoints the previous `snapfiles` ublk device still points to the *parent* memory snapshot rather than the newly dumped `memfile`.
4. **Packing is already mandatory for upload**: The background OCI push must run `fsb-vm pack` (`overlaybd-commit`) to produce compressed, content-addressed zfile blobs regardless of whether the source ublk stays attached.

#### Selected design: deterministic pre-publish local cache commit with hardlink pinning

In the current flow (`internal/runtime/firecracker/oci_checkpoint.go`), `publishPreparedOCISnapshot` executes `fsb-vm pack` → `onPublishing()` → `ocitemplate.PushForCache` → `cacheOCICheckpoint`. Crucially, computing the final annotated OCI manifests and their immutable `sha256` digests in `ocitemplate.PushForCache` (`internal/ocitemplate/registry.go`) is purely local—it does not depend on network I/O. Moreover, `fsb-vm create` already resolves manifests from `oci/manifest-cache` first (`cmd/fsb-vm/template_resolve.go`, `cmd/fsb-vm/oras.go`) and pins local lower blobs from `oci/blobs/sha256/` via `lower.File` hardlinks (`cmd/fsb-vm/blob_cache.go`) without touching the registry, and `trimBlobCache` already skips eviction whenever `st_nlink > 1`.

We split publication into two stages and move local cache population *before* `OnPublishing`:

```mermaid
sequenceDiagram
    participant D as Firecracker Driver
    participant P as fsb-vm pack / cache-checkpoint
    participant C as Local OCI Cache (blobs + manifest-cache)
    participant F as Fastlet / Control Plane
    participant R as OCI Registry

    D->>P: 1. fsb-vm pack (seal zfiles into staging/artifacts)
    D->>D: 2. ocitemplate.PreparePublish (compute final annotated manifests + digest)
    D->>P: 3. fsb-vm cache-checkpoint --pin-dir staging/.cache-pins
    P->>C: Hardlink new + unconfirmed inherited blobs into oci/blobs/sha256 (Nlink >= 2)
    P->>C: Write manifests/config into oci/manifest-cache + namespace-fenced pins (Nlink >= 2)
    D->>D: 4. Persist staging/.publish-task.json (for restart recovery)
    D->>F: 5. OnPublishing(ManifestRef, ArtifactDigest, LocalConsumable=true)
    Note over F: Artifact is now consumable on this Fastlet via hard affinity
    D->>R: 6. ocitemplate.PushPrepared (upload new blobs + immutable manifests)
    D->>F: 7. Return SnapshotResult (same ManifestRef + ArtifactDigest)
    F->>D: 8. Control plane acknowledges Succeeded/Paused (or superseding Resume) via DeleteSnapshot
    D->>D: 9. Remove staging directory (unpins hardlinks, Nlink returns to 1)
```

Key implementation details:

- **`ocitemplate.PreparePublish` and `ocitemplate.PushPrepared`** (`internal/ocitemplate/registry.go`, `internal/ocitemplate/rootfs_metadata.go`): `PreparePublish` validates `manifest/index.json`, applies the final pair or RootfsOnly annotations (`AnnotationTemplateID`, `AnnotationSandboxUID`/`Namespace`/`CheckpointID`, or `annotationRootfsID`), verifies local blob digests/sizes, and returns a `PreparedPublish` carrying the exact `PublishedCheckpoint{Reference, Metadata, Manifests}` and final `ArtifactDigest`. `PushPrepared` uploads the blobs and pushes the pre-marshaled manifests and tags without re-encoding them, guaranteeing identical digests before and after upload.
- **Zero-copy blob pinning (new and unconfirmed inherited layers)** (`cmd/fsb-vm/cache_checkpoint.go`, `cmd/fsb-vm/blob_cache.go`): Extend `cache-checkpoint` with `--pin-dir <staging>/.cache-pins` (link mode instead of `os.Rename`). New layer blobs are hardlinked (`os.Link`) from `<staging>/artifacts/snapshot_<id>/blobs/sha256/<digest>` into `<StateRoot>/oci/blobs/sha256/<digest>`, and every inherited lower blob not confirmed present in the destination repository (for example, a layer inherited from a parent `Publishing` snapshot whose upload has not completed or later failed) is also hardlinked into `<staging>/.cache-pins/blobs/` so it stays pinned even after the source Sandbox is paused or deleted. Because `<staging>` holds an extra link (`Nlink >= 2`), `trimBlobCache` automatically skips eviction with zero extra disk usage until the control plane acknowledges completion or cancellation and `<staging>` is removed.
- **Manifest cache pinning and credential-rotation resilience** (`cmd/fsb-vm/manifest_cache.go`, `cmd/fsb-vm/template_resolve.go`): `cache-checkpoint --pin-dir` writes the immutable manifest JSONs, `.template` pair envelope (for Full/Checkpoint pairs), and RootfsOnly image config blob into `oci/manifest-cache` (under the normal credential-scoped path) and hardlinks each file into `<staging>/.cache-pins/manifests/`. `trimManifestCache` acquires a lock and adds the same `stat.Nlink > 1` skip rule as `trimBlobCache`, guaranteeing that an unpublished manifest cannot be evicted by LRU pressure. To prevent a projected registry Secret rotation between pre-publish pinning and an immediate `--local-manifest-only` create from computing a different credential-hash cache path and falsely reporting a local miss, `cache-checkpoint --pin-dir` also registers a Pod-private, namespace-fenced local publication index (keyed by `(namespace, immutable manifest digest)`) that `--local-manifest-only` consults on credential-scoped cache miss after verifying the Sandbox's namespace ownership and exact SHA-256 digest—preserving normal `manifest-cache` credential isolation for all ordinary lookups.
- **Deterministic local-only verification flag**: `fsb-vm create` adds an optional `--local-manifest-only` flag, passed by Fastlet only when `CreateSandboxRequest` carries `LocalOnly: true` (hard-affinity `Publishing` consumption). When enabled, a miss on the top-level manifest, pair `.template`, RootfsOnly config, or any required local layer fails immediately with a distinct local-artifact-missing error instead of falling through to a confusing registry 404.
- **Cross-repository and same-repository inheritance boundary (`FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY`)**: Even within the same repository, an inherited layer is not blindly assumed to exist remotely (a parent `Publishing` snapshot may still be uploading or may have failed); `PreparePublish` verifies or pins every locally cached inherited layer not confirmed present in the destination repository before setting `LocalConsumable=true`. When publishing across repositories within the same registry, `PreparePublish` performs metadata-only cross-repository `Mount` calls for remote inherited parent blobs before reporting `LocalConsumable=true`. If any required inherited parent layer is neither confirmed present in the destination repository nor locally cached in `oci/blobs` (for example, cross-registry streaming of an uncached remote layer), `PreparePublish` fails closed with `LocalConsumable=false` so the artifact stays non-consumable until `PushPrepared` finishes.
- **Chain-snapshot closure (`pushLocalBlob` fallback)**: Suppose Sandbox B is created from Snapshot A while Snapshot A is in `Publishing`, so Sandbox B's rootfs lowers include Snapshot A's new layer digest `D_A`. If Snapshot A's background upload subsequently fails, `D_A` is absent from the remote registry even though Sandbox B holds `D_A` locally in `.local-blobs/<D_A>` (hardlinked to `oci/blobs/sha256/<D_A>`). When Sandbox B later takes a snapshot or pauses, `PreparePublish` + `cache-checkpoint --pin-dir` pins `D_A` in Sandbox B's staging pin directory before Sandbox B's source VM can be released, and `pushLocalBlob` (`internal/ocitemplate/registry.go`) checks `oci/blobs/sha256/<digest>` (verifying sha256 and size) whenever a remote inherited layer is missing from the destination repository and pushes it directly from local storage, preventing broken chains under both upload failure and cache pressure.
- **Optional latency follow-up**: Pre-warming the read-only `shared_snapfiles` mount (`cmd/fsb-vm/shared_snapfiles.go`) for Full checkpoints can be layered on later without changing any contract above.

### 2. State machines and API contracts

#### `SandboxSnapshot` lifecycle (reusing `Publishing`)

`SandboxSnapshotPhase` already defines `Pending`, `Creating`, `Publishing`, `Succeeded`, and `Failed`. Changes are strictly additive:

- **Runtime contract (`internal/runtime/contract/runtime.go`)**: Change `SnapshotInput.OnPublishing` to `func(SnapshotPublishingInfo)` where `SnapshotPublishingInfo` carries `ManifestRef`, `ArtifactDigest`, `SizeBytes`, `Mode`, `ResourceLimits`, and `LocalConsumable bool`.
- **Fastlet protocol (`internal/protocol/fastlet/types.go`)**: Add `LocalConsumable bool` to `SnapshotStatus` and capability constant `CapabilityPublishingLocalConsume = "publishingLocalConsume"`. When `OnPublishing` fires, `SandboxManager` populates `task.result` and `task.localConsumable` immediately so `InspectSnapshot` exposes the final `ManifestRef` and `ArtifactDigest` during `Publishing`.
- **CRD (`api/v1alpha2/sandboxsnapshot_types.go`) and Proto (`api/proto/v2/fastpath.proto`)**: Add optional `LocalConsumable bool` to `SandboxSnapshotStatus` (`local_consumable` on `SandboxSnapshotInfo`). `ProjectSnapshotStatus` (`internal/controlplane/orchestrator/snapshot.go`) projects `ManifestRef`, `ArtifactDigest`, `SizeBytes`, `Mode`, `ResourceLimits`, and `LocalConsumable` as soon as `Publishing` is observed, and verifies mode consistency on both `Publishing` and `Succeeded`.
- **Synchronous return at the consumable point (`CreateSandboxSnapshot`)**:
  - Fastlet's `SandboxManager.CreateSnapshot` still runs the full lifecycle inside a detached worker goroutine (`observability.DetachRequest(ctx)`), but the HTTP handler blocks until the task reaches `Publishing && LocalConsumable` or a terminal phase (`Succeeded`/`Failed`) or `ctx.Done()`. `FastletClient.CreateSnapshot` aligns its transport timeout with `defaultFastletCreateTimeout` (2 minutes, bounded by the caller's gRPC deadline) instead of the 5-second control timeout.
  - FastPath synchronously patches `SandboxSnapshot.Status` (including `ManifestRef`, `ArtifactDigest`, `LocalConsumable`, and `Triggered`) before returning `CreateSandboxSnapshotResponse`, so callers can create new Sandboxes immediately without polling `GetSandboxSnapshot`.
  - **Timeout, replay, and degraded paths**: Client timeout or disconnect never cancels an in-flight capture/pack worker; replaying `CreateSandboxSnapshot` with the same `request_id` hits `EXISTING` and resumes waiting on the same task. When `LocalConsumable=false` (a degraded native publish path, an older Fastlet, or local pin degradation), Fastlet/FastPath waits until `Succeeded` before returning success, preserving the invariant that a successful `CreateSandboxSnapshot` return is always immediately consumable. Deterministic capture/pack failures return an error synchronously and mark the object `Failed`.
- **Upload completion invariant**: Consuming a `Publishing` `SandboxSnapshot` never cancels its background upload; template snapshots always run to `Succeeded` or `Failed` so other nodes can pull them once published. If `DeleteSandboxSnapshot` is called while `Publishing`, `DeletionTimestamp != nil` immediately blocks new creates, while deletion continues to wait for terminal completion per existing `waitSnapshotTerminal` semantics.

#### `Sandbox` Pause / Resume lifecycle (new `RuntimePublishing` state)

```mermaid
stateDiagram-v2
    [*] --> Ready
    Ready --> Pausing: "PauseSandbox (spec.state=Paused)"
    Pausing --> Ready: "Dump/Pack failed (VM stays live, retry)"
    Pausing --> Publishing: "Pack + local pin ready; persist Checkpoint(Publishing); release VM + assignment"
    Publishing --> Paused: "Background OCI push succeeded; Checkpoint(Published); unpin staging"
    Publishing --> Resuming: "ResumeSandbox (spec.state=Running) with Required affinity"
    Paused --> Resuming: "ResumeSandbox (spec.state=Running) with Preferred affinity"
    Resuming --> Ready: "Restore ready; clear Checkpoint; cancel superseded Publishing push"
    Publishing --> Failed: "Source Fastlet Pod permanently lost before push completed"
    Resuming --> Failed: "Source Fastlet Pod permanently lost while Checkpoint still Publishing"
```

API and CRD changes (`api/v1alpha2/sandbox_types.go`, `api/proto/v2/fastpath.proto`):

- **`RuntimeState`**: Add `RuntimePublishing RuntimeState = "Publishing"` (`RUNTIME_STATE_PUBLISHING = 12` in proto). Update `RuntimeStatus.CheckpointActive()` to include `RuntimePublishing`.
- **`CheckpointPublishState`**: Add enum `CheckpointPublishState` (`"Publishing"` | `"Published"`) on `CheckpointStatus` (`publishState`, proto `CheckpointPublishState` on `CheckpointInfo`). An empty `PublishState` normalizes to `Published` for full backward compatibility with existing CRs.
- **Detached checkpoint observation fence**: Add optional trigger identity fields (`RuntimeInstanceID`, `InstanceGeneration`, `AssignmentAttempt`) to `CheckpointStatus` alongside `FastletName` and `FastletPodUID`. Once `RuntimePublishing` releases the source VM and clears the Sandbox's assignment annotation, `Orchestrator.ObserveCheckpoint` and `Orchestrator.DeleteCheckpoint` resolve the producing Fastlet from `CheckpointStatus` (mirroring `SandboxSnapshotStatus.Triggered`) instead of requiring a live assignment.
- **Synchronous `PauseSandbox` and immediate VM release on entering `Publishing`**: `PauseSandbox` requires a `Ready` Sandbox (confirming against the live assigned Fastlet if CR status lags, mirroring `CreateSandboxSnapshot`; already-`Publishing` or `Paused` Sandboxes return idempotently). After persisting `spec.state=Paused`, FastPath acquires a per-Sandbox `Orchestrator.BeginFastPathPause` guard (mirroring `BeginFastPathCreate` so `SandboxReconciler` yields during the synchronous window) and drives:
  1. Call `Orchestrator.CreateCheckpoint` with the deterministic `checkpointID` derived from `(UID, Generation, PauseAttempt)`; Fastlet blocks until `Publishing && LocalConsumable` (or `Succeeded` when `LocalConsumable=false`).
  2. Persist `status.runtime.checkpoint` with `PublishState: Publishing` (or `Published`), `ManifestRef`, `ArtifactDigest`, `SizeBytes`, and the pinned producing Fastlet identity while still in `RuntimePausing`.
  3. Immediately delete the source runtime on the Fastlet (`DeleteSandbox`) and call `ClearAssignment`, freeing Firecracker memory/CPU slots and returning the rootfs ublk device to `overlaybd-ublkd`.
  4. Transition `status.runtime.state` to `RuntimePublishing` (`Ready=False, Reason=Publishing`; `Suspended=False, Reason=CheckpointLocalPublishing`)—or `RuntimePaused` when `LocalConsumable=false`—and return `PauseSandboxResponse` carrying the populated `checkpoint`. Callers can invoke `ResumeSandbox` immediately without polling `GetSandbox`.
  - **Idempotent retries for generation-fenced `PauseSandbox`**: When a caller supplies a nonzero `expected_generation` (and `request_id`), patching `spec.state=Paused` increments `metadata.generation` from `G` to `G+1`; if the caller's deadline expires before the synchronous response arrives, a naive exact-generation check would reject the retry with `Aborted`. FastPath therefore records the accepted pause fence (`sandbox.fast.io/pause-fence: "<requestID>:<preGen>:<postGen>"`) atomically in the same `spec.state=Paused` update. A replay with `spec.state == Paused`, matching `request_id`, `expected_generation == preGen`, and `current.Generation == postGen` passes the fence and joins the in-flight pause idempotently.
  - On pre-release deterministic rejection (e.g., `SnapshotUnsupported`, `InsufficientStorage`), FastPath rolls `spec.state` back to `Running` via generation-fenced CAS (clearing the pause fence) and returns the explicit error. If FastPath crashes or the caller's deadline expires mid-flight, releasing `BeginFastPathPause` lets `SandboxReconciler` finish convergence seamlessly, and replaying `PauseSandbox` reuses the same `checkpointID`.
- **Background push resilience and cancellation**:
  - **In-place push retries outlive `snapshotWorkerTimeout` for early-released checkpoints**: Because the source VM has already been released once a `SnapshotKindCheckpoint` enters `Publishing && LocalConsumable=true`, transient OCI upload errors or prolonged registry outages (>30 minutes) must **not** terminate the task or reclaim `<staging>` and its hardlink pins. The upload retry loop detaches from the 30-minute capture `snapshotWorkerTimeout` and keeps retrying `PushPrepared` with bounded exponential backoff while retaining all pins until upload succeeds and is acknowledged by the control plane (`DeleteCheckpoint`), or until explicit `CancelPublishing`, Sandbox deletion, or Sandbox expiration.
  - **Best-effort upload cancellation after Resume**: Checkpoints are one-shot and private to the Sandbox. Once a `Publishing` checkpoint is resumed and the Sandbox reaches `RuntimeReady`, `SandboxReconciler` clears `status.runtime.checkpoint` and calls `DeleteCheckpoint` with `CancelPublishing: true`. Fastlet cancels only the background upload context of a `Publishing`-phase `SnapshotKindCheckpoint` task (never `Creating`, and never `SnapshotKindTemplate`), immediately releasing staging space and upload bandwidth while the resumed VM continues using its own `.local-blobs` hardlinks.
- **Durability tradeoff and remote verification before declaring loss**: Releasing the source VM at `Publishing` means that during the `Publishing → Paused` upload window, the only complete copy of the newly captured state resides on the producing Fastlet node's local disk. However, `PushPrepared` may finish right before the producing Fastlet Pod is deleted and before the controller's next `ObserveCheckpoint` writes `Published`. Therefore, before transitioning a `RuntimePublishing` or `Resuming` Sandbox to `RuntimeFailed (Reason: CheckpointPublishLost)` after source Pod deletion or `PodUID` mismatch, the controller **probes the OCI registry** for the known immutable `Checkpoint.ManifestRef` and `Checkpoint.ArtifactDigest` (using the Pool's registry credentials, mirroring `SandboxSnapshotReconciler.deletePublishedOCISnapshot`). If the immutable manifest already exists remotely with matching digest, the controller promotes `Checkpoint.PublishState = Published` and converges to `RuntimePaused` (or resumes via `AffinityPreferred`); only when remote verification confirms the artifact is absent does it transition to `RuntimeFailed (CheckpointPublishLost)` rather than silently cold-booting a blank Sandbox. Operators/clients that require remote durability before treating a pause as cold-storage-safe continue to wait for `RuntimePaused` (`Suspended=True`, `Reason=CheckpointPublished`).

### 3. Placement and FastPath affinity scheduling

#### Unified `FastletAffinity` in `placement.InMemoryRegistry`

Replace the post-Top-K `preferFastlet` helper (`internal/controlplane/orchestrator/orchestrator.go`) with native affinity support inside `placement.CandidateRequest` (`internal/controlplane/placement/registry.go`):

```go
type AffinityMode string

const (
	AffinityNone      AffinityMode = ""
	AffinityPreferred AffinityMode = "Preferred" // Succeeded snapshot or Published checkpoint
	AffinityRequired  AffinityMode = "Required"  // Publishing snapshot or Publishing checkpoint
)

type FastletAffinity struct {
	Mode        AffinityMode
	FastletName string
	PodUID      string // Required match: a recreated Pod with a new UID never inherits local state
}
```

Evaluation semantics inside `InMemoryRegistry.TopK` (or `SelectCandidates` returning structured diagnostics):

1. **`AffinityRequired` (`Publishing`)**:
   - Evaluates **only** the single slot matching `(request.Namespace, affinity.FastletName)` and verifies `info.PodUID == affinity.PodUID`. No other Fastlet is ever returned.
   - When ineligible, returns a typed `AffinityRejectionError` distinguishing the exact cause instead of generic `ErrNoCandidate`:

| Cause | Reason | FastPath gRPC Code | Retryable? |
|---|---|---|---|
| Target Fastlet missing from registry or `PodUID` changed | `AffinityFastletGone` | `FailedPrecondition` | No (for that Fastlet; wait for `Succeeded` or fail) |
| Target Fastlet `!PodReady`, `!RuntimeReady`, `!InfraReady`, or stale heartbeat (or `Draining` for non-promised traffic) | `AffinityFastletNotReady` | `Unavailable` | Yes |
| Target Fastlet fails runtime/resource/infra/fastlet revision or capability check | `AffinityFastletIncompatible` | `FailedPrecondition` | No |
| Target Fastlet slot full, CPU/memory budget exhausted, node blocked, `RejectedUntil`, or `ReserveLocal` conflict | `AffinityFastletFull` | `ResourceExhausted` | Yes (or wait for `Succeeded`) |
| Target Fastlet `CreateSandbox` returns `ErrorLocalArtifactUnavailable` | `LocalArtifactUnavailable` | `FailedPrecondition` | No while `Publishing` |

   - **No candidate switching or drift (and releasing hard affinity after snapshot publication)**: On `CreateSandbox` / `CreateRootfsSandbox`, a pre-selection `AffinityRejectionError` fails immediately **before creating any Sandbox CRD**. If pre-selection succeeds and the CRD is created, `provisionRuntime` (`internal/controlplane/fastpath/server.go`) receives a 1-element candidate list, disables candidate replenishment (`hasBudget` loop), and never switches to another Fastlet on rejection. To prevent the reconciler from drifting an accepted hard-affinity Sandbox while the snapshot is still `Publishing`, the hard-affinity constraint is persisted in `sandbox.fast.io/placement-affinity` (together with its source manifest/snapshot identity) for `Publishing` creates (and read from `status.runtime.checkpoint` for `Publishing` resumes), and `Orchestrator.ReassignDeclarativeAfterRejection` refuses to move a hard-affinity Sandbox to a different Fastlet. However, `sandbox.fast.io/placement-affinity` is a **temporary bootstrap constraint**: once the source `SandboxSnapshot` reaches `Succeeded` (checked via the `status.manifestRef` index or snapshot reference during `SandboxReconciler` reconciliation, on `RuntimeReady`, and before `ReassignDeclarativeAfterRejection`, `reconcilePodLost`, or `reconcileReset`), the controller removes `sandbox.fast.io/placement-affinity` so future `AutoRecreate`, `resetRevision`, or rescheduling is never stuck pinned to a replaced Pod UID.
2. **`AffinityPreferred` (`Succeeded` / `Paused`)**:
   - Evaluated **before** Top-K truncation in `InMemoryRegistry.TopK`: any eligible Fastlet matching `(affinity.FastletName, affinity.PodUID)` receives `affinityHit = true` as the primary sort key (ahead of `imageHit` and `loadBucket`).
   - If the producing Fastlet fails `hardFilter` (full, draining, gone, replaced) or rejects `CreateSandbox`, normal Top-K fallback transparently schedules onto another eligible Fastlet, which lazy-pulls from the OCI registry.

#### Consumer entry points

1. **`CreateSandbox` (zero proto change — `RouteCache` index lookup)**:
   - Register a controller-runtime `FieldIndexer` on FastPath's `RouteCache` indexing `SandboxSnapshot` by `namespace + "\x00" + status.manifestRef` (only when `status.manifestRef != ""`).
   - When `CreateSandbox` receives an `oci://` `request.Image` containing `@sha256:`, perform an O(1) in-memory lookup in `request.Namespace`:
     - Ignore objects with `!DeletionTimestamp.IsZero()` or terminal `Failed`.
     - If any matching object has `Phase == Succeeded`, select **`AffinityPreferred`** toward its `Triggered.(FastletName, FastletPodUID)` (`Succeeded` always dominates `Publishing` for the same digest because the artifact is already remote-durable).
     - Otherwise, if a matching object has `Phase == Publishing` and `LocalConsumable == true`, select **`AffinityRequired`** toward its `Triggered.(FastletName, FastletPodUID)` and set `LocalOnly: true` on the Fastlet request.
     - Otherwise, proceed with normal unpinned scheduling.
   - **Zero-lag intra-replica hit and cross-replica 404 fallback (closing Scheme A's Informer window)**: Because callers now invoke `CreateSandbox` immediately upon `CreateSandboxSnapshot` return without polling, two safeguards eliminate Informer watch lag while keeping `CreateSandboxRequest` unchanged:
     - **Same-replica hot map**: Before `CreateSandboxSnapshot` returns, FastPath records `(namespace, manifestRef) → Snapshot` in a short-TTL in-process map so an immediate `CreateSandbox` on the same replica hits `AffinityRequired` with zero lag.
     - **Cross-replica 404 fallback**: If a load balancer routes a `CreateSandbox(image=oci://...@sha256:...)` call within the 5–50 ms watch propagation window to a replica whose `RouteCache` has not yet synced the new `Publishing` status, and the initially selected Fastlet returns a registry manifest `404 NotFound`, FastPath performs a single fallback `K8sClient.List` for `Publishing` `SandboxSnapshot` objects in `request.Namespace` before failing. If a matching `LocalConsumable` snapshot is found, FastPath immediately reroutes the create to the producing Fastlet with `AffinityRequired` and `LocalOnly=true`—preserving zero extra APIServer I/O on the 99.99% steady path while preventing transient cross-replica failures.
2. **`CreateRootfsSandbox`** (`internal/controlplane/fastpath/rootfs_create.go`):
   - Relax `resolveRootfsSource` for `snapshot_name` to accept either:
     - `Phase == Succeeded` (`AffinityPreferred`), or
     - `Phase == Publishing && LocalConsumable == true` (`AffinityRequired`, `LocalOnly: true`),
     provided `Mode == RootfsOnly`, `DeletionTimestamp.IsZero()`, and `ArtifactDigest` is valid.
3. **`ResumeSandbox` and `SandboxReconciler`**:
   - **FastPath synchronous pre-check** (`internal/controlplane/fastpath/sandbox_state.go`): `ResumeSandbox` accepts `RuntimePublishing` in addition to `RuntimePaused`. When `Checkpoint.PublishState == Publishing`, before patching `spec.state = Running`, FastPath validates the target `(Checkpoint.FastletName, Checkpoint.FastletPodUID)` against `Orchestrator.Registry` (alive, PodUID match, ready, not draining, capacity sufficient for resolved resource demand). If the pre-check fails, `ResumeSandbox` **returns the explicit gRPC error (`ResourceExhausted` / `FailedPrecondition` / `Unavailable`) without mutating `spec.state`**, leaving the Sandbox cleanly in `RuntimePublishing`.
   - **Controller execution-time race handling** (`internal/controlplane/reconciler/sandbox_controller.go`): Once `spec.state = Running` is committed, if the producing Fastlet hits a transient capacity or reachability race before `CreateSandbox` succeeds:
     - Never drift to another Fastlet while `Checkpoint.PublishState == Publishing`.
     - Keep `status.runtime.state = RuntimeResuming` with an explicit retryable `Ready=False` condition reason (`AffinityFastletFull` or `AffinityFastletUnavailable`) and clear message so the client observes a retryable state.
     - On each retry tick, opportunistically poll `ObserveCheckpoint` on the producing Fastlet: if the background OCI push has finished (`Succeeded`), promote `Checkpoint.PublishState = Published`, which immediately relaxes affinity to `AffinityPreferred` and allows resuming on any eligible Fastlet.
     - If the producing Fastlet Pod is confirmed permanently deleted or replaced (`PodUID` mismatch) while `Checkpoint.PublishState == Publishing`, first probe the OCI registry for the immutable `Checkpoint.ManifestRef` and `Checkpoint.ArtifactDigest`: if verified remotely, promote `Checkpoint.PublishState = Published` and continue resuming via `AffinityPreferred`; otherwise stop retrying and mark `RuntimeFailed` (`CheckpointPublishLost`) so the caller is notified deterministically.

### 4. Pin lifetime, graceful shutdown, restart recovery, and resource guardrails

- **Explicit pin lifetime contract**: As long as the control plane can route a `CreateSandbox`, `CreateRootfsSandbox`, or `ResumeSandbox` to a Fastlet on the strength of `Publishing && LocalConsumable=true` (and especially after `PauseSandbox` has released the source VM), every required local blob (both newly created layers and unconfirmed inherited layers) and pinned manifest/config must remain pinned (`Nlink >= 2`) and reachable at the path the consumer opens. Fastlet does **not** drop staging pins merely because `PushPrepared` returned: pins are released only once the control plane acknowledges the transition to `Succeeded` or `Paused` (via `DeleteSnapshot` / `DeleteCheckpoint`), or after a successful `ResumeSandbox` supersedes a private checkpoint (`CancelPublishing`), or on explicit object deletion/expiration. Active or in-flight consumers acquire their own `.local-blobs` hardlinks when opening the artifact, so releasing the publishing pin after control-plane acknowledgment never disrupts running readers.
- **Graceful Fastlet shutdown (drain)**: On `SetDraining`, the Fastlet stops admitting *new* snapshot and pause tasks and ordinary unpinned creates, while continuing to serve `LocalOnly` creates and resumes already promised by published `Publishing && LocalConsumable=true` status (both `placement.InMemoryRegistry` and Fastlet admission permit `LocalOnly` hard-affinity traffic on a draining Fastlet while capacity remains). Fastlet lets outstanding uploads finish and waits for the control plane to acknowledge the transition to `Succeeded` or `Paused` (or a superseding Resume handoff) before releasing publishing pins. If the drain window times out before upload and acknowledgment complete, Fastlet **preserves `<staging>` and its `.cache-pins`** on disk for recovery rather than reclaiming them.
- **Unexpected Fastlet restart (same Pod UID)**: Before invoking `OnPublishing(LocalConsumable=true)`, Fastlet atomically persists a durable `.publish-task.json` record inside `<staging>` (recording `SnapshotIdentity`, `SnapshotID`, `Kind`, `Mode`, `TemplateName`, `ProducerPodUID`, `PublishedCheckpoint`, `ArtifactDigest`, and `Destination`). On startup (`RecoverRuntimeResources`), **before** running orphan staging cleanup or `trimBlobCache` / `trimManifestCache`, Fastlet reconciles every `<staging>` directory against `.publish-task.json`, the current Pod UID, and durable publication state:
  - For each live task matching the current Pod UID whose pinned manifests and required local blobs are intact, keep all pins, reconstruct the `Publishing` task in `m.snapshots` (preserving `InspectSnapshot`, `DeleteSnapshot`, and `LocalOnly` create reachability), and resume/retry `PushPrepared` in the background.
  - If reconciliation is temporarily unavailable (for example, transient local I/O or dependency error), defer cleanup rather than dropping staging or pins.
  - If required staging files or pinned blobs are genuinely missing or corrupted, invalidate `LocalConsumable` (marking the reconstructed task `Failed`), surface the failure to the control plane, and reclaim remaining broken files.
  - Reclaim only staging directories without a valid `.publish-task.json` (interrupted pre-`Publishing` dump/pack) or belonging to a retired `PodUID` once any active pack ublk mounts are cleaned up via `cleanup-pack`.
- **Bounded pinned budget**: Add Fastlet-configurable guardrails `maxConcurrentPublishingTasks` and `maxPublishingPinnedBytes` so concurrent `Publishing` uploads cannot starve `oci/blobs` or `StateRoot` disk space. Exceeding the budget rejects new snapshot/pause tasks before pausing the VM (`ErrInsufficientStorage` / retryable), or degrades `LocalConsumable` to `false` on template snapshots when local blob cache budget is saturated.

### 5. Native/S3 artifact-store parity (Phase 3)

FSEP-0007 initially listed Native/S3 `Publishing` consumption as a non-goal while landing the OCI path first, which left the behavior gap tracked in [issue #392](https://github.com/opensandbox-group/fast-sandbox/issues/392): `ArtifactStore.RecordPublishing` passes native artifacts through unchanged (`internal/runtime/firecracker/artifact_store.go`), `nativeArtifactProvider.publish` blocks on the runtime-agent's `PublishImage` and only commits the node-local image cache after the upload returns while reporting `LocalConsumable=false` (`internal/runtime/firecracker/artifact_store_native.go`), and the agent uploads every multi-GiB staged file serially (`internal/runtime/firecracker/agent/publish.go`). `PauseSandbox` and `CreateSandboxSnapshot` therefore hold the source VM, its Fastlet admission capacity, and the caller's RPC for the entire upload window; a Fastlet restart during the window strands the checkpoint, and a source Pod loss during the window ends in `CheckpointPublishLost` because `probeRemoteOCICheckpoint` only probes `oci://` references (`internal/controlplane/reconciler/sandbox_pause.go`). Phase 3 gives the native path the same building blocks the OCI path already has — deterministic pre-publish addressing, pre-publish local cache commit with pinning, and durable publishing-task recovery — and reuses every downstream mechanism unchanged, because the `RuntimePublishing` state machine, hard/soft affinity, `LocalOnly` creates and resumes, and the synchronous FastPath return contract are all driven by `OnPublishing(LocalConsumable=true)` plus the `publishingLocalConsume` capability, not by the provider. Remote verification of native checkpoints after source Pod loss is out of scope (see Non-goals and the durability tradeoff below).

#### Deterministic pre-publish addressing (runtime-agent prepare/upload split)

The runtime-agent already derives the immutable artifact identity locally before any S3 `PUT`: `ArtifactDigest = SHA256Of(manifestBytes)` and `ManifestRef = <storeRootURI>/<Digest16(manifestBytes)>/manifest.json` (`internal/runtime/firecracker/agent/publish.go`). Phase 3 splits the publish protocol into `PreparePublishImage` — validating the staged set and returning `ManifestRef` and `ArtifactDigest` without network I/O — and the unchanged upload call, mirroring the OCI `ocitemplate.PreparePublish`/`PushPrepared` split. This keeps S3 knowledge inside the runtime-agent (the Fastlet never learns `storeRootURI`) and guarantees the advertised identifiers are byte-identical to the upload's outcome. The driver gains a native `RecordPublishing` that calls the prepare protocol, commits the local cache (below), persists the durable publishing task, and returns the populated artifact so `OnPublishing(LocalConsumable=true)` fires before the upload starts.

#### Pre-publish local cache commit with hardlink pinning

`commitSnapshotCacheFiles` today moves staged files into the image cache with `os.Rename`, destroying the staging directory the upload still reads (`internal/runtime/firecracker/snapshot_driver.go`). Phase 3 adds a link-based commit that runs before `PublishImage`: staged files are hardlinked into a lock-owned commit directory under the images root that is renamed into `<StateRoot>/images/<imageKey>/`, leaving staging intact; cross-filesystem failures fall back to reflink or copy. Cache references are unchanged — `templateName` for template snapshots and `artifacts.CheckpointReference(digest)` for checkpoints — so restore-side lookups resolve identically. While the upload window is open, the retained staging directory keeps every committed file at `st_nlink >= 2`, and `garbageCollectImages` gains the `nlink > 1` skip rule that `trimBlobCache` and `trimManifestCache` already apply on the OCI side, so the freshly committed entry cannot be evicted mid-upload (the failure mode of issue #340); staging and its pins are released on control-plane acknowledgment via `DeleteSnapshot` per the section 4 pin lifetime contract. Every step fails closed: a prepare failure, a commit collision with an incompatible committed entry (for example, a golden image cached under the same `templateName` key), or an unpinnable commit degrades the task to `LocalConsumable=false` and preserves today's `Succeeded`/`Paused`-only semantics.

#### Durable publishing tasks, restart recovery, and capability advertisement

The native path joins the OCI publishing-task machinery: the native `RecordPublishing` writes `.publish-task.json` (extended with an additive artifact-provider field) before `OnPublishing` and retains the staging pins, and `RecoverPublishingTasks` / `ResumePublishingTask` / `HasRetainedPublishingPin` reconstruct and resume interrupted native uploads after a same-Pod Fastlet restart, symmetric to the OCI provider. `NodeCapabilities.PublishingLocalConsume` (`internal/runtime/firecracker/backend.go`) is advertised when either the OCI path or the native runtime-agent publication path is available, so mixed-version pools degrade transparently without control-plane special cases. As an independent latency follow-up, the agent may upload independent staged files concurrently as long as the commit-point ordering is preserved: artifacts and `SHA256SUMS` first, the manifest last within its namespace, and the template index object last overall.

#### Local-only consumption parity

Native restore already resolves from the node-local image cache first, so with the entry committed pre-publish, `LocalOnly` hard-affinity creates and resumes on the producing Fastlet succeed without touching S3; the Fastlet's `LocalOnly` resolution (currently scoped to OCI artifact resolution in `internal/protocol/fastlet/types.go`) is extended to fail deterministically with `ErrorLocalArtifactUnavailable` when a native cache entry is missing instead of falling through to a confusing remote 404. On the control plane, the `oci://` prefix gates that keep native snapshots out of the affinity machinery (`internal/controlplane/orchestrator/snapshot.go`, `internal/controlplane/fastpath/rootfs_create.go`) gain native reference recognition so a `Publishing && LocalConsumable` native snapshot or checkpoint drives `AffinityRequired` + `LocalOnly` routing — resume-on-producer, RootfsOnly creates, and same-store template consumption — while pools that never produce native references behave exactly as today.

#### Durability tradeoff for native checkpoints on source Pod loss

Unlike the OCI path, Phase 3 adds no remote verification for native checkpoints: a source Pod (or node) loss while a native checkpoint is still `Publishing` transitions to `CheckpointPublishLost` exactly as today, even though the manifest may already be durable in S3. The two candidate mechanisms are both rejected for now — giving the FastPath controller S3 credentials spreads object-store configuration into the control plane, and routing probes through pool Fastlets adds a new runtime-agent endpoint and reconciler plumbing for a failure path that is already rare. The false-negative window is also narrow: `manifest.json` is the commit point uploaded last within its namespace, so a Pod that dies mid-upload loses a genuinely incomplete set (the common case), and only a Pod dying in the seconds between the manifest landing and the control plane observing task completion misclassifies a durable set as lost. Operators who need remote durability assurance for native checkpoints can continue to wait for `RuntimePaused` (`Suspended=True`, Reason=`CheckpointPublished`) before treating a pause as cold-storage-safe, exactly as on the OCI path; a probe can be added later as an independent, backward-compatible extension if the lost-checkpoint signal shows the tradeoff matters in practice.

## Compatibility

- **APIs and CRDs (wire-compatible, synchronous return contract)**:
  - `Sandbox`: adds enum value `RuntimePublishing` (`"Publishing"`), optional `CheckpointStatus.PublishState`, and optional trigger-fence fields on `CheckpointStatus`. Existing `Paused` Sandboxes with empty `PublishState` default to `Published`.
  - `SandboxSnapshot`: adds optional `SandboxSnapshotStatus.LocalConsumable`. Existing `SandboxSnapshot` objects with `LocalConsumable == false` behave identically to today.
  - `api/proto/v2/fastpath.proto`: adds `RUNTIME_STATE_PUBLISHING`, `CheckpointPublishState`, `CheckpointInfo.publish_state`, and `SandboxSnapshotInfo.local_consumable`. `CreateSandboxRequest` and `CreateRootfsSandboxRequest` wire schemas are **unchanged**.
  - **Synchronous completion contract**: `CreateSandboxSnapshot` and `PauseSandbox` transition from asynchronous admission-only returns to synchronously waiting until the artifact/checkpoint reaches the consumable point (`Publishing && LocalConsumable`, or `Succeeded`/`Paused` when local consumption is unavailable). Callers should align RPC deadlines with `CreateSandbox` (e.g., 2 minutes). Existing callers that still poll `GetSandboxSnapshot`/`GetSandbox` or use shorter timeouts remain safe because timeouts never cancel in-flight Fastlet tasks and replays are idempotent (including `PauseSandbox` retries carrying a nonzero `expected_generation`, handled via the persisted `sandbox.fast.io/pause-fence` annotation).
  - SDKs (`pkg/sandboxclient`, `sdk/python`) regenerate protobuf stubs only.
- **Rolling upgrade and mixed-version compatibility**:
  - **Old Fastlet + New Control Plane**: Old Fastlets do not advertise `publishingLocalConsume` and do not populate `ManifestRef` or `LocalConsumable=true` during `Publishing`. Control plane sees `LocalConsumable == false` and automatically falls back to existing behavior (Pause waits for `Succeeded` before releasing the VM; Snapshots are consumable only at `Succeeded`).
  - **New Fastlet + Old Control Plane**: Old Control Plane ignores unknown JSON fields (`localConsumable`) and keeps waiting for `SnapshotPhaseSucceeded` before releasing paused VMs or allowing snapshot creates. Safe in both upgrade directions.
  - **Native/S3 pools (Phase 3)**: Before Phase 3 ships, native pools keep `LocalConsumable=false` and existing `Succeeded`/`Paused`-only semantics. Phase 3 is additive: `publishingLocalConsume` is only advertised when the native prepare/pin path is actually available, `.publish-task.json` gains a provider field that older Fastlets never write, and the `garbageCollectImages` `nlink` skip rule only protects entries a new Fastlet created. Old Fastlet + new control plane and new Fastlet + old control plane both degrade to today's behavior; a native staging directory retained by a newer Fastlet is treated like any other record-backed staging and is not swept by orphan cleanup.
  - **Existing snapshots and checkpoints**: Fully readable and resumable without migration; `Succeeded` OCI snapshots gain `AffinityPreferred` automatically when their `status.triggered` matches a live Fastlet.

## Test plan

### Unit tests

- **`internal/ocitemplate`**: Verify `PreparePublish` + `PushPrepared` produces byte-identical manifests and digests compared to `PushForCache` for both Full pairs and single-image RootfsOnly images; verify `pushLocalBlob` falls back to local `oci/blobs` when an inherited parent layer is missing remotely (chain-snapshot closure).
- **`cmd/fsb-vm`**: Verify `cache-checkpoint --pin-dir` hardlinks new and unconfirmed inherited blobs (`Nlink == 2`, same inode) and manifests; verify both `trimBlobCache` and `trimManifestCache` skip `Nlink > 1` entries under eviction pressure and reclaim them once `--pin-dir` is removed; verify `create --local-manifest-only` succeeds with zero registry calls when pinned (including across a simulated registry Secret credential rotation via the namespace-fenced pin lookup) and returns a deterministic local-miss error when absent.
- **`internal/runtime/firecracker` & `internal/fastlet/sandbox`**: Verify early-released `SnapshotKindCheckpoint` retries outlive `snapshotWorkerTimeout` without dropping pins; verify `SetDraining` stops admitting new snapshot/pause tasks while continuing to serve promised `LocalOnly` creates/resumes and preserving staging/pins on drain timeout; verify `RecoverRuntimeResources` reconstructs `.publish-task.json` tasks on same-Pod restart, preserves pins before trimming, defers cleanup on transient reconciliation errors, and invalidates `LocalConsumable` if files are genuinely lost.
- **`internal/controlplane/placement` & `orchestrator`**: Verify `AffinityRequired` returns exact `AffinityRejectionError` reasons (`AffinityFastletGone`, `AffinityFastletNotReady`, `AffinityFastletIncompatible`, `AffinityFastletFull`), permits `LocalOnly` hard-affinity traffic on a draining Fastlet while capacity remains, and never returns another Fastlet; verify `AffinityPreferred` selects the matching `(FastletName, PodUID)` even when the pool has >Top-K (e.g., 20) Fastlets and falls back cleanly when the preferred Fastlet is full or replaced.
- **`internal/controlplane/fastpath` & `reconciler`**:
  - `CreateSandbox` `(namespace, status.manifestRef)` index lookup: `Publishing + LocalConsumable` → `Required`, `Succeeded` → `Preferred`, `Succeeded` wins over `Publishing` on same digest, cross-namespace isolation, same-replica hot map + cross-replica 404 fallback, hard-affinity pre-selection failure creates no Sandbox CRD, and `SandboxReconciler` removes `sandbox.fast.io/placement-affinity` once the source snapshot reaches `Succeeded` so later `AutoRecreate`/reset is not pinned to a replaced Pod.
  - `CreateRootfsSandbox` allows `Publishing + LocalConsumable` with `Required` affinity and rejects `Publishing` when `LocalConsumable=false` or `DeletionTimestamp != nil`.
  - `PauseSandbox` / `SandboxReconciler`: `Pausing → Publishing` persists checkpoint and releases source VM + assignment immediately; generation-fenced `PauseSandbox` retries with nonzero `expected_generation` + `request_id` succeed idempotently after a timeout; detached `ObserveCheckpoint` transitions `Publishing → Paused`; before marking `Failed (CheckpointPublishLost)` on source Pod loss, controller probes the remote registry and promotes to `Published` if the immutable manifest already landed.
  - `ResumeSandbox` during `Publishing`: FastPath pre-check rejects when target Fastlet is full/gone without mutating `spec.state`; execution-time full/unavailable race keeps `RuntimeResuming` with retryable `AffinityFastletFull` / `AffinityFastletUnavailable` without drifting; background push completion (or remote registry verification on Pod loss) promotes to `Published` and unblocks cross-host resume; successful resume cancels the superseded checkpoint push.
- **`internal/runtime/firecracker` (native parity)**: Verify `PreparePublishImage` returns the byte-identical `ManifestRef`/`ArtifactDigest` the subsequent `PublishImage` produces; verify the pre-publish cache commit hardlinks staged files (staging intact, `st_nlink >= 2`), releases its pin on `DeleteSnapshot`, fails closed to `LocalConsumable=false` on prepare failure, cache-key collision, or an unpinnable commit, and honors the `garbageCollectImages` `nlink` skip rule; verify native `.publish-task.json` records are reconstructed and uploads resumed by `RecoverPublishingTasks` / `ResumePublishingTask`; verify `PublishingLocalConsume` advertisement for OCI-only, native-only, and both.
- **`internal/controlplane/fastpath` & `reconciler` (native parity)**: Verify native snapshot references participate in `AffinityRequired`/`AffinityPreferred` routing with `LocalOnly` delivery, and verify that a source Pod loss while a native checkpoint is `Publishing` declares `CheckpointPublishLost` directly, preserving today's semantics (no probe mechanism, per the section 5 durability tradeoff).

### Integration and Linux/KVM E2E tests

Run on a Linux host with KVM, TUN, XFS reflink, `overlaybd-ublkd`, and a local OCI registry supporting artificial upload throttling/fault injection:

1. **Throttled `SandboxSnapshot` (`Publishing` create)**: Throttle registry blob upload (e.g., 10s delay); trigger Full and RootfsOnly snapshots; as soon as `Publishing` with `local_consumable=true` is observed, create Sandboxes via `CreateSandbox` and `CreateRootfsSandbox`; assert they land on the producing Fastlet, boot/restore cleanly while push is still in flight, and fail deterministically with `ResourceExhausted` (zero drift) when the producing Fastlet is filled to capacity.
2. **Throttled `PauseSandbox` → immediate `ResumeSandbox`**: Trigger pause with throttled registry; verify source VM is terminated and Fastlet slot/resource capacity is reclaimed as soon as `RuntimePublishing` is reached; call `ResumeSandbox` while upload is still blocked; verify resume succeeds locally on the same Fastlet and cancels the superseded background push; verify hard-affinity pre-check rejects cleanly when the producing Fastlet is saturated.
3. **Completed artifact soft affinity and post-`Succeeded` affinity release**: After `Succeeded` / `Paused`, verify creates/resumes prefer the producing Fastlet (local cache hit) when capacity exists and seamlessly fall back to a second Fastlet (remote pull) when the producing Fastlet is cordoned/full; verify a Sandbox created during `Publishing` drops `sandbox.fast.io/placement-affinity` after `Succeeded` and recovers onto another Fastlet if its original Pod is replaced.
4. **Chain-snapshot fault tolerance**: Create Sandbox B from a `Publishing` Snapshot A, inject failure into Snapshot A's registry push so A terminates `Failed`, then pause or snapshot Sandbox B (releasing/deleting B under forced cache pressure) and create Sandbox C on a *different* Fastlet; verify inherited layer `D_A` remains pinned until B's upload finishes and Sandbox C boots cleanly because Sandbox B's push uploaded `D_A` from local `oci/blobs`.
5. **Graceful Fastlet drain under throttled registry and forced cache pressure**: After `CreateSandboxSnapshot` or `PauseSandbox` returns local consumable success, force blob/manifest cache trim pressure and drain the Fastlet (`SetDraining`) before upload completes; verify new snapshot/pause requests are rejected while Create/Resume using the original response still succeeds locally, required pinned paths survive GC through control-plane acknowledgment (`Succeeded`/`Paused`) or superseding Resume, pins become reclaimable once the last consumer releases them, and a drain timeout preserves staging and pins for recovery.
6. **Unexpected Fastlet restart under throttled registry and forced cache pressure**: After local consumable return, kill and restart the Fastlet process in the same Pod before upload completes, force cache trimming on startup, and issue Create/Resume using the original response; verify `RecoverRuntimeResources` reconstructs the live task from `.publish-task.json`, preserves pins through GC, resumes upload to `Succeeded`/`Paused`, serves local Create/Resume cleanly, and allows reclamation once acknowledged and all consumers release their references.
7. **Performance measurement boundary**: Measure `PauseSandbox → capacity released` and `CreateSandboxSnapshot → first consumable create` wall-clock latency on an XFS-backed Firecracker 1.17.0 node with a 512 MiB dirty upper + 1 GiB guest RAM against a rate-limited registry (e.g., 50 MB/s), comparing baseline (`Succeeded`/`Paused` wait) versus `Publishing` local consumption.
8. **Native/S3 parity (`Publishing` consumption)**: With the Firecracker driver backed by the native S3 artifact store (runtime-agent configured, `FAST_SANDBOX_OCI_ENABLED=false`) against a rate-limited S3 endpoint, trigger `PauseSandbox` and Full/RootfsOnly `CreateSandboxSnapshot`; verify each returns at the consumable point with `LocalConsumable=true`, the source VM and Fastlet admission capacity are released while the upload is in flight, a create/resume on the producing Fastlet succeeds from the node-local image cache during the upload window, a same-Pod Fastlet restart resumes the native upload from `.publish-task.json`, forced image-cache GC cannot evict the committed entry mid-upload, and deleting the source Pod while the checkpoint is still `Publishing` ends in `CheckpointPublishLost` (the accepted durability tradeoff of section 5).

## Rollout and rollback

### Staged rollout

Implementation and rollout proceed in three phases with **no extra feature flags**; all phases are enabled by default and naturally gated by the `publishingLocalConsume` Fastlet capability and per-task `LocalConsumable` field (Native/S3 pools without the new agent, older Fastlets, and degraded local pins transparently fall back to existing behavior):

1. **Phase 1 (Cache pre-commit + Placement affinity + `SandboxSnapshot` `Publishing` consumption)**:
   - Ship `ocitemplate` split, `fsb-vm` hardlink pinning, `placement.FastletAffinity`, and `RouteCache` `manifestRef` indexing. Phase 1 does not alter durability boundaries (the source VM keeps running and background upload always runs to `Succeeded`), and fails closed to `LocalConsumable=false` whenever local pinning cannot be established (`EXDEV`, cache budget exhaustion, or cross-registry streaming).
2. **Phase 2 (`Sandbox` `RuntimePublishing` for `PauseSandbox` / `ResumeSandbox`)**:
   - Ship `RuntimePublishing` CRD/proto fields, early VM release, push retry, and Resume pre-check + upload cancellation. Roll out the controller first, then roll out Fastlets pool by pool (only Fastlets advertising `publishingLocalConsume` and reporting `LocalConsumable=true` enter `RuntimePublishing`).
3. **Phase 3 (Native/S3 parity, section 5)**:
   - Ship the runtime-agent `PreparePublishImage`/upload split, the native pre-publish image-cache commit with `nlink` pinning, native `.publish-task.json` recovery, and the extended capability advertisement. Roll out Fastlets pool by pool: pools whose agent does not yet serve the prepare protocol keep `LocalConsumable=false` and existing semantics.
   - Ship the control-plane parity (native reference recognition in the affinity index and source resolution, and `LocalOnly` native resolution) with or after the Fastlet phase; the control-plane changes are inert until Fastlets advertise the capability and populate native `ManifestRef`s during `Publishing`. Native checkpoint Pod-loss semantics are unchanged.

### Signals to monitor

- Hard-affinity rejection rate broken down by reason (`AffinityFastletFull`, `AffinityFastletGone`, `AffinityFastletNotReady`, `LocalArtifactUnavailable`).
- Soft-affinity hit rate on `Succeeded` snapshots and `Paused` checkpoints.
- Fastlet local cache pressure: active `Publishing` task count, total pinned bytes in `oci/blobs` and `oci/manifest-cache`, and `LocalConsumable=false` degradation count due to cache budget exhaustion.
- Pause durability signals: `Publishing → Paused` upload duration, checkpoint push retry count, and `CheckpointPublishLost` failure count (target: 0 under normal node health).
- Superseded checkpoint push cancellations (`Publishing` resumed before push finished).
- Native/S3 parity: native `Publishing` upload duration and early-release lag, native `LocalConsumable=false` degradation count split by cause (prepare failure, cache-key collision, unpinnable commit), and the native `CheckpointPublishLost` count as the accepted tradeoff metric of section 5 (a sustained rate here is the signal that a future remote-probe extension is warranted).

### Rollback

- **Phase 1 rollback**:
  - Phase 1 introduces no persisted format breaks and keeps `ManifestRef` and `ArtifactDigest` identical before and after upload; rolling back simply downgrades the controller and/or Fastlet binaries (older versions ignore the additive `localConsumable` field, and already-created Sandboxes continue running unaffected via their own `.local-blobs` hardlinks).
- **Phase 2 downgrade**:
  - Before downgrading Phase 2 binaries, drain in-flight `RuntimePublishing` Sandboxes to `Paused` (or resume them), because an older controller does not reconcile `RuntimePublishing` and an older Fastlet does not retry detached checkpoint pushes. Any `RuntimePublishing` Sandbox whose source Fastlet already completed upload can be recovered by setting `status.runtime.state=Paused` once the manifest is verified in the registry, or via `resetRevision` if the upload was lost.
- **Phase 3 rollback**:
  - Phase 3 introduces no persisted format breaks: the `.publish-task.json` provider field is additive, committed native image-cache entries are ordinary content-addressed cache directories, and the `nlink` skip rule is inert to files an older binary never pins. Rolling back the Fastlet reverts `publishingLocalConsume` to the OCI-only advertisement, so new native tasks behave exactly as today. As with Phase 2, drain in-flight native `Publishing` tasks to a terminal state before downgrading; a record-backed native staging directory left behind by the newer binary is inert to the older recovery and is reclaimed by the orphan sweep once its drain window expires.

## Implementation status

- **OCI path (Phases 1 and 2): implemented** via #350 (`ocitemplate.PreparePublish`/`PushPrepared` split and `fsb-vm` hardlink pinning), #351 (protocol and runtime-contract additions), #352 (`placement` two-tier affinity and detached checkpoint support), #357 (FastPath snapshot local consumption and affinity scheduling), #355 (Fastlet local consumption, synchronous wait, and upload cancellation), #358 (synchronous `PauseSandbox`, `RuntimePublishing` lifecycle, and Publishing resume affinity), and #360 (local consumption, drain, and restart-recovery hardening).
- **Native/S3 path (Phase 3, section 5): scoped, not yet implemented.** This extension was added after the OCI phases shipped; implementation is tracked under #392 and will land as follow-up PRs linked to this proposal.

## Related links

- [Issue #392: firecracker(native/s3): PauseSandbox and CreateSandboxSnapshot block on full serial S3 upload](https://github.com/opensandbox-group/fast-sandbox/issues/392)
- [FSEP-0001: Rootfs-Only Snapshots on the OverlayBD Path](0001-rootfs-only-snapshots-overlaybd.md)
- [FSEP-0005: CPU and Memory Overrides for Rootfs-Only Sandbox Creation](0005-rootfs-only-create-overrides.md)
- [Pause, resume, and snapshot integration guide](../docs/guides/pause-resume-snapshot-integration.md)
- [OpenSandbox Server adaptation tracking issue](https://github.com/opensandbox-group/OpenSandbox/issues/3437)
