---
title: "Local Consumption and Affinity Scheduling for Publishing Snapshots and Checkpoints"
authors:
  - "@Pangjiping"
creation-date: 2026-12-07
last-updated: 2026-12-07
status: draft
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

- Native/S3 artifact-store `Publishing` consumption. Native/S3 drivers continue to report `LocalConsumable=false` and preserve existing `Succeeded`/`Paused`-only consumption semantics; native parity can be added independently later.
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
    P->>C: Hardlink new zfile blobs into oci/blobs/sha256 (Nlink >= 2)
    P->>C: Write manifests/config into oci/manifest-cache + hardlink into .cache-pins (Nlink >= 2)
    D->>F: 4. OnPublishing(ManifestRef, ArtifactDigest, LocalConsumable=true)
    Note over F: Artifact is now consumable on this Fastlet via hard affinity
    D->>R: 5. ocitemplate.PushPrepared (upload new blobs + immutable manifests)
    D->>D: 6. Remove staging directory (unpins hardlinks, Nlink returns to 1)
    D->>F: 7. Return SnapshotResult (same ManifestRef + ArtifactDigest)
```

Key implementation details:

- **`ocitemplate.PreparePublish` and `ocitemplate.PushPrepared`** (`internal/ocitemplate/registry.go`, `internal/ocitemplate/rootfs_metadata.go`): `PreparePublish` validates `manifest/index.json`, applies the final pair or RootfsOnly annotations (`AnnotationTemplateID`, `AnnotationSandboxUID`/`Namespace`/`CheckpointID`, or `annotationRootfsID`), verifies local blob digests/sizes, and returns a `PreparedPublish` carrying the exact `PublishedCheckpoint{Reference, Metadata, Manifests}` and final `ArtifactDigest`. `PushPrepared` uploads the blobs and pushes the pre-marshaled manifests and tags without re-encoding them, guaranteeing identical digests before and after upload.
- **Zero-copy blob pinning** (`cmd/fsb-vm/cache_checkpoint.go`, `cmd/fsb-vm/blob_cache.go`): Extend `cache-checkpoint` with `--pin-dir <staging>/.cache-pins` (link mode instead of `os.Rename`). New layer blobs are hardlinked (`os.Link`) from `<staging>/artifacts/snapshot_<id>/blobs/sha256/<digest>` into `<StateRoot>/oci/blobs/sha256/<digest>`. Because `<staging>` holds a second link (`Nlink >= 2`), `trimBlobCache` automatically skips eviction for the entire upload duration with zero extra disk usage. When `<staging>` is removed after upload completes (or after a checkpoint upload is canceled), `Nlink` drops back to `1` (unless referenced by an active Sandbox's `.local-blobs` hardlink) and the blob re-enters normal LRU reclamation.
- **Manifest cache pinning** (`cmd/fsb-vm/manifest_cache.go`): `cache-checkpoint --pin-dir` writes the immutable manifest JSONs, `.template` pair envelope (for Full/Checkpoint pairs), and RootfsOnly image config blob into `oci/manifest-cache` and hardlinks each file into `<staging>/.cache-pins/manifests/`. `trimManifestCache` adds the same `stat.Nlink > 1` skip rule as `trimBlobCache`, guaranteeing that an unpublished manifest cannot be evicted by LRU pressure before its remote push lands.
- **Deterministic local-only verification flag**: `fsb-vm create` adds an optional `--local-manifest-only` flag, passed by Fastlet only when `CreateSandboxRequest` carries `LocalOnly: true` (hard-affinity `Publishing` consumption). When enabled, a miss on the top-level manifest, pair `.template`, RootfsOnly config, or newly required top layer fails immediately with a distinct local-artifact-missing error instead of falling through to a confusing registry 404.
- **Cross-repository publication boundary (`FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY`)**: When source and destination share a repository (the default), all inherited parent layers already exist in that repository, so pinning only the newly created layer(s) is sufficient for local consumption. When publishing across repositories within the same registry, `PreparePublish` performs metadata-only cross-repository `Mount` calls for inherited parent blobs before reporting `LocalConsumable=true`. If inherited parent layers require cross-registry streaming and are absent from local `oci/blobs`, the driver sets `LocalConsumable=false` so the artifact stays non-consumable until `PushPrepared` finishes.
- **Chain-snapshot closure (`pushLocalBlob` fallback)**: Suppose Sandbox B is created from Snapshot A while Snapshot A is in `Publishing`, so Sandbox B's rootfs lowers include Snapshot A's new layer digest `D_A`. If Snapshot A's background upload subsequently fails, `D_A` is absent from the remote registry even though Sandbox B holds `D_A` locally in `.local-blobs/<D_A>` (hardlinked to `oci/blobs/sha256/<D_A>`). If Sandbox B later takes a snapshot or pauses, `pushLocalBlob` (`internal/ocitemplate/registry.go`) checks `oci/blobs/sha256/<digest>` (verifying sha256 and size) whenever a remote inherited layer is missing from the destination repository and pushes it directly from local storage, preventing broken chains.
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
  - **Timeout, replay, and degraded paths**: Client timeout or disconnect never cancels an in-flight capture/pack worker; replaying `CreateSandboxSnapshot` with the same `request_id` hits `EXISTING` and resumes waiting on the same task. When `LocalConsumable=false` (Native/S3, older Fastlet, or local pin degradation), Fastlet/FastPath waits until `Succeeded` before returning success, preserving the invariant that a successful `CreateSandboxSnapshot` return is always immediately consumable. Deterministic capture/pack failures return an error synchronously and mark the object `Failed`.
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
  - On pre-release deterministic rejection (e.g., `SnapshotUnsupported`, `InsufficientStorage`), FastPath rolls `spec.state` back to `Running` via generation-fenced CAS and returns the explicit error. If FastPath crashes or the caller's deadline expires mid-flight, releasing `BeginFastPathPause` lets `SandboxReconciler` finish convergence seamlessly, and replaying `PauseSandbox` reuses the same `checkpointID`.
- **Background push resilience and cancellation**:
  - **In-place push retries for checkpoints**: Because the source VM has already been released, transient OCI upload errors (network blips, registry 5xx, rate limits) during `Publishing` must **not** discard `<staging>` or fail the checkpoint immediately. The Firecracker driver retries `PushPrepared` with bounded exponential backoff while keeping the local cache pinned and consumable until either upload succeeds or the task deadline (`snapshotWorkerTimeout`) expires.
  - **Best-effort upload cancellation after Resume**: Checkpoints are one-shot and private to the Sandbox. Once a `Publishing` checkpoint is resumed and the Sandbox reaches `RuntimeReady`, `SandboxReconciler` clears `status.runtime.checkpoint` and calls `DeleteCheckpoint` with `CancelPublishing: true`. Fastlet cancels only the background upload context of a `Publishing`-phase `SnapshotKindCheckpoint` task (never `Creating`, and never `SnapshotKindTemplate`), immediately releasing staging space and upload bandwidth while the resumed VM continues using its own `.local-blobs` hardlinks.
- **Durability tradeoff (explicit)**: Releasing the source VM at `Publishing` means that during the `Publishing → Paused` upload window, the only complete copy of the newly captured state resides on the producing Fastlet node's local disk. If that Fastlet Pod is permanently terminated or replaced (Pod deleted or `PodUID` changed) before `PublishState` reaches `Published`, the checkpoint cannot be recovered from another node; the controller transitions the Sandbox to `RuntimeFailed` with reason `CheckpointPublishLost` rather than silently cold-booting a blank Sandbox. Operators/clients that require remote durability before treating a pause as cold-storage-safe continue to wait for `RuntimePaused` (`Suspended=True`, `Reason=CheckpointPublished`).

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
| Target Fastlet `!PodReady`, `!RuntimeReady`, `!InfraReady`, `Draining`, or stale heartbeat | `AffinityFastletNotReady` | `Unavailable` | Yes |
| Target Fastlet fails runtime/resource/infra/fastlet revision or capability check | `AffinityFastletIncompatible` | `FailedPrecondition` | No |
| Target Fastlet slot full, CPU/memory budget exhausted, node blocked, `RejectedUntil`, or `ReserveLocal` conflict | `AffinityFastletFull` | `ResourceExhausted` | Yes (or wait for `Succeeded`) |
| Target Fastlet `CreateSandbox` returns `ErrorLocalArtifactUnavailable` | `LocalArtifactUnavailable` | `FailedPrecondition` | No while `Publishing` |

   - **No candidate switching or drift**: On `CreateSandbox` / `CreateRootfsSandbox`, a pre-selection `AffinityRejectionError` fails immediately **before creating any Sandbox CRD**. If pre-selection succeeds and the CRD is created, `provisionRuntime` (`internal/controlplane/fastpath/server.go`) receives a 1-element candidate list, disables candidate replenishment (`hasBudget` loop), and never switches to another Fastlet on rejection. To prevent the reconciler from drifting an accepted hard-affinity Sandbox, the hard-affinity constraint is persisted in an annotation (`sandbox.fast.io/placement-affinity`) for `Publishing` creates (and read from `status.runtime.checkpoint` for `Publishing` resumes), and `Orchestrator.ReassignDeclarativeAfterRejection` refuses to move a hard-affinity Sandbox to a different Fastlet.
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
     - If the producing Fastlet Pod is confirmed permanently deleted or replaced (`PodUID` mismatch) while `Checkpoint.PublishState == Publishing`, stop retrying and mark `RuntimeFailed` (`CheckpointPublishLost`) so the caller is notified deterministically.

### 4. Fastlet resource guardrails and recovery

- **Bounded pinned budget**: Add Fastlet-configurable guardrails `maxConcurrentPublishingTasks` and `maxPublishingPinnedBytes` so concurrent `Publishing` uploads cannot starve `oci/blobs` or `StateRoot` disk space. Exceeding the budget rejects new snapshot/pause tasks before pausing the VM (`ErrInsufficientStorage` / retryable), or degrades `LocalConsumable` to `false` on template snapshots when local blob cache budget is saturated.
- **Restart recovery (`RecoverRuntimeResources`)**: On Fastlet startup, reclaim orphaned `<staging>` directories (which drops stale `.cache-pins` hardlinks in both `oci/blobs` and `oci/manifest-cache`) once any active pack ublk mounts are cleaned up via `cleanup-pack`.

## Compatibility

- **APIs and CRDs (wire-compatible, synchronous return contract)**:
  - `Sandbox`: adds enum value `RuntimePublishing` (`"Publishing"`), optional `CheckpointStatus.PublishState`, and optional trigger-fence fields on `CheckpointStatus`. Existing `Paused` Sandboxes with empty `PublishState` default to `Published`.
  - `SandboxSnapshot`: adds optional `SandboxSnapshotStatus.LocalConsumable`. Existing `SandboxSnapshot` objects with `LocalConsumable == false` behave identically to today.
  - `api/proto/v2/fastpath.proto`: adds `RUNTIME_STATE_PUBLISHING`, `CheckpointPublishState`, `CheckpointInfo.publish_state`, and `SandboxSnapshotInfo.local_consumable`. `CreateSandboxRequest` and `CreateRootfsSandboxRequest` wire schemas are **unchanged**.
  - **Synchronous completion contract**: `CreateSandboxSnapshot` and `PauseSandbox` transition from asynchronous admission-only returns to synchronously waiting until the artifact/checkpoint reaches the consumable point (`Publishing && LocalConsumable`, or `Succeeded`/`Paused` when local consumption is unavailable). Callers should align RPC deadlines with `CreateSandbox` (e.g., 2 minutes). Existing callers that still poll `GetSandboxSnapshot`/`GetSandbox` or use shorter timeouts remain safe because timeouts never cancel in-flight Fastlet tasks and replays are idempotent.
  - SDKs (`pkg/sandboxclient`, `sdk/python`) regenerate protobuf stubs only.
- **Rolling upgrade and mixed-version compatibility**:
  - **Old Fastlet + New Control Plane**: Old Fastlets do not advertise `publishingLocalConsume` and do not populate `ManifestRef` or `LocalConsumable=true` during `Publishing`. Control plane sees `LocalConsumable == false` and automatically falls back to existing behavior (Pause waits for `Succeeded` before releasing the VM; Snapshots are consumable only at `Succeeded`).
  - **New Fastlet + Old Control Plane**: Old Control Plane ignores unknown JSON fields (`localConsumable`) and keeps waiting for `SnapshotPhaseSucceeded` before releasing paused VMs or allowing snapshot creates. Safe in both upgrade directions.
  - **Native/S3 pools**: Unaffected (`LocalConsumable` remains `false`).
  - **Existing snapshots and checkpoints**: Fully readable and resumable without migration; `Succeeded` OCI snapshots gain `AffinityPreferred` automatically when their `status.triggered` matches a live Fastlet.

## Test plan

### Unit tests

- **`internal/ocitemplate`**: Verify `PreparePublish` + `PushPrepared` produces byte-identical manifests and digests compared to `PushForCache` for both Full pairs and single-image RootfsOnly images; verify `pushLocalBlob` falls back to local `oci/blobs` when an inherited parent layer is missing remotely (chain-snapshot closure).
- **`cmd/fsb-vm`**: Verify `cache-checkpoint --pin-dir` hardlinks blobs (`Nlink == 2`, same inode) and manifests; verify both `trimBlobCache` and `trimManifestCache` skip `Nlink > 1` entries under eviction pressure and reclaim them once `--pin-dir` is removed; verify `create --local-manifest-only` succeeds with zero registry calls when pinned and returns a deterministic local-miss error when absent.
- **`internal/controlplane/placement` & `orchestrator`**: Verify `AffinityRequired` returns exact `AffinityRejectionError` reasons (`AffinityFastletGone`, `AffinityFastletNotReady`, `AffinityFastletIncompatible`, `AffinityFastletFull`) and never returns another Fastlet; verify `AffinityPreferred` selects the matching `(FastletName, PodUID)` even when the pool has >Top-K (e.g., 20) Fastlets and falls back cleanly when the preferred Fastlet is full or replaced.
- **`internal/controlplane/fastpath` & `reconciler`**:
  - `CreateSandbox` `(namespace, status.manifestRef)` index lookup: `Publishing + LocalConsumable` → `Required`, `Succeeded` → `Preferred`, `Succeeded` wins over `Publishing` on same digest, cross-namespace isolation, and hard-affinity pre-selection failure creates no Sandbox CRD.
  - `CreateRootfsSandbox` allows `Publishing + LocalConsumable` with `Required` affinity and rejects `Publishing` when `LocalConsumable=false` or `DeletionTimestamp != nil`.
  - `PauseSandbox` / `SandboxReconciler`: `Pausing → Publishing` persists checkpoint and releases source VM + assignment immediately; detached `ObserveCheckpoint` transitions `Publishing → Paused`; transient Push error retries without dropping local pin; permanent source Fastlet Pod loss marks `Failed (CheckpointPublishLost)`.
  - `ResumeSandbox` during `Publishing`: FastPath pre-check rejects when target Fastlet is full/gone without mutating `spec.state`; execution-time full/unavailable race keeps `RuntimeResuming` with retryable `AffinityFastletFull` / `AffinityFastletUnavailable` without drifting; background push completion promotes to `Published` and unblocks cross-host resume; successful resume cancels the superseded checkpoint push.

### Integration and Linux/KVM E2E tests

Run on a Linux host with KVM, TUN, XFS reflink, `overlaybd-ublkd`, and a local OCI registry supporting artificial upload throttling/fault injection:

1. **Throttled `SandboxSnapshot` (`Publishing` create)**: Throttle registry blob upload (e.g., 10s delay); trigger Full and RootfsOnly snapshots; as soon as `Publishing` with `local_consumable=true` is observed, create Sandboxes via `CreateSandbox` and `CreateRootfsSandbox`; assert they land on the producing Fastlet, boot/restore cleanly while push is still in flight, and fail deterministically with `ResourceExhausted` (zero drift) when the producing Fastlet is filled to capacity.
2. **Throttled `PauseSandbox` → immediate `ResumeSandbox`**: Trigger pause with throttled registry; verify source VM is terminated and Fastlet slot/resource capacity is reclaimed as soon as `RuntimePublishing` is reached; call `ResumeSandbox` while upload is still blocked; verify resume succeeds locally on the same Fastlet and cancels the superseded background push; verify hard-affinity pre-check rejects cleanly when the producing Fastlet is saturated.
3. **Completed artifact soft affinity**: After `Succeeded` / `Paused`, verify creates/resumes prefer the producing Fastlet (local cache hit) when capacity exists and seamlessly fall back to a second Fastlet (remote pull) when the producing Fastlet is cordoned/full.
4. **Chain-snapshot fault tolerance**: Create Sandbox B from a `Publishing` Snapshot A, inject failure into Snapshot A's registry push so A terminates `Failed`, then snapshot Sandbox B and create Sandbox C on a *different* Fastlet; verify Sandbox C boots cleanly because Sandbox B's push uploaded missing layer `D_A` from local `oci/blobs`.
5. **Performance measurement boundary**: Measure `PauseSandbox → capacity released` and `CreateSandboxSnapshot → first consumable create` wall-clock latency on an XFS-backed Firecracker 1.17.0 node with a 512 MiB dirty upper + 1 GiB guest RAM against a rate-limited registry (e.g., 50 MB/s), comparing baseline (`Succeeded`/`Paused` wait) versus `Publishing` local consumption.

## Rollout and rollback

### Staged rollout

Implementation and rollout proceed in two phases with **no extra feature flags**; both phases are enabled by default on the OCI path and naturally gated by the `publishingLocalConsume` Fastlet capability and per-task `LocalConsumable` field (Native/S3 pools, older Fastlets, and degraded local pins transparently fall back to existing behavior):

1. **Phase 1 (Cache pre-commit + Placement affinity + `SandboxSnapshot` `Publishing` consumption)**:
   - Ship `ocitemplate` split, `fsb-vm` hardlink pinning, `placement.FastletAffinity`, and `RouteCache` `manifestRef` indexing. Phase 1 does not alter durability boundaries (the source VM keeps running and background upload always runs to `Succeeded`), and fails closed to `LocalConsumable=false` whenever local pinning cannot be established (`EXDEV`, cache budget exhaustion, or cross-registry streaming).
2. **Phase 2 (`Sandbox` `RuntimePublishing` for `PauseSandbox` / `ResumeSandbox`)**:
   - Ship `RuntimePublishing` CRD/proto fields, early VM release, push retry, and Resume pre-check + upload cancellation. Roll out the controller first, then roll out Fastlets pool by pool (only Fastlets advertising `publishingLocalConsume` and reporting `LocalConsumable=true` enter `RuntimePublishing`).

### Signals to monitor

- Hard-affinity rejection rate broken down by reason (`AffinityFastletFull`, `AffinityFastletGone`, `AffinityFastletNotReady`, `LocalArtifactUnavailable`).
- Soft-affinity hit rate on `Succeeded` snapshots and `Paused` checkpoints.
- Fastlet local cache pressure: active `Publishing` task count, total pinned bytes in `oci/blobs` and `oci/manifest-cache`, and `LocalConsumable=false` degradation count due to cache budget exhaustion.
- Pause durability signals: `Publishing → Paused` upload duration, checkpoint push retry count, and `CheckpointPublishLost` failure count (target: 0 under normal node health).
- Superseded checkpoint push cancellations (`Publishing` resumed before push finished).

### Rollback

- **Phase 1 rollback**:
  - Phase 1 introduces no persisted format breaks and keeps `ManifestRef` and `ArtifactDigest` identical before and after upload; rolling back simply downgrades the controller and/or Fastlet binaries (older versions ignore the additive `localConsumable` field, and already-created Sandboxes continue running unaffected via their own `.local-blobs` hardlinks).
- **Phase 2 downgrade**:
  - Before downgrading Phase 2 binaries, drain in-flight `RuntimePublishing` Sandboxes to `Paused` (or resume them), because an older controller does not reconcile `RuntimePublishing` and an older Fastlet does not retry detached checkpoint pushes. Any `RuntimePublishing` Sandbox whose source Fastlet already completed upload can be recovered by setting `status.runtime.state=Paused` once the manifest is verified in the registry, or via `resetRevision` if the upload was lost.

## Related links

- [FSEP-0001: Rootfs-Only Snapshots on the OverlayBD Path](0001-rootfs-only-snapshots-overlaybd.md)
- [FSEP-0005: CPU and Memory Overrides for Rootfs-Only Sandbox Creation](0005-rootfs-only-create-overrides.md)
- [Pause, resume, and snapshot integration guide](../docs/guides/pause-resume-snapshot-integration.md)
