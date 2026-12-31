# Pause, resume, and snapshot integration

This guide is for platform integrators: an API server or control plane built
on top of Fast Sandbox that exposes lifecycle operations to end users. It
explains how to drive **pause/resume** (checkpoint a running Sandbox, release
its capacity, and restore it later, possibly on another host) and
**snapshots** (publish a live Sandbox as a bootable image) through the two
supported integration surfaces:

- the **FastPath v2 gRPC API** — one fenced, idempotent call per operation,
  completion observed via `GetSandbox` / `GetSandboxSnapshot`; or
- the **Kubernetes API server** — the same semantics expressed as Sandbox
  `spec.state` writes plus `SandboxSnapshot` objects, observed through status
  watches.

The protobuf contract is
[`api/proto/v2/fastpath.proto`](../../api/proto/v2/fastpath.proto). Nothing
below requires `fastctl`; the CLI is a thin client over the same gRPC API.

## Choose the primitive

| | Pause / Resume | Snapshot |
| --- | --- | --- |
| Purpose | Free Fastlet capacity while keeping the instance resumable | Capture a reusable, bootable image |
| Durable record | `spec.state` + `status.runtime.checkpoint` on the Sandbox CR | Artifact store under a global `templateName`, plus a SandboxSnapshot CR |
| Restore target | The same Sandbox identity, on any eligible Fastlet (cross-host) | Any new `CreateSandbox(image=<templateName>)` |
| Consumption | One-shot: a completed resume clears the checkpoint | Repeatable: the published image boots indefinitely |
| Guest state captured | Full memory + disk | Full memory + disk, plus the source Sandbox's recorded action bindings |
| Visible interruption | None while `Paused` (the runtime is gone); resume boots from the checkpoint | Sub-second pause during the dump window (`Creating` phase) |

Both write artifacts to the configured artifact store. A pause checkpoint is
private to one Sandbox and is consumed by resume; a snapshot publishes an
index under `templateName` that any create can address, like a golden image.

Both capabilities are implemented by the Firecracker runtime. Gate the
feature to Firecracker pools at your integration layer; other runtimes reject
the task (`UNIMPLEMENTED` on the snapshot trigger, a `SnapshotUnsupported`
`Ready` condition reason for pause).

## Prerequisites

- The target Sandbox is `Ready` on a Firecracker pool.
- The artifact store is configured (the `fast-sandbox-artifact-store`
  ConfigMap).
- The node runtime-agent has a **write credential** for the store (a
  `writeSecretRef` on the registry rule). Without it, snapshots and pause
  fail at publish with a Forbidden-family error. Your platform operator
  provides this; the integration environment wires it automatically for
  `verify-snapshot` / `verify-pause`.

## Surface one: FastPath gRPC (recommended)

### Pause

`PauseSandbox` persists `spec.state=Paused` and synchronously waits until the checkpoint reaches its consumable point, releases the source Firecracker VM, ublk device, and durable assignment, and returns the finalized `SandboxInfo` with `checkpoint` populated. On both OverlayBD (OCI) and Native/S3 pools (when the runtime-agent supports pre-publish preparation), `PauseSandbox` returns as soon as local pinning finishes (`RUNTIME_STATE_PUBLISHING`, `checkpoint.publish_state=CHECKPOINT_PUBLISH_STATE_PUBLISHING`) while remote upload continues in the background; on older Fastlets/runtime-agents or degraded tasks (`local_consumable=false`), it waits until remote upload finishes (`RUNTIME_STATE_PAUSED`, `CHECKPOINT_PUBLISH_STATE_PUBLISHED`). Because `PUBLISHING` is locally pinned on the producing Fastlet and not yet remote-durable, operators must wait for `PAUSED` (`Suspended=True`, `CheckpointPublished`) before relying on cold-storage durability or retiring/draining the producing Fastlet Pod (permanent Pod loss before upload completion fails the Sandbox with `CheckpointPublishLost`). Align the RPC deadline with `CreateSandbox` (for example, 2 minutes). Client timeouts or disconnects never cancel an in-flight capture task: the controller finishes convergence asynchronously and replaying `PauseSandbox` is idempotent.

```proto
PauseSandbox(
  request_id          = "pause-2026-09-14-01",   // optional; validated, tracing
  sandbox             = { namespaced_name = { namespace: "default", name: "my-sandbox" },
                          expected_uid      = "<uid-from-create>" },
  expected_generation = 7,                       // optional CAS fence
  optimize            = true                     // optional; default false, single-use best-effort reclaim
)
```

Request fields:

| Field | Required | Meaning |
| --- | --- | --- |
| `request_id` | No | Idempotency/tracing key. Pause is a desired state, so replaying an effective pause (including when already `PUBLISHING` or `PAUSED`) is idempotent and returns the current state. |
| `sandbox.namespaced_name` | Yes | Target Sandbox. An omitted namespace resolves to the server default. |
| `sandbox.expected_uid` | Recommended | Rejects with `Aborted` if the Sandbox was deleted and recreated under the same name. Always send it if you hold the UID from create. |
| `expected_generation` | Optional | CAS against concurrent spec updates; `Aborted` on mismatch. |
| `optimize` | Optional | Default `false`. Requests single-use, best-effort pre-pause reclamation of clean guest page cache and reclaimable slabs for Full Firecracker checkpoints (also exposed as `fastctl pause --optimize` and Python SDK `optimize=True`). Cleared automatically on resume, rollback, reset, or expiration; ignored without error on unsupported templates, VMs without free-page reporting, or non-Full snapshot paths. |

Opt-in pause optimization trades a bounded pre-pause reclaim window (up to ~3s on stock guest kernels when significant clean cache is present; near-zero when cache is small) and cold reads after resume for smaller memory checkpoints and faster immediate resume on cache-heavy workloads. See [Firecracker memory reclamation](memory-reclamation.md#opt-in-pre-pause-memory-reclamation) for prerequisites, Diff-snapshot behavior, and metrics.

Rejection codes:

| Code | Condition |
| --- | --- |
| `InvalidArgument` | Missing reference, malformed `request_id` |
| `NotFound` | Sandbox does not exist (or the assigned Fastlet no longer manages the runtime) |
| `FailedPrecondition` | Sandbox is being deleted, its runtime is not `Ready` (confirmed against the live assigned Fastlet when CR status lags), or another snapshot is currently dumping the Sandbox |
| `Unimplemented` | The pool's runtime does not support checkpoints (pre-release rejection rolls `spec.state` back to `Running`) |
| `ResourceExhausted` | Insufficient local storage or pinned-cache budget on the producing Fastlet before release (rolls `spec.state` back to `Running`) |
| `Aborted` | `expected_uid`, `expected_generation`, or deterministic Fastlet fence mismatch (pre-release conflict rolls `spec.state` back to `Running`) |
| `DeadlineExceeded` / `Canceled` | Caller context expired before reaching the consumable point; `spec.state=Paused` stays persisted so the controller finishes convergence |

### Observe the pause converging

Because `PauseSandbox` returns at the consumable point, callers can invoke `ResumeSandbox` immediately upon a `PUBLISHING` or `PAUSED` return without polling `GetSandbox`. Callers that require remote durability (cold-storage safety) can continue polling `GetSandbox` (or watching the Sandbox status) until `PAUSED`:

```text
runtime_state: READY ──► PAUSING ──► PUBLISHING ──► PAUSED
                            │             │
    runtime keeps serving ──┘             └── runtime + assignment released;
    (local pin or remote store first)         background upload converges to PAUSED
```

- `PAUSING`: the local dump/pack (and, on non-local paths, upload) is running. The runtime keeps serving until the checkpoint is persisted; not resumable yet.
- `PUBLISHING`: local cache hardlink pinning succeeded (on either OCI or Native/S3), `checkpoint` is populated with `publish_state=CHECKPOINT_PUBLISH_STATE_PUBLISHING`, and the source runtime and assignment are already released (zero Fastlet compute capacity occupied). Resuming is immediately allowed via hard affinity to the producing Fastlet while the background remote upload continues. The `Ready` condition is `False` with reason `Publishing` and `Suspended` is `False` with reason `CheckpointLocalPublishing`. Do not treat `PUBLISHING` as remote-durable: wait for `PAUSED` before draining or retiring the producing Fastlet Pod.
- `PAUSED`: the checkpoint is remote-durable (`publish_state=CHECKPOINT_PUBLISH_STATE_PUBLISHED`), the runtime and its durable assignment are released, and no Fastlet capacity is occupied. The aggregate `Ready` condition is `False` with reason `Suspended`, and the `Suspended` condition is `True` with reason `CheckpointPublished`.
- `checkpoint` is authoritative only while the runtime state is `PAUSING`, `PUBLISHING`, `PAUSED`, or `RESUMING` (`CheckpointInfo`: `checkpoint_id`, `manifest_ref`, `artifact_digest`, `size_bytes`, `paused_unix_seconds`, `fastlet_name`, `publish_state`).

A `PUBLISHING` or `PAUSED` Sandbox has no placement, so `GetSandbox` serves the durable CRD projection instead of a live Fastlet inspection — the read never fails because the runtime is gone.

Failure behavior: before the runtime is released (`PAUSING`), the runtime keeps serving through every pause failure (the dump resumes the VM on each failure path). Pre-release deterministic rejections roll `spec.state` back to `Running` via generation-fenced CAS without extending `expireTime`; capture failures and asynchronous controller retries exceeding `--pause-timeout` (default `5m`) roll `spec.state` back to `Running`, advance `status.runtime.pauseAttempt`, thaw the VM, and apply a one-shot `--pause-rollback-grace` window (default `2m`) when the original `expireTime` has already passed or falls within the grace window. After a `PauseFailed` rollback, inspect the Sandbox's current `expires_at_unix_seconds` and call `UpdateSandbox` (`Renew`) to extend the runtime or retry `PauseSandbox`; consecutive pause failures do not re-extend grace until an explicit renewal or a successful resume. After the runtime is released into `PUBLISHING`, the producing Fastlet retries transient remote upload errors in place with bounded backoff; if the producing Fastlet Pod is permanently deleted or replaced (or the upload task fails terminally) before reaching `PAUSED`, the controller transitions the Sandbox to `Failed` with reason `CheckpointPublishLost` instead of silently cold-booting a blank Sandbox.

While paused or publishing, remember for your user-facing model:

- runtime `expireTime` is suspended once Pause is accepted; paused retention (`spec.pausedRetention`, defaulted at creation from `--default-paused-retention`, default `2160h` / 90 days) starts at pause acceptance and resets on every new pause (`status.runtime.pausedExpireTime`, `SandboxInfo.paused_expires_at_unix_seconds`); callers can update `paused_retention` via `UpdateSandbox` (or direct CRD patch) while running or once the checkpoint is committed (`PUBLISHING`/`PAUSED`) and not yet expired, recomputing `pausedExpireTime` from pause acceptance (FastPath rejects updates during pre-release `PAUSING` and on expired/terminal Sandboxes with `FailedPrecondition`, and rejects shortening an active pause to an already-elapsed duration with `InvalidArgument`);
- `UpdateSandbox` rejects changing `expireTime` while `spec.state=Paused` (`FailedPrecondition`); supply the next runtime deadline on `ResumeSandbox` instead;
- `CreateSandboxSnapshot` on this Sandbox is rejected (it requires a running runtime);
- reset (`resetRevision`) and paused-retention expiry drop the checkpoint lineage (configure `--max-paused-retention` strictly below artifact-store S3/OCI GC TTL);
- deletion removes the checkpoint together with the object.

### Resume

`ResumeSandbox` accepts both `RUNTIME_STATE_PUBLISHING` and `RUNTIME_STATE_PAUSED`, validates candidate placement synchronously before mutating `spec.state`, atomically commits `spec.state=Running` together with the new durable assignment, and invokes Fastlet restore directly with `READY` completion. On warm or local-cache hits (including same-node `Publishing` resumes), `ResumeSandbox` projects the `Ready` status (clearing `status.runtime.checkpoint` and best-effort canceling any superseded `Publishing` upload) and returns `RUNTIME_STATE_READY` immediately. On cold cross-host restores that must pull artifacts from the remote store, Fastlet parks the restore immediately and `ResumeSandbox` projects and returns `RUNTIME_STATE_RESUMING` without blocking on multi-GiB transfers, handing convergence off to the controller. If the RPC deadline expires or the caller disconnects after intent commit, `spec.state=Running` and the assignment remain persisted for idempotent controller convergence. Affinity depends on `checkpoint.publish_state`:

- **`CHECKPOINT_PUBLISH_STATE_PUBLISHING` (hard affinity / `Required`)**: the artifact exists only in the producing Fastlet's pinned local cache. `ResumeSandbox` selects only the producing `(fastlet_name, fastlet_pod_uid)` and stays fail-closed. If the target Fastlet is full, not ready, incompatible, or gone — or rejects admission before runtime side effects — `ResumeSandbox` rejects cleanly without leaving the Sandbox stuck in `RESUMING`.
- **`CHECKPOINT_PUBLISH_STATE_PUBLISHED` (soft affinity / `Preferred`)**: the artifact is remote-durable. Placement prefers the producing Fastlet before Top-K truncation for warm local cache hits and falls back across Top-K eligible Fastlets if a candidate rejects admission. If no eligible Fastlet has capacity (or every attempted candidate rejects before runtime side effects), `ResumeSandbox` returns `ResourceExhausted` and leaves the Sandbox cleanly in `PAUSED`.

```proto
ResumeSandbox(
  request_id             = "resume-2026-09-14-01",
  sandbox                = { namespaced_name = { namespace: "default", name: "my-sandbox" },
                             expected_uid    = "<uid>" },
  expected_generation    = 8,
  expected_checkpoint_id = "<checkpoint_id-from-PauseSandbox-or-GetSandbox>"
)
```

| Field | Required | Meaning |
| --- | --- | --- |
| `expected_checkpoint_id` | Recommended | Protects against a new pause after `PauseSandbox` or `GetSandbox`. A mismatch returns `Aborted`, including while the new pause is still capturing its checkpoint. |
| `expected_generation`, `expected_uid` | Optional | Same CAS fences as pause. |
| `expires_at_unix_seconds` | Optional | Exact future Unix timestamp (`> now`) committed atomically with `spec.state=Running`. Omission keeps unlimited Sandboxes unlimited and otherwise assigns `now + --default-resume-timeout` (default `30m`). Explicit `0` or past timestamps return `InvalidArgument`; replaying an accepted resume with the same `request_id` idempotently returns the original deadline. |

Rejection codes:

| Code | Condition |
| --- | --- |
| `InvalidArgument` | Missing reference, malformed `request_id`, or explicit `expires_at_unix_seconds <= now` |
| `ResourceExhausted` | No eligible Fastlet has capacity (`AffinityFastletFull` for `Publishing`, or pool full / all Top-K candidates rejected before side effects for `Published`); the Sandbox stays in `PUBLISHING`/`PAUSED` with `pausedExpireTime` unchanged. Retry later or wait for `PAUSED` to enable cross-host resume |
| `Unavailable` | `Publishing` producing Fastlet is not ready or has stale telemetry (`AffinityFastletNotReady`), or a transient/unknown-outcome Fastlet error occurred after intent commit (in which case the controller converges the persisted `Running` intent) |
| `FailedPrecondition` | Paused retention has expired, the Sandbox is `Failed` (including `CheckpointPublishLost`), `Stopped`, or `Stopping`, or is `Paused`/`Publishing` with **no** recorded checkpoint (use `resetRevision` to start a fresh instance), an explicit `expires_at_unix_seconds` was sent without a recorded checkpoint, the Sandbox is being deleted, a `Publishing` checkpoint's producing Fastlet is gone/replaced (`AffinityFastletGone`), incompatible (`AffinityFastletIncompatible`), or reports `LocalArtifactUnavailable`, or a terminal Sandbox Action failed |
| `Aborted` | Fence mismatches, including `expected_checkpoint_id`, `expected_generation`, or `expected_uid` |
| `DeadlineExceeded` / `Canceled` | Caller context expired before restore completed; if `spec.state=Running` and the assignment were already committed, the controller finishes convergence asynchronously |
| — | Replaying an accepted resume while the Sandbox is `Running` is idempotent. To cancel a pause before its checkpoint is recorded, omit `expected_checkpoint_id` and `expires_at_unix_seconds`. |

When `ResumeSandbox` returns `RUNTIME_STATE_READY`, the Sandbox is immediately ready to serve (skip polling). When it returns `RUNTIME_STATE_RESUMING` (for example, a cold cross-host restore pulling remote artifacts), observe completion via `GetSandbox`:

```text
runtime_state: PUBLISHING / PAUSED ──► RESUMING ──► READY
```

If a `Publishing` checkpoint hits a capacity or reachability race after `spec.state=Running` is committed, the controller never drifts to another Fastlet: the Sandbox remains in `RESUMING` with retryable `Ready=False` condition reasons (`AffinityFastletFull`, `AffinityFastletUnavailable`). On each retry tick, the controller opportunistically probes the producing Fastlet; if the background upload has reached `Succeeded`, it automatically promotes `checkpoint.publish_state` to `Published` and unlocks cross-host fallback. If the producing Fastlet Pod is permanently lost before the upload succeeds, the Sandbox transitions to `Failed` with reason `CheckpointPublishLost`.

Integration obligations when `READY` returns:

- The one-shot checkpoint is consumed: `checkpoint` is cleared. If the checkpoint was still `Publishing`, the controller also best-effort cancels the now-superseded background upload on the producing Fastlet. A second resume of the same paused period is impossible.
- The Sandbox may be on a different Fastlet (for `Published` resumes): the route generation advanced, so every previously resolved endpoint and route credential is stale. Drop cached `ResolveEndpoint` results taken before the pause and re-resolve.
- A local-cache restore on the producing Fastlet (including `Publishing` resumes) avoids remote pulls; the first cross-host restore on another node pulls the artifact set from the store (seconds to minutes for multi-GiB sets). Size the user-visible resume timeout accordingly.

### Snapshot

`CreateSandboxSnapshot` takes a live checkpoint of a Ready Sandbox and publishes it as a bootable image. On both OverlayBD (OCI) and Native/S3 paths it synchronously waits until the artifact reaches its consumable point (`Publishing` with `local_consumable=true`, or `Succeeded` when local consumption is unavailable) and persists the status before returning, so callers can pass the returned `manifest_ref` (for OCI), `template_name` (for Native/S3), or snapshot name (for `CreateRootfsSandbox`) immediately without polling `GetSandboxSnapshot`. Align the RPC deadline with `CreateSandbox` (for example, 2 minutes).

```proto
CreateSandboxSnapshot(
  request_id    = "ckpt-2026-09-14-01",   // required; becomes the CR name and idempotency key
  sandbox       = { namespaced_name = { namespace: "default", name: "my-sandbox" },
                    expected_uid    = "<uid>" },
  template_name = "my-app-v2",            // the image name this snapshot publishes
  metadata      = {"team": "search"}      // optional, becomes labels
)
```

| Field | Required | Meaning |
| --- | --- | --- |
| `request_id` | Yes | Idempotency key. Replaying with identical fields returns the current snapshot state; changing any field under the same ID is an `AlreadyExists` conflict. |
| `sandbox.expected_uid` | Recommended | Fills the CR fence; a recreated same-name Sandbox fails the snapshot. |
| `template_name` | Yes | Artifact-store index key. **Global across namespaces** and effectively permanent: after publishing, `CreateSandbox(image=template_name)` boots from this set. Pick it like an image tag. |
| `metadata` | No | Projected as labels on the SandboxSnapshot object. |

Rejection codes:

| Code | Condition |
| --- | --- |
| `InvalidArgument` | Missing/malformed `request_id`, `template_name`, or metadata |
| `FailedPrecondition` | The Sandbox runtime is not Ready; or the same Sandbox already has a snapshot in `Pending`/`Creating`; or the same `template_name` is held by any non-terminal snapshot cluster-wide |
| `AlreadyExists` | The `request_id` belongs to a different snapshot intent |
| `Unimplemented` | The pool's runtime does not support snapshots |
| `Aborted` | Deterministic fastlet rejections (stale assignment/generation); the snapshot object is marked `Failed` |

The concurrency fences are asymmetric: a previous snapshot of the same
Sandbox stops blocking once it reaches `Publishing` (the VM is already
resumed), while the template-name fence holds until the holder terminates.

### Observe the snapshot converging

Poll `GetSandboxSnapshot(request_id-as-name, expected_uid)` or watch the
SandboxSnapshot status:

| Phase | Meaning |
| --- | --- |
| `Pending` | Intent persisted, not yet admitted by a Fastlet |
| `Creating` | The pause window: VM paused, memory + disk dumped, VM resumed. The only user-visible interruption lives here |
| `Publishing` | Dump complete, VM already resumed; the artifact set is uploading |
| `Succeeded` | Terminal. `manifest_ref` / `artifact_digest` / `size_bytes` describe the published set |
| `Failed` | Terminal. `message` explains; retry with a **new** `request_id` (the object is one-shot) |

Rules to surface in your API:

- After `Failed`, issue a new snapshot with a new `request_id`; nothing the
  failed attempt produced is addressable.
- `DeleteSandboxSnapshot` removes the object (idempotent; `expected_uid`
  fenced). For OCI snapshots, its finalizer deletes both published image
  manifests before removing the CR; deletion failures are retried. Shared
  blobs are left to registry GC. Native + S3 keeps its existing out-of-band
  artifact lifecycle.

### Boot from the snapshot

Nothing snapshot-specific: the template name is just an image reference.

```proto
CreateSandbox(
  request_id = "sbx-from-ckpt-01",
  namespace  = "default",
  image      = "my-app-v2",
  pool_ref   = "firecracker-pool"
)
```

Fastpath resolves the image through the artifact store at create time and
re-applies the action bindings recorded in the snapshot manifest:

- bindings you pass explicitly on the create win per handler;
- recorded handlers the target Pool does not declare are dropped;
- resolution is best-effort — an unreachable store proceeds without recorded
  policy, so create availability never hinges on the object store.

## Surface two: Kubernetes API server

The gRPC operations above are compare-and-set spec writes plus status
observation; a declarative integration can express them directly.

**Pause** — patch the desired state and watch the status:

```bash
kubectl patch sandbox my-sandbox -n default --type=merge \
  -p '{"spec":{"state":"Paused"}}'

kubectl get sandbox my-sandbox -n default -w \
  -o jsonpath='{.status.runtime.state}{"\n"}'   # Ready → Pausing → Paused
```

**Resume** — flip the desired state back (fences are not available on this surface; use gRPC when you need `expected_checkpoint_id`). You may optionally supply a future `expireTime` in the same patch; omitting `expireTime` keeps unlimited Sandboxes unlimited and otherwise assigns `now + --default-resume-timeout`. Configure retention and pause flags identically across Controller and FastPath replicas:

```bash
kubectl patch sandbox my-sandbox -n default --type=merge \
  -p '{"spec":{"state":"Running","expireTime":"2026-12-30T00:00:00Z"}}'
```

**Snapshot** — create the object (name = idempotency key; spec is immutable by convention) and watch the phase:

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxSnapshot
metadata:
  name: ckpt-2026-09-14-01
  namespace: default
spec:
  sandboxRef:
    name: my-sandbox
    namespace: default
  templateName: my-app-v2
```

```bash
kubectl get sandboxsnapshot ckpt-2026-09-14-01 -w \
  -o jsonpath='{.status.phase}{"\n"}'
```

Status mapping between the surfaces:

| Concept | FastPath v2 | Sandbox CR / SandboxSnapshot CR |
| --- | --- | --- |
| Desired state | `SandboxInfo.state` (`RUNNING`/`PAUSED`) | `spec.state` (`Running`/`Paused`) |
| Runtime state | `runtime.state` (`PAUSING`/`PUBLISHING`/`PAUSED`/`RESUMING`) | `status.runtime.state` |
| Checkpoint | `SandboxInfo.checkpoint` (+ `publish_state`) | `status.runtime.checkpoint` (+ `publishState`, `pauseAttempt`) |
| Publishing condition | `ready=false`, `runtime.state=PUBLISHING`, `publish_state=PUBLISHING` | `Ready=False` reason `Publishing`; `Suspended=False` reason `CheckpointLocalPublishing` |
| Paused condition | `ready=false`, `runtime.state=PAUSED`, `publish_state=PUBLISHED` | `Ready=False` reason `Suspended`; `Suspended=True` reason `CheckpointPublished` |
| Snapshot lifecycle | `SnapshotPhase` (+ `local_consumable`) | `status.phase` (+ `localConsumable`, `Completed` condition) |

Declarative pause/resume has no request fencing: concurrent spec writers can
race. If your apiserver already serializes user intent, that is equivalent;
otherwise prefer the gRPC fences.

## State machines and status enums

Desired state (`spec.state`) flips between `Running` and `Paused`; the calls
and patches declare intent, the controller converges the observed states:

```text
runtime_state:  READY ──► PAUSING ──► PUBLISHING ──► PAUSED ──► RESUMING ──► READY
                  ▲           │            │                        ▲   (checkpoint cleared;
                  └───────────┘            └────────────────────────┘    Publishing push canceled)
        dump failures keep the runtime READY and serving; the controller
        retries with a new pauseAttempt epoch (~5 s cadence)
```

Observed runtime states and their meaning:

| State | Meaning |
| --- | --- |
| `Unknown` / `Pending` / `Creating` | No observation yet / runtime queued / runtime starting |
| `Ready` | Running and serving; the only state that accepts snapshots and enters the pause window |
| `Pausing` | Checkpoint capture or runtime release is in progress. Before the checkpoint is recorded, a resume without a checkpoint ID or deadline cancels the pause. |
| `Publishing` | Checkpoint locally pinned on the producing Fastlet, source runtime and assignment released (zero Fastlet compute capacity), background remote upload in progress (OCI or Native/S3). Resumable immediately via hard affinity to the producing Fastlet, but not yet remote-durable; `GetSandbox` serves the CRD projection |
| `Paused` | Checkpoint remote-durable in the store, runtime and assignment released, zero Fastlet capacity. Resumable on any eligible Fastlet (preferring the producing Fastlet); `GetSandbox` serves the CRD projection |
| `Resuming` | A runtime is materializing from the checkpoint; `data_plane=PENDING`, old routes are already invalid. For `Publishing` checkpoints, retryable obstructions surface `Ready=False` reasons `AffinityFastletFull` or `AffinityFastletUnavailable` without drifting |
| `Stopping` / `Stopped` / `Failed` / `Unavailable` | Delete/reset path, terminated (including `Failed` with reason `CheckpointPublishLost` if a `Publishing` checkpoint's producing Fastlet Pod is permanently lost before upload completes), or transiently unobservable |

The `Suspended` condition marks the pause lifecycle; it is `True` only for a remote-durable paused Sandbox (`Paused`, reason `CheckpointPublished`):

| Status | Reasons | Meaning |
| --- | --- | --- |
| `False` | `Resuming`, `CheckpointLocalPublishing`, `CheckpointPublished`, dump-phase codes | Pause window, local `Publishing` upload, or resume in progress |
| `False` | `PauseFailed`, `FastletUnavailable`, `PauseWaitingRuntime`, deterministic rejection codes (e.g. `SnapshotUnsupported`) | Pause blocked or rejected before release; the runtime stays `Ready` and serving |
| `False` | `CheckpointPublishLost` | Producing Fastlet Pod or upload was permanently lost during `Publishing` after runtime release; Sandbox is `Failed` (use `resetRevision` or delete) |
| `True` | `CheckpointPublished` | Remote-durable pause: no capacity occupied and checkpoint is safe in the artifact store |
| `False` | `Resumed` | Restored from the checkpoint |

Snapshot phases and fences:

```text
Pending ──► Creating ──► Publishing ──► Succeeded
    │           │             │
    └───────────┴─────────────┴──► Failed (terminal; retry with a new request_id)
```

The **sandbox fence** covers only `Pending`/`Creating`; a snapshot in
`Publishing` no longer blocks the next snapshot of the same Sandbox. The
**template-name fence** holds until the holder terminates. Terminal phases
are monotonic, and a wedged task (10 min unadmitted, 45 min unobservable) is
failed by the controller with its fences released.

gRPC enums map one-to-one onto CRD status values: `SandboxInfo.runtime.state`
↔ `status.runtime.state`, `SandboxInfo.state` (`RUNNING`/`PAUSED`) ↔
`spec.state` (`Running`/`Paused`), and `SnapshotPhase` ↔ SandboxSnapshot
`status.phase`.

## Integration checklist

An apiserver exposing these operations should:

1. Gate the feature to Firecracker pools (check `GetPool().runtime`).
2. Size `PauseSandbox` and `CreateSandboxSnapshot` RPC deadlines for synchronous consumable-point completion (for example, 2 minutes, matching `CreateSandbox`). Once `PauseSandbox` returns `PUBLISHING` or `PAUSED` (or `CreateSandboxSnapshot` returns `Publishing` with `local_consumable=true` or `Succeeded`), callers can resume or create immediately without polling.
3. If your platform requires remote cold-storage durability before reporting a pause as complete, continue polling `GetSandbox` until `PAUSED` (`Suspended=True`, `CheckpointPublished`). For `ResumeSandbox`, handle `ResourceExhausted` / `Unavailable` rejection errors cleanly; when `ResumeSandbox` returns `READY`, proceed immediately without polling, and when it returns `RESUMING` (cold cross-host restore), poll `GetSandbox` until `READY` with timeouts sized for an artifact-store round trip.
4. On resume success, invalidate every cached endpoint/route credential for
   the Sandbox (route generation advanced) and re-resolve lazily.
5. Send `expected_uid` on every call, and `expected_generation` /
   `expected_checkpoint_id` when the flow allows it — they convert recreate
   and re-pause races into explicit `Aborted` errors.
6. Model the checkpoint as one-shot: after a successful resume the paused
   period cannot be restored again.
7. Treat snapshot `Failed` as final for that `request_id`; retry with a new
   one. Treat snapshot `Publishing` as safe for the source Sandbox (next
   snapshot allowed).
8. Keep user-visible expiry semantics honest: runtime `expireTime` is suspended while paused, `pausedExpireTime` (`SandboxInfo.paused_expires_at_unix_seconds`) governs paused retention, paused Sandboxes reject `UpdateSandbox` expiry edits, and deletion or retention expiry discards the checkpoint.

## Upgrade and compatibility

Deploy the updated `Sandbox` CRD (`config/crd/sandbox.fast.io_sandboxes.yaml`) before rolling out the upgraded Controller/FastPath binaries so the API server preserves `spec.pausedRetention` and `status.runtime.pausedExpireTime`. Configure `--default-paused-retention`, `--max-paused-retention`, `--default-resume-timeout`, `--pause-timeout`, and `--pause-rollback-grace` identically across all Controller and FastPath replicas.

Existing Sandboxes created before the upgrade (with `spec.pausedRetention` omitted) remain valid under the new CRD validation rules and dynamically inherit the cluster's `--default-paused-retention` (default `2160h` / 90 days):

- **`Running` Sandboxes**: continue expiring on `spec.expireTime` as before; the first post-upgrade pause suspends `spec.expireTime` and starts the cluster-default paused retention window.
- **`Paused` / `Publishing` Sandboxes**: anchored at `status.runtime.checkpoint.pausedAt` (falling back to `status.runtime.lastTransitionTime`), so `pausedExpireTime = anchor + --default-paused-retention`. Sandboxes still within that window are not expired by their old `spec.expireTime`, and the controller backfills `status.runtime.pausedExpireTime` on its next reconcile. Sandboxes whose pause duration already exceeds `--default-paused-retention` expire to `Stopped` (`Ready=False`, reason `Expired`) and lose their checkpoint; if the cluster has long-paused Sandboxes that must remain resumable across upgrade, set `--default-paused-retention=0` (Unlimited) or a larger window before upgrading.
- **`Stopped` / `Failed` Sandboxes**: keep their existing terminal state and recovery behavior (`resetRevision`, or extending `spec.expireTime` for prior runtime-only expiry).

Behavioral changes for callers and operators to account for:

- **Wire compatibility and rolling upgrades for `UpdateSandbox(paused_retention)`**: new protobuf fields are strictly additive, so older SDKs and `fastctl` clients continue to work without an immediate client upgrade. However, proto3 discards unknown `oneof` fields, so an older FastPath replica receiving `UpdateSandboxRequest.paused_retention` treats `update` as unset and returns success without mutating `spec.pausedRetention`. Upgrade all Controller and FastPath replicas before enabling `UpdateSandbox(paused_retention)` on callers, and read back `SandboxInfo.paused_retention` via `GetSandbox` to confirm when operating across mixed-version rollouts.
- **Omitted resume deadline**: calling `ResumeSandbox` without `expires_at_unix_seconds` on a Sandbox that previously had a finite `expireTime` now assigns a fresh `now + --default-resume-timeout` (default `30m`) instead of preserving the pre-pause remaining TTL. Callers that need longer post-resume lifetimes should pass `expires_at_unix_seconds` on `ResumeSandbox` or raise `--default-resume-timeout`.
- **No `expireTime` edits while paused**: `UpdateSandbox(expires_at_unix_seconds)` while `spec.state=Paused` is rejected with `FailedPrecondition` (CRDs ship without CEL for Kubernetes 1.22+ compatibility, so direct Kubernetes spec patches are not rejected at the API server; do not patch `spec.expireTime` while paused). Replace two-step "renew then resume" flows with a single `ResumeSandbox(..., expires_at_unix_seconds=...)` call.
- **Paused observation**: `GetSandbox` reports `expires_at_unix_seconds = 0` while `Pausing`/`Publishing`/`Paused` and surfaces the paused deadline in `paused_expires_at_unix_seconds`. Do not interpret `expires_at_unix_seconds == 0` on a paused Sandbox as unlimited runtime expiry.
- **Terminal paused expiration**: once a paused Sandbox expires due to retention, extending `spec.expireTime` or declaratively patching `spec.state=Running` cannot revive it; set a newer `spec.resetRevision` to start a fresh instance.
- **Direct CRD enforcement of `--max-paused-retention`**: FastPath `CreateSandbox` and `UpdateSandbox` reject `Unlimited` or durations exceeding `--max-paused-retention` with `InvalidArgument`; direct Kubernetes CRD creates and updates (or existing CRs if the cap is later lowered) are clamped to `--max-paused-retention` at enforcement time so paused checkpoints never outlive the cluster cap.
- **Artifact store GC**: paused expiration does not actively delete remote OCI/S3 checkpoint blobs in this phase; keep `--default-paused-retention` and `--max-paused-retention` strictly below the backing store's GC TTL so resumable Sandboxes do not reference garbage-collected checkpoints.
- **Controller rollback caution**: rolling the Controller back to a pre-dual-clock release causes it to re-evaluate suspended `spec.expireTime` values on paused Sandboxes, which will immediately expire paused Sandboxes whose original runtime deadline has already passed.

## End-to-end validation

The integration environment exercises both flows, including fencing and
artifact validation:

```bash
./scripts/integration-env.sh up
./scripts/integration-env.sh verify-snapshot         # live snapshot → boot-from-image E2E
./scripts/integration-env.sh verify-pause            # cross-host pause/resume E2E
./scripts/integration-env.sh verify-pause-retention  # dual-clock paused retention & resume deadline E2E
```

## References

- [API reference](../reference/api.md) — CRD fields and the full RPC table
- [Sandbox lifecycle](../concepts/sandbox-lifecycle.md) — pause/resume state
  machine, identity model, non-goals
- [Sandbox Snapshots](sandbox-snapshots.md) — snapshot internals: spill
  area, fences, artifact layout, recorded network policy
- [Artifact manifest reference](artifact-manifest-reference.md) — every
  field of the published manifest.json and how producers/consumers use it
- [OpenSandbox integration](opensandbox-integration.md) — create, endpoint
  resolution, and route contract around these operations
