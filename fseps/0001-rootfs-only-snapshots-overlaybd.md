---
title: "Rootfs-Only Snapshots on the OverlayBD Path"
authors:
  - "@Pangjiping"
  - "@Yeaury"
creation-date: 2026-11-05
last-updated: 2026-12-04
status: implemented
---

# FSEP-0001: Rootfs-Only Snapshots on the OverlayBD Path

## Problem and goals

Today every snapshot on the Firecracker runtime is a full snapshot: the produced OCI pair carries the guest memory (`memfile`) and device state (`vmstate.bin`) next to the committed writable layer (`internal/runtime/firecracker/oci_upper.go`, `cmd/fsb-vm/pack.go`). Full snapshots buy millisecond in-place resume, but they cost three things:

1. **Artifact weight.** The snapfiles layer always contains a memory-sized file. The OCI staging footprint formula is `3*(upper + memory) + 512MiB` (`snapshot_driver.go:403-420`), and the pause window contains a memory dump even with the spill-directory optimization (7.2s → 258ms at 512MiB, `docs/guides/sandbox-snapshots.md`).
2. **CPU portability.** Restore compatibility is pinned to the snapshot's CPU family/model/stepping, CPU template, and an exact Firecracker version (`internal/artifacts/manifest.go:522-558`, `docs/guides/snapshot-cpu-compatibility.md`). A full snapshot taken on one node generation cannot resume on another.
3. **Resume semantics that many use cases do not need.** Persisting a workspace between sessions, checkpointing build or scratch state, or producing a template that many sandboxes start from only need the disk. For those cases the memory image is pure overhead, and the restraints it imposes (CPU pinning, memory-sized uploads) are pure loss.

This proposal introduces **rootfs-only snapshots** on the OverlayBD (OCI) path: a snapshot that persists only the writable layer and whose consumers **boot** rather than restore-in-place. The design follows the model of E2B's filesystem-only snapshots: give up process continuity explicitly, gain a smaller, faster, CPU-portable artifact.

### Goals

- Add a `mode` option to live sandbox snapshots (`CreateSandboxSnapshot` / `SandboxSnapshot` CRD): `Full` (default, unchanged) or `RootfsOnly`, scoped to the **OverlayBD path** in this proposal (native/S3 parity landed in follow-up work).
- Produce a rootfs-only artifact as a **single `<id>_rootfs` OCI image** carrying `VMManifest` and optional state files inside its OCI image config descriptor (no `<id>_snapfiles` image or ublkd attach at pack/boot metadata time), while remaining backward-compatible with historical two-image RootfsOnly pairs.
- Make restore **data-driven**: the artifact's manifest declares the mode; the runtime branches on it. `CreateSandboxRequest`, `PauseSandboxRequest`, `ResumeSandboxRequest`, and `RestoreSpec` do not change.
- Add the missing production cold-boot branch (today the driver is restore-only, `restore.go:3-12`) by reusing the template builder's boot recipe, including node-side guest-kernel distribution via `firecracker-runtime`.
- Capture a guest-filesystem-consistent rootfs without generating a RAM dump. The primary path bypasses `PUT /snapshot/create`, drains dirty upper pages online before `VM.Pause`, retains `VM.Pause` only for the final delta flush and reflink cut, and measures pre-flush, guest freeze, vCPU pause, and cut latencies separately.

### Non-goals

- Application-transaction consistency, multi-volume atomic snapshots, live upper restacking, or eliminating VM Pause. Applications must flush their own user-space state when they require transaction-level guarantees.

- The S3/native artifact path was out of scope for the initial FSEP-0001 delivery (native/S3 `RootfsOnly` parity was added in follow-up work under a separate capability gate, `nativeRootfsOnlySnapshots`).
- `PauseSandbox` (checkpoint kind) with rootfs-only semantics. Changing what "Paused and resumed" means for a live sandbox is a separate decision; `SnapshotKindCheckpoint + RootfsOnly` remains rejected by validation.
- Diff or incremental memory snapshots (issue #56), same-node prewarming (#57), and manifest hashing overlap (#61).
- Per-instance CPU, memory, or entrypoint overrides at boot time (CPU and memory overrides are specified separately in [FSEP-0005](0005-rootfs-only-create-overrides.md)).

## Proposal and tradeoffs

### Artifact contract: single-image `<id>_rootfs` with OCI config metadata (and legacy pair compatibility)

An OverlayBD rootfs-only snapshot is published directly as a **single OCI image** (`cmd/fsb-vm/pack.go` `writeRootfsMetadataImage`, `internal/ocitemplate/rootfs_metadata.go`):

```
<id>_rootfs:
  annotations:
    io.fast-sandbox.rootfs-metadata: "v1"
    io.fast-sandbox.rootfs.base-layers: "<N>" (when > 0)
  config (bound by config.digest, <= 8 MiB):
    standard OCI image config fields +
    "io.fast-sandbox.rootfs-only.v1": {
      "manifest": <VMManifest JSON, <= 1 MiB>,
      "stateFiles": { "vault.json" (<= 4 MiB), "policy.json" (<= 1 MiB) } (optional)
    }
  layers = [...inherited parent layers (remote refs), frozen upper committed as one new zfile]
```

The initial FSEP-0001 prototype kept the two-image pair shape (`<id>_rootfs` plus a kilobyte-scale `<id>_snapfiles` ext4 image carrying `manifest.json`). On `main`, the implementation evolved to eliminate the second image altogether for RootfsOnly publications:

- **Single-image publish (`fsb-vm pack --rootfs-only`).** `writeRootfsMetadataImage` encodes `VMManifest` and optional opaque state files (`vault.json`, `policy.json`) into the `<id>_rootfs` OCI image config blob (`EncodeRootfsConfig`), attaches the `io.fast-sandbox.rootfs-metadata: "v1"` manifest annotation, and writes a single-entry `layoutIndex`. Packing no longer builds an ext4 image or talks to `overlaybd-ublkd`, and publishing pushes only one manifest (`pushRootfsMetadataImage`). `manifest_ref` (`oci://repository@sha256:...`) points directly to the `<id>_rootfs` manifest digest; snapshot deletion (`deleteRootfsMetadataImage` in `internal/ocitemplate/pair.go`) deletes that single manifest.
- **Zero-ublk metadata preparation on create.** When `ocitemplate.ResolveFrom` resolves a manifest annotated with `io.fast-sandbox.rootfs-metadata: "v1"`, it fetches and verifies the config blob (checking that `platform.snapshotMode == "rootfsOnly"` and that every state file's name, size, and SHA-256 matches `platform.stateFiles`). `fsb-vm create --prepare-only` (`prepareTemplateMetadata` in `cmd/fsb-vm/create.go`) writes `manifest.json` and any state files directly into the Sandbox mount directory, records `RootfsMetadataSHA256`, and attaches only the rootfs block device — no snapfiles ublk device, no ext4 mount, and no `ublkd.List` probe.
- **Backward compatibility for legacy two-image RootfsOnly pairs.** Historical two-image RootfsOnly pairs (`<id>_rootfs` + degenerate `<id>_snapfiles` ext4) remain fully readable and deletable alongside Full snapshots. On the first create from a legacy pair, `acquireSharedSnapfiles` (`cmd/fsb-vm/shared_snapfiles.go`) mounts the snapfiles ext4 image, immediately copies its small metadata and state files into a plain host directory (`materializeRootfsOnlySnapfiles`), unmounts the ext4 image, releases the ublk device, and marks the shared entry `RootfsOnly: true`. Subsequent creates hit the `LOCK_SH` fast path (`tryAcquireMaterializedRootfsOnly`) and reuse the materialized host directory without holding a ublk device or ext4 mount.

The shared `VMManifest` (`internal/artifacts/manifest.go`) carries the following additive, optional fields:

- `platform.snapshotMode`: `"full"` (absent = full, for all existing manifests) or `"rootfsOnly"`.
- `platform.stateFiles`: optional map of state-file names (`vault.json`, `policy.json`) to size and SHA-256 digests, cross-checked against `stateFiles` in the OCI config on single-image resolution.
- `kernel.cmdline`: the complete kernel boot arguments needed to cold-boot the disk (captured from the source template's build; see the restore section). `kernel.version` and `kernel.sha256` identify and attest the guest kernel asset.
- `guestControl`: the template capability declaration described below; capture requires a live compatible helper in addition to this metadata.

Why data-driven restore instead of a request field? The artifact knows what it is; the requesters should not have to say so, and create/restore flows that carry only `{ManifestRef, ArtifactDigest}` (or a single-image `oci://repository@sha256:...` ref) keep working without protocol changes. This also matches the "snapshot content vs restore policy are orthogonal" split: a future `resumeWithoutMemory` option would be a request-side choice over a full artifact, the mirror image of this proposal.

### RPC and contract changes

Four layers carry the mode, all aligned by `make generate`. Only the snapshot-creation side changes; the restore side reads the artifact.

**FastPath gRPC** (`api/proto/v2/fastpath.proto`):

```proto
enum SnapshotMode {
  SNAPSHOT_MODE_UNSPECIFIED = 0; // resolves to FULL for compatibility
  SNAPSHOT_MODE_FULL = 1;
  SNAPSHOT_MODE_ROOTFS_ONLY = 2;
}

message CreateSandboxSnapshotRequest {
  // ... existing fields 1-4 unchanged ...
  // mode selects what the snapshot persists. FULL (default, also when
  // UNSPECIFIED) captures memory and device state; ROOTFS_ONLY persists only
  // the writable rootfs layer and consumers boot from disk.
  SnapshotMode mode = 5;
}

message SandboxSnapshotInfo {
  // ... existing fields 1-13 unchanged ...
  SnapshotMode mode = 14;
}
```

`CreateSandboxSnapshot` verifies that the target Fastlet advertises the required rootfs-only capability (`rootfsOnlySnapshots` for an OCI source, or `nativeRootfsOnlySnapshots` on the follow-up native/S3 path) before persisting intent — when unsupported, it fails fast without touching the sandbox, matching the style of the existing reentrancy checks (`internal/controlplane/fastpath/snapshot.go`). `SandboxSnapshotInfo.mode` reports the mode of an existing snapshot so clients can tell artifact classes apart.

**SandboxSnapshot CRD** (`api/v1alpha2/sandboxsnapshot_types.go`):

```go
// +kubebuilder:validation:Enum=Full;RootfsOnly
// +kubebuilder:default=Full
type SandboxSnapshotMode string

type SandboxSnapshotSpec struct {
    SandboxRef   SandboxRef          `json:"sandboxRef"`
    TemplateName string              `json:"templateName,omitempty"`
    // Mode selects what the snapshot persists. RootfsOnly persists only the
    // writable rootfs layer and is rejected for checkpoint-style use.
    Mode SandboxSnapshotMode         `json:"mode,omitempty"`
}
```

The spec stays immutable by convention (one-shot intent). Normalize absent, UNSPECIFIED, and explicit Full before computing `SnapshotSpecHash`, preserving existing Full hashes. A replay that changes the effective mode is rejected as spec drift.

**Fastlet protocol** (`internal/protocol/fastlet/types.go`): `SnapshotSpec.Mode` (`full` default / `rootfsOnly`). `validateSnapshotRequest` (`internal/fastlet/sandbox/snapshot.go`) enforces capability qualification for `rootfsOnly` and rejects `SnapshotKindCheckpoint` with `rootfsOnly`.

**Runtime contract** (`internal/runtime/contract/runtime.go`): `SnapshotInput.Mode` with the same two values. The contract requires confirmed guest filesystem freeze before VM Pause, an explicit storage barrier before upper capture, and bounded recovery of backend writes, VM execution, and guest filesystem writes on both success and failure paths. An unrecoverable source must be reported as unhealthy/lost, never as a successful snapshot with a healthy source.

SDKs regenerate stubs only; `pkg/sandboxclient` and the Python SDK add optional convenience later. `fastctl` is unchanged.

### Snapshot production: filesystem-consistent capture without a memory dump

The primary implementation bypasses `PUT /snapshot/create`; it does not write temporary vmstate or memory files. Guest filesystem freeze, VM Pause, and upper capture are separate operations: freeze synchronizes the guest filesystem and prevents new filesystem modifications; Pause stops vCPUs; the storage barrier makes the upper data/index pair stable for capture. None is a synonym for another.

**Existing Full capture baseline.** `snapshot_driver.go` currently runs Pause → snapshot/create → `captureOCIUpper` → Resume. The upper helper explicitly requires completed drive drain/flush and paused vCPUs; it does not acquire a separate OverlayBD barrier lock. Here, “barrier” means the proven stable capture boundary, not a requirement to introduce a new service or Acquire/Release API. Bypassing snapshot/create must replace its relevant device preparation and completion guarantees. An independent backend exclusion mechanism is needed only if the actual storage behavior requires it.

Guest freeze adds the filesystem consistency required when RAM is discarded. Full retains Guest-memory state; rootfs-only needs a filesystem state that can boot independently. This is separate from draining host-side I/O. Existing Full sequencing is the reuse baseline, not proof that every asynchronous write or error case is covered.

**Consistency scope.** v1 captures the supported guest root filesystem on the OCI root drive. A successful freeze must complete filesystem transactions and synchronize filesystem data and metadata through the supported block stack. This does not flush application user-space buffers, commit application transactions, include tmpfs or external volumes, or promise multi-volume atomicity. Bypass writers to the raw root device must be excluded by the supported guest contract. Unsupported guests or storage configurations are rejected, not downgraded to sync-only or crash-consistent capture.

```mermaid
sequenceDiagram
    participant F as Fastlet
    participant G as Guest control agent
    participant V as Firecracker
    participant O as Host block / OverlayBD storage
    F->>F: Validate capabilities and reserve capture space
    F->>O: Online two-stage pre-flush (chunked sync_file_range + upper fdatasync)
    F->>G: Freeze root filesystem with operation token
    G-->>F: Confirm freeze completed
    F->>V: Pause VM
    F->>O: Authoritative block fsync (delta flush)
    O-->>F: Stable upper boundary confirmed
    F->>F: Copy upper data and index (strict reflink by default)
    F->>V: Resume VM
    F->>G: Thaw root filesystem
    G-->>F: Confirm filesystem writable again
    F->>F: Pack single-image <id>_rootfs and publish asynchronously
```

1. **Preflight.** Verify guest freeze/thaw support, deployment-derived qualification, boot metadata, ownership/generation, and reserved space before any capture side effects. Existing templates without the required guest protocol or boot recipe are rejected until rebuilt or explicitly migrated. Rootfs-only is not silently converted to Full.
2. **Online pre-flush (`preFlushRootfsSource` in `rootfs_capture_linux.go`).** Before persisting the capture journal or freezing the guest, Fastlet drains dirty upper pages while the VM continues running normally. On the OCI path (`preFlushOCIBlockAndUpper`), this runs in two chunked stages: (a) 16 MiB sequential `sync_file_range` windows on `/dev/ublkb*` to push host block-device page-cache dirties through `overlaybd-ublkd` without issuing a monolithic multi-GiB `UBLK_IO_OP_FLUSH` that would stall Firecracker's `Sync` VMM event loop (shared by `virtio-blk` and `virtio-net`), followed by (b) 32 MiB `sync_file_range` windows plus `fdatasync` on the host XFS `writable_data` and `writable_index` files. Per-chunk context cancellation aborts cleanly before any VM pause occurs.
3. **Guest freeze.** An authenticated, privileged guest control channel performs the filesystem freeze operation (`FIFREEZE` on the ext4 root mount) while vCPUs are still running. Plain `sync` is insufficient: writes can occur between sync completion and Pause. Freeze/thaw must be serialized, idempotent for an operation token, and usable without writing to the frozen filesystem. The agent enforces a bounded freeze lease/watchdog and reports whether protection expired. A lost acknowledgement is an ambiguous freeze, not proof that no freeze occurred.
4. **Pause.** Pause vCPUs only after freeze confirmation. Prevent overlapping lifecycle/capture operations. Compute the freeze deadline after persisting the freezing journal phase; if the freeze lease expires before Pause, abort capture. Lease expiry while paused also invalidates capture unless the protected interval is conclusively established; recovery resumes the VM before requesting guest thaw.
5. **Backend flush (`flushCapturedBlock`).** With vCPUs paused and the Sync block engine quiescent, issue the authoritative `unix.Fsync` on the verified `/dev/ublkb*` block device to commit the small post-pre-flush delta and metadata through `overlaybd-ublkd` to the backing upper files. Because bulk dirty pages were drained in step 2, this flush completes in milliseconds even for multi-GiB dirty uppers.
6. **Cut (`captureOCIUpper` in `oci_upper.go`).** With the boundary held, copy `writable_data` and `writable_index` into staging and emit `rootfs-upper.json`. On `StateRoot`s that passed the startup `FICLONE` probe (`reflinkQualified`), Fastlet enforces **strict reflink (`FICLONE`)** by default and rejects silent fallback to sparse/full copies (which would stall the pause window for seconds); non-reflink fallback is available only via explicit opt-in (`FAST_SANDBOX_SNAPSHOT_ALLOW_COPY_FALLBACK`, bounded by `FAST_SANDBOX_SNAPSHOT_COPY_FALLBACK_MAX_BYTES`). Two reflinks are not a multi-file transaction: protection remains held until both files and their capture metadata are complete. v1 does not seal or restack the live upper. A partial capture is never published.
7. **Recover the source.** Resume vCPUs and confirm guest thaw, in that order. If source recovery fails, Fastlet temporarily suspends the Sandbox's Proxy route via `POST /v1/routes/{sandboxUID}/availability` without deleting the route generation until reconciliation completes. Only after confirmed recovery are the independent captured files handed to asynchronous single-image pack, squash, and push. Upload failure must not refreeze the source.

**Implementation gate (satisfied for the Sync-engine Firecracker 1.17.0 stack).** The deployed capture path enforces the Sync block engine (`rootfsCaptureBoundary.validate()`), Firecracker 1.17.0 (fixing the plain Pause → Resume vsock regression seen in v1.16.1), exclusive OverlayBD device binding (`ublkd.ListSocket`), online two-stage pre-flush (`preFlushOCIBlockAndUpper`), paused `unix.Fsync(device)`, and strict reflink copy (`captureOCIUpper`). Async VMM file engines remain excluded until an explicit drain boundary is qualified for them; backend idle polling is never used as a completion proof.

**Failure recovery.** Persist capture phase, source generation, operation token, and cleanup obligations before issuing freeze/Pause/barrier actions. Cleanup runs on success, errors, timeouts, and cancellation, with its own bounded context rather than an already-cancelled request context. Fastlet restart reconciles unfinished operations. Resolve ambiguous Pause outcomes under the lifecycle fence; resolve freeze/barrier outcomes using the terminal-token and late-completion rules below, not status polling or idempotency alone; release backend protection before Resume and thaw only after the guest can execute. A timed-out request does not cancel an in-flight VMM or storage operation. Discard an ambiguous capture and establish completion or failure before ordering Resume, thaw, or a successor operation. If completion cannot be established within the recovery budget, quarantine the source for reconciliation. A watchdog alone cannot thaw a paused VM. If Resume or thaw cannot be confirmed, mark the source unhealthy/lost and fail the operation; VMM death cannot be repaired by Resume. Do not report success merely because captured files exist.

**Resources and packaging.** Reserve space for the upper copy, pack/squash intermediates, and metadata with concurrent admission accounting; rootfs-only has no RAM-sized spill or staging allocation. Derive the reservation from allocated upper blocks (`allocatedUpperBytes`) rather than assuming a fixed `2*upper` formula. Full snapshots retain their existing spill behavior. `fsb-vm pack --rootfs-only` stops requiring vmstate/memory files or `overlaybd-ublkd`, and writes the single-image `<id>_rootfs` artifact (`writeRootfsMetadataImage`) while reusing lower inheritance, zfile commit, and layer-tail squashing.

**Latency.** Removing the RAM dump eliminates that component of capture cost, and online two-stage pre-flush plus strict reflink keeps the protected pause window to a few milliseconds even for multi-GiB dirty uppers. Report `snapshot.pre_flush`, `snapshot.freeze`, `snapshot.flush`, `snapshot.upper_copy`, and publish timings separately via OTel spans. Sparse-copy fallback is rejected by default on reflink-qualified `StateRoot`s so fallback copies cannot silently dominate the protected interval.

### Deployment-derived qualification (Issues #184 and #224)

The default OverlayBD deployment uses the source instance's persisted managed Firecracker selection ([FSEP-0002](0002-firecracker-multi-version-delivery.md)). Versioned delivery verifies the executable pair; capture compares the running VMM with that selected binary, rather than a separate global checksum manifest. Only Firecracker 1.17.0 is accepted for capture; older templates keep their selected version and Full restore rules. This does not enable cross-version restoration or rewrite manifests.

The qualification contract (`internal/runtime/firecracker/rootfs_qualification.go`) is derived entirely from the deployment with no authored profile or environment override (`FAST_SANDBOX_ROOTFS_QUALIFICATION` was removed in #225):

- The kernel expectation comes from the source manifest's `kernel.sha256` boot provenance.
- The OCI `current` link (`/opt/fast-sandbox/oci/current`) is resolved once per qualification so its `SHA256SUMS` (`libexec/overlaybd-ublkd`) and `REVISION` belong to one release, and `REVISION` must match the `SHA256SUMS` digest. The node daemon publishes its observed process digest bound to the socket and boot ID, and Fastlet compares that observation with the release bundle expectation; attestation failure revokes the record and disables RootfsOnly without stopping healthy Full storage operation.
- The standard managed VMM directory (`/opt/fast-sandbox/firecracker`) and standard `StateRoot` (`/var/lib/fast-sandbox/firecracker`) imply the platform's exclusive-ext4 deployment contract; relocated or non-standard topologies cannot attest the absence of host-side bypass writers and reject capture fail-closed. FSB components are upgraded together; no mixed-FSB-release compatibility is promised. Release validation still qualifies the shipped kernel/storage/VMM combination.

### Guest control: ownership, delivery, and capability gate

FSB owns a dedicated `fsb-guest-control` helper (`internal/guestcontrol/`) and host client, separate from execd and the user-facing data plane. It uses a private virtio-vsock control channel for the minimal protocol below, keeping privileged filesystem control independent of user networking, execd availability, and its release cycle. No OpenSandbox API or execd change is required for freeze/thaw.

| Owner / component | Required delivery |
|---|---|
| FSB Guest helper | Privileged root-filesystem freeze/thaw, capability/status reporting, serialized operation state, lease watchdog, and late-completion cleanup |
| FSB template builder | Package a versioned helper into the guest image, start it from guest-init before user workloads, configure vsock in template VM creation, and record the capability only after an end-to-end probe |
| FSB Firecracker runtime | Configure the vsock device and private host socket for cold boot and compatible full-template restore, implement the client, bind requests to the current VM incarnation, and reconcile interrupted capture |
| FSB Fastlet | Persist capture intent and cleanup obligations, fence ownership changes, enforce deadlines, and reject unsupported source templates before side effects |
| FSB storage integration | Deliver and validate the replacement drain/completion/flush path and stable capture boundary; introduce backend exclusion only if required by the deployed stack |

The host socket is per VM, accessible only to the runtime service and trusted host administrators, and is never routed through the sandbox proxy. The helper accepts control requests only from the host vsock peer; host socket permissions and peer validation form the channel authentication boundary, while operation IDs provide fencing, not authentication. Do not bake reusable bearer credentials into templates. Runtime setup must test the deployed Firecracker vsock transport and kernel support, including full-template restore and reconnect after Pause. A privileged malicious guest can defeat its own filesystem consistency; this contract assumes the managed helper and excludes raw-device bypass writers.

The helper opens the root mount before freezing. Its control loop, state, watchdog, and logging must run without writable-rootfs dependencies: keep runtime state in memory or `/run` tmpfs and avoid shell/execd subprocesses or blocking disk logging during freeze. Run the potentially blocking freeze ioctl separately from the responsive control loop. A helper crash or lost state is an ambiguous protection state, not permission to start a fresh operation.

The additive manifest declaration is `guestControl: { protocol: "fsb-freeze-v1", transport: "vsock", port: <reserved-port>, helperVersion: <version> }`. The implementation reserves one port consistently across builder and runtime. The builder must validate the helper, guest-kernel vsock support, device configuration, and freeze/thaw behavior before emitting the declaration. Fastlet requires both this declaration and a live handshake reporting compatible protocol, current agent epoch, and the expected root mount. Missing declaration, unsupported version, failed probe, or incompatible restored-device configuration rejects RootfsOnly before freeze. Old templates remain usable for Full but must be rebuilt to gain this capability; adding metadata alone is not a migration. Rootfs-only descendants retain the helper and declaration, which are revalidated before a subsequent capture.

**Builder injection is unconditional on supported build paths, with no opt-out.** An earlier implementation gated the helper injection and the build-time freeze/thaw probe behind an `FSB_GUEST_CONTROL_ENABLED` environment variable read only by the builder binary. That switch had no deployment surface: the build Pod's environment is a platform-owned, closed list and no chart value, controller flag, or sample set the variable, so no deployment could ever enable it and every built template lacked the declaration. The gate was removed instead of propagated: template builds inject the statically linked `/usr/local/sbin/fsb-guest-control` helper (port `1234`), start it from `guest-init`, and run the live freeze/thaw probe; an incompatible helper or guest vsock stack fails the build instead of shipping a template that silently cannot capture, and the probe, not operator configuration, is the validation gate. The capability is inert unless a capture uses the control channel, so the helper and vsock device cost nothing at runtime for Full snapshots and Pause/Resume. Existing templates built before helper injection are unchanged; rebuilding remains the documented migration path, and capture-time revalidation (declaration plus live freeze/thaw handshake) keeps a broken helper from passing a qualified runtime.

### Operation protocol: cancellation fences late completion

Every request carries the VM incarnation, capture generation, unique operation ID, and expected agent epoch. Generations are monotonic within an incarnation and fenced by the current Fastlet owner. Freeze requests include a bounded lease duration, started when the service first accepts the token; retries never extend that lease. Fastlet separately tracks its own host deadline. Replays must match the original parameters. The guest helper implements the following semantics. These rules also apply to any asynchronous backend acquisition introduced by the bypass implementation. They do not require creating a separate backend barrier service.

| Operation | Required response / semantics |
|---|---|
| `Capabilities` | Protocol, agent epoch, supported root mount, lease limits; verifies the live endpoint rather than only template metadata |
| `Freeze` | Register `pending` before invoking the side effect; report `held` only after successful completion and a recheck that the token is neither terminal nor expired |
| `Status` | Return `pending`, `held`, `released`, or `expired`, plus `cleanupPending`, failure reason, and agent epoch; `unknown` is explicitly ambiguous, never equivalent to released |
| `Thaw` | Also cancels an in-flight or not-yet-seen freeze for that token. Record irreversible `released` intent before cleanup. Replays are idempotent; successful completion requires `cleanupPending=false` |
| Lease expiry | Record irreversible `expired` intent, invalidate capture, and perform the same cleanup as release. Expiry never permits reacquisition with the same token |

A token in `released` or `expired` can never transition back to `pending` or `held`. A thaw received before a freeze creates a tombstone, so a delayed freeze cannot take effect. A blocking kernel call that already started may still succeed after cancellation: its completion handler must check terminal intent, immediately perform compensating thaw, and never acknowledge `held`. Terminal intent is not proof of completed cleanup; keep `cleanupPending=true` until all in-flight work and compensation have finished. If this cannot be confirmed within the recovery budget, fail capture and quarantine the source rather than claiming it is writable.

```mermaid
sequenceDiagram
    participant F as Fastlet
    participant A as Guest helper
    participant K as Guest kernel
    F->>A: Freeze with token T
    A->>K: Start blocking operation
    Note over F,A: Response deadline expires
    F->>A: Thaw T
    A->>A: Record released intent, cleanup pending
    K-->>A: Late operation success
    A->>K: Compensating thaw
    K-->>A: Cleanup complete
    A-->>F: released, cleanupPending false
    Note over F,A: Only now may a newer capture start
```

Keep the source-wide lifecycle fence until the old operation and its compensation complete. Otherwise a late thaw for token T could unfreeze a newer token even though token T was correctly canceled: Linux filesystem thaw does not understand FSB operation IDs. Retain terminal records or a generation high-water mark for the VM incarnation; never garbage-collect them in a way that admits stale requests. A helper restart changes its epoch and invalidates old requests and captures. Reconcile any possibly held protection and old workers before admitting a new operation; if that cannot be established, quarantine the source. A full-template restore starts a new VM incarnation and must perform this handshake before advertising capture support.

Fastlet persists the terminal decision before sending cleanup, preventing a restarted coordinator from replaying freeze after cancellation. After confirmed source recovery, it may publish only a capture whose entire cut completed under valid protection; any ambiguous or expired protection during the cut invalidates the artifact. Guest watchdog time cannot bound host wall-clock time while vCPUs are paused: the host independently enforces the capture/recovery deadline and resolves outstanding VMM work, releases any acquired backend protection, performs Resume, then guest cleanup. Neither watchdog nor cancellation is a guarantee that a stuck kernel call can be interrupted.

### Replacement drain/flush path: implementation obligations

Fastlet's Firecracker runtime adapter coordinates the capture (`rootfs_coordinator.go`, `rootfs_capture_linux.go`); the primary implementation bypasses `snapshot/create` and produces neither RAM nor temporary vmstate, qualified on Firecracker 1.17.0 with the Sync block engine. Selecting a custom snapshot API or enabling async I/O engines would require a separate qualification update.

**What a bypass implementation must actually supply.** The current FSB client has no standalone VMM disk-drain API. Calling host `sync`, fsyncing upper files, or polling ublkd cannot observe all VMM-owned in-flight work. A dedicated VMM quiesce operation could reuse existing internals rather than reimplementing them, but it would still require a reviewed API and VMM release. The minimum obligations are:

| Layer / responsibility | Required implementation or proof |
|---|---|
| VMM execution boundary | Require paused vCPUs, serialize with the VMM event loop and lifecycle changes, and prevent new device submissions from invalidating the acknowledged cut |
| File-engine drain | For async I/O, wait for submitted operations (`submit_and_wait_all` in the inspected source); cover the deployed sync engine as well. Do not equate file-engine drain with consuming every pending guest virtqueue descriptor |
| Completion processing | Preserve async completion handling, request status/used-ring updates and required notifications so the source can Resume correctly; no completion may still mutate the captured backend afterward |
| Flush and errors | Flush the backing block FD through the supported host/ublk/OverlayBD path; verify how upper data/index become stable and how submission, completion, and flush errors reach the caller |
| Rootfs-only consistency | Keep Guest freeze before Pause; VMM drain does not flush Guest dirty pages or application buffers. Define the supported cache/flush configuration and exclude raw-device bypass writers |
| Capture lifetime | Copy both upper files under the proven stable interval. Add a backend exclusion mechanism only if backend behavior actually requires one; if added, define acquisition, release, and late-operation fencing |
| Recovery and validation | Resolve lost replies and outstanding work before Resume, thaw or a successor operation; stress delayed writes and source recovery. No idle polling or arbitrary sleep substitutes for completion |

A bypass path does not need to serialize CPU/device state or RAM merely to export the rootfs, but it must retain whatever device bookkeeping is required for safe continuation and subsequent Full snapshots. This is why it is more than reproducing a `drain(); flush()` pair outside the VMM.

**Device-lifecycle caveat: plain Resume is not necessarily snapshot-independent.** An ARM64 nested-KVM experiment with upstream Firecracker v1.16.1 (revision `2038188f145fb81b8d098147a10e9d9f392fd22f`) reproduced a vsock failure after plain Pause → Resume, even without Guest freeze: vCPUs and a Guest heartbeat continued, but a new host-to-Guest connection timed out. On the same VM, Pause → Full snapshot/create → Resume restored connectivity; another plain Pause → Resume broke it again. In that revision, [`Vsock::kick`](https://github.com/firecracker-microvm/firecracker/blob/2038188f145fb81b8d098147a10e9d9f392fd22f/src/vmm/src/devices/virtio/vsock/device.rs#L405), called during Resume, sets `pending_event_ack`, while [`prepare_save`](https://github.com/firecracker-microvm/firecracker/blob/2038188f145fb81b8d098147a10e9d9f392fd22f/src/vmm/src/devices/virtio/vsock/device.rs#L450) supplies the transport-reset event. Bypassing snapshot creation can therefore leave RX gated on an acknowledgement for an event that was never supplied. This is evidence for the tested version and environment, not a claim about all Firecracker releases or architectures.

The bypass implementation must audit device preparation and continuation together, distinguish ordinary Resume from snapshot restore, and preserve reset/acknowledgement behavior required by real restore. Do not remove that behavior indiscriminately or silently invoke Full snapshot creation as a workaround. Qualify the deployed VMM using repeated plain Pause/Resume cycles, new Guest-control connections, freeze/thaw recovery, and subsequent Full snapshot/restore. A successful Resume API reply alone does not establish Guest-control recovery. If the control channel cannot recover, do not publish the capture or admit another operation; resolve or quarantine the source under the recovery policy. Until the deployed version passes these checks, vsock-based thaw is an implementation blocker alongside the replacement I/O boundary.

**Validation boundary.** The replacement path requires Linux/KVM/ublk experiments on the deployed stack: buffered guest writes, delayed I/O, errors, and writes between data/index copies must not yield a successful inconsistent artifact. Full's current sequencing is the reuse baseline, not a substitute for these tests. A coherent cut and power-loss durability are distinct claims. Pause remains required in v1; no-Pause capture and live restacking are separate designs.

**Error propagation.** The inspected upstream Firecracker block-device wrapper logs drain/flush failures instead of returning them from `prepare_save`; the inspected E2B branch uses `expect` and can terminate the VMM. Neither policy should be inherited without review. The replacement path must surface submission, completion, and flush failures to the capture caller, avoid publication, and preserve source recovery when safe. A source that cannot safely recover must be reported unhealthy/lost.

### Alternative for discussion: E2B-style optional memory output

E2B's public runtime calls `snapshot/create` without `mem_file_path` even for filesystem-only capture. Its public `firecracker-v1.14-direct-mem` branch makes that field optional: `save_state` and vmstate output still run, preserving device preparation/drain/flush, while RAM output is skipped. Filesystem-only also skips the runtime's separate memory export. Guest freeze and VM Pause remain distinct steps.

| Choice | Benefit | Cost |
|---|---|---|
| Primary: bypass snapshot/create | No vmstate or RAM output; avoid requiring a VMM fork if the storage protocol can be proven | Must implement and validate the cross-layer barrier described above |
| Alternative: optional memory output in a custom VMM | Reuse VMM device preparation and completion handling without RAM dump | Maintain a VMM patch/release; still write vmstate; validate guest freeze and OverlayBD capture separately |

This alternative is not an automatic fallback. Adopting it requires a reviewed update to implementation and acceptance criteria, particularly temporary vmstate output. The inspected public E2B branch also hard-crashes on block drain/flush failure rather than merely logging the error; FSB must explicitly choose its failure policy instead of copying that behavior. E2B uses its own NBD/COW storage path, so its storage-cut implementation is not an OverlayBD API. The current public runtime build script points to another repository that was not publicly readable during this review; the references below establish the public branch mechanism, not the contents of every current release binary.

### Restore: booting a new sandbox from a rootfs-only artifact

`EnsureSandbox`'s OCI branch learns one branch point. `readPreparedOCIMetadata` (`oci.go`) reads `manifest.json` from the Sandbox's prepared metadata directory; when `platform.snapshotMode == "rootfsOnly"` the driver takes the **boot path** instead of `LoadSnapshot`:

1. `fsb-vm create --prepare-only` performs mode-aware resolution and preparation:
   - **Single-image RootfsOnly artifacts (current default):** `ocitemplate.ResolveFrom` decodes and verifies `RootfsMetadata` from the `<id>_rootfs` OCI image config; `prepareTemplateMetadata` (`cmd/fsb-vm/create.go`) writes `manifest.json` and any verified state files directly into the Sandbox mount directory, records `RootfsMetadataSHA256`, and attaches **only** the rootfs block device (all layers as lowers, lazy range-read from the registry, fresh blank hybrid upper) under an exclusive ublk lease — no snapfiles ublk device or ext4 mount is created.
   - **Legacy two-image RootfsOnly pairs (backward compatibility):** `acquireSharedSnapfiles` (`cmd/fsb-vm/shared_snapfiles.go`) attaches and mounts the degenerate snapfiles ext4 image on first use, immediately copies the small metadata/state files into a plain host directory (`materializeRootfsOnlySnapfiles`), unmounts the ext4 image, and releases the ublk device. Subsequent creates reuse that materialized host directory via the `LOCK_SH` fast path (`tryAcquireMaterializedRootfsOnly`) with zero ublk device or mount overhead.
   - Chain snapshots work unchanged for both formats: `readPreparedOCIManifest` reads `manifest.json` from the Sandbox's mount directory regardless of whether it was written from OCI config or materialized from a legacy pair.
2. `prepareRootfsBootInstance` (`rootfs_boot.go`) skips vmstate/memfile bind mounts and instead pins and bind-mounts the verified **guest kernel** into the jail root (`kernel_cache.go`).
3. The driver issues the boot sequence, reusing the builder's proven recipe (`cmd/sandboxtemplate-builder/snapshot_stage.go` and `cmd/fsb-vm/build_firecracker.go` are the references; the runtime `Client` exposes the calls):
   - `PUT /machine-config` from `manifest.machine` (or validated per-create overrides per [FSEP-0005](0005-rootfs-only-create-overrides.md); `smt=false`; CPU template chosen by host vendor as at build time — **not** required to match the source snapshot's template).
   - `PUT /balloon` (free-page-reporting) and `PUT /entropy` (virtio-rng; together with `random.trust_cpu=on` this is required or execd's RNG blocks forever at session-id generation).
   - `PUT /boot-source` with the node kernel asset and `manifest.kernel.cmdline`. The cmdline is captured at template build and carries the baked network (`ip=172.30.0.3::172.30.0.1:...::eth0:off`), `init=<guest-init path>`, `root=/dev/vda rw`, and console arguments.
   - `PUT /drives/rootfs` with the relative `rootfs.dev` path (the existing drive-naming contract).
   - `PUT /network-interfaces/eth0` with the slot tap and the manifest's baked guest MAC.
   - Configure the private vsock device and host socket declared by `guestControl`.
   - `InstanceStart`.
4. Admission deltas versus restore: `requireStaticGuestNetwork` stays (the boot cmdline needs the baked network); `checkRestoreCompatibility` is **exempted** — CPU family/model/stepping and CPU template matching are vmstate constraints and do not apply to a boot. Cold-boot compatibility (`checkRootfsBootCompatibility` in `rootfs_boot.go`) validates architecture, schema, machine, kernel/boot, device checks, and a supported Firecracker version. Source CPU identity is provenance, not cold-boot admission; application ISA and guest-kernel compatibility still constrain portability.

**Guest kernel assets.** Bundled guest kernels are distributed to nodes by `firecracker-runtime` (`internal/runtime/firecracker/agent/hostready/kernel_assets.go`) under `{AssetsDir}/kernels` (default `/opt/fast-sandbox/firecracker/kernels`) with atomic installation and merged `SHA256SUMS`. Fastlet resolves `vmlinux-<manifest.kernel.version>` via `rootfsKernel` (`internal/runtime/firecracker/rootfs_boot.go`), searching configured `kernelPath`, `{vmmDir}/kernels`, `/opt/fast-sandbox/firecracker/kernels`, and legacy `/usr/local/share/firecracker`, and pins verified kernels under `<StateRoot>/pinned-kernels` (`kernel_cache.go`) keyed by file identity to avoid per-create re-hashing. For 1.x rolling-upgrade compatibility, `ResolveKernelWithFallback` falls back to an available `vmlinux.bin` or `vmlinux-*` in the searched directories and logs a warning when the exact `manifest.kernel.version` is absent (planned to fail closed in 2.x); nodes with no usable kernel in any searched directory fail before VM boot and clean up any prepared resources. Snapshot creation needs the boot recipe (`kernel.version`, `kernel.sha256`, `kernel.cmdline`) and guest/storage capture capabilities, but not a host-local boot kernel.

**How the sandbox becomes usable: guest-init, execd, entrypoint.** Reuse the builder's bootstrap contract, with the new FSB control helper started before user workloads:

- `guest-init` (the injected PID 1, `convert.go:338-415`) is already on the disk. On every boot it mounts `/proc`, `/sys`, `/dev` behind `mountpoint` guards, mounts **fresh tmpfs on `/run` and `/tmp`** (masking stale runtime state), brings up loopback, sources `/etc/sandbox-init.env`, and runs the readiness loop. It was audited for repeat runs during template builds; repeated cold boots exercise the same code path.
- **execd registration requires no guest-side work.** execd never registers anywhere today: routing is host-side discovery — the slot netns DNATs `slotIP:44772` to the guest's baked IP, fastlet-proxy publishes the route from placement, and `X-Fast-Sandbox-Route-Credential` is an Ed25519 token issued and verified entirely host-side (`internal/dataplane/`). After a cold boot the only thing that must happen is execd listening on 44772 again: guest-init launches `/opt/opensandbox/bootstrap.sh`, which starts execd; fastlet's existing `InitializeInstance` HTTP/TCP probe (`infra_lifecycle.go:218-267`) re-probes until it answers and turns the sandbox `DataPlaneReady`. The egress MITM CA was installed into the guest trust store at the original snapshot boot and lives on the disk, so cold-booted sandboxes inherit it exactly like restored ones ("restored sandboxes trust the CA from first boot").
- **The user entrypoint re-executes on every boot.** `/etc/sandbox-init.env` carries `ENTRYPOINT`; guest-init passes it as `BOOTSTRAP_CMD` to `bootstrap.sh` (or `setsid sh -c` directly). This is a semantic change worth stating loudly: a full restore never re-runs the entrypoint (the process is in the memory image), a rootfs-only boot always does. User processes running at snapshot time are not resurrected; anything that must survive must live on disk, and anything that must run must be restartable (or re-run via ENTRYPOINT).

**Readiness signaling.** Production does not depend on the serial console. The VM is `RuntimeReady` when Firecracker reports Running; guest-level readiness is the existing re-probe: the readiness contract inside the guest (ReadinessSpec probe → execd ping → warmup+healthcheck, in that priority) gates `SANDBOX_READY`, and host-side the fastlet infra probe supplies the externally visible signal. The boot timeout budget uses the builder's calibration (boot-to-ready measured 2.1s on the reference builder for an execd-ping template; budget `warmupSeconds + 60s`, floor 300s, `snapshot_stage.go:596-602`). Serial console capture stays available for diagnostics, as in the builder.

`fast-sandbox.json` (VM discovery metadata) is boot-mode agnostic and continues to be written best-effort.

### Compatibility of Full checkpoints after cold boot

Disk lineage and live-instance restore requirements have different owners. After a RootfsOnly artifact from environment A cold-boots in environment B, any new Full snapshot or checkpoint must describe the VM actually running in B. `assembleSnapshotManifest` currently inherits the source manifest's `compatibility` block; retaining that behavior would label B's vmstate with A's CPU template/identity and Firecracker version, potentially rejecting restore even on B.

| Metadata | Source for a cold-booted descendant's Full snapshot |
|---|---|
| Disk lineage / source artifact | Preserve the source artifact provenance from A |
| `compatibility.cpuArch`, CPU vendor/family/model/stepping and CPU model name | Record the actual execution host for this VM incarnation on B |
| `compatibility.cpuTemplate` | Record the effective template applied to this VM, not the source disk's template or a newly recomputed default |
| `compatibility.firecrackerVersion` | Record the resolved version of the binary actually launched for this VM, not the binary currently installed when capture runs |
| Other compatibility provenance, including host kernel | Populate from the same instance startup record under the existing compatibility schema |

The runtime must durably record the effective compatibility tuple, bound to the VM incarnation, as part of successful startup before admitting snapshot/checkpoint operations. Fastlet restart must recover that record. A later node-tool upgrade must not rewrite the identity of an already-running VMM. On a subsequent Full restore, retain the effective restored CPU configuration and record the actual admitted execution environment for the new incarnation; do not substitute cold-boot defaults.

When producing a Full artifact, `assembleSnapshotManifest` must replace inherited compatibility with this instance record and explicitly set the effective snapshot mode to Full, rather than carrying forward `rootfsOnly`. Apply this to both explicit Full snapshots and Full checkpoints created by `PauseSandbox`; the latter's public semantics remain unchanged. Missing or mismatched runtime metadata on a cold-booted descendant must fail capture before publication, not fall back to A's provenance. Existing legacy Full instances retain their current compatibility policy; the new record is mandatory for RootfsOnly cold-booted descendants and their subsequent lifecycle. This proposal does not relax Full restore admission.

```mermaid
flowchart LR
    A["A: RootfsOnly artifact<br/>disk provenance A"] --> B["B: Cold boot<br/>persist effective runtime tuple B"]
    B --> C["Full snapshot or PauseSandbox<br/>vmstate B + compatibility B"]
    C --> D["Restore on compatible B<br/>normal Full admission"]
    style A fill:#dbeafe,stroke:#2563eb
    style B fill:#ede9fe,stroke:#7c3aed
    style C fill:#fef3c7,stroke:#d97706
    style D fill:#dcfce7,stroke:#16a34a
```

### Runtime guarantees and constraints

| Aspect | Full snapshot (today) | Rootfs-only snapshot |
|---|---|---|
| Writable layer (disk) | Preserved | Preserved |
| Guest RAM | Preserved | Discarded |
| Processes at snapshot time | Restored in place | Not restored in the new instance; source resumes after capture |
| execd | Resumes with memory | Restarted by guest-init, re-probed by fastlet |
| User entrypoint | Never re-runs | Re-runs on every boot |
| `/run`, `/tmp` | Carried in memory image | Fresh tmpfs per boot (stale state masked) |
| Route/credentials | Host-side, unchanged | Host-side, unchanged |
| Resume latency | Milliseconds (restore) | Seconds (boot + readiness re-probe) |
| CPU compatibility | FMS + CPU template + exact Firecracker version | Architecture and cold-boot contract; application ISA must be supported |
| Artifacts | Pair (`_rootfs` + memory-sized `_snapfiles`) | Single `<id>_rootfs` image with metadata in OCI config (legacy two-image pairs still readable/deletable) |
| First-request latency | Guest network stack warm | ARP/neighbor caches cold; first request slower (observed pattern: sub-second settle) |

Explicit constraints:

- **Capability-gated per backend.** This proposal defined the OverlayBD (`rootfsOnlySnapshots`) path; native/S3 `RootfsOnly` parity landed in follow-up work under its own `nativeRootfsOnlySnapshots` capability gate. Unsupported nodes reject capture before side effects.
- **Template kind only.** `SnapshotKindCheckpoint + RootfsOnly` is rejected; `PauseSandbox` is untouched and keeps producing full checkpoints.
- **Kernel-present nodes.** Booting a rootfs-only artifact requires a usable node kernel asset under the searched kernel directories (`{vmmDir}/kernels`, `/opt/fast-sandbox/firecracker/kernels`, or legacy `/usr/local/share/firecracker`); in 1.x a missing exact `manifest.kernel.version` warns and falls back to an available kernel in those directories, while nodes with no usable kernel fail before VM boot.
- **Guest contract.** The injected guest-init is idempotent (verified by code audit: mount guards, tmpfs masking, stateless readiness loops). `bootstrap.sh` ships in the execd image outside this repository; its re-run behavior — notably the MITM CA trust-store installation — is an upstream contract item this proposal adds to the execd image's verification checklist. Application-level restart idempotency (locks, one-time migrations) is the user's responsibility and is documented as such.
- **Layer chain growth.** Each rootfs-only snapshot commits one new zfile layer over the inherited lowers; the 24-layer/16-layer squash with the never-merged `BaseLayers` boundary (`pack.go`) applies unchanged. Cheaper snapshots invite more frequent checkpointing, which accelerates chain growth and squash-driven blob pulls (`ensureLocalBlob`); per-mode squash thresholds remain an open tuning area.
- **One-directional artifact class.** A rootfs-only artifact cannot later be "upgraded" to a full pair: the memory of that moment is gone. Semantically this is the same as any missed snapshot; stating it prevents surprises.

### Tradeoffs, risks, and open questions

The main tradeoff is resume latency and process continuity in exchange for artifact weight, export speed, and CPU portability — accepted because the targeted use cases (workspace persistence, build-state checkpoints, template seeding) do not need running processes back. The main risks:

1. **Cold boot is a new production path.** The driver has never booted a VM outside the builder. Mitigation: the recipe is copied from the builder's proven sequence, and the boot branch is inert until a rootfs-only artifact exists.
2. **Filesystem and backend quiescence.** v1 requires confirmed guest freeze and a proven cross-layer barrier without snapshot-create. This is an enablement prerequisite, including bounded failure recovery, not a deferred correctness optimization.
3. **bootstrap.sh re-run semantics** is owned outside this repository; treated as a contract item with an E2E guard (repeated boots from the same artifact).

Remaining open questions: per-mode squash thresholds; whether `templateName`-addressed creation should require a label-based scheduling hint or rely on fastlet-side failure; and the pause-kind (checkpoint) rootfs-only variant as a separate follow-up proposal.

## Compatibility

- **Defaults preserve behavior.** `mode` absent or `UNSPECIFIED` means `Full` on every layer; all existing snapshots, manifests, and flows are byte-compatible. `platform.snapshotMode` absent means `full`, so every existing `VMManifest` decodes as before.
- **Existing resources.** Existing full-snapshot artifacts are unaffected and remain resumable by old and new drivers. Historical two-image RootfsOnly pairs remain readable and deletable alongside single-image `<id>_rootfs` publications (with `shared_snapfiles.go` eagerly copying out metadata and releasing the ublk device on first mount). New single-image RootfsOnly artifacts are only bootable by drivers that understand `io.fast-sandbox.rootfs-metadata: "v1"`; an older driver fails closed during resolution or restore validation rather than silently attempting a Full restore.
- **Version skew.** Old fastlets may ignore unknown JSON fields and silently execute Full. The controlplane must require an explicit rootfs-only capability before dispatch; the fastlet must verify local guest/storage prerequisites and validate the effective mode. Check the produced artifact mode before reporting success. Old controlplanes omit mode and continue using Full. Test real old binaries, not only rejecting stubs.
- **Guest/template compatibility.** The new private helper protocol and vsock device require builder/runtime/kernel support plus a validated template declaration and live handshake. Old templates are rejected for RootfsOnly capture, not silently upgraded; their Full behavior remains unchanged. Full templates containing the new vsock device must pass restore/reconnect coverage before being advertised as capable.
- **Public interfaces.** Additive only: proto enum plus one optional field on two messages; one optional CRD field with a default; internal protocol and runtime-contract structs gain one field. SDKs regenerate stubs (`make generate`); no SDK or CLI breaking change. `PauseSandbox`/`ResumeSandbox`/`CreateSandbox` requests are deliberately untouched (data-driven restore).
- **CRD validation.** `SandboxSnapshotSpec.Mode` uses an enum with `Full` default; immutability follows the existing one-shot spec convention rather than new CEL rules.

## Test plan

Unit (run anywhere, `make test SCOPE=unit`):

- Mode plumbing through all four contract layers, including `SnapshotSpecHash` covering the new field (request_id replay with a changed mode must be rejected).
- Validation matrix: `rootfsOnly` accepted for qualified OCI (and follow-up native) template-kind snapshots; rejected for `SnapshotKindCheckpoint`, unsupported guest/storage capabilities, and by the dispatch gate for a real old fastlet.
- `validatePackBundleMode` and `writeRootfsMetadataImage` single-image rootfs-only packing (no vmstate/memfile or `ublkd` requirement, OCI config digest/size validation); legacy-pair `materializeRootfsOnlySnapfiles` copy-out and immediate ublk unmount; `assembleSnapshotManifest` writing `snapshotMode` and `kernel.cmdline`; `allocatedUpperBytes` staging capacity accounting without the memory term; two-stage online pre-flush and strict reflink policy (`oci_upper_test.go`, `rootfs_preflush_linux_test.go`).
- Guest protocol state machines: thaw before freeze, duplicate messages, conflicting replay parameters, cancellation during blocking acquisition, expiry, lost acknowledgements, epoch changes, and stale generations. A terminal token never becomes held; no successor is admitted while compensation is pending.
- Full manifest assembly for cold-booted descendants: replace A compatibility with the persisted effective B tuple, set Full mode, preserve disk lineage, reject missing/incarnation-mismatched records, and ignore later changes to the node-installed VMM binary. Verify both template-kind snapshots and checkpoint-kind artifacts.
- Admission branch: `readPreparedOCIMetadata` dispatches on `platform.snapshotMode`; compatibility exemption applies only to `rootfsOnly`.

E2E and integration (Linux, root, KVM, ublkd, XFS StateRoot; skipped platforms reported):

- **Lifecycle:** create a sandbox from an OCI template → write a file and start a background process → `CreateSandboxSnapshot(mode=ROOTFS_ONLY)` → source resumes and its rootfs is writable again (measure freeze-to-thaw and ping gap) → create a new sandbox from the snapshot → the file is readable, the old process is gone, execd answers `/ping`, entrypoint re-ran (boot-marker file with a boot count), sandbox reaches `DataPlaneReady` via the re-probe path.
- **Repeat boots:** boot the same rootfs-only artifact twice (chain: snapshot the booted sandbox again) — guest-init and bootstrap re-runs stay healthy; layer chain stays ≤ 24 with squash firing and `BaseLayers` preserved (`oci_chain_e2e_test.go` pattern extended).
- **Consistency:** exercise buffered writes, fsync and rename under load; verify freeze blocks later filesystem mutations, captured file contents and checksums match the protected boundary, and the assembled image passes filesystem checks. Inject delayed VMM/ublk writes and a write between data/index copies to validate the stable capture interval without relying on RAM-dump latency. Inject flush errors; none may produce a successful snapshot. Application transaction consistency is not inferred from e2fsck.
- **Capture regression:** verify rootfs-only followed by Full on the same source, error propagation from the replacement I/O path, and rejection of unsupported runtime capabilities before freeze. Preserve existing Full requests and their memory output.
- **Cold-boot descendant round-trip:** A → RootfsOnly → cold boot on B → explicit Full snapshot → restore on compatible B, and separately B → `PauseSandbox` → `ResumeSandbox` on compatible B. Exercise cross-vendor CPU/template changes and supported Firecracker-version changes independently. Assert that both Full artifacts carry B compatibility and Full mode, retain A disk lineage, restore process state, and still reject incompatible Full destinations. Repeat after Fastlet restart and after changing the node-installed VMM binary while the source VM remains running; its recorded version must remain the one actually launched. This is separate from RootfsOnly-then-Full on the original source VM.
- **Control-channel delivery:** build a capable template, verify the manifest and live handshake, test cold boot and full-template restore/reconnect, then freeze rootfs while status and cleanup remain responsive. Reject old, metadata-only, incompatible-kernel/device, and helper-crashed templates without capture side effects.
- **Late completion:** delay actual Guest freeze and any introduced backend acquisition beyond cancellation, and verify compensating cleanup before admitting a successor. Separately time out drain/flush while underlying work continues and verify that no upper copy or unordered Resume occurs. Inject helper/Fastlet and relevant backend restarts and cleanup failures; verify stale requests cannot re-freeze or release newer protection, ambiguous sources remain quarantined, and no invalid artifact is published.
- **Portability:** boot a rootfs-only artifact in both Intel-to-AMD and AMD-to-Intel directions with compatible application ISA and guest kernel; a full snapshot from the same source still restores only on the compatible node.
- **Failure recovery:** inject failures and cancellation at freeze, Pause, barrier, either upper copy, Resume and thaw; test lost acknowledgements, expired leases, fastlet restart and VMM death. Verify release of any acquired protection, Resume, and thaw or an explicit unhealthy/lost result, with no partial publication. Kill mid-publish and retry using existing immutable-tag semantics. Missing kernel must fail before VM boot and clean up acquired resources.

Performance (state environment and cache state; reuse `scripts/integration-env.sh` instrumentation `vm_pause_window_ms`, `ping_max_gap_ms`, `checkpoint_dump_window_ms`): guest freeze-to-thaw and vCPU pause windows for rootfs-only vs full at 512MiB and 2GiB memory sizes, varying upper size and reflink availability; boot-to-first-request vs restore-to-first-request; artifact and staging sizes (no memory term); registry push bytes (one new layer vs layer + snapfiles).

Acceptance criteria: confirmed guest filesystem consistency and backend capture boundary, successful bounded source recovery or explicit failure, no snapshot/create invocation on the primary path, measured freeze and pause latency with an agreed workload-specific budget; boot-to-DataPlaneReady within the builder-calibrated budget; zero vmstate/memfile bytes in the bundle, staging, and registry; version-skew matrix behaves fail-closed; a cold-booted descendant produces Full snapshots and PauseSandbox checkpoints with its effective runtime compatibility and successfully restores them on a compatible destination.

## Rollout and rollback

Rollout is per-request opt-in and capability-gated; all four stages below are implemented on `main`. Delivery followed this progression:

| Stage | Deliverable | Exit gate |
|---|---|---|
| 1. Protocol and storage feasibility | Guest protocol state machine and replacement drain/completion/flush path | Both late-completion races and delayed writes covered |
| 2. Guest delivery | FSB helper, builder injection, private vsock wiring, manifest capability, and runtime handshake | New templates pass freeze/thaw and full-restore reconnect tests; old templates fail closed for RootfsOnly |
| 3. Runtime and contracts | Recovery journal, generation fencing, mode plumbing and generated outputs, kernel asset delivery, cold-boot path with durable instance compatibility records, Full descendant manifest refresh, and protected upper capture | Integration, failure injection, and real version-skew tests pass |
| 4. Opt-in enablement and post-GA optimizations | Single-image `<id>_rootfs` publishing with legacy-pair materialization, deployment-derived qualification (#225), online two-stage pre-flush and strict reflink policy (#333), and documentation updates | Consistency, portability, recovery, and near-zero downtime validation |

Keep `sandbox-snapshots.md`, `overlaybd-oci-sandboxes.md`, `artifact-manifest-reference.md`, and `pause-resume-snapshot-integration.md` synchronized with implementation changes, plus the execd-image reboot contract note. Guest freeze remains owned by FSB; execd only participates in the existing bootstrap/readiness contract.

Signals to monitor: snapshot success/failure rates by mode, boot failure and readiness-timeout rates for rootfs-only images, `snapshot.pre_flush`/`snapshot.freeze`/`snapshot.flush`/`snapshot.upper_copy` and boot-latency histograms, layer counts and squash frequency on chains, node kernel-asset coverage.

Rollback triggers: boot failures or readiness timeouts above budget, any consistency finding on frozen images, or version-skew confusion. Rollback first disables new `mode=ROOTFS_ONLY` requests and new creates from rootfs-only templates, then finishes or reconciles in-flight captures using the owning protocol version. Do not remove helpers, any introduced quiesce services, or recovery state while protection may still be held; no component downgrade is required because full snapshots are the untouched default. Limits: single-image and legacy-pair rootfs-only artifacts already in the registry cannot be booted by rolled-back drivers that predate their format, and their disk data is only reachable by booting a compatible driver from them or by re-snapshotting a sandbox that is still running from one. Kernel bundles left on nodes are harmless.

## Related links (optional)

- Reference model: E2B "Filesystem-only snapshots" (docs.e2b.dev/sandbox/filesystem-only-snapshots).
- Implementation anchors: `internal/runtime/firecracker/{snapshot_driver,rootfs_capture_linux,rootfs_coordinator,rootfs_qualification,rootfs_boot,kernel_cache,oci,oci_upper,oci_checkpoint,restore,driver,client}.go`, `cmd/fsb-vm/{create,pack,shared_snapfiles,overlaybd,build_firecracker}.go`, `internal/ocitemplate/{rootfs_metadata,pair,registry,upper}.go`, `internal/guestcontrol/`, `internal/artifacts/manifest.go`, `internal/runtime/firecracker/agent/hostready/kernel_assets.go`, `internal/fastlet/sandbox/snapshot.go`, `internal/controlplane/fastpath/snapshot.go`.
- Related FSEPs and guides: [FSEP-0002](0002-firecracker-multi-version-delivery.md), [FSEP-0005](0005-rootfs-only-create-overrides.md), `docs/guides/sandbox-snapshots.md`, `docs/guides/overlaybd-oci-sandboxes.md`, `docs/guides/snapshot-cpu-compatibility.md`, `docs/design/adr-fsb-vm-cli.en.md`.
- Completed follow-ups (tracked outside this FSEP): S3/native RootfsOnly parity (#181); deployment-derived qualification without `FAST_SANDBOX_ROOTFS_QUALIFICATION` (#185, #225); per-create CPU/memory overrides ([FSEP-0005](0005-rootfs-only-create-overrides.md), #231); legacy-pair eager materialization (#239); single-image `<id>_rootfs` publishing (#258); `firecracker-runtime` guest-kernel distribution (#327); online two-stage pre-flush and strict reflink policy (#333).
- Remaining follow-ups: pause-kind rootfs-only variant; optional live restack and no-Pause capture; per-mode squash thresholds; per-instance entrypoint override at boot.

### Pinned E2B references

- [Runtime capture and filesystem-only branches](https://github.com/e2b-dev/runtime/blob/e85b9f5f6de6c92b002f376b4f91b1652d3c942e/packages/orchestrator/pkg/sandbox/sandbox.go).
- [Snapshot request without memory path](https://github.com/e2b-dev/runtime/blob/e85b9f5f6de6c92b002f376b4f91b1652d3c942e/packages/orchestrator/pkg/sandbox/fc/client.go).
- [Optional-memory snapshot implementation](https://github.com/e2b-dev/firecracker/blob/621718e6fd6ec4f319c76ae8f61c85df7342f903/src/vmm/src/persist/mod.rs).
- [Guest freeze motivation: E2B PR 3019](https://github.com/e2b-dev/runtime/pull/3019).

### Pinned upstream Firecracker references

- Inspected revision: `2038188f145fb81b8d098147a10e9d9f392fd22f` (v1.16.1), static source inspection only; validate the actual deployed FSB build separately.
- [Snapshot ordering and output](https://github.com/firecracker-microvm/firecracker/blob/2038188f145fb81b8d098147a10e9d9f392fd22f/src/vmm/src/persist.rs).
- [Block preparation, logged drain errors, and completion handling](https://github.com/firecracker-microvm/firecracker/blob/2038188f145fb81b8d098147a10e9d9f392fd22f/src/vmm/src/devices/virtio/block/virtio/device.rs).
- [Async drain and backing-file sync](https://github.com/firecracker-microvm/firecracker/blob/2038188f145fb81b8d098147a10e9d9f392fd22f/src/vmm/src/devices/virtio/block/virtio/io/async_io.rs).
