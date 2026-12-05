# Using Sandbox Snapshots

A SandboxSnapshot takes a live checkpoint of a **running** Sandbox and
publishes it as a bootable image. After the snapshot succeeds, starting a
new Sandbox from it is an ordinary create whose `image` is the snapshot's
template name for native + S3, or the returned immutable OCI `manifest_ref` for OverlayBD + OCI. See [OCI live snapshots](overlaybd-oci-sandboxes.md#live-snapshot-api) for the UUID-based two-artifact flow.

```text
your Sandbox (running)
        │  CreateSandboxSnapshot (one call, returns immediately)
        ▼
  SandboxSnapshot CR  ──  kubectl get -w : Pending → Creating → Publishing → Succeeded
        │
        ▼
  CreateSandbox(image=<templateName>)  ──  new Sandbox boots from the checkpoint
```

During the snapshot the source Sandbox keeps running: the only interruption
is a sub-second pause while the memory is dumped (zero observable `/ping`
failures with a spill area configured).

The source remains running for both publication paths. OCI snapshots use a random UUID `snapshot_id`; `template_name` is optional and no image-name index is published. Native snapshots retain the named-index behavior described below.

## Incremental native Firecracker snapshots

Set `FAST_SANDBOX_NATIVE_MEMORY_DIFF=1` in the Fastlet container environment to enable Firecracker dirty-page tracking for native sandboxes restored after the setting takes effect. Tracking is disabled by default. Existing untracked VMs and native VMs started from root filesystem-only images continue to take Full snapshots.

The driver captures a memory Diff during the pause window when it has a valid baseline and the dump filesystem can distinguish holes from written zero pages. It resumes the VM before merging the Diff into a complete memory image. The store receives a self-contained snapshot that consumers can restore through the existing index, and publication still uploads the complete memory image.

On Linux, a tmpfs dump target (including a memory-backed Kubernetes `emptyDir`) always uses Full. With transparent huge pages, writing one guest page can make adjacent, untouched pages appear written. To capture a Diff, use a disk-backed spill directory that preserves sparse extents, or leave `FAST_SANDBOX_SNAPSHOT_SPILL_DIR` unset and use a suitable StateRoot.

If Firecracker rejects the tracking field as unknown during restore, the driver retries without the field. A missing or invalidated baseline makes the next capture Full. Remove the environment variable and roll out the Fastlet configuration to disable tracking for subsequent restores. Replace or restore an already tracked VM under the disabled configuration to stop tracking on that VM. Published snapshots remain restorable.

### Verification

Use the [Firecracker integration environment](firecracker-integration-env.md) with a disposable Linux host or guest that provides KVM, cgroup v2, OverlayFS, and XFS reflink. The cold-restore option removes the test snapshot's node-local image cache. Use an isolated cluster and artifact bucket with space for the golden image, the retained snapshots, and a cold pull.

In the disposable checkout, set `alsoStderr: true` in `config/logging/configmap.yaml` before bringing up the cluster, so the verifier can read the capture type from the Fastlet pod logs. Ensure the runtime stage of `build/Dockerfile.fastlet` includes `nslookup`, for example by adding the `dnsutils` package to its install step. Keep test environment adjustments local to the verification checkout. If Docker Hub is unreachable, preload MinIO and `minio/mc` in the test Docker daemon and follow the registry mirror setup in the integration guide. The `mc` container must use `/root/.mc` as its config directory so the integration script can persist its MinIO alias.

```bash
./scripts/integration-env.sh up
docker pull opensandbox/egress:latest
SNAPSHOT_NATIVE_MEMORY_DIFF=1 SNAPSHOT_COLD_RESTORE=1 ./scripts/integration-env.sh verify-snapshot
SNAPSHOT_NATIVE_MEMORY_DIFF=0 SNAPSHOT_COLD_RESTORE=1 ./scripts/integration-env.sh verify-snapshot
```

Keep the evidence directory from each run. The enabled run uses StateRoot for the dump. Confirm that `vm_snapshot_type` is `Diff` and check `vm_pause_window_ms` and the cold-restore digest check. The enabled run captures 64 MiB of random data, clears its first 4 KiB, and captures again. Each restored sandbox must match the complete source file digest saved for its capture in the evidence directory. With cold restore enabled, the verifier also checks each template’s manifest digest after delivery. For the disabled run, confirm that `vm_snapshot_type` is `Full` and that the cold-restore digest check passes. For a Full/Diff timing comparison, configure both runs to dump to the same filesystem. The pause-window counter covers Pause → Dump → Resume. Merge, publication, and cold restore have separate timings.

## Prerequisites

- The target Sandbox is `Ready` on a Firecracker pool.
- For native + S3, the node runtime-agent has a **write credential** for the artifact store
  (a `writeSecretRef` on the registry rule; without it snapshots fail with
  a Forbidden-family error and pulls keep working). Your platform operator
  provides this — on the integration environment `verify-snapshot` wires it
  automatically.

## Take a snapshot

**Imperative (gRPC, recommended)** — idempotent, with client-side
pre-checks:

```proto
CreateSandboxSnapshot(
  request_id    = "ckpt-2026-09-11-01",   // becomes the CR name; replay-safe
  sandbox       = { namespaced_name = { namespace: "default", name: "my-sandbox" },
                    expected_uid    = "<uid>" },          // optional, fences renames
  template_name = "my-app-v2",                             // the image name this
  mode          = SNAPSHOT_MODE_FULL                       // snapshot will get
)
```

- `request_id` is the idempotency key: resending the same request returns
  the current state; changing the intent under the same ID is a conflict.
- `template_name` is **global and permanent for the store**: after
  publishing, `my-app-v2` resolves to this artifact set. Pick it like an
  image tag (`my-app`, version or timestamp suffixes recommended).
- `mode` selects what the snapshot persists. `SNAPSHOT_MODE_FULL` (default,
  also when omitted) captures guest memory and device state so consumers
  restore in place. `SNAPSHOT_MODE_ROOTFS_ONLY` persists only the writable
  rootfs layer; consumers cold-boot from the disk (the entrypoint re-runs
  and processes running at snapshot time are gone). `ROOT_FS_ONLY` works on
  both publication paths: the assigned Fastlet must have advertised the
  matching rootfs-only capability in its heartbeat (`rootfsOnlySnapshots`
  for the OCI path, `nativeRootfsOnlySnapshots` for native + S3; otherwise
  the request fails deterministically with `UNIMPLEMENTED` instead of
  silently producing a Full artifact), and it is not available for
  `PauseSandbox` checkpoints.
  An absent, `UNSPECIFIED`, and explicit `FULL` mode are the same intent:
  replays keep working across the field's introduction, while changing the
  effective mode under the same `request_id` is rejected as spec drift.
- The call returns as soon as the intent is persisted (phase `Pending`);
  it does not wait for the dump. `GetSandboxSnapshot` reports the produced
  artifact class in `snapshot.mode` (`FULL` or `ROOT_FS_ONLY`), so clients
  can tell the two artifact classes apart.

**Declarative (kubectl)** — the controller drives the same flow:

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxSnapshot
metadata:
  name: ckpt-2026-09-11-01        # same name == same idempotent intent
  namespace: default
spec:
  sandboxRef:
    name: my-sandbox
    namespace: default
  templateName: my-app-v2
  mode: RootfsOnly                # Full (default) or RootfsOnly
```

## Watch it converge

```bash
kubectl get sandboxsnapshot ckpt-2026-09-11-01 -w
```

| Phase | Meaning |
| --- | --- |
| `Pending` | Intent persisted, not yet admitted by a fastlet (placement catch-up, retry window) |
| `Creating` | The pause window: VM paused, memory + disk dumped, VM resumed. Business-visible interruption lives here (sub-second with a spill area) |
| `Publishing` | Dump complete, VM already resumed; the artifact set is uploading |
| `Succeeded` | `status.manifestRef` / `artifactDigest` / `sizeBytes` describe the published set |
| `Failed` | Terminal. `status.conditions[Completed].reason` explains; retry with a **new** `request_id` |

gRPC polling: `GetSandboxSnapshot` (supports `expected_uid` fencing).

## Boot from the snapshot

Nothing snapshot-specific — the template name is just an image reference:

```bash
fastctl run my-sandbox-v2 --image my-app-v2 --pool firecracker-pool
# or: CreateSandbox(image="my-app-v2", pool_ref="firecracker-pool", ...)
```

The first create on a node pulls and verifies the artifact set into the
node cache (multi-GiB sets take seconds to minutes over the store/P2P
path); later creates on that node restore in milliseconds.

## Network policy on restore

The published manifest carries no policy record. What a Sandbox created
from a snapshot image enforces is decided by two channels, in a fixed
priority:

1. **Template state carry (capability-gated).** When the egress handler
   reports `templateStateExport`, the template bundle includes the source's
   opaque, sealed `policy.json`. The node lands it for the clone's first
   registration — strictly before the data plane becomes ready — and the
   landed record is authoritative: its revision is the source's, not the
   seed's. This is how a clone continues the source's converged policy.
2. **The create-request `actionBindings` (the seed).** A clone is a new
   policy subject; the bindings you pass are validated as on any create and
   seed its first registration. They decide the effective policy when the
   template bundle carries no state — the egress lacks the capability, or
   the landing degraded (logged, never fails the create).

`verify-policy` discriminates the channels by cloning with the *opposite*
binding (deny) while the template record is allow: a capability-carrying
egress must enforce the template's allow (source revision preserved); a
seed-only egress must enforce the deny.

Pause the source Sandbox first if you need to replay its bindings — they
are readable from the Sandbox spec until it is gone.

A resume of the *same* Sandbox (pause checkpoint) is different: its live,
relay-mutated policy rides the checkpoint bundle as the opaque
`policy.json` and is re-imported node-side before the data plane becomes
ready. That path never involves the control plane or the manifest.

## Rules of thumb

- **Same Sandbox, back-to-back snapshots**: allowed once the previous one
  reaches `Publishing` — no need to wait for the upload to finish.
  Attempts while it is still `Pending`/`Creating` are rejected
  (`FailedPrecondition`, no object created).
- **Same template name**: exclusive until the holder terminates. Reusing a
  name after `Succeeded` republishes under it (the previous set remains in
  the store but becomes unaddressable); prefer a fresh name per checkpoint.
- **After `Failed`**: issue a new snapshot with a new `request_id` (the
  object is one-shot). Nothing was made addressable by the failed attempt.
- **Deleting the snapshot** (`DeleteSandboxSnapshot` / `kubectl delete`)
  deletes the published rootfs and snapfiles manifests for OCI snapshots,
  then removes the CR and node-local staging. Failures keep the CR terminating
  for retry. Shared blobs are reclaimed by registry GC. Native + S3 retains
  its existing out-of-band artifact lifecycle.
- Template names are **global across namespaces**: two teams snapshotting to
  the same name overwrite each other's index (last writer wins).

## Troubleshooting

| Symptom | Cause / action |
| --- | --- |
| `Failed` with `Completed.reason=InsufficientStorage` | Node-local staging space cannot hold the artifact set; the snapshot was **rejected before the VM was ever paused** (a best-effort image-cache GC already ran). Free node space and re-issue with a new `request_id` — distinct from a genuine failure, nothing was interrupted or staged |
| `Failed: ... Forbidden`-family at publish | Agent has no write credential for the store; contact the platform operator |
| `Failed: SandboxNotFound` / `SandboxUIDMismatch` | Target was deleted or recreated under the same name; re-issue against the current Sandbox |
| `Failed: SnapshotLost` | The fastlet that owned the task restarted mid-flight; re-issue with a new `request_id` |
| `Failed: SnapshotDeadlineExceeded` | Wedged unadmitted or unobservable task timed out; fences released, retry |
| `FailedPrecondition ... retry once it reaches Publishing` | The Sandbox still has a snapshot in its pause window; retry after `Publishing` |
| Restore pulls are slow on the snapshotting node | Expected in v1: the snapshot deletes its local copies after publishing (same-node prewarm is issue #57) |

## Try it end to end

The integration environment exercises the entire flow, including the
fencing rules and artifact validation:

```bash
./scripts/integration-env.sh up
./scripts/integration-env.sh verify-snapshot
```

For the CRD field reference and gRPC details see
[SandboxSnapshot in the API reference](../reference/api.md); for the
internals (spill area, fence implementation, artifact layout, write
credentials) see the sections below.

---

## Appendix: how it works

- **Chain**: fastpath persists the CR and triggers the assigned fastlet
  directly; the controller converges (trigger/observe to terminal), pins
  observations to the trigger-time placement, and enforces terminal-phase
  monotonicity plus deadlines (10 min unadmitted, 45 min unobservable).
- **Pause window**: pause → rootfs reflink → vmstate/memory dump → resume.
  With `FAST_SANDBOX_SNAPSHOT_SPILL_DIR` pointing at a tmpfs/emptyDir
  (Memory)/local NVMe, the dump lands there and moves to staging after the
  resume — measured 7.2 s → 258 ms for a 512 Mi Sandbox on a network-backed
  StateRoot. Jailed VMs get the spill bind-mounted into the jail root at
  instance creation.
- **Artifacts**: byte-identical to SandboxTemplate builds
  (`<store>/<sha256(manifest)[:16]>/{rootfs.ext4,vmstate.snap,memory.snap,
  SHA256SUMS,manifest.json}` + `index/<sha256(templateName)>.json` written
  last). The manifest copies `machine`/`guestNetwork`/`kernel`/`platform.envs`
  verbatim from the source image (they describe the vmstate lineage that
  restore validates). Only the template-name index is written — never a
  default `sha256(image)` key, which would pollute the golden image.
- **Follow-ups**: [#56](https://github.com/opensandbox-group/fast-sandbox/issues/56)
  Phase 2 (publish and restore chains of memory diffs if upload bandwidth limits snapshot cadence),
  [#57](https://github.com/opensandbox-group/fast-sandbox/issues/57)
  same-node prewarm of a freshly published set,
  [#61](https://github.com/opensandbox-group/fast-sandbox/issues/61) overlap
  the manifest hashing with the dump window (per-file SHA256 currently
  serializes ~15.5 s before the upload starts).

## RootfsOnly runtime recovery

A failed RootfsOnly source recovery temporarily suspends its Proxy route without deleting the route generation. Fastlet resumes access only after runtime recovery and Infra checks succeed. The Proxy control API uses `POST /v1/routes/{sandboxUID}/availability?routeGeneration=...` with `{ "revision": <snapshot revision>, "suspended": true|false }`; stale revisions are rejected, and ordinary route publication cannot clear suspension. Permanent deletion still creates an irreversible generation tombstone. Deploy matching Fastlet and Fastlet Proxy builds when enabling this recovery path; an older Proxy does not implement the availability endpoint.

Once deletion is accepted, recovery serves cleanup only and never republishes access. The driver reconciles the capture fence under its lifecycle lock before releasing source resources. Heartbeats retry failed deletion; a transport error alone never establishes that the source VMM exited.
