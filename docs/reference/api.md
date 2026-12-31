# API reference

Fast Sandbox exposes Kubernetes CRDs for declarative lifecycle and a FastPath API over native gRPC or optional gRPC-Web.

## Version boundary

```text
CRD group: sandbox.fast.io
CRD version: v1alpha2
FastPath package: fastpath.v2
```

`v1alpha2` is the only canonical runtime representation. It removes the old
`infraProfile` reference in favor of inline Pool components.

## Sandbox

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: Sandbox
metadata:
  name: example
  namespace: fast-sandbox
  labels:
    owner: team-a
spec:
  image: docker.io/library/alpine:latest
  command: ["/bin/sleep"]
  args: ["3600"]
  poolRef: default-pool
  resources:
    limits:
      cpu: "1"
      memory: 2Gi
  expireTime: "2026-07-30T00:00:00Z"
  failurePolicy: Manual
  recoveryTimeoutSeconds: 60
  actionBindings:
    - handler: egress
      input: '{"defaultAction":"deny"}'
```

### Spec

| Field | Required | Meaning |
| --- | ---: | --- |
| `image` | Yes | Workload OCI image |
| `command`, `args` | No | User process override |
| `envs` | No | Kubernetes `EnvVar` array |
| `workingDir` | No | User process working directory |
| `expireTime` | No | Active runtime deadline while `Running`/`Resuming`; suspended on pause and replaced atomically on resume |
| `pausedRetention` | No | Immutable paused-checkpoint retention policy (`mode: Duration\|Unlimited`, `duration`); omission materializes `--default-paused-retention` (default 90 days) |
| `failurePolicy` | No | `Manual` or `AutoRecreate`; default `Manual` |
| `recoveryTimeoutSeconds` | No | Durable delay before recovery action; default 60 |
| `resetRevision` | No | Opaque monotonic reset trigger |
| `state` | No | `Running` (default) or `Paused`; `Paused` checkpoints the runtime to the artifact store and releases Fastlet capacity, flipping back to `Running` resumes the recorded checkpoint |
| `poolRef` | Yes | Same-namespace SandboxPool |
| `resources.limits` | No | ResourceAware per-Sandbox CPU and memory runtime limits; both are required together, and omission uses Pool defaults |
| `volumes` | No | Per-Sandbox persistent volume attachments mounted into direct Firecracker guests |
| `actionBindings` | No | Ordered atomic Handler/input list; order defines lifecycle invocation order |

User metadata is stored as ordinary Kubernetes labels. Labels under
`sandbox.fast.io/` are reserved for the platform.

### Status

| Field | Meaning |
| --- | --- |
| `observedGeneration` | Sandbox Spec generation represented by this Controller snapshot |
| `placement` | Assignment attempt, Fastlet name/Pod UID, and nested recovery deadline |
| `runtime` | Runtime state, concrete runtime generation, transition time/message, accepted reset revision, pause-attempt epoch, checkpoint address while `Pausing`/`Publishing`/`Paused`/`Resuming`, and `pausedExpireTime` while paused under `Duration` retention |
| `dataPlane` | Route state, route-generation fence, transition time, and message |
| `infraComponents` | Per-component name, `Starting`/`Ready`/`Failed`, transition time, and message |
| `volumes` | Per-volume attachment/mount state, transition time, and diagnostic message |
| `actionBindings` | Per-Binding Handler, `Pending`/`Applying`/`Ready`/`Failed`, transition time, and message |
| `conditions` | Aggregate `Ready`, `Suspended` (True only while durably paused), and `ResourceResolved`; an unadmittable per-Sandbox limit sets `ResourceResolved=False` without poisoning shared Pool scaling |

Runtime and DataPlane use separate state enums. Input digests, invocation IDs,
runtime IDs, and per-Handler fences remain internal and never appear in CRD
Status. `observedGeneration` means the Controller processed that Spec; current
convergence requires the aggregate `Ready` Condition to be `True` with its
`observedGeneration` equal to `metadata.generation`. A Binding transition time
comes from Fastlet and includes an internally observed `Ready -> Applying ->
Ready` cycle even if the Controller only polls the final `Ready` state.

### Pause and resume

`spec.state: Paused` checkpoints a Ready Sandbox to the artifact store
and releases its runtime. The CR, its UID/name identity, and
`status.runtime.checkpoint` survive while the Sandbox occupies no Fastlet
capacity; `status.runtime.state` moves `Ready -> Pausing -> Publishing -> Paused` (entering `Publishing` once local capture finishes and the runtime is released while the checkpoint uploads asynchronously, or jumping straight to `Paused` when publication completes inline). Pause is
durable-first: `Paused` is reported only once the checkpoint set is complete
in the store, and until then the Sandbox is neither usable nor resumable (unless locally cached on the producing Fastlet during `Publishing`).

Resume flips `state` back to `Running`; the Sandbox is scheduled again (possibly on a different Fastlet) and restored from the recorded checkpoint (`status.runtime.state: Paused -> Resuming -> Ready`). The checkpoint is one-shot: a successful resume clears it and commits a fresh runtime `expireTime` (explicitly supplied, or `now + --default-resume-timeout` when omitted; unlimited stays unlimited). While paused there is no placement, `status.runtime.pausedExpireTime` governs retention expiry (instead of runtime `expireTime`), mutating `expireTime` while paused is rejected, a template snapshot is rejected (it requires a running Sandbox), and deletion removes the checkpoint along with the object. `status.runtime.checkpoint` is authoritative only while the runtime state is `Pausing`, `Publishing`, `Paused`, or `Resuming` (`CheckpointActive`).

## SandboxPool

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxPool
metadata:
  name: default-pool
  namespace: fast-sandbox
spec:
  capacity:
    poolMin: 1
    poolMax: 3
    bufferMin: 1
    bufferMax: 2
  maxSandboxesPerPod: 8
  runtime: container
  sandboxResources:
    cpu: "1"
    memory: 512Mi
    pids: 256
  warmImages:
    - docker.io/library/alpine:latest
  actionHandlers:
    - name: egress
      targetHTTPPort: 18080
  infraComponents:
    - name: execd
      artifact:
        source:
          image:
            reference: ghcr.io/opensandbox/execd@sha256:<digest>
        mappings:
          - sourcePath: /execd
            targetPath: /.fast/components/execd/execd
      process:
        command: ["/.fast/components/execd/execd", "--port", "44772"]
        restartPolicy: OnFailure
        healthCheck:
          httpGet:
            path: /ping
          timeoutSeconds: 10
      endpoint:
        protocol: HTTP
        port: 44772
  fastletTemplate:
    spec:
      containers:
        - name: fastlet
          image: fast-sandbox/fastlet:dev
```

### Spec

| Field | Required | Meaning |
| --- | ---: | --- |
| `capacity` | Yes | Pool size and idle-buffer bounds |
| `upgradeStrategy.maxSurge` | No | Extra non-terminating Fastlet Pods allowed above the ResourceAware steady target during a rolling upgrade. Positive integer, defaults to `1`. |
| `maxSandboxesPerPod` | Yes | Fastlet-authoritative admission limit |
| `runtime` | Yes | Immutable runtime name |
| `sandboxResources` | Yes | Flat default CPU/memory limits and PID limit; `mode: ResourceAware` adds separate CPU/memory overcommit ratios |
| `warmImages` | No | Asynchronous cache inputs. Warm images pulled into the runtime image cache are protected from ordinary cache GC. Firecracker OCI template metadata can be evicted by the node's metadata LRU. |
| `infraComponents` | No | Inline immutable component definitions (`delivery: host-process` for Pod-loopback services without `artifact`, or guest-delivered `oci`/`archive` artifacts, process, health, and endpoint) |
| `actionHandlers` | No | Named Action Handlers (`targetHTTPPort` Pod-loopback HTTP receivers or `exec` Fastlet-local `execve` command templates) and lifecycle Hook subscriptions |
| `fastletTemplate` | Yes | Kubernetes Pod template for image, environment, scheduling, security, and sidecars; ResourceAware runtime-owner CPU and memory are Controller-derived |

For ResourceAware pools, `bufferMin` and `bufferMax` are thresholds measured in immediately placeable standard Sandbox slots. Crossing a threshold sizes that batch toward the integer midpoint. `status.upgrade` reports the target revision, the Pool's rollout phase, replica counts, and timestamps. See the [SandboxPool rollout design](../design/sandboxpool-scaling-and-rolling-upgrades.md) for the status contract and operation ordering.

For ResourceAware pools, `status.fastletRevision` and FastPath `PoolInfo.fastlet_revision` summarize the serving revision. They advance after outdated Fastlets stop admitting new work and the desired revision can serve on its own. Read `status.upgrade.targetRevision` for the rollout target.

Set `maxSurge` to a small value, starting with the default of `1`. Larger values can issue more Pod creates and associated API reads in one reconciliation and use more temporary cluster capacity. Increase the value according to available scheduling capacity and the desired rollout parallelism.

Mixed admission assumes old and new Fastlets can both serve the Pool's Sandbox requests. During the rollout, a request can land on either revision, including when the Pod template adds an Infra Component or ActionHandler. Use a separate SandboxPool when new requests require capabilities or policy changes unavailable on the old revision.

Runtime names are `container`, `gvisor`, `kata-qemu`, `kata-clh`, `kata-fc`,
`kata-dragonball`, and `firecracker`.

For Firecracker OCI references, prewarming is optional for Create. `status.warmImages[].cachedFastlets` counts Fastlets whose latest preparation verified and cached the required template metadata. A digest can reuse metadata within the same repository, transport, and credential scope. Tags require remote resolution. OCI prewarming requires a matching Fastlet and node `fsb-vm` toolkit with `prewarm` support. See [OverlayBD OCI sandboxes](../guides/overlaybd-oci-sandboxes.md#usage-notes).

LegacySlot is deprecated and remains available on a best-effort basis for basic placement and drain in existing Pools, including Pools that omit `mode`. Use explicit `mode: ResourceAware` for new Pools and for supported rolling upgrade behavior.

ResourceAware Pools retain the flat `cpu` and `memory` fields as default limits and add request-derivation policy.

```yaml
sandboxResources:
  mode: ResourceAware
  cpu: "2"
  memory: 5Gi
  pids: 256
  overcommitRatio:
    cpu: "8"
    memory: "1.25"
```

Requests are `ceil(limit / ratio)` and are not public caller input. A Sandbox
may override the default CPU and memory limits through `spec.resources.limits`
or FastPath Create. LegacySlot rejects per-Sandbox overrides.

In `ResourceAware` mode, the first container must not set CPU or memory
requests or limits. The Controller derives the default request from the Pool
ratios, the per-Fastlet commitment capacity as
`defaultRequest * maxSandboxesPerPod`, and the runtime-owner request/limit as
the larger of that capacity and one default Sandbox limit. Sidecars retain
their own independent Kubernetes resources. LegacySlot keeps explicit
first-container resources and existing aggregate overcommit behavior.

CPU and memory ratios are intentionally independent:

```text
request.cpu    = ceil(limit.cpu / overcommitRatio.cpu)
request.memory = ceil(limit.memory / overcommitRatio.memory)
```

CPU is compressible and the initial implementation uses live CPU signals for
observability rather than hard admission. Memory pressure can reclaim, stall,
or OOM workloads, so ResourceAware Fastlets additionally block new creates on
memory watermarks, PSI, OOM events, host pressure, or stale telemetry. This
gate does not reclaim, pause, migrate, or evict existing Sandboxes.

Pool status retains legacy top-level counters and adds `fastlets`, `resources`,
and `sandboxes` summaries. Resource `capacity`, `committed`, and `free` are
request-based commitment values, not host usage. `summaryObservedAt` records
the rate-limited summary observation. The `ScaleDownCandidate` Condition's
`lastTransitionTime` is the scale-down stabilization clock. Other Conditions
include `RuntimeReady`, `InfraReady`, and `RegistryReady`. When `poolMax`
prevents required scale-out, `CapacityAvailable=False` reports reason
`PoolMaxReached`; it returns True after demand fits within the replica limit.

`RegistryReady=True` reports successful validation and persistence of the Pool's compiled registry Secret, not propagation to every Fastlet or successful registry authentication.

See the [Infra Components reference](infra-components.md) for the complete
artifact, process, health, endpoint, validation, and revision contract.
See [Sandbox Actions](../concepts/sandbox-actions.md) for Binding, lifecycle
Hook, ordering, readiness, and recovery semantics.

## SandboxTemplate

SandboxTemplate declares a golden-image build for the Firecracker runtime: an
OCI source image, runtime injection, guest init, readiness, and output
artifacts published to an S3-compatible store. The build is executed by a
controller as a privileged Pod on a KVM node.

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxTemplate
metadata:
  name: ai-office-sandbox
  namespace: fast-sandbox
spec:
  image: registry.example.com/sandbox:v1.0.21
  kernel: vmlinux.bin
  machine:
    vcpu: "2"
    memory: "2Gi"
  entrypoint: ["/opt/gem/run.sh"]
  init: /usr/local/sbin/sandbox-init
  envs:
    - name: FOO
      value: bar
  readiness:
    warmupSeconds: 60
  output:
    rootfsSize: "30Gi"
    format: native
    publish: s3://sandbox-images/publish
    publishSecretRef:
      name: sandbox-images-readwrite
```

### Spec

| Field | Required | Default | Meaning |
| --- | ---: | --- | --- |
| `image` | Yes | — | OCI image reference to convert; becomes the byte-identical consumer-side addressing key |
| `indexKey` | No | — | Optional additional artifact-store index key alias for native object-store templates |
| `kernel` | Yes | — | Guest kernel name or version (e.g. `vmlinux.bin` or `6.18.36`) resolved from the shared node `firecracker.kernelPath` directory distributed by `firecracker-runtime` (`KERNEL_VERSION`/`KERNEL_URL` build args; legacy `/usr/local/share/firecracker` fallback retained in 1.x) |
| `machine.vcpu` | Yes | `"1"` | Snapshot VM vCPUs (resource quantity) |
| `machine.memory` | Yes | `"2Gi"` | Snapshot VM memory (resource quantity); restore requires ≥ this |
| `entrypoint` | No | `["tail","-f","/dev/null"]` | Guest business command as an argv list |
| `execd` | No | — | OpenSandbox execd image injected into the guest rootfs |
| `egressMitmCertificate` | No | — | Secret reference (`secretRef.name`, optional `key` defaulting to `ca.crt`) projecting a PEM `CERTIFICATE` bundle into `/opt/opensandbox/mitmproxy-ca-cert.pem`; requires `execd` |
| `init` | No | `/usr/local/sbin/sandbox-init` | Injected guest PID 1 (readiness marker + heartbeat) |
| `envs` | No | — | Literal `EnvVar` array written to `/etc/sandbox-init.env`; `valueFrom` unsupported, overrides the inherited image `Config.Env` per name, published verbatim in the manifest |
| `readiness.probe` | No | — | Custom gate first: `tcp://host:port` or `cmd://<command>` |
| `readiness.warmupSeconds` | Yes | `60` | Fallback time-based warmup |
| `readiness.healthCheck` | No | — | Fallback health command; empty uses image `CMD-SHELL` |
| `output.rootfsSize` | Yes | `"30Gi"` | Logical rootfs capacity (minimum, rounded up to SI GiB) |
| `output.format` | Yes | `overlaybd` | `native` for S3-compatible storage; `overlaybd` requires `output.publish: oci://...` |
| `output.mode` | No | `Full` | `Full` (VM + memory snapshot) or `RootfsOnly` (native object-store rootfs-only template) |
| `output.publish` | No for native; yes for OCI | platform store for native | `native`: S3-compatible target, e.g. `s3://bucket/prefix`, or omit to use the platform store. `overlaybd`: Repository-only `oci://registry/repository` required; tags and digests are rejected before starting a build Pod. The system generates a UUID per build; S3 is rejected |
| `output.publishSecretRef` | No for native; yes for OCI | — | Secret in the template's namespace: S3 keys for native; `.dockerconfigjson` for OCI |
| `output.prime` | No | — | Reserved: seed-node cache priming; not yet implemented |

Readiness precedence: custom `probe` → execd `/ping` → `warmupSeconds` +
`healthCheck`.

### Status

| Field | Meaning |
| --- | --- |
| `phase` | `Pending`, `Building`, `Succeeded`, or `Failed` |
| `mode` | Produced artifact snapshot mode (`Full` or `RootfsOnly`) |
| `conditions` | `BuildSucceeded` with reason/message on terminal states |
| `manifestRef` | Published manifest URI: `s3://…/<sha256(manifest)[:16]>/manifest.json` for native output; immutable `oci://registry/repository@sha256:...` snapfiles reference for OCI output |
| `artifactDigest` | sha256 of the manifest document itself |
| `lastBuildTime` | When the latest build completed |
| `observedGeneration` | Generation of the last applied build |

Build Pods run in the template's own namespace as
`<template>-build-<generation>`, owned by the template (deleting the
template cascades to its Pods via the garbage collector), pinned to
`sandbox.fast.io/kvm=true` nodes; editing the spec triggers a rebuild
(generation bump). Finished Pods are reaped after the build TTL (24 h). For OCI
output, the UUID is fixed in the build Pod: retries of that Pod reuse it,
while a new generation or replacement build Pod receives a new UUID. The two
tags are `<uuid>_rootfs` and `<uuid>_snapfiles`; `status.manifestRef` points to
the latest successful build. Applying an unchanged spec does not rebuild.


New golden snapshots (object-store and OCI/OverlayBD) configure free-page reporting by default; no template field is required. Existing snapshots need rebuilding to acquire it. See [Memory reclamation](../guides/memory-reclamation.md) for guest kernel support and compatibility.

See the [SandboxTemplate builder guide](../guides/sandboxtemplate-builder.md)
for the end-to-end workflow, artifact layout, and consumption contract.

## SandboxSnapshot

SandboxSnapshot is a one-shot live checkpoint of a running Sandbox: the
Firecracker driver pauses the VM, dumps the artifact set, resumes, and
publishes it to the artifact store in the SandboxTemplate layout, addressable
under `spec.templateName`. The spec is immutable by convention (CRDs ship without CEL for Kubernetes 1.22+ compatibility).

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxSnapshot
metadata:
  name: checkpoint-1            # == the create request_id (idempotency key)
spec:
  sandboxRef:
    name: my-sandbox
    namespace: default
    uid: ""                     # fastpath fills the live UID; mismatches fence
  templateName: my-app-v2
```

### Spec

| Field | Required | Meaning |
| --- | ---: | --- |
| `sandboxRef.name`/`namespace` | Yes | Target running Sandbox |
| `sandboxRef.uid` | No | Filled by fastpath from the validated object; a recreated same-name Sandbox fails the snapshot |
| `templateName` | For native; optional for OCI | Artifact-store index key the set is published under for native + S3 (global across namespaces, same pattern as SandboxTemplate `indexKey`); optional and unused for OCI index publication (OCI snapshots publish UUID tags and return immutable `status.manifestRef`) |
| `mode` | No | `Full` (default, guest memory + device state + disk) or `RootfsOnly` (writable rootfs layer only; consumers cold-boot) |
| `ttlSecondsAfterFinished` | No | Seconds after reaching `Succeeded`/`Failed` before the `SandboxSnapshot` CR is automatically deleted (`0` deletes immediately on completion) |
| `deleteManifestOnTTL` | No | When `true` (`false` by default), TTL expiration also deletes the remote OCI manifest(s) once dependent Sandboxes and child Snapshots drain |

### Status

| Field | Meaning |
| --- | --- |
| `phase` | `Pending` → `Creating` (pause window) → `Publishing` (upload only, VM resumed; locally consumable when `localConsumable=true`) → `Succeeded`/`Failed` |
| `mode` | Produced snapshot artifact mode (`Full` or `RootfsOnly`) |
| `triggered` | Placement + identity fence pinned at trigger time; observations and snapshot-create affinity resolve it across later reassignments |
| `fastletName`/`fastletPodUID`, `snapshotID`, `sandboxUID` | Placement projection and node-local task identity |
| `manifestRef`, `artifactDigest`, `sizeBytes`, `resourceLimits` | Immutable artifact facts; populated as soon as `Publishing` reaches `localConsumable=true` (OCI) and preserved on `Succeeded` |
| `localConsumable` | Whether the producing Fastlet holds pinned local OCI artifacts during `Publishing` so `CreateSandbox` / `CreateRootfsSandbox` can consume the snapshot before upload finishes |
| `conditions` | `Completed` (True on Succeeded; False + reason on Failed) |

Fences are split by resource: the **Sandbox** fence covers only
`Pending`/`Creating` (the pause window) — a snapshot in `Publishing` no
longer blocks the next snapshot of the same Sandbox. The **template-name**
fence holds to terminal. `Failed` never moved the store index, so nothing it
produced is addressable.

See the [Sandbox Snapshots guide](../guides/sandbox-snapshots.md) for the
pause window, spill area, artifact layout, and write credentials.

## FastPath v2

The protobuf contract is
[`api/proto/v2/fastpath.proto`](../../api/proto/v2/fastpath.proto).

| RPC | Semantics |
| --- | --- |
| `CreateSandbox` | Atomic durable intent followed by Fastlet admission; omitted completion waits for aggregate `READY`, explicit `RUNTIME_READY` returns early. For digest-pinned `oci://...@sha256:` images matching a same-namespace `SandboxSnapshot`, `Publishing` (`localConsumable=true`) enforces hard affinity (`Required`, `LocalOnly=true`, failing with `ResourceExhausted`/`Unavailable`/`FailedPrecondition` rather than drifting) and `Succeeded` applies soft affinity (`Preferred`) to the producing Fastlet |
| `CreateRootfsSandbox` | ResourceAware Firecracker create from a `RootfsOnly` `SandboxSnapshot` (`snapshot_name`, or CR-independent `artifact` + `source_limits`; `Publishing` with `localConsumable=true` under hard affinity, or `Succeeded` under soft affinity) or `SandboxTemplate`, pinning `artifactDigest` and applying CPU/memory overrides |
| `GetSandbox` | Fenced point-in-time live view from the assigned Fastlet |
| `ListSandboxes` | Lightweight CRD-backed identity/generation summaries with metadata filtering |
| `UpdateSandbox` | Asynchronously commit a typed desired-state mutation, complete ordered Binding replacement, or metadata upsert/delete; the returned generation is not an applied/Ready acknowledgement |
| `DeleteSandbox` | Submit declarative deletion |
| `GetSandboxDiagnostics` | Lifecycle and Fastlet diagnostics, not process stdout |
| `ResolveEndpoint` | Non-blocking resolution of a named component or raw user port in central/direct mode; requires live aggregate Ready |
| `CreateSandboxSnapshot` | One-shot live checkpoint of a Ready Sandbox; `request_id` is the idempotency key, sandbox fence until `Publishing`, template-name fence until terminal. Synchronously waits until the consumable point (`Publishing` with `local_consumable=true`, or `Succeeded` when local consumption is unavailable) before returning; returns `Pending` (empty `manifest_ref`) only when the initial trigger is transiently unavailable so the Controller can retry, returns a gRPC error on `Failed` (e.g., `ResourceExhausted` for `InsufficientStorage`), and preserves the durable intent on timeout/cancel for Controller convergence and idempotent replay |
| `GetSandboxSnapshot` | CR-backed phase/artifact/placement observation |
| `DeleteSandboxSnapshot` | Accepts deletion (`expected_uid` fenced); for OCI, deletes the published manifest(s) before the object disappears unless `retain_artifact=true`. Native store lifecycle is managed separately |
| `DeleteSnapshotManifest` | Synchronously and idempotently deletes remote OCI snapshot manifest(s) by immutable `manifest_ref` after CR TTL expiry, validating namespace registry rules and returning `FailedPrecondition` while active `Sandbox` or child `SandboxSnapshot` consumers remain |
| `InvokeHandlerAction` | Synchronously relays an opaque live request to a bound Pod-local `ActionHandler` on the assigned Fastlet (for example live egress policy reads and updates) |
| `PauseSandbox` | Persist `spec.state=Paused` (`expected_uid`/`expected_generation` fenced); completion (`PAUSED`, checkpoint durable) is observed via `GetSandbox` |
| `ResumeSandbox` | Synchronously validate placement (`Required` for `Publishing`, `Preferred` for `Published`), atomically commit `spec.state=Running`, a fresh runtime `expires_at_unix_seconds` (or `now + --default-resume-timeout` when omitted), and the new durable assignment, then invoke Fastlet restore with `READY` completion; warm/local-cache hits return `READY` immediately (clearing the checkpoint and canceling superseded `Publishing` uploads), while cold cross-host restores return `RESUMING` for `GetSandbox` observation; `expected_checkpoint_id` fences against a re-pause between read and resume |
| `GetPool`, `ListPools` | Runtime, fixed resources, components, capacity, and warm-image discovery |

### gRPC-Web over HTTP/1.1

Set `--fastpath-http-port=8090` on a `fastpath` or `all` controller to enable HTTP alongside gRPC. The default (`0`) serves FastPath RPCs over gRPC only. For access through the Kubernetes Service, expose the chosen port on `fast-sandbox-fastpath`.

The listener serves the same RPC methods using the [gRPC-Web protocol](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md). Java clients can use [Armeria](https://armeria.dev/docs/client/grpc/) with their existing generated stub:

```java
var fastpath = GrpcClients.newClient("gproto-web+h1c://localhost:8090/",
        FastPathServiceGrpc.FastPathServiceBlockingStub.class);
```

### Atomic Create

`CreateRequest` includes:

- `request_id`, namespace, image, Pool, command, args, environment, and working directory;
- absolute `expires_at_unix_seconds`;
- initial `metadata`;
- failure policy and recovery timeout;
- ordered `action_bindings` and a `CreateCompletion` boundary;
- optional ResourceAware `resources.limits` with CPU and memory supplied
  together.

The first CRD write contains the complete initial intent. A retry with the same
normalized intent is idempotent; a changed intent under the same request ID is
a conflict. Fast Sandbox does not extend an absolute expiry during retry.

### Metadata update and list

`UpdateRequest` carries `metadata_upsert` and `metadata_delete_keys`. A key is
preserved when absent, replaced when upserted, and removed only when explicitly
listed for deletion.

`ListRequest.metadata` has AND semantics. Filtering happens before bounded
pagination.

### Endpoint targets

`SandboxReference` uses namespace/name for lookup and accepts an optional
`expected_uid` identity fence. `EndpointTarget` is
exactly one of:

- `component_name`; or
- raw `port`.

Resolution never waits. A non-Ready live Sandbox returns
`FailedPrecondition`; stale/missing assignment state returns `Unavailable`.
The response contains one nested `endpoint` with the final component identity
(when applicable), protocol, and port, plus route generation, expiry, proxy URL,
and `X-Fast-Sandbox-Route-Credential`.

Central mode returns:

```text
Sandbox Proxy -> Fastlet Proxy -> Sandbox
```

Direct mode is for a trusted platform ingress:

```text
trusted ingress -> Fastlet Proxy -> Sandbox
```

Application `Authorization` is not consumed by Fast Sandbox route
authentication.

See [OpenSandbox integration](../guides/opensandbox-integration.md) for the
trusted direct-ingress contract.

## Error semantics

- local validation and no-capacity errors occur before CRD creation;
- only an explicit side-effect-free Fastlet rejection permits trying another
  Top-K candidate;
- ambiguous transport failure preserves and retries the durable assignment;
- ambiguous failures after CRD persistence leave the same assignment durable
  for idempotent retry and Reconciler takeover;
- no-capacity failures create no CRD, while conclusive side-effect-free
  rejection of every candidate deletes an intent newly created by that call;
- Delete is accepted before asynchronous finalizer cleanup completes;
- stale Pod UID, instance generation, assignment attempt, route generation, or
  route credential is rejected.
