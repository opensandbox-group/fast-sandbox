# Firecracker Integration Environment — Deployment Guide & Production Notes

> Scope: the single-host integration environment built by
> `scripts/integration-env.sh`, and the operational issues that matter when
> the same chain is deployed to a real cluster.
>
> Companion diagram: `docs/assets/firecracker-integration-environment.svg`
> (deployment forms, node-shared cache, XFS reflink layer).

## 1. What this environment is

A bare-metal KVM host running the full fast-sandbox Firecracker chain with
one command. **P2P is the standard data plane**: the kind cluster carries
TWO nodes, every node runs a runtime-agent with a node-local P2P daemon
(dart), and artifact pulls are on-demand (no preheat) — the first sandbox
create on each node pulls the golden snapshot set through the P2P gateway,
with the second node served by the first node's peer instead of the origin.

```
SandboxTemplate (builder Pod, in-cluster)
  → golden snapshot published to MinIO
  → node runtime-agent (DaemonSet ×2) — dart child per node
  → on-demand PinImage at the first sandbox create (presign → P2P:
     cache → peer → origin; origin fetched ≈ once per 4MiB block)
  → SandboxPool schedules fastlet Pods (×2, one per node, 5 slots each)
  → per-sandbox Firecracker VM restore (jailer --netns, shared snapshot)
  → execd :44772 /ping verified end-to-end (direct fastlet-proxy route)
```

One-liners:

```bash
./scripts/integration-env.sh up        # two-node env + P2P/dart (tasks 1-8)
./scripts/integration-env.sh verify    # 2 + 5 sandboxes; verify 4 = P2P evidence
./scripts/integration-env.sh verify-resource-aware # ResourceAware ledger + VM
./scripts/integration-env.sh verify-cgroup-oom     # VM memcg OOM; Fastlet survives
./scripts/integration-env.sh verify-snapshot  # live snapshot E2E (see below)
./scripts/integration-env.sh verify-policy    # relayed-policy lifecycle E2E (see below)
./scripts/integration-env.sh verify-all       # every verify flow in one session
./scripts/integration-env.sh status    # component health + P2P block_source counters (dart metrics)
./scripts/integration-env.sh down      # host left clean
```

`verify-all` runs the full battery in one go, ordered base delivery →
ResourceAware ledger → ResourceAware cgroup OOM → P2P → execd API → snapshot
→ pause → egress → policy, fail-fast with the usual log dumps and one final
stage-timings table. It assumes `up` has already built the golden image; the
snapshot step rebuilds images and rolls the control plane, and the egress step
recreates and finally removes its pool.

`verify-cgroup-oom` uses two disposable ResourceAware Pools. Each holds two native Firecracker VMs under one Fastlet Pod. The verifier reads the Pod and shared VM limits from the kernel, checks VMM leaf membership and exported host metrics, and exercises aggregate CPU throttling. The first case temporarily lowers the shared memory cap to inject an OOM. The second keeps the cap at 512 MiB and uploads distinct files to guest tmpfs until resident guest memory triggers a shared-pool OOM.

Both cases require a local OOM event at the pool, a kernel OOM kill, fewer live VMMs, and release of the dead VM's admission reservation before an explicit Delete. The same Fastlet Pod and container must stay Ready, answer a heartbeat, and create and delete a reachable replacement Sandbox. The verifier checks that deleting the Pool removes its resource subtree from the node. Set `CGROUP_CREATE_SAMPLES` to collect repeated sequential warm creates after recovery.

The injected case also freezes that test Fastlet, marks the Sandbox for deletion, kills its VMM, checks for its persisted record, and restarts the Fastlet container. The new instance must return an empty ledger and remove the old leaf, jail, and runtime record.

`KIND_SINGLE=1` falls back to one node (cache-only, no peer traffic);
`WARM_IMAGES=1` restores the preheat for fast delivery baselines.

`verify-snapshot` drives the full live-checkpoint chain (fastpath gRPC →
SandboxSnapshot CR → fastlet → Firecracker pause/dump/resume → runtime-agent
publish → restore from `image=<templateName>` → `/ping`), measures the pause
window and the `/ping` gap, exercises the reentrancy fencing (rejected
inside the pause window, admitted during `Publishing`), and validates the
published artifact set. See the
[Sandbox Snapshots guide](sandbox-snapshots.md); evidence lands in
`logs/snapshot-e2e-<ts>/`.

`verify-policy` drives the relayed-policy lifecycle (issue #129): a sandbox
created with a bootstrap deny binding is mutated in place through the
handler relay (`PUT /policy/{uid}` over the full fastpath
`InvokeHandlerAction` chain, then `GET` for the revision), paused and
resumed — the checkpoint bundle carries the persisted policy record as an
**opaque** `policy.json` (`POLICY_EXPORT`), the restore lands it before
data-plane-ready
(`POLICY_IMPORT` re-stamps the record), and the relayed allow policy (not
the CRD bootstrap) is enforced afterwards and survives an egress worker
restart. Relay mutations are subject-local: a clone created from the
template snapshot inherits the create-time CRD seed only, and template
snapshots never export (an export seals the source). Requires
`opensandbox/egress:latest` in local docker; evidence lands in
`logs/policy-e2e-<ts>/`.

`up` and the plain `verify` only prove execd `/ping` delivery. For execd
**protocol** usability in the guest (OpenSandbox issue #1695: `POST
/command` hangs on the snapshot while `/ping` works) run:

```bash
./scripts/integration-env.sh verify-execd-api   # execd API battery + verdict
```

It creates one sandbox, drives the execd HTTP API over the same
DIRECT_FASTLET_PROXY route the `/ping` probes use (`/ping`, `POST /command`
SSE across echo/pipe/sleep/false/missing command classes, malformed-JSON
400), then curls the guest `172.30.0.3:44772` straight from the slot netns
(no proxy at all) when the fastlet image ships busybox wget. Rows classify
each case PASS / RESPONDED / HANG / FAIL and the stage prints an explicit
verdict: `REPRODUCED #1695` (hang, with an init-stall vs stdout-tail
root-cause read) or `NOT REPRODUCED` (API fully usable).

## 2. Deployment topology (deployment forms)

| Component | Form | Node | Key mounts / wiring |
|---|---|---|---|
| MinIO | host Docker container | host | on the kind network (container IP = endpoint); publish + pull credentials |
| controller | Deployment (1 replica) | control plane | CRDs + RBAC + route-keys; Fast-Path gRPC :9090 |
| builder Pod | Job (on-demand) | either KVM node | /dev/kvm, /dev/net/tun, self-mknod loop devices, publish creds |
| firecracker-runtime | DaemonSet (per-node, **all nodes**) | every node (labels itself) | host-readiness loop: KVM/TUN/kernel/storage checks + firecracker asset install (v1.16.1 binary + jailer + bundled guest kernels under `assetsDir/kernels`) + applies the scheduling labels + FirecrackerReady condition; **cluster network** (not hostNetwork); UDS socket + StateRoot shared with fastlets; MinIO pull creds; orchestrates the dart child |
| node janitor (sidecar) | container in the firecracker-runtime pod | same pods | sweeps fastlet netns/tap/veth orphans + leaked VMM processes (hostPID; fastlets delegate over the node-cleanup UDS socket); containerd backend disabled here (the standalone config/janitor DaemonSet covers containerd runtimes) |
| DART daemon (P2P provider) | agent child process ×2 | inside each agent | prefix cache API :8145 (loopback), admin/metrics :8147, peer :9000 (pod IP); cache `cache/p2p-<node>` under the shared StateRoot |
| fastlet Pod | pool-managed Pod ×2 | one per node (anti-affinity) | profile hostPaths auto-injected; agent socket; registry plan |
| firecracker VM | per-sandbox microVM | inside fastlet netns | golden restore, guest eth0 172.30.0.3, execd :44772 |
| verify CLI | host binaries | host | fastctl + gen-endpoint + port-forwards |

Node labels: `sandbox.fast.io/kvm=true` (builder, hardcoded by the
SandboxTemplate controller) and `fast-sandbox.io/firecracker-node=true`
(agent/fastlet placement). Both are applied **by the firecracker-runtime
agent itself** once its host-readiness pass (KVM/TUN/kernel/storage checks
+ firecracker asset install) succeeds — the standalone
`scripts/firecracker-host-check.sh` runs the same checks on a bare host,
and the agent removes the labels again when a recheck sees the host
degraded. Caveat (inherent to the kata-deploy pattern): the labels persist
while the agent is NOT running — a dead/evicted agent pod or
`nodeReadiness.enabled=false` leaves the last-applied labels in place; the
recheck only protects a running agent against a degrading host.
On multi-node kind the
control-plane taint is removed by `up` so every workload can schedule on
both nodes — without it the P2P topology would strand one node and no peer
traffic could ever happen.

## 3. What `up` actually does (stage order matters)

1. **preflight + tooling** — installs kind/kubectl/jq/xfsprogs when missing.
2. **sysctl** — `fs.inotify.max_user_instances=8192`.
3. **images** — `make images` for 7 images + host `fastctl`/`gen-endpoint`.
4. **XFS StateRoot** — sparse loop image mounted at `/var/lib/fast-sandbox`,
   reflink probe, **before** `kind create` (the node bind-mounts it).
5. **kind cluster** — TWO nodes with KVM/tun/shm/StateRoot passthrough;
   control-plane taint removed (both nodes
   schedulable). `KIND_SINGLE=1` strips the worker (cache-only).
6. **MinIO** — on the kind network (container IP), not the host gateway:
   docker-proxy reachability from the kind bridge is unreliable.
7. **credentials** — publish secret (builder), agent registry.json (pull),
   pool registry (fast-sandbox-registry), agent endpoint ConfigMap.
8. **CRDs + controller** — `config/all-in-one`, images loaded into kind.
9. **agent + node readiness** — the agent DaemonSet lands on every node
   and runs its readiness pass: host checks (KVM/TUN/kernel/StateRoot),
   firecracker asset install onto the hostPath, then the scheduling
   labels + FirecrackerReady condition per node. `up` waits for both per
   node before any fastlet scheduling.
10. **agent data plane** — readiness = POST /v1/health with a real podUID (read routes
    are POST-only and validate caller identity); per node: dart admin
    `/healthz`, agent health `p2pUp:true`, and the P2P **roster** must
    converge to all agent pods (DNS discovery via the headless Service).
11. **template build** — builder Pod → publish → manifest assertions
    (index/manifest/artifactDigest/sizeBytes/guestNetwork).
12. **pool** — 2 fastlet pods (poolMin=2, podAntiAffinity spreads them one
    per node). Default **on-demand** (no warmImages): the first sandbox
    create on each node pulls through the P2P gateway. `WARM_IMAGES=1` preheats both
    nodes and captures the same P2P evidence at `up` time.

## 4. Verification and the delivery baseline

`verify` creates 2 probe sandboxes, then a 5-sandbox batch (7 total across
two fastlets). Every sandbox is probed **end-to-end** by resolving the port
route with `DIRECT_FASTLET_PROXY` (the assigned fastlet-proxy, resolved from
the durable assignment annotation) and curling execd /ping straight to it —
no central sandbox-proxy, no dependency on the eventually-consistent
`status.placement` projection. Finally everything is deleted and leases
drained + jails cleaned are asserted.

Key timing nodes (all in ms, logged to `$WORK/run.log`):

```
key node: golden restore of '<sbx>'            (driver-internal, precise)
  total=33ms  rootfs=0.6ms (reflink)  launch=20ms (VMM exec)
key node: end-to-end latency (run → execd /ping)
  t(run)/t(run-done)/t(probe)/t(ping) epoch-ms
  run RPC = 55ms   queue-to-probe = ...   first-200 = ...   total = ...
key node: proxy-chain /ping latency (same route reused)
  cold /ping / warm /ping    (chain setup vs steady state)
```

Baseline on the reference node (XFS StateRoot):

- **run RPC ≈ 55 ms** (control plane create + VM restore 33 ms), flat under
  concurrency.
- **first-200 ≈ 0.2-0.8 s on a cold sandbox**: the guest's first request
  after a snapshot resume. The VM and execd resume instantly (33 ms), but
  the guest's network stack takes roughly a second to serve — this is a
  guest-side post-restore settle window, not control plane, proxy, or host
  behavior (a gateway-ARP refresh attempt was measured and falsified). The
  second request is single-digit ms.
- **warm chain ≈ 7-9 ms** (direct fastlet-proxy path).
- `queue-to-probe` grows under sequential batch probing: it is the probe
  order, not system latency.

### 4.1 On-demand loading and the P2P evidence (stage 2)

The default flow is **on-demand** (`WARM_IMAGES=0`): the agent cache starts
empty and the first sandbox create on each node triggers the pull. The
firecracker driver asks the node runtime-agent for the image at create time
(`PinImage` proxy) when the local cache misses — a create never fails with
"image not ready" without trying the pull first. Artifact bytes flow
`agent → presign → GET <dart>/dart/<url>`; the P2P gateway serves from
its block cache, then its peers, and only then the origin.

`verify` ends with **stage 4 — P2P evidence**, read from each node's DART
admin plane (`dart_block_source_total{source="cache|peer|origin"}`):

- every node that served traffic contributed to a cluster total;
- the cluster origin counter must equal the published artifact set's block
  count (±4): rootfs/vmstate/memory pulled once per 4MiB block, not once
  per node;
- with ≥2 active nodes the peer counter must be > 0 (the second node's
  pull came from the first node's peer, not the store).

Reference result on the test host (alpine:3.19 golden set, 897 blocks):

```text
p2p evidence (verify delivery): expected origin=897 blocks;
  cluster origin=897 peer=513 cache=0 active-nodes=2
```

- `origin=897` — the S3 store was fetched exactly once per block across
  both nodes;
- `peer=513` — 57% of the second node's cold pull was served by the first
  node's peer;
- `cache=0` is expected in this flow: each block passes through the P2P
  layer once on its way to the agent's committed cache (origin), and later
  sandboxes read the committed files, not P2P blocks again. The cache counters
  only move when a block is re-read through the gateway (e.g. after a
  cache purge).

Delivery timing with on-demand loading (two nodes, XFS StateRoot):

- first create on a node: run RPC ≈ 80-100 s — the cold pull of the
  3.6 GiB set plus the ~33 ms restore. Subsequent creates on the same
  node are unaffected (committed agent cache): run RPC ≈ 53-66 ms.
- `verify 1` therefore takes ~1.5-2 min once per environment; every later
  `verify` run is sub-10 s until `down` purges the caches.

## 5. Key implementation decisions (learned the hard way)

- **MinIO joins the kind network**; endpoint = container IP. The kind
  gateway + docker-proxy path fails on some hosts (firewalld/hairpin).
- **No vhost-vsock passthrough**: the driver only probes /dev/kvm and
  /dev/net/tun; mounting /sys/.../vhost-vsock breaks kind create on hosts
  without the device.
- **CRI pods lack the host /dev**: the builder and the firecracker driver
  `mknod` /dev/loop* themselves (privileged, CAP_MKNOD) before loop mounts.
- **fastctl `get -o json`** encodes the full `GetSandboxResponse` with
  standard encoding/json (underscore keys, numeric enums): state lives at
  `.sandbox.runtime.state` / `.sandbox.data_plane.state` (READY == 4).
- **fastctl `exec`** is a subcommand of `opensandbox` and requires a
  declared `execd` Infra Component. This environment has **no
  infraComponents** (execd is baked into the golden snapshot), so the probe
  uses the **port route** (`/v1/sandboxes/{uid}/ports/44772`) with
  `DIRECT_FASTLET_PROXY` access mode: fastpath resolves the assigned
  fastlet from the durable assignment annotation (written synchronously at
  create), and curl goes straight to that fastlet-proxy — this bypasses the
  sandbox-proxy's `status.placement` dependency entirely.
- **The central sandbox-proxy route resolution depends on the serialized
  controller status projection**: `Index.UpsertSandbox` and
  `ResolveFresh` read `status.placement`, which the sandbox controller
  (single worker at the time) projected one sandbox at a time — batch
  first-requests through the central proxy grew ~0.5 s per sandbox. See
  the integration environment measurements: with DIRECT_FASTLET_PROXY the
  batch first-200 is flat, no serialization.
- **A full pool is rejected before the CR exists**: fastpath
  `CreateSandbox` returns `ResourceExhausted` when no fastlet has capacity,
  so demand-driven scale-out can never trigger through the API — the pool
  must be pre-sized (`poolMin=2`) for the 7-sandbox batch.
- **warm-pull idempotency is per-fastlet**: two fastlets warming the same
  image collided in the agent journal ("request id committed by pod X");
  the key is now `warm-pull-<podUID>-<image-sha>`. On-demand creates reuse
  the same pod-scoped key, so concurrent/replayed creates and warm pulls
  dedupe in the agent journal instead of double-pulling.
- **Control-plane taint strands the P2P topology**: multi-node kind keeps
  `node-role.kubernetes.io/control-plane:NoSchedule`, which silently
  concentrated every workload on the worker — `active-nodes=1` in the P2P
  evidence was the tell. `up` removes the taint so agent/fastlet/builder
  schedule on both nodes.
- **The agent must not use hostNetwork**: its dart child discovers peers
  through the cluster DNS; the hostNetwork pod resolved the headless
  Service against the node's resolv.conf ("server misbehaving" from docker
  DNS) and the roster never converged. The agent now runs on the cluster
  network and resolves the Service FQDN.
- **A normal pod's hostname is its pod name**: the stable HRW identity
  (and the per-node P2P cache directory name) comes from the node's
  `/etc/hostname`, mounted into the agent DaemonSet. hostNetwork used to
  provide it through the node UTS namespace.
- **Creates do not pin; warm pulls pin once**: a cached image never
  touches the agent at create time, so every `DeleteSandbox` unpin keeps
  the reference count balanced (the pod-level warm pull is the single
  pin). A cold create pulls with the pod-scoped warm key and still only
  accounts for that one pin.
- **The first request after a snapshot resume takes ~0.5-1 s** even though
  the VM and execd resume in ~33 ms: the guest's network stack needs a
  settle window before serving. A gateway-ARP refresh (raw-socket announce)
  was implemented and measured — no effect, the mechanism is guest-kernel
  post-restore processing, not a stale neighbour table. Compressing it
  requires guest-side work, not host data-plane changes.

## 6. Issues to watch in a REAL deployment

### 6.1 Host / kernel prerequisites
- **cgroup v2 is mandatory** for kind (kubelet fails to create the
  `kubepods` cgroup on v1 hosts). Enable via
  `systemd.unified_cgroup_hierarchy=1` + reboot; verify
  `docker info` shows `Cgroup Version: 2`.
- **KVM**: `/dev/kvm` present, `grep -c vmx /proc/cpuinfo` > 0; node kernel
  and the snapshot's `compatibility.hostKernel` should match the bake host.
- **loop devices** on the host for the XFS loop image; the builder/driver
  create their own nodes inside pods (see §5).
- `fs.inotify.max_user_instances` ≥ 8192 (kubelet/containerd watchers).

### 6.2 StateRoot filesystem — the single biggest latency lever
- Put the node StateRoot on **XFS with `reflink=1`** for short native snapshot pauses. With OCI disabled, Fastlet startup and node readiness require XFS and an actual reflink clone; missing GNU coreutils or disabled reflink blocks startup. With `FAST_SANDBOX_OCI_ENABLED=true`, XFS/reflink validation is skipped with a warning: native templates can still require full rootfs copies, increasing create latency and snapshot pause time. Set the variable on both the Fastlet and runtime-agent to relax both checks; the standalone host-check script accepts the same variable. Directory preparation and the node's minimum free-space requirement remain enforced. A per-instance rootfs CoW clone takes ~1 ms instead of a multi-GiB copy.
- The cache, the agent journal, and the per-sandbox jails **must share one
  filesystem** (reflink only works within a filesystem) and one StateRoot
  (`/var/lib/fast-sandbox/firecracker`) across agent + all fastlets.
- Size: sparse rootfs (2 GiB declared) × concurrency + snapshot cache;
  monitor real usage (`du`, not `ls` — sparse).

Existing ext4/Btrfs deployments adopting XFS must drain sandboxes and stop Fastlets before migrating. Preserve the old StateRoot, provision an XFS mount with
`scripts/firecracker-xfs-stateroot.sh --loop`, copy the preserved state into
the new mount, and restart the runtime Pods. Do not format an existing state
disk or mount over live sandbox state.

### 6.3 Cold-start measurement pitfalls
- Reusing an already-Ready sandbox makes `run → first-200` meaningless
  (the create is skipped and the warm guest answers in ms). The verify
  deletes leftovers first — a 9 ms run RPC with a 33 ms restore is the
  tell-tale of a reused warm sandbox.
- 2s-poll waits drown sub-second numbers: use the 10 ms `wait_until` for
  baseline waits.
- Distinguish VM cost (driver `total`, ~33 ms) from the guest's
  post-restore settle (~0.5-1 s, first request only) and the steady-state
  chain (~8 ms).
- Sequential probing: report first-200 from each sandbox's own probe start
  (`t(probe)`), not from its create return — the latter accumulates the
  earlier sandboxes' probe/reporting time and fakes linear growth.

### 6.4 Node asset installation (the agent readiness loop)
- The agent downloads firecracker from GitHub releases — fine for the
  integration env, **not** for production: use a private artifact mirror,
  pre-baked node images, or signed hostPath assets, and pin
  `nodeReadiness.fcVersion` in the agent config
  (config/dev/agent-config.yaml; the download short-circuits when the
  assets are already installed and verified).
- The runtime image bundles the pinned guest kernel (`KERNEL_VERSION`/`KERNEL_URL` build args) and installs it under `{assetsDir}/kernels` (default `/opt/fast-sandbox/firecracker/kernels`), which is shared via `firecracker.kernelPath` between `sandboxtemplate-builder` and Fastlet (full snapshots bake the kernel into memory, while rootfs-only snapshots cold-boot from this shared directory). The firecracker binary **must match the bake-time firecracker version** (restore compatibility) and the assets must exist before any fastlet starts — the readiness labels only appear after the asset install verifies. Operators can override `firecracker.kernelPath` in `runtime-environments.yaml` with a custom directory or legacy single kernel file path.

### 6.5 Network & multi-node
- Per-clone netns: each sandbox gets a slot IP in the fastlet pod netns;
  guest eth0 is the baked 172.30.0.3 (clone model) — reachability is
  **per-fastlet-pod**, plan probes/access accordingly.
- On multi-node clusters every node needs: the agent DaemonSet (which
  self-checks and self-labels), KVM passthrough (or a device plugin), and
  the XFS StateRoot (per-node local disk, not a shared NAS — reflink and
  jailer chroot are node-local by design).
- The agent is **per-node**; a node's cache is single-copy (PinImage
  dedup). The agent socket + StateRoot hostPath must be mounted
  identically in the agent DaemonSet and every fastlet.
- **P2P peers ride the cluster network**: the agent runs without
  hostNetwork so the dart child can resolve the headless Service; the
  peer listen binds the pod IP (`status.podIP`) and peers reach each
  other across nodes through the CNI. The dart admin/metrics plane binds
  the pod loopback and is unauthenticated — it belongs inside the cluster
  trust domain (upstream model).
- **P2P block caches are per node, even on a shared StateRoot**: two node
  containers may mount the same host filesystem (kind), but two arenas
  must never share a directory — the agent keys the cache by node
  (`<stateRoot>/cache/p2p-<node-hostname>`). `down` purges the whole
  `cache/` tree. The directory was renamed from `cache/dart-<node>` when
  the config became provider-generic; an in-place upgrade leaves the old
  directories behind (purge semantics unchanged — delete them once, or
  let the block cache re-warm).

#### 6.5.1 The `p2p:` config (peer-distribution providers)

The agent config carries one `p2p:` section with two **mutually
exclusive** providers — exactly one of {disabled, dart, external} is
active (configuring both is a startup error):

| Mode | Config | Behavior |
|---|---|---|
| disabled (default) | omit `p2p` | direct header-signed S3 pulls, no listeners |
| dart | `p2p.dart.addr` non-empty | agent starts the node-local dart child; pulls route through its prefix API, direct-S3 fallback on failure |
| external | `p2p.gateway.addr` non-empty | no child process; pulls route through an incumbent P2P gateway |

```yaml
p2p:
  dart:                     # mode "dart": node-local child process
    addr: http://127.0.0.1:8145
    bin: dart
    admin: 127.0.0.1:8147
    cacheSize: 8GiB
    discover: dns:dart.fast-sandbox-system.svc.cluster.local:9000
    # selfID: stable HRW identity; empty = the node hostname file
  gateway:                  # mode "external": an already-running gateway
    addr: http://127.0.0.1:7500
    routePrefix: /peer-blocks/   # the gateway's presign route; empty = "/dart/"
```

Notes:

- The pull contract is provider-agnostic: presign on the agent, then
  `GET <addr><routePrefix><presigned-url>`; metadata (index/manifest)
  always stays on the direct header-signed path so 404 semantics survive.
- Health reports the active provider as `p2pUp` (dart: admin-plane probe;
  external: gateway reachability).
- The old top-level `dart:` section still parses for one release (loads
  with a deprecation warning, behaves as `p2p.dart`).

### 6.6 Control plane behavior to know
- **fastpath fast-path rejects, never queues**: a full pool →
  `ResourceExhausted` before the Sandbox CR exists. Either pre-size the
  pool (`poolMin`), or accept a queuing layer in front of the API.
- **Sandbox status schema is API-versioned** (the sandbox-actions refactor
  moved `status.assignment.*` → `status.placement.*`, `runtimeState` →
  `runtime.state`); pin tooling/CLI versions to the control plane.
- The pool controller injects runtime plan / registry / infra into fastlet
  pods; changing `runtime-environments.yaml` rolls fastlets and requires
  re-`up` in this environment.

### 6.7 Credentials & security (production hardening)
- This environment uses dev route-keys and MinIO AK/SK literals; production
  must use a secret manager for: publish creds (builder), pull creds
  (agent), pool registry secrets, and route-signing keys.
- `privileged` fastlet/builder pods + hostPath `/var/lib/fast-sandbox`,
  `/dev/kvm`, `/dev/net/tun`: scope with PodSecurity admission, avoid
  whole-`/dev` mounts, and run node components with read-only root
  filesystems where possible.
- Route credentials are short-lived and signed (Ed25519); keep clocks in
  sync (NTP) — expiry checks are wall-clock based.

### 6.8 Images & artifact store
- Pin image tags (`:dev` in this env) to digests in production; `kind load`
  is a dev-only distribution mechanism.
- The artifact store must be S3-compatible with immutable,
  digest-addressed objects (`index/<sha256(image)>.json`). Publish and
  pull credentials should be separate (write vs read-only).
- The store endpoint must be reachable from: builder Pod, agent DaemonSet
  (both in-cluster) — a host-side MinIO needs the same routing story as the
  kind-network container-IP trick.
- The agent hands the P2P gateway **presigned** origin URLs (SigV4 query signing, ~1 h
  TTL); the access key pair never leaves the agent. The presigned signature
  is validated server-side by real MinIO/OSS in the live checks
  (`internal/runtime/firecracker/agent/live_minio_test.go`,
  `FS_LIVE_MINIO_*` env) and end-to-end in every `up` (the origin counter
  moving exactly once per block is itself signature evidence).
- The image cache `<StateRoot>/images` is shared by every Fastlet on the
  node, and each Fastlet runs its own cache GC. A Fastlet publishes the
  images it needs kept (its warm images, in-flight deliveries, and images
  used in the last hour) to `<StateRoot>/pins/<pod-uid>.json`; every GC
  keeps the images in pin files refreshed within max(3 × GC interval,
  30 min), besides the images that Sandbox state references. A directory
  without its committed `manifest.json` that was written in the last 30
  minutes is a pull in progress and is never removed. Entries count their
  allocated bytes against the 20 GiB cache limit.

### 6.9 Logging & failure forensics
- Every stage writes `$WORK/logs/`; failures dump component logs to
  `failure-<task>-<ts>.txt` before exiting — keep this contract in
  production (collect pod logs + serial consoles on builder/fastlet
  failures; the KVM failure scene is in the serial console, not klog).
- `environment.txt` snapshots tool versions + endpoints at `up` start.

## 7. Environment variables (all optional)

| Variable | Default | Meaning |
|---|---|---|
| `WORK` | `$PWD/.integration-env` | workspace + logs |
| `KIND_CLUSTER` / `KIND_NODE_IMAGE` / `KIND_RETAIN` / `KIND_SINGLE` | firecracker / - / 0 / 0 | kind knobs; mirror override, retain-for-debug; 1 = single node (no worker, no peer traffic) |
| `MINIO_PORT` / `MINIO_AK` / `MINIO_SK` / `MINIO_ENDPOINT` | 9000 / ... | store credentials; endpoint auto = container IP |
| `SBX_IMAGE` / `EXECD` / `FC_VERSION` | alpine:3.19 / execd:1.1.0 / v1.16.1 | the chain keys |
| `WARM_IMAGES` | 0 | on-demand is standard: no pool preheat, the first sandbox create on each node pulls the artifact set through the P2P gateway (peer distribution across the two nodes), evidenced in verify 4. 1 restores the preheat for fast delivery baselines |
| `CONCURRENCY` | 5 | per-fastlet slot capacity for the batch |
| `EXECD_API_SBX` | sandbox-execd-api | sandbox name used by `verify-execd-api` |
| `EXECD_API_KEEP_SANDBOX` | 0 | 1 keeps the sandbox + jail after the battery and prints the guest-console (firecracker.log) tail command for execd-side diagnosis |
| `DEBUG_PROBE` | 0 | print every probe attempt (resolve/host/curl code) for the batch window |
| `XFS_STATEROOT` / `XFS_SIZE` | 1 / 24G | reflink layer on/off, virtual size (24G default fits two nodes' caches) |
| `SKIP_TOOL_INSTALL` / `SKIP_LEFTOVER_CLEAN` | 0 | manual tooling / refuse auto-rebuild |
