# Scheduling and capacity

Fast Sandbox uses local scheduling Registries for low-latency placement and Fastlet atomic admission for correctness.

## Fixed Pool model

One SandboxPool fixes:

- runtime;
- Sandbox CPU, memory, and PID limits;
- an immutable compiled Infra Component revision;
- `maxSandboxesPerPod`;
- warm images;
- Fastlet Pod template;
- minimum, maximum, and buffer sizing.

Runtime, resource, and Infra profiles are immutable because changing them would alter the meaning of already assigned Sandboxes.

## Logical capacity and physical budget

`maxSandboxesPerPod` is always a hard Sandbox-count boundary. It limits runtime
state, network namespaces, file descriptors, and control-plane bookkeeping in
addition to CPU and memory.

### LegacySlot

LegacySlot is deprecated and available on a best-effort basis for existing Pools. A flat `sandboxResources.cpu` and `.memory` profile keeps the slot model. The first Fastlet container may declare an explicit aggregate request and limit, including a limit lower than the sum of per-Sandbox limits. Use ResourceAware for new Pools and supported rolling upgrade behavior.

### ResourceAware

An explicit `sandboxResources.mode: ResourceAware` selects the resource-aware
model. Flat CPU and memory are default per-Sandbox limits; separate Pool ratios
derive requests:

```text
defaultRequest = ceil(defaultLimit / overcommitRatio)
```

Callers may provide different per-Sandbox limits. Their requests are derived
with the same ratios. The first Fastlet container must not declare CPU or
memory resources, because they would create a second capacity authority. The
Controller derives:

```text
commitmentCapacity = defaultRequest * maxSandboxesPerPod

sandboxRuntimeBudget = max(commitmentCapacity, default Sandbox limit)
runtimeEnvelope = sandboxRuntimeBudget + fixedFastletOverhead

runtimeOwner.requests = runtimeOwner.limits = runtimeEnvelope
```

Commitment capacity is shared unchanged by Fastlet admission, FastPath
placement, and Pool scaling. The Sandbox runtime budget ensures the parent can
honor at least one default Sandbox limit; the runtime envelope adds one
runtime-profile-specific Fastlet overhead reserve. Sidecar resources remain
independent.

Each runtime backend receives only Fastlet-resolved Sandbox limits. Requests are
ledger values; they are not currently translated to CPU weight, `memory.low`,
or another per-Sandbox QoS setting.

CPU and memory are asymmetric. CPU contention normally produces throttling and
latency, so live CPU use does not hard-block admission in the initial release.
Memory pressure may cause reclaim, long stalls, or OOM termination, so memory
also has a dynamic admission gate based on watermarks, PSI, OOM events, node
pressure, and telemetry freshness. That gate only blocks new creates; it does
not reclaim, pause, migrate, or evict existing Sandboxes.

See [Resource-aware overcommit tuning](../guides/resource-aware-overcommit-tuning.md)
for a complete sizing example and operational guidance.

## Registry inputs

Every Fast-Path and Controller replica maintains its own Registry from:

1. Kubernetes watches for Pod membership, Pool labels, assignments, Pod UID changes, and lifecycle intent;
2. jittered Fastlet heartbeats for runtime capability, aggregate commitment, pressure, phase counts, image-cache state, and Infra revision;
3. full aggregate admission snapshots piggybacked on Create success,
   definitive rejection, and Delete responses;
4. short-lived process-local reservations while Create RPCs are in flight.

Watches provide topology changes without full polling. Heartbeats refresh runtime-local facts and repair missed or stale observations.

Registries are eventually convergent by design. They do not coordinate through
a global lock; Fastlet atomic admission resolves cross-replica races.

## Top-K placement

The Orchestrator:

1. filters by namespace, Pool, readiness, runtime profile, Infra revision, and stale heartbeat;
2. requires fresh eligible slot and resource ledgers in ResourceAware mode;
3. prioritizes image-cache affinity;
4. ranks by a coarse dominant-load bucket, FastPath Pod UID seed, and a stable
   Sandbox tie-breaker;
5. returns a bounded Top-K candidate list.

The candidate list is not a reservation. A newly accepted Fast-Path create
refreshes Top-K after a batch of proven side-effect-free rejections, excluding
every Fastlet already tried by that request. Compatibility revisions are
filtered before Top-K. Refreshes use only the local Registry and retain the
initial assignment's runtime, resource, and Infra profiles. Work is bounded by
32 distinct Fastlet attempts and the caller deadline; the first-create happy
path still uses two Kubernetes IOs. Every reassignment uses an assignment CAS.
Replayed existing intents remain pinned to their persisted assignment.

During a proven-rejection candidate switch, Fast-Path waits up to two seconds
(with bounded exponential backoff and the caller deadline) if the full durable
assignment still matches but status has not caught up. It rechecks the complete
annotation on every attempt, retains the strict status-projection check, and
does not call the next Fastlet until CAS succeeds. A changed assignment,
non-projection error, cancellation, or an exhausted wait stops the switch and
retains the intent for reconciliation. This adds no wait or Kubernetes IO to
the first-candidate success path; it does not permit reassigning an ambiguous
runtime outcome.

The colocated Fast-Path and Controller share a process-local active-create
tracker, acquired before persisting the intent and released when the RPC exits.
Reconciliation continues projecting the annotation into status while an RPC
is active, but defers status-based Pod-loss recovery and runtime
ensure/reassignment until the RPC releases it. A deleted or replaced previous
Fastlet Pod cannot prevent the new assignment from being projected.
This avoids competing candidate switches in the same process without another
Kubernetes write. Declarative-only reconciliation and crash recovery remain
unchanged. Separate processes do not share this tracker; the durable CAS and
fencing still reject their concurrent identity changes.

## Atomic admission

Fastlet serializes capacity and identity transitions in one admission boundary. A slot remains occupied while an instance is:

- creating;
- running;
- deleting;
- waiting for failed-Create cleanup.

Capacity is released only after runtime, network, Infra, and route absence is proven.

This prevents stale or inconsistent Registries across Fast-Path replicas from
exceeding slots or CPU/memory commitment capacity.

## Retry semantics

| Result | Scheduler action |
|---|---|
| Explicit rejection before side effects | Record local feedback and try the next candidate; refresh Top-K within the request's bounded budget for a newly accepted intent |
| Idempotently present | Return the existing identity |
| Transport ambiguity | Retry the same assignment and identity |
| Create in progress | Retry or let Reconciliation continue |
| Cleanup required | Preserve assignment and resume cleanup |
| No candidate | Return a bounded capacity error without creating a CRD |

Only a proven side-effect-free rejection permits reassignment.

## Image affinity

Fastlet heartbeats report an image inventory and cache revision. Normalized image references let the Registry prefer a candidate that already has the requested content.

Inventory is a placement hint. It does not prove that a specific Create avoided pull or unpack work, so per-request cache metrics remain `unknown` unless the runtime backend reports a trustworthy result.

`warmImages` are prepared asynchronously. Firecracker OCI template metadata can be evicted by the node's metadata LRU. Fastlets can become Ready before prewarming finishes, and the scheduler uses cache state as it arrives. Pools opting into `fast-sandbox.io/warm-images-mode: push-v1` reconcile `spec.warmImages` additions, removals, and clears in place without triggering a Fastlet Pod rollout and report target acceptance via the `WarmImagesSynced` Pool condition.

Protected cache classes include:

- Pool warm images pulled into the runtime image cache;
- Infra Component artifacts;
- active runtime content;
- recently hot images.

## Pool scaling and drain

The Pool Controller maintains steady Fastlet counts and spare capacity. For ResourceAware pools, it packs outstanding requests into each Fastlet's concrete slots, CPU, and memory, then counts how many standard Sandbox requests still fit. Existing commitments are counted once. A buffer-band crossing triggers a batch toward the midpoint, and in-range capacity is held for buffer-only adjustments. Starting and recovering Pods can reserve expected capacity in the plan while only healthy, current observations count for serving safety.

Ordinary ResourceAware scale-down begins after the continuous excess window tracked by `ScaleDownCandidate`. It ranks safe candidates by estimated time to empty and can cancel a drain when the Pod can restore useful capacity. Switching to an empty candidate first restores the previous Fastlet, then checks and drains the new candidate in a later Reconcile. Delete requires a matching empty drain acknowledgement and cleared assignments and admissions.

During a compatible ResourceAware rollout, healthy old and new Fastlets can both accept new work until they drain individually. New Fastlets use the desired revision. A held early-removal reservation survives controller restarts and target revision changes until a replacement can serve. Other drains can finish when they meet their deletion requirements. Existing Sandboxes stay on their assigned Fastlets throughout the rollout. The [SandboxPool rollout design](../design/sandboxpool-scaling-and-rolling-upgrades.md) describes scheduling limits, state transitions, and recovery.

For a compatible rollout, both Fastlet revisions must support the Sandbox requests the Pool accepts during the transition. Use a separate Pool for changes that require newly introduced Infra Components, ActionHandlers, or security behavior on every new Sandbox.

## Node-scoped cleanup

Some cache and runtime state is node-scoped rather than Fastlet-scoped. Global policy can choose what to protect, while execution remains in the node-side runtime/cache owner. NodeJanitor handles orphan correctness, not placement.
