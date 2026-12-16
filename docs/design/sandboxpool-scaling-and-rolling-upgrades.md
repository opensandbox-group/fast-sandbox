# SandboxPool Scaling and Rolling Upgrades

This document describes how ResourceAware SandboxPools scale, admit Sandboxes, and roll out a new Fastlet template. For the current product contract, see [Scheduling and capacity](../concepts/scheduling-and-capacity.md) and the [API reference](../reference/api.md).

## 1. Problem and scope

A SandboxPool reconciles two different goals with the same Fastlets. Ordinary scaling adjusts the pool to demand. A rollout replaces Fastlets with a new template while existing Sandboxes stay on their assigned Fastlets. Both goals consume Pod creation slots and serving capacity. When the controller derives either goal from the raw Pod count, a Pending replacement or an in-flight drain can look like a reason to create or remove another Pod.

[#272](https://github.com/opensandbox-group/fast-sandbox/issues/272) documented runaway creation when the scale-down stabilization window raised the next rollout target. [#273](https://github.com/opensandbox-group/fast-sandbox/pull/273) bounded surge against the capped target before stabilization and shipped a one-Pod surge limit. [#290](https://github.com/opensandbox-group/fast-sandbox/issues/290) covered the remaining wait after a replacement is ready and the case where a replacement cannot be scheduled.

The implementation baseline is [PR #300](https://github.com/opensandbox-group/fast-sandbox/pull/300) at `0efbdc0`. Its third commit separates planned upgrade drain from ordinary scale-down. A usable replacement can trigger immediate drain after the capacity check. The default one-minute window still applies to ordinary scale-down, and returning demand can cancel an eligible ordinary drain. The baseline selects one serving revision at a time. Its E2E opens an externally controlled scheduling gate and observes the same surge UID taking requests after cutover. [Baseline controller](../../internal/controlplane/reconciler/sandboxpool_controller.go#L212) · [Baseline E2E](../../test/e2e/suites/drain/drain_test.go#L393)

This design adds bounded parallel surge, mixed admission for compatible revisions, and a one-Pod fallback for a blocked scheduler. It also gives ordinary scaling a buffer band and an explicit set of reversible drain actions. These changes apply to ResourceAware pools. Deprecated LegacySlot pools, including pools that omit the resource mode, retain basic placement and drain on a best-effort basis.

### Guarantees

- A rollout preserves existing Sandbox assignments. A managed drain can wait for natural exit, TTL, or user deletion. The controller deletes a drained Pod only after fresh, attempt-bound evidence shows that Sandbox assignments and in-flight admissions have cleared.
- A new request can use any eligible Fastlet in the pool during a compatible rollout. Draining is the per-Pod boundary for new admission.
- A single plan shares creation limits and capacity accounting across scaling and rollout. One Pod can receive only one lifecycle action from that plan.
- A pool can temporarily go below its steady Pod floor only through the single, capacity-checked pre-removal path. At least one healthy Fastlet must remain eligible for admission, including when `bufferMin` is zero.
- Unchanged demand and configuration converge through observed progress. A Pending create, a requested drain, and an acknowledged recovery count as distinct states so the controller can avoid counteracting its own work.

## 2. Protocol changes

### Public spec and status

The following JSONC shows the **SandboxPool fields introduced by the refactor**. It depicts the state after the controller has removed an idle old Pod and the existing replacement remains unschedulable.

```jsonc
{
  "spec": {
    "upgradeStrategy": {
      "maxSurge": 1
    }
  },
  "status": {
    "upgrade": {
      "targetRevision": "rev-v2",
      "phase": "Blocked",
      "desired": 2,
      "updated": 1,
      "ready": 0,
      "outdated": 1,
      "surge": 1,
      "message": "Replacement Fastlet fastlet-s1 is still unschedulable after retiring Fastlet fastlet-b",
      "startedAt": "2026-12-02T08:00:00Z",
      "lastTransitionTime": "2026-12-02T08:00:45Z"
    }
  }
}
```

| Field | Contract |
| --- | --- |
| `spec.upgradeStrategy.maxSurge` | Optional positive integer. Defaults to `1`. It allows this many extra non-terminating Pods above the steady target during a rollout. |
| `status.upgrade.targetRevision` | Latest desired Fastlet template revision observed by the reconciler. |
| `status.upgrade.phase` | `RollingOut` while replacing or recovering capacity, `Draining` when the target revision has enough healthy replicas to serve independently and only old Fastlet drains remain, `Blocked` when the rollout has no safe next step after a scheduling block or encounters an invalid reservation, or `Completed` when the target revision satisfies the steady target and no active outdated Pods or early-removal reservation remain. |
| `status.upgrade.desired` | The steady Fastlet target before ordinary scale-down stabilization. |
| `status.upgrade.updated`, `ready` | Active Fastlet Pods on the target revision and the subset with a healthy, open admission ledger. A healthy Fastlet can be full. |
| `status.upgrade.outdated`, `surge` | Active Fastlet Pods on other revisions and active Pods marked temporary, respectively. Surge Pods can belong to either count during a retarget. `surge` is omitted at zero. |
| `status.upgrade.message` | Human-readable progress or blocker detail. It can name relevant Fastlets and is omitted after completion. |
| `status.upgrade.startedAt`, `lastTransitionTime` | When the reconciler first observed this rollout and when its target revision or phase last changed. A retarget starts a new clock. |

The rollout counters share one snapshot of owned, non-terminal, non-deleting Pods. The `upgrade` object appears after a rollout is observed. After completion for the same target revision, ordinary scaling still updates the counters and preserves the completed phase and timestamps. Use `status.observedGeneration` for the observed spec generation. The `ScaleDownCandidate` condition carries the ordinary stabilization window. [Existing Pool status and conditions](../../api/v1alpha2/sandboxpool_types.go#L309)

The controller stores its single early-removal reservation in the Pool annotation `fast-sandbox.io/pool-early-removal`. The record identifies the old Pod by UID and drain ID and holds the target revision and Ready baseline at reservation time. It survives the loss of either Pod, controller restart, and a change of target revision. The controller writes it before publishing progress and requesting the old Pod drain. Pod annotations store each Pod's drain reason, ID, and ACK. When updating from a pre-release build that wrote the reservation under status, allow any held early removal to finish before applying this CRD and controller. Published versions predating ResourceAware rollouts do not have that reservation.

If the reservation annotation is malformed, the Pool reports `phase: Blocked` with a message identifying the invalid record and keeps reporting observed capacity. Capacity and rollout actions wait for the original reservation to be restored. Preserve the recorded old Pod identity, drain ID, and Ready baseline during recovery, since the old Pod may already have been deleted.

A new-compatible revision becoming ready increases the set of eligible Fastlets directly. `status.fastletRevision` remains a summary for the existing API and advances when old Fastlets stop admitting new work and the desired revision can serve independently. Upgraded placement readers derive eligibility from owned Fastlets, health, and drain state. The rollout may still be waiting for old Sandbox exits when the summary shows the new revision.

### Request compatibility

A rolling update within one Pool assumes that both revisions can fulfill the same Sandbox request contract throughout the overlap. An incompatible change uses a separate SandboxPool, and clients using that contract point to the new Pool. Pod shape, usable capacity, and scheduling constraints can differ between revisions. A change to scheduling constraints affects the early-removal path independently of request compatibility.

FastPath initial selection, FastPath candidate refresh, and declarative placement use the same Pool membership and per-Pod eligibility rules. Verify membership against the owning Pool UID for both capacity accounting and candidate selection. Candidate selection spans compatible template revisions and retains runtime readiness, capability, resource profile, and drain checks. Bind the assignment to the selected Pod UID and its actual runtime, resource, and Infra profiles. Cross-revision retry requires a definitive rejection before runtime side effects and an authorized assignment update through the existing fencing. Ambiguous outcomes and existing accepted assignments retain their recorded target. A drain request excludes the Pod as the observation propagates, and the Fastlet admission gate rejects late unaccepted work once draining takes effect. [FastPath selection](../../internal/controlplane/fastpath/server.go#L296) · [FastPath candidate refresh](../../internal/controlplane/fastpath/server.go#L522) · [Declarative selection](../../internal/controlplane/orchestrator/orchestrator.go#L211) · [Candidate assignment](../../internal/controlplane/orchestrator/orchestrator.go#L288) · [Registry filtering](../../internal/controlplane/placement/registry.go#L562)

## 3. Capacity and action model

### Three views from one observation

| View | What it answers |
| --- | --- |
| **Serving capacity** | Which Fastlets can handle requests now? Use healthy, fresh, non-draining Fastlets of either compatible revision. Use each Pod's actual slots, CPU, and memory. Pending Pods and unacknowledged drain recoveries contribute zero available capacity. |
| **Steady capacity** | How many Fastlets should the pool have once current actions converge? Account for real demand, committed steady additions and removals, and the target template's capacity. Use a planned replacement once in this view, even while both its old and new Pods exist. |
| **Pod creation count** | How many more Pods can the controller create? Count owned non-terminating Pods, including Pending and draining Pods. A Pod with a deletion timestamp releases its creation slot. The scheduler determines when termination actually releases resources and topology constraints. |

**Buffer** is the number of standard Sandbox requests that can still fit after accounting for outstanding real requests. A Fastlet with room for four standard requests contributes four slots. Calculate fit inside each Fastlet before adding the results. Count each accepted Create or Resume in the commitments of its assigned Fastlet. Pack only the outstanding demand that those commitments have yet to cover. Use `maxSandboxesPerPod` as the per-Pod slot upper bound and check actual CPU, memory, and runtime admission limits. An unready Pod can reserve a future create in the plan while contributing zero to safety checks. [Existing ResourceAware observation and packing](../../internal/controlplane/reconciler/sandboxpool_controller.go#L754)

**Buffer target** is the integer midpoint of `bufferMin` and `bufferMax`. A threshold crossing uses that midpoint to size the current adjustment. **Steady target `T`** is a Pod count constrained by `poolMin` and `poolMax`. Compute it from the steady projection using real demand and the target template's effective capacity. Hold the projected steady count while the buffer is inside the band and real demand and the target template are unchanged. Existing Sandbox assignments remain where they are throughout the transition. When old and new capacity differs, use each actual Fastlet's capacity for serving checks and the target template's effective capacity for future new Fastlets.

Use the steady projection for ordinary scaling triggers and the unstabilized `T` for the surge budget. Account for temporary surges and the ordinary stabilization window separately from `T`. The controller records a Pod's creation purpose when it creates the Pod, and records adoption on that Pod when it takes a steady position. An owned Pod already created as surge consumes one creation slot even if adoption is still pending. Count a retirement and its adopted replacement once in the steady projection, including during a partial write or restart. Admission uses actual Pod state and available resources. Keep operational metadata for surge, adoption, drain, and recovery outside the template revision hash.

### Ordinary scaling and drain

1. A Buffer inside the configured band holds steady for buffer-only actions. Actual queued demand can still trigger a create if no existing Fastlet can fit it. A Buffer outside the band uses the midpoint to size the current batch. Complete previously issued actions according to their safety rules. After the observation returns to the band, wait for another crossing before issuing another buffer-only action. A failed part of a batch can therefore leave the pool in range short of the midpoint.
2. Scale-up uses the effective number of slots the target Pod can deliver. Prefer a suitable already-created Pod or recover an eligible, unclaimed ordinary drain. Reserve one steady position for a planned drain cancellation and create the remaining Pods within the creation budget even if cancellation fails. Credit the recovery as serving capacity after it takes effect.
3. Ordinary scale-down uses the existing one-minute continuous excess window. Start it when excess and a safe scale-down plan exist. Reset it when the excess clears or the plan becomes unsafe. Evaluate the aggregate effect of new drain candidates, subtracting in-flight drains only once. Keep at least `poolMin` steady Pods and enough serving capacity for outstanding requests and `bufferMin`.
4. Rank safe candidates by estimated time to empty. Use the last expected expiry on the Pod, then fewer active Sandboxes and a stable Pod order as tie-breakers. A Pod with unknown expiry has no finite drain estimate. An occupied Pod already in ordinary drain waits for natural exit or TTL. A drain timeout can trigger a retry or progress report. Fresh drain evidence and assignments determine deletion safety.
5. Returning demand can cancel an unclaimed ordinary drain before Delete when the Pod restores useful serving capacity. An ordinary plan can also replace a still-occupied drain candidate with a safe empty candidate. Cancel the original drain and end that reconciliation. On a later observation, confirm recovery and reselect an empty candidate that can still be removed safely. Persist the new Pod's drain intent, obtain a matching empty ACK, and recheck before Delete. If the candidate has accepted a Sandbox or the capacity check fails, replan from the fresh state. An obsolete Pod already claimed by an upgrade follows that upgrade's ownership and safety checks.

Pod granularity makes the exact midpoint optional. If adding the smallest allowed step produces capacity above the upper threshold and reversing it would break the lower threshold, hold the safe result. A safe shrink must improve the projected steady target and preserve the lower bound. Both goals are reevaluated against real demand. The final steady target caps the ordinary drain batch. The desired-template floor accounts for queued requests, workloads already assigned to the desired revision, and `bufferMin`. Sandboxes on old Pods stay there until they finish. A partially completed action that is waiting for health or an ACK cannot cause a duplicate creation.

### Rollout, mixed admission, and early removal

- All newly created Fastlets use the desired template. A serving-ready new Pod joins the compatible pool immediately. Other eligible old Pods continue serving until drained individually.
- The shared creation ceiling during a rollout is `T + maxSurge`. Outside a rollout, ordinary creation fills the steady target. If a target shrinks while more Pods already exist, withhold new creation until the count is in bounds and let safe drain steps converge toward the target.
- Plan an old Pod's retirement from capacity and steady-size requirements. A healthy new subset can support progress while other surge Pods are Pending. When retiring the last old serving Pod, check that the **desired revision alone** can pack real Pending requests and preserve `bufferMin`, with at least one healthy eligible Fastlet. Earlier retirement steps use the remaining mixed capacity. Old/new Pod capacity can differ, so steady progress is capacity-based rather than a fixed one-to-one pairing.
- Start drain to stop new admissions, then wait for existing Sandboxes and in-flight admissions to clear. Starting drain on a busy old Pod can be appropriate when enough remaining capacity can serve. A healthy replacement may occupy a steady position while fully booked. Its adoption remains associated with the old UID and drain ID if the replacement becomes temporarily unhealthy. An already-fenced old Pod with a healthy adopted replacement can be deleted after its empty ACK and final assignment checks, even if traffic has since filled the pool. An independent scale-up with available creation budget can proceed while a drain ACK is outstanding. If deleting that old Pod would still depend on a blocked Pending replacement, it waits for the early-removal deletion gate after becoming empty.
- Use surge first. Consider early removal after all relevant surge Pods needed for the next step have been observed continuously with `PodScheduled=False` and reason `Unschedulable` for **30 seconds**, while a normal replacement cannot advance the rollout. Start each Pod UID’s timer at the first observation of that reason. A new Pending Pod must qualify on its own, while a Pod that remains Unschedulable keeps its timer. Two different reasons can share the same `LastTransitionTime` while the condition stays `False`. Start a fresh observation window after controller restart. A scheduled Pod that is starting or pulling images follows the normal readiness path. The persistent reservation remains valid across timer resets.
- Compare the normalized, API-admitted scheduling declarations of the old and new Pods. Include scheduler, node selector, required node and Pod affinity rules, tolerations, and hard topology spread constraints where present. A declared change skips the fallback. Kubernetes still controls placement. Matching declarations allow a single guarded attempt even when resource requests differ. A resource shortage, node change, or another workload can still prevent placement.
- Reserve **one** fully empty old Pod, after verifying that its exit preserves remaining serving capacity. Persist its UID and drain ID before the drain side effect or before adopting an existing ordinary drain for this purpose. Recheck the safety gate before Delete. Until Delete, a reversible preparation can be canceled if it would now violate serving safety and restoring the Pod makes it eligible again. If no matching idle old Pod exists and no matching old Pod is already draining, start planned-upgrade drain on **one** live occupied old Pod (ranked by earliest expected expiry, then fewest assigned Sandboxes) that preserves serving capacity and matches the blocked Pod's scheduling declarations, without holding the early-removal reservation until it drains to empty. Cancel that unadopted drain if serving capacity later drops and restoring the Pod recovers health or usable capacity, or if a retarget leaves no Ready target Fastlets and the blocked surge no longer matches its scheduling declarations.
- After Delete, the existing Pending surge remains under scheduler control. If it stays unschedulable, publish `phase: Blocked` with a message describing the scheduling block and wait. Keep the single Pool reservation across deletion of either Pod, timeouts, restarts, and further spec changes. Other already-fenced Pods can finish existing drains if they pass their own deletion checks. If a reversible preparation is canceled before Delete, clear the reservation after observing the same old Pod back in service. If cancellation was acknowledged and that exact Pod UID still exists without a drain intent, the reservation can also clear after the 45-second recovery window. Count its serving capacity only after a fresh heartbeat confirms readiness.

If a template change makes a live Fastlet with an ordinary planned-upgrade drain current again, cancel that drain using its original Pod UID and drain ID. Count the Fastlet as serving after a fresh, healthy observation. If a replacement adopted that steady position, keep its credit until the original Fastlet recovers, then return the replacement to surge accounting. The persisted cancellation marker lets a restarted controller release the matching adoption. A Pod whose deletion has started finishes deleting.

When another rollout starts before an earlier drain completes, a Fastlet that owns the still-draining Pod's steady position continues to serve. A newer Fastlet may join admission as surge. Wait for the original retirement to finish before starting the replacement's own drain. If the replacement was already fenced for planned upgrade, recover it and return its successor to surge accounting after a fresh heartbeat.

### Recovering the reserved position

After the old Pod has been deleted, release the reservation only when an eligible Pod at the current target revision has filled the outstanding steady position and fresh serving capacity can cover outstanding requests and `bufferMin`. Record the replacement's steady-capacity adoption against the reserved old UID and drain ID on the replacement Pod before clearing the Pool reservation. A restart can then recover the same adoption without crediting the replacement twice.

The reservation retains `readyTargetPodsBefore` as a historical observation. A healthy current-revision surge can fill the slot even when the aggregate Ready count stays the same because another Fastlet left. If no healthy surge is available because a non-surge current-revision Pod bound to the freed slot and increased the Ready target count above `readyTargetPodsBefore`, an unadopted healthy steady Pod can record the durable adoption and release the reservation once serving capacity passes. If a superseded replacement already owns the adoption, return it to surge accounting before assigning the same key to the latest replacement. Once the retired Pod is gone, use the same handoff for a current-revision owner with a fresh `Blocked` admission report, provided another eligible surge is healthy and the serving-capacity check passes. Keep the owner's adoption through missing or stale health data. The Pool reservation stays in place during the handoff, and existing Sandbox assignments stay on their Pods. An already-counted Ready Pod needs the matching durable adoption to prove recovery. If no such replacement can serve, keep the reservation and report the current blocker.

For cleanup after a retarget, directly delete an obsolete Pending Pod if it is unbound or if it is a bound surge whose Fastlet container is waiting on its first failed image pull. The bound surge must have no observed Fastlet runtime activity. Both paths recheck Sandbox assignments through the durable assignment annotation and projected placement. Delete with both UID and resourceVersion preconditions on the verified Pod. A concurrent bind, startup, or ambiguous observation requires re-observation. A bound Fastlet that may have admitted work follows the regular drain and empty-ACK path.

New ResourceAware surge Pods start with `fast-sandbox.io/surge-admission: pending`. Both placement paths exclude them until the Pool controller observes a ready Pod and healthy Fastlet admission, and persists `open`. The `open` record stays on that Pod UID for the rest of its lifetime. An obsolete surge whose runtime container is in `CrashLoopBackOff` can use the same direct cleanup when the Pod still has the controller's `pending` record and assignment and in-flight checks pass. An `open` Pod keeps normal drain protection. Existing surge Pods without the marker retain their previous cleanup rules. Upgrade the FastPath admission replicas before rolling out the controller that creates fenced surges, so every candidate reader honors the marker before it can be used for cleanup.

After a retarget, a superseded Running surge without a steady-slot adoption can begin planned drain before the target revision has a Ready Fastlet if the remaining Fastlets can serve the Pool. Its surge slot becomes available to the target after the usual drain and deletion checks pass.

## 4. Reconcile flow and write order

```mermaid
flowchart TD
    A["Prepare prerequisites and observe the Pool, owned Pods, Sandboxes, and Fastlets"]
    B["Recover in-flight operations and calculate serving capacity, steady target, and creation budget"]
    C["Plan upgrade and reserve its Pod actions first"]
    D["Plan general scaling within the remaining capacity and budget"]
    E["Merge actions and recheck combined capacity and Pod identities"]
    F["Persist Pool upgrade status and any single early-removal reservation"]
    G["Persist per-Pod drain intent and apply bounded Pod or Fastlet operations"]
    H["Observe outcomes and requeue for events, ACKs, or timers"]
    A --> B --> C --> D --> E --> F --> G --> H --> A
```

A snapshot is built from the current Pool generation, owned Pods, their template revisions and drain annotations, assignment demand, fresh telemetry, and outstanding capacity actions. Planning consumes this snapshot and returns a disposable plan. A restart recovers existing work from Kubernetes objects and Fastlet observations, then builds a new plan.

```text
Reconcile(key):
    pool, prepared = preparePool(key)
    if pool or prerequisites need a retry:
        return preparationResult

    snapshot = observe(pool, prepared)
    inFlight = recoverIntents(snapshot)
    capacity = calculateSteadyTargetAndServingCapacity(snapshot, inFlight)

    upgrade = planUpgrade(snapshot, capacity, inFlight)
    ordinary = planOrdinaryScaling(snapshot, capacity, inFlight, upgrade.reservations)
    plan = mergeAndValidate(upgrade, ordinary, snapshot, capacity)

    if persistEarlyRemoval(plan.reservation, expectedGeneration=snapshot.generation) fails:
        return reobserve
    if publishPoolStatus(plan.status, expectedGeneration=snapshot.generation) fails:
        return reobserve

    for action in plan.orderedActions:
        if action preconditions no longer hold:
            return reobserve
        if applyAction(action) fails or has an ambiguous result:
            return reobserve
        if action is a cancellation to switch the ordinary drain candidate:
            return reobserve

    return requeueForNextObservationOrDeadline(plan)
```

| Action | Writing and execution |
| --- | --- |
| **Create Fastlets** | Recheck generation and the current owned Pod count before using create budget. Create with the intended revision and purpose. Re-list after partial success or an ambiguous API result before issuing any remaining creates. A previously admitted create is observed and counted after restart. |
| **Start drain** | Persist the Pod intent with exact UID, reason, and drain ID, then send the Fastlet request. For early removal the Pool reservation is written first. If an ordinary drain is adopted for upgrade, retain its attempt ID and count the Pod once. |
| **Cancel ordinary drain** | Verify the Pod is still present, recoverable, and unclaimed by upgrade. After the cancellation ACK, publish a bounded recovery marker with the cleared drain intent on the same Pod and trigger a fresh probe. Reserve the in-flight recovery in the plan. Credit serving capacity only after fresh health and admission observations for that UID show recovery. A newer drain attempt supersedes the recovery marker. End the reconciliation after a cancellation that switches candidates. |
| **Delete drained Pod** | Verify generation, Pod UID, current drain ID, a fresh matching empty ACK, no remaining Sandbox assignments or in-flight admissions, and the current capacity gate. Then use a UID precondition for Delete. For early removal, retain the Pool reservation through deletion. |
| **Delete obsolete Pending Pod** | Verify ownership, revision, and absence of durable assignments. Check that the Pod is unbound or that its bound surge Fastlet container failed its first image pull without observed runtime activity. Delete with UID and resourceVersion preconditions. |
| **Release early removal** | Persist any steady-capacity adoption on the replacement Pod before clearing the Pool reservation. Check the Pool generation and reservation identity on release. A canceled pre-removal can clear after fresh observation of the same old Pod restored to service. |
| **Publish progress** | Derive `status.upgrade.phase`, `message`, and replica counts from observed progress. Check the current Pool generation and reservation before persisting status, and report the generation in `observedGeneration`. Advance the existing version summary when the desired revision serves on its own. Mark `Completed` after old Pods retire and the required replacement capacity is available. |

The current code already persists a drain intent before sending the RPC and checks the returned Pod UID and drain ID. The design reuses that protocol and tightens the empty-before-delete invariant for managed retirements. [Existing drain intent](../../internal/controlplane/reconciler/sandboxpool_controller.go#L1261) · [Drain verification](../../internal/controlplane/reconciler/sandboxpool_controller.go#L1320) · [Pool status write](../../internal/controlplane/reconciler/sandboxpool_controller.go#L3127)

### Conflict resolution

Upgrade gets first claim on a Pod or creation slot when the two plans conflict and the upgrade action passes safety checks. Ordinary scaling can still fill a separate steady deficit, recover an unclaimed ordinary drain, or switch an ordinary drain candidate. A target-revision create may satisfy both a steady shortage and rollout progress and consumes one creation slot. For a shared drain, one upgrade claim supersedes the proposed ordinary action and retains the existing drain ID. If a new observation makes removal unsafe, safety takes precedence over both plans.

## 5. Worked scenarios

### A. Buffer band, Pod granularity, and fragmented resources

With `bufferMin=2`, `bufferMax=6`, and two standard slots per new Fastlet, Buffer `0` calls for two creates toward midpoint `4`. When the first Pod is Ready the observed Buffer is `2`. The other created Pod remains in flight. If only one Create succeeded before an API error, the next observation is within the band and can hold. This is why a Pool-level adjustment direction is unnecessary.

With `bufferMin=2` and `bufferMax=4`, Buffer `1` plus one four-slot Fastlet reaches `5`. The only possible reversal would return it to `1`, so the controller keeps the Pod. The observation is above the band and the safe action is to wait.

For a `1 CPU / 1 GiB` standard request, a Pod with `2 CPU / 0.5 GiB` free and one with `1 CPU / 0.5 GiB` free together contribute zero slots. The same per-Pod rule applies to Pending requests, including larger nonstandard requests.

### B. Ordinary scale-down, TTL ranking, and recovery

Excess Buffer persists for one minute. Among candidates that can safely stop admission, A has one Sandbox with 30 minutes remaining and B has two with 10 and 20 seconds remaining. B is expected to empty sooner. It enters ordinary drain and its free capacity stops counting for new work.

If demand returns before Delete and B would fill the real shortage, the plan can cancel B's ordinary drain. It waits for the recovery to take effect before counting the capacity. If TTL expires normally and the matching drain ACK shows no assignments or in-flight admissions, B can be deleted. A TTL extension or an absent TTL means the Pod can remain in drain or be reconsidered under ordinary recovery rules. The TTL estimate never authorizes deletion.

### C. Fixed 2/2 with hard anti-affinity

Two eligible nodes have one old Fastlet each. A has a running Sandbox and enough remaining capacity to serve demand plus `bufferMin`. B is entirely idle. Both revisions declare the same scheduling constraints. `T=2` and `maxSurge=1`.

| Step | Action | Durable observation or write |
| --- | --- | --- |
| 1 | Create S1 on the new template. The scheduler reports it unschedulable because both nodes are occupied. Old A and B can serve. | `upgrade.targetRevision=v2`, phase `RollingOut`. The three non-terminating Pods fill the creation budget. |
| 2 | After 30 seconds, B qualifies for early removal. Persist the reservation, drain B, get a matching empty ACK, then delete B. | Write the Pool annotation first, then the status and B's Pod intent. Keep the reservation after B is gone. If the scheduler still cannot place S1, the phase is `Blocked`. |
| 3 | The scheduler binds the existing S1 and S1 becomes available. If demand exceeds S1's capacity briefly, A and S1 serve together. | Credit S1 to B's reserved steady position, verify capacity, then clear the reservation. Mixed serving follows the two Pods' live eligibility. |
| 4 | S2 can now be created and may also become unschedulable. Once S1 alone covers actual queued demand plus the lower buffer, drain A to stop new work. | Record A's Pod drain. The version summary can advance to `v2` while the upgrade stays `RollingOut` with one healthy target Fastlet. A's existing Sandbox continues on A. |
| 5 | After A becomes fully empty, S2 is either ready for normal replacement or still unschedulable. In the latter case use a fresh single reservation after the gate passes and delete A. S2 uses the freed slot. | Clear the new reservation after S2 becomes usable. Mark `Completed` when the old Pods are gone and the required new capacity is available. |

If S1 remains unschedulable after step 2, A continues serving and the controller records `phase: Blocked` and a message describing the scheduling block. The existing reservation prevents removing A as another fallback. If both A and B are occupied at step 2 while remaining capacity can absorb admission, the controller drains one matching old Pod (stopping new admissions without holding the reservation yet) so it can reach empty and enter step 2 instead of livelocking under steady traffic, canceling the drain if remaining serving capacity drops before it empties. In a fixed 1/1 pool with only one healthy old Fastlet, the requirement to keep one healthy serving Fastlet blocks pre-removal of that last Pod.

### D. Scheduling constraints change or the freed node is taken

Old B runs on a blue node and the desired Pod now requires a green node. The declared constraints differ, so B stays in service and the rollout waits for usable scheduling capacity. If the declarations match but another workload consumes the released resources before S1 schedules, B may already be gone. The controller keeps the one reservation, reports `Blocked`, and waits for the scheduler. Recovery from this state relies on the current cluster or spec changing and making replacement capacity available.

### E. Large pool with mixed Ready and Pending surge

For `T=30` and `maxSurge=3`, start S1, S2, and S3 up to 33 non-terminating Pods. Suppose S1 and S2 can serve and S3 is unschedulable. S1 and S2 join admission immediately alongside healthy old Fastlets. If the mixed projection remains safe, the controller can start supported old retirements while S3 stays Pending. Each deleted old Pod releases one creation slot. S3 still consumes its slot, and normal progress through S1/S2 takes precedence over early removal.

### F. Old and new Fastlets have different capacity

Two old Fastlets each have capacity for two standard requests. One larger target-template Fastlet can provide four. If one new Fastlet can meet the real workload and buffer target and the Pool permits one steady Pod, the plan can reach that lower steady count after the old Sandboxes exit. A higher `poolMin` retains the additional steady position. A smaller template may require more Pods to cover the same demand. Increase `T` only for a real steady shortfall and within `poolMax`. Each drain still uses actual mixed or new-only capacity and its own empty check. Report the capacity limit if the desired shape cannot cover demand within the bounds.

### G. Ordinary shrink conflicts with rollout

B is already in a reversible ordinary drain. A Pending v2 surge can benefit from B freeing a node. Meanwhile the ordinary plan would like to recover B to refill the buffer toward its midpoint.

- When keeping B out of admission still serves real demand and `bufferMin`, and the early-removal gates pass, upgrade adopts B's drain. The Pool records B's existing UID and drain ID before Delete. B supplies one retirement and one possible scheduling position. The ordinary plan can use other safe candidates.
- If demand makes B's exit unsafe before Delete and restoring B would help, stop the pending early removal and recover B. Recompute both plans on the next observation.
- If B is gone, its outstanding replacement remains recorded. Do not issue another early removal to make the revised plan fit. Use remaining serving capacity and the shared create budget for genuine steady demand.

### H. Restart, partial effects, or a new generation

A leader can stop after writing the Pool reservation, after patching the Pod, after Fastlet ACK, or after an ambiguous Delete response. The next leader matches the recorded UID and drain ID to observed Pod and assignment state. It reissues an idempotent step when its preconditions still hold and ignores ACKs from a different attempt. A removed Pod with the same name and different UID cannot inherit the action.

A further Pool edit recomputes the desired revision and target. Suppose the controller deleted B while waiting on S1 at `v2`, and the Pool now targets `v3`. The same Pool reservation stays occupied. If S1 is still Pending and unbound with no durable assignment, delete it under the UID and resourceVersion preconditions to release its creation slot. Use the available budget to create the latest target. A healthy `v3` Fastlet must actually fill B's reserved steady position, with the adoption recorded and serving capacity rechecked, before the reservation clears. Changing the target revision, removing S1, or observing an already-counted Ready Pod leaves the reservation in place.

### I. Switch an occupied ordinary drain to an empty candidate

A is in ordinary drain with an active Sandbox. B becomes empty while the same scale-down is still warranted. B is unclaimed by upgrade and removing it would preserve demand, `bufferMin`, and the steady Pod floor once A is back.

1. Cancel A's ordinary drain, publish its recovery state after the ACK, and requeue. A may still be waiting for a fresh heartbeat. B continues serving during this reconciliation.
2. On a later reconciliation, confirm A is eligible again and recalculate demand, excess, and the remaining capacity if B leaves. Select B if it is still empty and safe. If B admitted a Sandbox or the plan lost its capacity margin, replan instead of continuing the proposed switch.
3. Persist B's drain intent and send the drain request. Obtain a fresh empty ACK matching B's UID and new drain ID, and verify that assignments and in-flight admissions are clear. Recheck the capacity gate, then delete B. If these checks complete in that reconciliation, Delete can follow immediately. Otherwise continue B's persisted drain in a later reconciliation.

An empty Fastlet observed before drain can still admit a request. The ACK and final inventory check close that race. The unbound-Pending cleanup path applies to a different Pod state and uses its own preconditions.

## 6. Compatibility, rollout, and verification

- The CRD change is additive. A missing `upgradeStrategy.maxSurge` has the existing default of one. An old Pool can start with empty upgrade status. Existing per-Pod drain intents remain valid.
- Ship compatible FastPath and declarative readers before enabling the mixed-admission writer policy. Older readers use the single `fastletRevision` and can lose candidates as old Pods drain. Downgrade after a rollout settles, or first stop new rollout actions and resolve the recorded removal and mixed-revision state. Keep old template dependencies available while assigned Sandboxes remain.
- Use floor rounding for an odd integer midpoint as a first implementation choice. Treat an existing `bufferMax < bufferMin` pair as a zero-width band at `bufferMin` for backward compatibility. Review these two choices together with the new buffer semantics in the API documentation.
- Unit tests should cover per-Pod packing, reachable targets, shared create caps, in-flight cancellation and adoption, generation/UID fencing, and the single reservation across restart and retarget.
- Live E2E should use both FastPath Create and declarative placement. In fixed 2/2 hard anti-affinity, verify the same Pending surge UID becomes schedulable, real requests can reach both revisions during overlap, new requests stop reaching A after its drain, and its existing Sandbox survives until normal exit. Add 1/1, changed affinity, and a still-blocked-after-delete case.
- Test ordinary one-minute stabilization independently of rollout readiness and the 30-second scheduling threshold. Switch an occupied ordinary drain to an empty candidate. Verify cancellation and requeue precede selection of the new Pod, its drain intent precedes the RPC, and its matching empty ACK precedes Delete. Run the same case with a Create arriving on the candidate before drain and verify the Sandbox is preserved.
- For the larger rollout, measure budget use and progress with a partially ready surge batch. Compare the API's non-terminating count, actual serving capacity, and the scheduling timeline. The validation recorded in #300 applies to the baseline. The mixed admission and early-removal scenarios above are acceptance criteria for this design.

### Restart acceptance

| Restart point | Required evidence after reconciliation resumes |
| --- | --- |
| B has been claimed for upgrade and Delete has yet to start. | The Pool has exactly one `earlyRemoval` record. The restarted controller uses B's original UID and drain ID, resumes or rechecks the same action, and keeps every other old Pod out of the early-removal path. A stale ACK for another attempt cannot authorize Delete. |
| S1 has been created and its steady-capacity adoption is still pending. | The controller finds the existing S1 UID and charges it one creation slot. Pending contributes zero serving capacity. When usable, the same Pod receives one steady-capacity credit. The controller creates no duplicate S1 and keeps `T` independent of the temporary Pod count. |
| S1's adoption has been recorded and the Pool reservation is still present. | The controller recovers the same replacement credit, rechecks serving capacity, and clears the matching reservation once. |
| B is gone and the target changes while S1 is Pending. | The old reservation survives cleanup of S1. The controller observes a usable latest-revision replacement that fills the reserved position and passes the capacity check before clearing it. No second old Pod is removed while the reservation is occupied. |

## 7. Implementation invariants

Use these rules when checking an implementation against the write order, worked examples, and restart cases.

| Topic | Required behavior |
| --- | --- |
| Early-removal ownership and recovery | Keep one authoritative reservation in the SandboxPool annotation, including across a restart between the annotation patch and the status write. Pod annotations hold individual drain attempts and replacement adoption. Preserve the Pool record through deletion of either Pod, restart, timeout, or retarget. Clear it only after the actual replacement and serving-capacity check pass, or after a canceled pre-removal durably leaves the same old Pod in place without a drain intent and the health check or recovery window has finished. See [recovering the reserved position](#recovering-the-reserved-position). |
| Unschedulable window and scheduling declarations | Observe the `Unschedulable` reason continuously for 30 seconds. After restart, begin a fresh observation window. Compare normalized, API-admitted scheduling declarations. A declaration change skips pre-removal. Kubernetes retains the placement decision. See [rollout, mixed admission, and early removal](#rollout-mixed-admission-and-early-removal). |
| Obsolete Pending Pod cleanup | Direct deletion applies to unbound obsolete Pending Pods and to obsolete bound surges with a first-pull failure and no runtime activity. Both require an assignment recheck and UID and resourceVersion preconditions. See [recovering the reserved position](#recovering-the-reserved-position). |
| Ordinary candidate switch and deletion order | Cancel the original ordinary drain, requeue, and confirm recovery on a subsequent observation. Revalidate the empty candidate and serving capacity. Persist its drain intent, obtain the matching empty ACK, and verify assignments and in-flight admissions before Delete. A fresh observation also prevents a recovery or a new arrival from being counted prematurely. See [the switch scenario](#i-switch-an-occupied-ordinary-drain-to-an-empty-candidate). |
| Mixed admission and retries | The operator maintains one compatible Sandbox request contract within the Pool. Capacity and candidate selection use the same Pool ownership boundary. Apply mixed eligibility to FastPath initial selection, candidate refresh, and declarative placement, with definitive rejection and assignment fencing for a retry. See [request compatibility](#request-compatibility). |
| Steady target, scope, and restart checks | Use the midpoint to size a batch after a threshold crossing and compute unstabilized `T` from steady capacity. Apply this rollout policy to ResourceAware Pools. Check that recovery retains one reservation, one drain attempt, and one steady-capacity credit per replacement. See [capacity and action model](#3-capacity-and-action-model) and [restart acceptance](#restart-acceptance). |
