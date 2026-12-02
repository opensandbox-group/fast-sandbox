---
title: Cross-Node Sandbox Migration
authors:
  - "@fengcone"
creation-date: 2026-12-02
last-updated: 2026-12-02
status: draft
---

# FSEP-0007: Cross-Node Sandbox Migration

## Problem and goals

Fast Sandbox can explicitly pause a direct Firecracker Sandbox, publish its checkpoint, and resume it on a compatible Fastlet. The platform needs to initiate that move when a host remains under memory pressure, a planned maintenance window requires evacuation, or a Sandbox with no expiry prevents an old Fastlet from retiring during a SandboxPool rollout. Each trigger has a different selection policy and completion criterion. They share the same checkpoint, source retirement, and restore workflow.

The Sandbox keeps its ID, UID, absolute expiry, guest processes, memory, and supported writable storage. The target must preserve writes acknowledged before the final freeze point. The caller may need to reconnect, and a request interrupted during cutover may have an unknown outcome. An unrecoverable source loss before a committed checkpoint follows the existing Sandbox failure policy.

## Proposal and tradeoffs

### Triggers and selection

| Trigger | When to move | When to stop |
| --- | --- | --- |
| Host memory pressure | Close new admissions on the pressured node. Use fresh host observations to compare time to critical pressure with time to actual memory release through expiry or migration. Select a guest that can provide timely relief within the source capture budget and destination capacity. | Remeasure available memory after each source release. Stop when the host recovers. Report a blocker if no candidate can safely help in time. |
| Planned host maintenance | Use cordon to stop new admissions, and use a durable maintenance request to record the operator's deadline. Let short-lived guests finish when expiry and cleanup fit the window. Start moving longer-lived guests and guests with no expiry in time to meet the deadline. Reevaluate if a Sandbox is renewed. | Report the host ready for maintenance after all affected Fastlets are empty and the migrated Sandboxes are serving on another node. Report unresolved workloads before the deadline. |
| SandboxPool rollout | Once a `PlannedUpgrade` drain has taken effect, move eligible guests with no expiry from an old Fastlet to compatible Fastlets at the target revision. Use the normal rollout capacity and surge bounds. | Mark each move complete after the destination serves. Delete the old Pod only after its matching empty drain acknowledgment and the existing assignment, in-flight admission, and capacity checks. |

For example, an older Fastlet on node A has a Sandbox with no expiry. The new Fastlet on node B is Ready, but ordinary requests have filled it. The old Fastlet remains in drain and the Sandbox continues serving. When B can reserve the guest's resources, the Sandbox reconciler moves it. Successful reservation gives that move a claim on capacity until restore or release. `maxSurge` controls the number of Pods a rollout may create. The destination Fastlet independently controls Sandbox admission. An empty drain acknowledgment is a prerequisite for deleting the old Pod. Migration can start once the old Fastlet has stopped admitting work. [SandboxPool rollout PR #300](https://github.com/opensandbox-group/fast-sandbox/pull/300)

For memory pressure, initially allow one move at a time per source node across Pools, with bounded destination and artifact-store concurrency. A high configured overcommit ratio or an isolated guest cgroup signal is insufficient evidence of node pressure. Estimate relief from observed resident memory and include capture and upload costs in the safety decision. A fresh measurement of host memory after source release determines whether another move is needed.

### Controller ownership and state

The SandboxPool reconciler owns rollout planning, Fastlet drain intent, and Pod retirement. Its rollout signal identifies the source Pod UID, drain ID, and desired revision. Host pressure and maintenance supply their own signals. The `SandboxReconciler` validates those signals and owns one active migration per Sandbox UID. A second trigger reevaluates the existing move against its policy and constraints. It cannot start another cutover for the same Sandbox.

Add an optional controller-owned `status.migration` record and a `Migrating` condition. The record holds the operation ID, phase, reason, source assignment and runtime identity, target reservation or assignment, committed checkpoint reference, and any blocker. Use conditional writes against the Sandbox UID, current operation, and applicable assignment identity. Keep the user's desired `spec.state` independent of migration progress. A Sandbox can remain Ready while it waits for capacity. The Fastlets own atomic local admission, source freeze and retirement, and destination restore. [Sandbox lifecycle API](../api/v1alpha2/sandbox_types.go) · [Sandbox reconciliation](../internal/controlplane/reconciler/sandbox_controller.go)

### Migration workflow

```mermaid
flowchart LR
    A[Record migration intent] --> B[Reserve destination capacity]
    B --> C[Freeze and capture the source]
    C --> D[Publish checkpoint and commit cutover]
    D --> E[Confirm source retirement]
    E --> F[Restore on the destination]
    F --> G[Confirm the new route and complete]
```

| Phase | Required behavior |
| --- | --- |
| Reserve | Select an eligible target on a different Kubernetes node. Apply the workload's placement rules, checkpoint compatibility, and the trigger's constraints. The destination Fastlet atomically reserves a slot and CPU and memory against the migration ID. Competing Create requests see the reservation in the same admission budget. Revalidate the reservation and the source intent before freezing. With insufficient capacity, keep the source serving. |
| Freeze and capture | Quiesce the source route with a bounded wait for active requests. Record the operation on the source before freezing. Capture memory, device state, and writable storage at a common freeze point, including any portable state required by the workload. Keep the source frozen through publication. Allow a migration checkpoint on a draining Fastlet only for the exact authorized Sandbox and migration attempt. |
| Commit cutover | Publish the complete checkpoint to the shared artifact store, then conditionally persist its reference and the cutover decision in the Sandbox CR. This write is the commit point. Make the checkpoint a retention root while the migration depends on it. |
| Retire the source | Fence the exact source runtime identity so it cannot execute again, including after a Fastlet restart. Confirm retirement before releasing the source assignment and authorizing target execution. If the source is unreachable and retirement cannot be proved, retain the checkpoint and surface the blocker. |
| Restore and complete | Persist a new assignment before issuing restore. Consume the corresponding destination reservation and restore the committed checkpoint. Publish the new route generation after the runtime and required bindings are ready. Mark the migration complete after the new route is ready, then release the migration's checkpoint reference and any remaining reservation. |

Reuse the existing checkpoint artifact format, publication path, restore mechanisms, and assignment and route generations where they satisfy this contract. Today the native capture path can clone the writable disk before pausing, and the driver resumes the guest after the dump while upload proceeds. Ordinary Resume can prefer the source Fastlet. Migration needs a final capture while the guest is frozen, a durable decision that controls when it may thaw, and explicit source-node exclusion. [Firecracker capture](../internal/runtime/firecracker/snapshot_driver.go) · [Fastlet snapshot admission](../internal/fastlet/sandbox/snapshot.go) · [Pause checkpoint persistence](../internal/controlplane/reconciler/sandbox_pause.go)

### Failure handling and concurrent operations

| Event | Recovery |
| --- | --- |
| Checkpoint publication fails, the reservation is lost, or the trigger is canceled before commit | Record a mutually exclusive abort decision, thaw the source under the same runtime identity, republish its route with a fresh generation if the previous route was revoked, and release the reservation. If the commit response was lost, resolve the decision from the Sandbox CR before thawing. |
| Controller or Fastlet restarts; source becomes unreachable | Recover the operation, local freeze or retirement state, target reservation, and durable decision. A timeout or expired reservation does not authorize the source to thaw. After commit, wait for positive evidence of source fencing before target activation. Pod API deletion or a stale heartbeat alone supplies insufficient evidence. |
| Destination capacity disappears or restore fails after commit | Keep the checkpoint. Retarget to another eligible reservation after establishing that the prior destination did not start and cannot act on a delayed request. If activation may already have occurred, reconcile the same target identity. Once the guest has executed on the destination, recover that instance under the applicable lifecycle policy and surface any loss of continuity. A fresh boot cannot complete a state-preserving migration. |
| User requests Pause, Delete, Reset, or renewal | Serialize these actions with the migration. Pause can abort a pre-commit move and proceed normally. After commit and before target activation, honor Pause by retiring the source and keeping the checkpoint as the paused lineage. After activation, apply the user's intent to the destination instance. Delete, expiry, and Reset retain their existing lifecycle priority, with migration cleanup fencing both sides as needed. Renewal updates pre-commit selection, and the original absolute expiry remains in force after migration. |

### Decisions for review

- **Rollout target.** Start with a compatible destination at the desired revision. When the new revision has no usable capacity, report the blocker and keep the old instance serving. Allowing a temporary move to another old Fastlet could free one Pod and unblock scheduling, at the cost of a possible second interruption for the same Sandbox.
- **Rollout candidates.** Start with guests that have no expiry. A later policy can include long-lived guests with an expiry if the rollout has a defined waiting budget.
- **Maintenance and pressure inputs.** Settle the maintenance request API and the source of fresh per-node and per-Sandbox observations before enabling those triggers. Base default time budgets on measured capture, transfer, and restore times.

## Compatibility

Initially qualify direct Firecracker on ResourceAware Pools with a shared artifact store. Require both Fastlets and their participating runtime agents to support migration for the exact configuration. Check CPU, Firecracker snapshot version, machine and device configuration, writable disk backend, and required external state before interrupting the source. Apply equivalent checks at restore. Ineligible workloads retain the existing drain and lifecycle behavior, and reported blockers identify the affected Sandboxes.

The Sandbox CRD gains optional status. Existing client operations and the `Running` and `Paused` desired states retain their current meaning. Older SDK and CLI clients continue to use the same Sandbox ID and existing readiness fields. Clients with a cached endpoint must resolve the new route on reconnect. Qualify mixed versions explicitly before enabling migration. An older controller must not manage a Sandbox whose committed recovery depends on the migration record.

## Test plan

Run the migration acceptance suite on two Linux/KVM nodes with compatible Firecracker Fastlets and a shared artifact store. Start a guest service with a memory-only nonce and a writable journal. Send numbered writes through the normal route and record successful acknowledgments on the client. After migration, verify the same Sandbox UID, different Kubernetes node names, the original process and nonce, every acknowledged write, a successful request on the new route, and rejection of the old route. Run each qualified storage backend with a cold destination cache. The existing `verify-pause` flow provides a starting point for checkpoint tests. Migration acceptance requires the node names as well as Fastlet identities. [Pause/resume integration guide](../docs/guides/pause-resume-snapshot-integration.md)

| Scenario | Acceptance |
| --- | --- |
| Pool rollout | Use an old Fastlet with a guest that has no expiry. Fill the new revision to capacity and confirm that the guest keeps serving while the rollout reports the blocker. Free capacity and verify restore on the new revision, followed by retirement of the old Pod behind the matching empty drain check. Exercise a rollout retarget and an unschedulable replacement. |
| Planned maintenance | Set an evacuation deadline for a node with a short-lived guest and a guest without expiry. Verify natural expiry for the former, migration of the latter, and reselection after renewal. Completion requires actual cleanup and serving destinations. |
| Memory pressure | Induce measurable pressure without an evacuation request. Verify timely source relief, uninterrupted service for neighbors, and no further moves after recovery. Repeat for transient pressure, stale observations, and insufficient staging or memory headroom. |
| Failures and concurrency | Inject publication failure, destination reservation expiry, restarts around commit, source fencing uncertainty, lost target responses, concurrent trigger signals, and concurrent user operations. Verify one execution owner, no stale route publication, retry from the committed checkpoint before activation, and reservation cleanup. Exercise mixed versions and unsupported configurations. |

Measure service interruption from the last successful source request to the first successful destination request. For pressure, measure from the qualifying observation to actual source memory relief. Record phase durations, guest memory and writable disk sizes, artifact bytes transferred, cache state, bandwidth, and concurrency. Report sample counts and latency distributions separately for each measurement boundary.

## Rollout and rollback

Default to disabled. First enable the no-expiry rollout trigger for an opted-in ResourceAware Pool on a qualified runtime and storage backend. Then add planned host maintenance and automatic pressure relief through the same state machine. Evaluate the pressure policy in observation-only mode before it can initiate moves. Monitor blocked migration age, failure reasons, unreleased reservations, phase durations, service interruption, and measured pressure relief.

Disabling migration stops new attempts. Safely abort pre-commit attempts and keep the migration-aware controller, Fastlets, and artifact access available to finish or recover committed attempts. If source ownership is uncertain, require proof of fencing before resuming on another node. Downgrade only after active migrations and reservations have been resolved and no Sandbox depends on recovery through a migration record.

## Related work

- [Issue #174](https://github.com/opensandbox-group/fast-sandbox/issues/174) defines selective pressure relief and deadline-bound host maintenance, with state-preserving cross-node restore as their shared operation.
- [Issue #282](https://github.com/opensandbox-group/fast-sandbox/issues/282) proposes the cordon admission signal. [PR #304](https://github.com/opensandbox-group/fast-sandbox/pull/304) implements that signal for ResourceAware Firecracker Fastlets and prefers idle Fastlets on blocked nodes when scaling down.
- [PR #300](https://github.com/opensandbox-group/fast-sandbox/pull/300) defines the ResourceAware rollout and planned drain behavior that the rollout trigger extends.
- [PR #59](https://github.com/opensandbox-group/fast-sandbox/pull/59) introduced the explicit checkpoint and cross-host resume primitive. [Issue #299](https://github.com/opensandbox-group/fast-sandbox/issues/299) tracks pause and resume latency and cross-node validation.
