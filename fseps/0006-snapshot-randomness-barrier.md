---
title: "Snapshot Randomness Barrier"
authors:
  - "@LuisQin01"
creation-date: 2026-12-01
last-updated: 2026-12-01
status: draft
---

# FSEP-0006: Snapshot Randomness Barrier

## Problem and goals

[Issue #309](https://github.com/opensandbox-group/fast-sandbox/issues/309) asks whether golden Full snapshots duplicate the guest CRNG state. The source audit below establishes a missing ordering guarantee, not a reproduced collision or an absence of reseeding. This proposal is not a security fix and does not close the issue.

The required ordering for covered user processes is: hold application execution across restore, inject fresh per-instance entropy, complete a synchronous kernel reseed, then release the application. A restored VM reaching `Running`, a reachable Execd port, different random samples, or a larger `entropy_avail` value does not establish this ordering.

This proposal covers new kernel RNG requests from userspace after a Full restore. Secrets, userspace PRNG state, buffered random output, an in-progress RNG call's result, and TLS state already present at capture remain copied. Kernel background activity can also continue while userspace is frozen. Neither a userspace freezer nor a kernel reseed provides general snapshot uniqueness; workloads needing that property require an application reset hook or a fresh process start.

## Source evidence

The Fast Sandbox audit uses upstream `95150e5fba8226f22765526194b9f076cc779e9d`. Paths below are relative to the repository. The selected VMM and kernel must also be checked on the actual deployment; source defaults do not qualify custom artifacts.

| Component | Observation | Consequence |
| --- | --- | --- |
| [internal/firecrackervmm/releases.json](../internal/firecrackervmm/releases.json) | Managed releases are 1.16.1 and 1.17.0. | Audit the selected release rather than assuming current Firecracker main. |
| [build/Dockerfile.sandboxtemplate-builder](../build/Dockerfile.sandboxtemplate-builder) | The default x86_64 kernel URL names Linux 6.18.36; the build describes ACPI/VMGenID support. [PR #81](https://github.com/opensandbox-group/fast-sandbox/pull/81) records the kernel upgrade. | The report's suggestion that there is no reseed source overlooks VMGenID. The actual binary/configuration still needs lab qualification. |
| [internal/firecrackerconfig/free_page_reporting.go](../internal/firecrackerconfig/free_page_reporting.go), `BuildBoot` | Both builders attach `/entropy` before boot. | The comment saying there is no virtio-rng is stale. Entropy delivery is asynchronous. |
| [cmd/sandboxtemplate-builder/convert.go](../cmd/sandboxtemplate-builder/convert.go), `renderGuestInitWithControl` | Starts the entrypoint/Execd before `SANDBOX_READY`. | Applications are already running when their memory is captured. Init does not run again after Full restore. |
| [cmd/sandboxtemplate-builder/snapshot_stage.go](../cmd/sandboxtemplate-builder/snapshot_stage.go) | Waits for readiness, probes guest control, then pauses and captures memory. | No application execution gate is armed before capture. |
| [cmd/fsb-vm/build_firecracker.go](../cmd/fsb-vm/build_firecracker.go), `coldBootAndSnapshot` | The OCI builder also waits for readiness before Pause/Full capture. | Changing only the native path would leave OCI with the same ordering gap. |
| [internal/runtime/firecracker/driver.go](../internal/runtime/firecracker/driver.go) | Full restore resumes vCPUs, waits for VM state, and subsequently attempts guest clock synchronization. | A new RPC at this point can run after the application's first RNG request. Blocking route publication alone is insufficient. |
| [internal/guestcontrol/protocol.go](../internal/guestcontrol/protocol.go) | Provides filesystem freeze/thaw and settime, but no workload execution gate or reseed operation. | Filesystem freezing cannot stand in for suspending all application threads. |

### Existing upstream mitigation and its limit

Firecracker [v1.16.1 documents the VMGenID race](https://github.com/firecracker-microvm/firecracker/blob/v1.16.1/docs/snapshotting/random-for-clones.md#linux-kernels-with-vmgenid-support). In [v1.17.0's VMGenID device](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/vmm/src/devices/acpi/vmgenid.rs), restoration creates a new identifier, activation writes it into guest memory, and post-restore notification injects an interrupt. The [restore builder](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/vmm/src/builder.rs) restores device state after KVM state so that the notification is not overwritten. This is notification delivery, not an acknowledgment that the guest has finished reseeding.

Linux [v6.18 `vmgenid_notify`](https://github.com/torvalds/linux/blob/v6.18/drivers/virt/vmgenid.c) compares the generation IDs and calls `add_vmfork_randomness`. In [v6.18 `random.c`](https://github.com/torvalds/linux/blob/v6.18/drivers/char/random.c), that function mixes the ID and immediately calls `crng_reseed` when the CRNG is ready. The latter updates the base CRNG generation so dependent states refresh. This supports eventual reseeding; it does not establish that an arbitrary restored userspace thread waits for the notification handler.

The same `random.c` implementation distinguishes `RNDADDENTROPY` from `RNDRESEEDCRNG`: the first mixes input and credits initialization bits; the second requires a ready CRNG and calls `crng_reseed` synchronously. Once initialized, an entropy counter is not a completion acknowledgment. A seed must come from an independent source after cloning, not from the restored guest's RNG. The exact deployed kernel, including vendor backports, remains part of acceptance testing.

### Scope by artifact

| Artifact/path | CRNG memory cloned? | Required treatment |
| --- | --- | --- |
| Native golden Full | Yes | New capture gate and restore handshake. |
| OCI golden Full | Yes | Same gate and handshake, including `fsb-vm`. |
| Full template captured from a live Sandbox | Yes | Rearm the gate for every capture; inheriting a manifest flag is insufficient. |
| Full checkpoint restored for the same Sandbox | Yes | Must be designed and tested separately, including in-flight requests; single-owner admission does not establish RNG ordering. |
| Native/OCI RootfsOnly cold boot | No | Do not require a Full restore handshake. Persistent random seed files and baked application secrets are separate concerns. |
| Plain Pause/Resume without snapshot load | No clone | Do not treat it as a new clone generation; capture recovery still has to release any gate it armed. |

## Proposal and tradeoffs

### Capture an execution gate

The proposed first implementation uses a guest cgroup v2 freezer for a qualified set of workloads. PID 1 and the guest control helper stay outside the workload subtree. All application and Infra processes, including Execd and descendants, enter the subtree before executing user code. After warmup, the builder freezes that subtree, waits for `frozen=1` in `cgroup.events`, and only then pauses the VMM and captures memory. [Linux's cgroup documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html) specifies that freezing is asynchronous and completion must be observed; migration can change coverage, so the helper must own the hierarchy throughout capture and restore.

The saved state must have both the workload subtree frozen and the restore gate armed. A lease timer must never thaw this gate automatically after restore. Snapshot validation must restore the artifact and exercise the same release protocol used by production. Guest root tampering is outside the guarantee; custom init scripts, escaping processes, missing freezer support, and helpers sharing the frozen subtree cannot qualify. An inventory of all covered consumers and a mechanism preventing migration are implementation prerequisites, not assumptions established by installing the helper.

For a live Full capture, durable capture intent and the existing ownership fence must cover arming the gate, VMM pause, capture, source recovery, and release. The source may resume its original execution only after capture has finished; the cloned artifact retains the armed gate. Capture errors and source recovery failures must preserve fencing until recovery is verified. This is distinct from the existing filesystem-freeze lease.

### Release only after successful reseeding

After loading a qualified snapshot, the host resumes vCPUs with the workload still frozen. The guest helper validates the armed gate and frozen state. The host obtains 32 fresh bytes from its initialized OS CSPRNG and submits them over the private host-to-guest control channel, bound to the current Sandbox identity and VMM incarnation plus a new host-generated restore operation ID. A helper epoch copied from the snapshot is not a fresh clone identity.

The helper validates a prepare request, adds the bytes using `RNDADDENTROPY`, and calls `RNDRESEEDCRNG`. Only after both operations succeed may it record that operation as prepared and acknowledge it. The host then sends a separate release request while still holding the current ownership fence; the helper releases only a matching prepared operation. Separating preparation from release keeps an abandoned reseed from automatically starting the application. Keep entropy out of logs, command lines, persisted request bodies, manifests, traces, and error messages. Clear temporary buffers where the implementation permits and prevent seed buffers from entering later captures. Use stable error codes and non-secret operation identities for diagnostics.

Missing capability, missing devices, malformed or short seed material, failed host RNG reads, failed ioctls, stale identities, or helper loss must prevent release and successful admission. Preparation timeouts leave the gate armed. A canceled host request does not cancel an ioctl already executing, and completion of that ioctl does not authorize release. Once a release request has been sent, cancellation or a lost reply is ambiguous: retain the instance ownership fence, do not publish a route, and destroy or explicitly reconcile that exact instance before reusing resources. Repeated release for the same operation must be idempotent; a different operation must not be accepted by an already released gate. A later capture arms a new gate and clears the previous release identity.

VMGenID and virtio-rng remain enabled. Their asynchronous activity does not weaken a completed explicit reseed. The success boundary is the synchronous ioctl followed by release, not a random-value comparison or an entropy counter.

### Alternatives and decisions needed before implementation

- A helper RPC after ordinary resume improves subsequent RNG state but cannot prevent the early application window. It must not be shipped as the fix for #309.
- A pre-entrypoint snapshot makes a startup gate simpler and avoids precomputed application state, but changes warmup/readiness semantics and startup performance. Maintainers should decide whether this narrower template mode is preferable to freezing warmed applications.
- An application-level restore hook can discard cached RNG/TLS state, but it requires workload cooperation and a separate contract.
- A kernel/VMM barrier could cover a broader execution boundary. It requires a separately maintained kernel/VMM interface and qualification; polling a VMGenID memory value alone does not prove that Linux's CRNG consumed it.

Before implementation, agree on the covered workload model, gate mechanism, manifest/protocol versioning, old-artifact policy, and whether Full checkpoints are initially supported or rejected by the new mode. The freezer approach requires real KVM evidence before acceptance. This draft does not add a public flag or silently change existing restore behavior.

## Compatibility

This PR changes no runtime contract. Implementation would require new capture provenance and a versioned restore capability checked before vCPUs resume. Existing snapshots lack an armed execution gate and cannot be upgraded by editing metadata. Rebuild templates and recreate checkpoints through a qualified capture path; preserve original artifacts for existing deployments.

A new runtime may continue a separately identified legacy mode, but it must not advertise the stronger ordering guarantee for legacy artifacts. A strict deployment must reject unqualified Full artifacts before resume. Older runtimes must be prevented from scheduling strict artifacts: an optional manifest field that old readers ignore cannot enforce this. Roll out to a dedicated compatible Pool/node set with enforced placement until a mutually understood mandatory capability/version check exists. The exact public configuration and migration policy need maintainer agreement.

RootfsOnly remains a cold-boot path. Native and OCI, builder and `fsb-vm`, direct restore and Fastlet restore, and subsequent Full captures must agree on the capability. No Execd API or user data protocol should carry entropy initialization.

## Test plan

### Kernel primitive experiment

The following Python probe is an experiment for disposable Linux x86_64/arm64 guests. It consumes exactly 32 independently generated bytes on stdin, performs the two ioctls in order, and prints no seed or RNG output. It is not an application gate or a production helper. Obtain the bytes from the host CSPRNG after each restore and deliver them over a private channel; do not save them in the snapshot or generate them from the cloned guest RNG. Success requires `CAP_SYS_ADMIN` in the guest's initial user namespace. Never run the success experiment on a shared host kernel.

```python
import fcntl
import os
import struct
import sys


def reseed(seed):
    if len(seed) != 32:
        raise ValueError('exactly 32 fresh host-generated bytes required')
    fd = os.open('/dev/urandom', os.O_RDWR | os.O_CLOEXEC)
    try:
        # Linux asm-generic ioctl numbers, used on x86_64 and arm64.
        fcntl.ioctl(fd, 0x40085203, struct.pack('=ii32s', 256, 32, seed))
        fcntl.ioctl(fd, 0x5207, 0)
    finally:
        os.close(fd)


if __name__ == '__main__':
    if sys.argv[1:] != ['--disposable-guest']:
        sys.exit('run only in a disposable Linux guest; pass --disposable-guest')
    try:
        reseed(sys.stdin.buffer.read(33))
    except (OSError, ValueError) as exc:
        sys.exit(f'reseed failed: {exc}')
    print('RNDADDENTROPY and RNDRESEEDCRNG completed')
```

Save the probe as `reseed_probe.py` in a disposable guest. Invoke `python3 reseed_probe.py --disposable-guest` with the private host-generated input stream. The ioctl numbers follow [Linux's random UAPI](https://github.com/torvalds/linux/blob/v6.18/include/uapi/linux/random.h) and asm-generic encoding; other architectures need their own constants. An unprivileged invocation must fail without printing the success line. Use a syscall trace that records only ioctl names/return codes to verify the two successful operations in order; never dump the seed argument. This establishes only primitive completion on that kernel.

### Implementation acceptance

1. Unit tests must record the order `gate armed -> frozen observed -> capture -> restore -> add entropy -> reseed -> release -> admission`. Inject failures at each edge; any failed prerequisite must prohibit its dependent operation. Cover malformed seed sizes, duplicate/stale operations, new captures, lost replies, cancellation during an ioctl, helper loss, and restart reconciliation. Assert that no seed reaches logs, state files, traces, or manifests.
2. On a disposable Linux/KVM host, build native and OCI golden Full artifacts with a workload that increments a counter on each vCPU and repeatedly requests kernel randomness. Restore while intentionally withholding the release request: counters must remain unchanged even while the helper is reachable. Keep them unchanged when entropy addition or reseeding is deliberately failed. After successful reseeding and release, every covered worker must advance. Observe completed reseeding before release; do not infer it from output diversity.
3. Trace the actual guest kernel to distinguish the automatic VMGenID reseed from the explicit ioctl reseed. Record kernel binary/configuration, VMM version, architecture, vCPU count, and invocation results. Repeat under concurrent clones and CPU load. Testing an instrumented kernel that delays VMGenID handling can expose the ordering window; label it as fault injection, not a production collision reproduction.
4. Cover custom-init rejection, helper placement outside the frozen subtree, fork/migration coverage, old helper/artifact rejection, native and OCI rebuilds, Full recapture, source capture failure recovery, and restart during each restore phase. Include RootfsOnly cold boot and plain Pause/Resume regressions. Full checkpoint support requires the same qualification before enablement.
5. Compare sibling random samples only as a supplemental collision detector. A mismatch cannot prove independence, and a matching sample must be investigated for captured userspace buffers or an in-flight request before attributing it to a fresh kernel RNG call. A deliberately precomputed token should remain duplicated, documenting the boundary of this proposal.
6. Measure the added latency from vCPU resume through successful reseed/release and report it separately from artifact loading and user readiness. No performance target justifies bypassing a failed gate.

## Rollout and rollback

Land the agreed capability, capture gate, restore coordinator, and tests together behind explicit qualification. Start with disposable lab artifacts, then rebuilt templates in a dedicated compatible Pool. Monitor operation-specific gate failures, timeouts, recovery/quarantine, and restore latency without logging entropy. Enable no strict Full path until its KVM matrix passes. Document the supported kernel/VMM/helper combinations and the remaining userspace-state limitation in the implementation PR.

A documentation-only draft has no runtime rollout. For an implementation rollback, stop new strict admissions and keep compatible nodes available for existing strict artifacts. Downgrading a runtime while leaving strict artifacts schedulable can bypass the gate contract or leave workloads frozen; reject that combination rather than silently falling back. Restore service with qualified compatible binaries, rebuild as RootfsOnly where cold-start semantics are acceptable, or explicitly return to the legacy contract. Preserve the owner fence and clean up any ambiguous restore before capacity is reused.
