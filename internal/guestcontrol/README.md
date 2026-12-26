# Experimental Guest filesystem control

This package and `cmd/fsb-guest-control` implement the Guest-control portion of FSEP-0001. The builder injects the helper unconditionally into native and OverlayBD templates, and the internal Fastlet RootfsOnly capture path uses it at capture time. Production enablement requires qualified templates, node binaries, and filesystem writer coverage for each supported runtime configuration.

## Components

- `Manager` serializes filesystem protection within one agent epoch. A caller explicitly cancels with `Thaw`; cancellation cannot interrupt an ioctl already executing. Terminal intent and completed cleanup are separate states. Failed freeze/thaw quarantines the manager for service-level recovery.
- `Service` accepts bounded newline-delimited JSON requests (up to `16 KiB`): `capabilities`, `freeze`, `status`, `thaw`, `settime`, `mount_volumes`, `quiesce_volumes`, `optimize_pause`, and `unfreeze_workloads`. Requests identify protocol `fsb-freeze-v1`; `capabilities` advertises `supportedMethods` (`["optimize_pause", "unfreeze_workloads"]`) so callers can gate structured options without triggering `DisallowUnknownFields()` disconnects on legacy helpers. Freeze-family mutations and status carry the discovered agent epoch, a monotonic generation, and an operation ID, while `settime`, `mount_volumes`, `quiesce_volumes`, `optimize_pause`, and `unfreeze_workloads` echo only the agent epoch and do not mutate rootfs freeze state. `ServeOne` extends the default `5s` transport deadline to `30s` for `mount_volumes` and `15s` for `quiesce_volumes` before `Handle` acquires `s.mu`. `mount_volumes` discovers `/dev/vd[b-z]` ext4 drives by raw superblock UUID, optionally runs in-guest `e2fsck -fp`, stages Tier-1 mounts under `0700` `/.fast/volumes/<fsUuid>`, atomically attaches symlink-safe `subPath` targets via `os.OpenRoot` + `open_tree`/`mount_setattr`/`move_mount` (with legacy reopen fallback), retains a superblock fd, detaches Tier-1 with `MNT_DETACH`, and publishes `/run/fsb-boot-mounts.ready` when `fsb.vol_init=1` is present in `/proc/cmdline`. `quiesce_volumes` (`freeze`, `thaw`, `unmount`) operates strictly on attached volume superblock fds (optionally fencing overlapping freezes on `operationId`) and never touches `/dev/vda`; `freeze` forces any frozen workload cgroup to thaw and awaits any in-flight `optimize_pause` completion barrier before issuing `FIFREEZE` or starting the freeze lease; on `unmount`, writable mounts that hit `EBUSY` fall back to `FIFREEZE` + `MNT_DETACH`, retain their frozen superblock descriptors, and report affected volume UUIDs in `needsRecoveryVolumes` (or `volumeRecoveryRequired` when a UUID cannot be resolved). `optimize_pause` and `unfreeze_workloads` run lock-free outside `s.mu` (single-flight guarded, omitting `Generation`, with admission-order thaw epoch and optional `operationId` fencing); `optimize_pause` checks `/proc/cmdline` on Diff captures (`init_on_free`/`page_poison` -> `skipped_unsafe_kernel`), runs per-step budgeted `freeze_workloads` (cgroup v2 target selection with self/root/ancestor exclusion and bounded auto-thaw safety lease), `sync_rootfs` (`syncfs("/")`), Phase 2 reserved `trim_rootfs`, `drop_caches=3`, `compact_memory=1`, and optional `/sys/kernel/mm/page_reporting/flush`, and returns before/after `/proc/meminfo` counters and step results. Conflicting identities and stale epochs are rejected. One operation is permitted per connection.
- `ServeVSock` accepts only host CID 2, caps concurrent connections, and applies I/O deadlines. The host Unix socket must remain private to the runtime. This boundary does not defend against guest root.
- `Client` speaks Firecracker's host Unix-socket `CONNECT <port>` handshake, honors context deadlines/cancellation, and never retries mutations automatically. A lost reply after sending freeze is ambiguous. Inspect both response state and `cleanupPending`; the `failure` field reports asynchronous ioctl errors.
- `FreezeAndWait` and `ThawAndWait` poll completion without retrying mutations. Failed acquisition still requires explicit cleanup with the same identity and a fresh bounded recovery context. Thaw must follow VM Resume and termination of capture work; these helpers do not provide lifecycle fencing or a storage barrier.
- `LinuxFilesystem` supports ext4 on Linux amd64/arm64, requires an exact mount point, and keeps its descriptor open for pending operations.

## Experimental binary

Build for the intended guest architecture:

```bash
GOOS=linux GOARCH=arm64 go build -o fsb-guest-control ./cmd/fsb-guest-control
```

On a disposable guest with a configured vsock device, run as root with an explicit mount and private port. Template builds and the Fastlet coordinator use port 1234; the standalone helper still requires an explicit mount:

```bash
./fsb-guest-control --mount /mnt/test-ext4 --port 1234 --max-lease 30s
```

`/run` must be tmpfs. The service leaves `/run/fsb-guest-control.started` as a fail-closed crash marker; automatic restart refuses to proceed. Do not remove it until any outstanding freeze has been reconciled and the prior process/workers are gone. Rebooting a disposable test guest clears tmpfs. The process does not yet implement graceful shutdown recovery; termination can leave a filesystem frozen. The host must treat helper death as loss of capture capability, not spawn a replacement and continue.

The opt-in Fastlet coordinator binds the runtime owner, VMM incarnation, block device and OverlayBD config, persists capture intent, and reconciles unfinished operations before normal recovery. Helper supervision and full production-template qualification remain deployment requirements. A capability declaration alone does not qualify a node.

## Validation

```bash
go test -race ./internal/guestcontrol
go vet ./internal/guestcontrol
```

Tests cover cancellation/late success, lease expiry, protocol identity fences, malformed requests, and the host-side handshake using a local Unix socket. They do not establish real vsock/KVM/OverlayBD behavior.

An opt-in Linux test creates a dedicated loopback ext4 mount, verifies that a write blocks during freeze and resumes after thaw, and rejects subdirectory targets. It requires root, mount/loop privileges, and `mkfs.ext4`; it never targets the machine's root filesystem:

```bash
sudo env FSB_TEST_GUEST_FREEZE=1 go test ./internal/guestcontrol -run '^TestLinuxFreezeBlocksWritesAndThaws$' -v -count=1 -timeout=30s
```

An opt-in Linux test invokes the real `clock_settime` and moves the test host's realtime clock; run it only on a disposable guest whose clock may be changed (ordinary unit tests cover `settime` through the injectable clock seam instead):

```bash
sudo env FSB_TEST_GUEST_CLOCK=1 go test ./internal/guestcontrol -run '^TestSetGuestClockAppliesRealtime$' -v -count=1
```

Run it only in a disposable Linux test VM. It is skipped by default. Cross-compilation of the test or binary is not execution of this test.

### Real VMM continuation check

Before testing freeze across Pause, boot a disposable Firecracker VM serving this protocol and run the following on its Linux host (or cross-compile the Firecracker package test binary and pass the equivalent `-test.run` flag). Supply that VM's private sockets and the helper's port:

```bash
FSB_TEST_VSOCK_RESUME=1 \
FSB_TEST_API_SOCKET=/path/to/disposable/api.sock \
FSB_TEST_VSOCK_SOCKET=/path/to/disposable/vsock \
FSB_TEST_GUEST_PORT=1234 \
go test ./internal/runtime/firecracker -run '^TestGuestControlPlainResume$' -v -count=1 -timeout=45s
```

This opt-in test checks baseline connectivity, then three plain Pause/Resume cycles with new control connections and an unchanged helper epoch. It never freezes a filesystem or invokes snapshot/create. An ambiguous lifecycle reply triggers a bounded best-effort Resume; the operator owns VM teardown. Success qualifies only this control-channel path, not storage consistency or Full restore. Failure after a successful Resume reply is a blocker for vsock-based thaw, not a reason to retry freeze or silently create a Full snapshot. Firecracker v1.16.1 on the tested ARM64 KVM setup fails this check because plain Resume waits for a vsock reset acknowledgement without supplying the reset event.

The opt-in `TestGuestControlClockCalibration` shares the same environment and verifies the `settime` method end to end: the helper applies the host reading and the echoed guest clock lands within 5 seconds of the host. It also never pauses the VM. A helper predating `settime` must be rebuilt before running it.

### Host block flush is not VMM drain

The Firecracker package's Linux-only `flushCapturedBlock` validates an already open block descriptor and propagates `fsync` errors. The opt-in coordinator calls it after Guest freeze and VM Pause. It neither pauses the VM nor drains VMM queues. The coordinator must retain the source fence and device lease until the syscall actually returns, including after cancellation. Sync and Async use the qualified Guest filesystem freeze boundary for covered writes; host fsync cannot flush work that has not reached the host block device. Raw block writes, swap, other mounts, and external writers must be excluded or separately protected. The Guest helper must remain independent of workload io_uring completion processing, and freeze must finish before Pause. OverlayBD builds that swallow upper-file synchronization errors are not qualified.

The opt-in `TestFlushCapturedBlockIntegration` accepts `FSB_TEST_FLUSH_BLOCK_DEVICE` for a disposable lab device. With controlled lower-layer fault injection, `FSB_TEST_FLUSH_EXPECT_ERROR=1` requires an error to reach the Go caller. A successful test is not permission to enable RootfsOnly capture.

### Shared capture transaction

`rootfsCapture` now handles both Sync and Async through the same filesystem boundary. The lease verifier must supply the actual engine and establish exclusive ext4 writer coverage; this is not a caller-provided capability flag. The Fastlet CreateSnapshot worker now dispatches explicit `RootfsOnly` requests to the durable coordinator; an omitted mode remains `Full`. This is the internal Fastlet protocol, not an extension to the public CRD or OpenSandbox API.

The transaction rejects mismatched Guest identities, incomplete freeze/cleanup states, insufficient lease capability, and cancellation during qualification. It waits for synchronous flush/copy to return before recovery. Identity changes, ambiguous Pause results, recovery failure, and panics retain the fence through quarantine. Panics are rethrown after recovery. A failure never authorizes publishing the staging directory; its owner must clean it up.

`TestRootfsCaptureTransactionIntegration` is an opt-in Linux test for a disposable, single-drive VM with an independently running Guest helper and an OverlayBD upper. The external harness owns device creation, teardown, and the exclusive-writer assumption. The test checks the actual configured engine/device, invokes the Go transaction with real vsock and block fsync, and covers successful capture, injected flush/copy errors, cancellation, and a successful follow-up capture. Its laboratory lease is not a production durable coordinator. It does not publish OCI artifacts or validate cold boot.


### Opt-in Fastlet integration

The internal request uses `snapshot.mode: "RootfsOnly"` and `snapshot.kind: "Template"`. Checkpoints and non-OCI sources are rejected. The template must declare validated `guestControl` on vsock port 1234 and a cold-boot kernel command line. Nodes need the matching kernel file, `fsb-vm`, and OverlayBD tools and daemon at the existing OCI runtime paths. Direct (non-jailer) launches also require `nsenter` to enter the allocated network namespace.

The helper reports `helperVersion` as the SHA-256 fingerprint of its running executable, independently of the `fsb-freeze-v1` wire protocol. The Builder records the value returned by the successfully probed helper; capture requires the live helper to match that declaration. An older helper without this field, or a template with the old hard-coded `"1"` declaration, must be rebuilt before RootfsOnly capture. Ordinary Full restore remains available.

The Builder and Driver cold-boot paths copy the kernel into a private boot file and record its digest. Full restoration inherits `kernel.sha256` from the artifact because its kernel is already in RAM; a matching host installation cannot qualify a different running kernel. The Driver persists `bootKernelSHA256` and carries it into subsequent Full and RootfsOnly artifacts. Capture rejects legacy live instances without that boot provenance; rebuild legacy Full templates and recreate those instances. Installing a different host kernel after boot does not change the source VM's qualification.

Standard OverlayBD deployments derive capture expectations automatically. Managed VMMs use the versioned installation and selection persisted for the source instance. Delivery verifies the paired Firecracker/jailer binaries; capture compares the running executable with that selected installation, including the jailer's private copy. No second global Firecracker checksum manifest or hand-maintained VMM digest is required. Capture accepts Firecracker 1.17.0 only; stock 1.16.1 has a bare-Resume vsock defect and remains available for same-version Full operations and RootfsOnly cold boot. Explicit digests cannot bypass the capture version gate.

The driver reads `libexec/overlaybd-ublkd` from the resolved OCI tools release's `SHA256SUMS`, and the boot-kernel digest from the source manifest. The OCI `REVISION` must equal the digest of that same checksum manifest. This trusts operator-controlled release delivery; it does not independently certify storage consistency. Release validation must qualify the shipped combination.

`overlaybd-node` always runs `fsb-vm qualify-backend` after the socket is ready. The command hashes the socket peer's `/proc/<pid>/exe` and atomically writes `ublkd.sock.qualification.json`, bound to the host boot ID and socket fingerprint. The launcher removes the record before startup and on exit under the node daemon lock. Fastlet still rejects missing, stale, writable-by-others, or mismatched records, without sharing the daemon's PID namespace. The socket directory and its ancestors remain operator-controlled. The former `OVERLAYBD_ROOTFS_QUALIFIED_SHA256` environment variable is no longer read. For manual deployments, use [`build/oci/node-daemon.sh`](../../build/oci/node-daemon.sh) as the reference launcher: it holds the daemon lock, removes stale records before startup, retries attestation, revokes records on failure or exit, and supervises the daemon. Custom launchers must preserve that lifecycle; `qualify-backend --sha256 <digest>` remains available as an additional explicit startup check.

Attestation is best-effort for storage availability: a socket startup timeout or attestation failure revokes the record and logs a warning without stopping a healthy daemon. RootfsOnly remains unavailable without a valid record; Full storage operation does not depend on that record. The launcher continues to supervise the daemon and propagates its exit status. Restart the launcher to retry attestation after correcting the failure.

`FAST_SANDBOX_ROOTFS_QUALIFICATION` is no longer read. Qualification derives entirely from the deployment: the kernel digest comes from the source template's boot provenance, the OverlayBD backend digest comes from the deployed bundle, and the exclusive-writer contract follows the managed VMM release layout. Missing manifest digests require rebuilding the template and recreating the sandbox.

With a persisted managed VMM selection, `exclusiveExt4` holds as a platform deployment assumption. It is not an automatic proof: raw block writers, swap on the protected device, host bypass writers, extra writable drives and external freeze/thaw must still be excluded by the deployment. A VMM selection outside the managed release layout has no deployment-rooted identity and rejects RootfsOnly capture.

Fastlet, runtime-agent and tools are delivered as one coordinated FSB release. Missing backend metadata rejects RootfsOnly while Full storage operation continues. Existing templates retain their recorded VMM version; no historical manifests are rewritten and Full restore compatibility checks remain unchanged. Rebuild/recreate a source with the supported version to capture it. This removes redundant manual digest configuration, not release-level validation.

`TestRootfsFastletChainE2E` (Linux, build tag `firecracker`) exercises Fastlet manager admission and worker dispatch, real KVM/OverlayBD capture, a temporary local Registry, a second cold boot with a higher disk boot counter, independent network namespaces and ping, and recovery through a fresh Driver from a paused capture journal. It does not run a Kubernetes control plane, HTTP ingress, production application image, actual Fastlet SIGKILL, or Intel/AMD migration. The test uses a previously qualified rootfs seed bundle through `FSB_TEST_FASTLET_SEED`, plus `FC_BINARY`, `FC_KERNEL` and the node qualification profile. It does not install node prerequisites.

To exercise automatic qualification, set `FSB_TEST_AUTO_QUALIFICATION=1` and use `FC_VMM_DIR=/opt/fast-sandbox/firecracker` with a 1.17.0 source template. The chain E2E tests require the flag: rootfs-only capture qualifies via the standard managed VMM directory and StateRoot, so the external harness must provide the deployed checksum bundles, a launcher-attested daemon, and an empty `/var/lib/fast-sandbox/firecracker` in an isolated mount namespace. Never run this mode against a populated node. Set `FC_JAILER` to exercise the jailer launch path.


### Recovery and publication ownership

A positively absent source PID takes the aborted-capture path before Guest recovery. The coordinator persists `aborted`, clears the stale PID in terminal runtime metadata, discards the incomplete staging directory, and then uses normal owner retirement and resource cleanup. An API timeout, unreadable `/proc`, or a still-present/reused PID is not proof of death and remains fenced. Cleanup retries never publish an aborted capture.

After successful capture, source recovery, and state-file staging, the coordinator fixes the publication destination and writes `.pack-owner.json` while holding the lifecycle lock. It then releases the source lock before pack/upload. Publication consumes its private staging directory, so source deletion does not require loading `meta.json` again. The CLI and Driver share the same declarative cold-boot device configuration, including explicit `Writeback` cache mode.

### Optional layer compaction

The capture preflight budgets upper copies and mandatory packing; it does not reserve a download of every inherited layer. Pack completes mandatory snapfiles before optional squash. Before fetching a squash tail it checks free space on the artifact filesystem for missing compressed inputs, two virtual-disk-sized outputs with encoding headroom, and metadata overhead. This is a conservative preflight estimate, not a quota reservation against unrelated concurrent writers. Insufficient capacity skips compaction and publishes the original layer chain. Fetch/merge failure removes newly downloaded inputs; cleanup failure aborts publication instead of silently stranding files. Existing local blobs are preserved on failure.

### Native/S3 RootfsOnly capture

Native templates use a file-backed ext4 disk rather than OverlayBD upper data/index. Capture freezes the Guest filesystem, pauses the VM, synchronizes the held disk descriptor, and cuts an XFS reflink before recovery. Publication uploads `rootfs.ext4`, checksums, the manifest and declared platform bundles through the runtime-agent object-store path. RootfsOnly artifacts contain no memory or vmstate; cold boot restarts the Guest and its processes. Checkpoint resume from a RootfsOnly artifact is rejected.

Native capture requires no storage opt-in beyond the standard deployment: capture requires Firecracker 1.17.0 and the driver requires XFS reflink with no full-copy fallback; the running Firecracker is checked against the instance's selected installation and the kernel against the source manifest. A VMM selection outside the managed release layout, or a non-standard StateRoot, rejects native capture.

Rebuild native templates to include the default helper and verified kernel metadata. Injection alone is insufficient: the native builder configures vsock and requires the freeze/thaw probe before publishing the capability. Existing templates without this metadata remain usable for their existing Full flow but cannot provide RootfsOnly capture.

For native delivery, `manifest.json` is the final cache commit point. The rootfs alone must not make an agent-backed image deliverable. Before cold boot, native RootfsOnly readiness also verifies the rootfs and every declared platform file against their recorded digests; it does not require RAM or vmstate files. A missing manifest during managed VMM selection is retryable.

`TestNativeRootfsFastletChainE2E` accepts `FC_VMM_DIR` to exercise managed VMM selection. Set it to the delivered catalog directory, keep `FC_BINARY` pointing to the source template's VMM, and supply `FC_JAILER` for the jailed variant. The test then uses a native qualification profile without manual VMM/kernel digests and checks the selected executable against the running process. Leaving `FC_VMM_DIR` unset preserves fixed-binary qualification coverage. A compiled or skipped E2E does not count as KVM acceptance.
