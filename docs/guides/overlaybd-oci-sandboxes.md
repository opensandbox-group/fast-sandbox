# OverlayBD OCI quick start

This guide uses the FastPath gRPC API to create, pause, and resume Sandboxes on an existing Firecracker cluster.

**Enable this path with a Firecracker Pool, an OCI-capable Fastlet image, and an `oci://` template.** `output.format: overlaybd` requires `output.publish: oci://...`; OverlayBD + S3 is unsupported. To retain S3-compatible storage, explicitly use `output.format: native` and rebuild the template. Old OverlayBD + S3 artifacts, including cached manifests, are rejected.

## 1. Prepare the Pool

Deploy OpenSandbox images that include OCI support, on nodes with KVM and ublk support. Replace `<version>` below with a release that includes this feature.

| Component | Image |
| --- | --- |
| Controller / FastPath | `opensandbox/fsb-controller:release-<version>` |
| Runtime agent | `opensandbox/fsb-firecracker-runtime:release-<version>` |
| Builder | `opensandbox/fsb-sandboxtemplate-builder:release-<version>` |
| Fastlet | `opensandbox/fsb-fastlet:release-<version>` |
| execd | `opensandbox/execd:release-<version>` |

Fastlet uses an Ubuntu 22.04 runtime image without the Go toolchain or bundled OverlayBD binaries. Builder and runtime-agent copy their OCI artifacts from the same `oci-tools` image. The runtime-agent image carries the node tool bundle; its init container verifies and installs an immutable release under `/opt/fast-sandbox/oci/releases/<digest>`, then atomically updates `current`. Firecracker Fastlets receive that directory read-only and call the installed tools locally.

Deploy the updated `config/dev/agent-daemonset.yaml`, using your namespace and component image names. Set `FAST_SANDBOX_OCI_ENABLED=true` on both `firecracker-agent` and `overlaybd-ublkd` to enable the node service, and on OCI Firecracker Pools to admit OCI workloads. The flag defaults to false. The tags above illustrate release naming rather than published versions. Build and publish the components with:

```bash
make images COMPONENT=oci-tools
make images COMPONENT=sandboxtemplate-builder SANDBOX_TEMPLATE_BUILDER_IMAGE=opensandbox/fsb-sandboxtemplate-builder:dev
make images COMPONENT=firecracker-runtime FIRECRACKER_RUNTIME_IMAGE=opensandbox/fsb-firecracker-runtime:dev
make images COMPONENT=janitor JANITOR_IMAGE=opensandbox/fsb-janitor:dev
make images COMPONENT=fastlet FASTLET_IMAGE=opensandbox/fsb-fastlet:dev
docker push opensandbox/fsb-sandboxtemplate-builder:dev
docker push opensandbox/fsb-firecracker-runtime:dev
docker push opensandbox/fsb-janitor:dev
docker push opensandbox/fsb-fastlet:dev
```

The default local `fast-sandbox/oci-tools:dev` image is rebuilt automatically when building Builder or runtime-agent through Make. To reuse a published artifact image, pass the same immutable reference to both builds:

```bash
make images COMPONENT=oci-tools OCI_TOOLS_IMAGE=registry.example.com/opensandbox/oci-tools:dev
docker push registry.example.com/opensandbox/oci-tools:dev
export OCI_TOOLS_IMAGE="registry.example.com/opensandbox/oci-tools@sha256:<digest>"
make images COMPONENT=sandboxtemplate-builder
make images COMPONENT=firecracker-runtime
```

`OCI_TOOLS_IMAGE` is also a Docker build argument for both consumer Dockerfiles. A custom image reference is consumed as supplied; publish a new tools image whenever fsb-vm or its native dependencies change. The artifact image is a build input, not a running service. Both consumers retain Ubuntu 22.04 and install their required system libraries.

With `FAST_SANDBOX_OCI_ENABLED=true`, Fastlet skips the XFS/reflink startup requirement and logs a warning. Set the same variable on the `firecracker-runtime` DaemonSet to relax the node readiness check, or on the standalone `scripts/firecracker-host-check.sh` invocation. Directory preparation and the node's minimum free-space check still apply. Native templates remain usable when OCI is enabled, but without reflink their rootfs copies can take longer and extend snapshot pause windows. With OCI disabled, XFS with `reflink=1` remains required.

When OCI is disabled, OCI creation is rejected with an explicit error. Resume is asynchronous: the rejection is reported in the Sandbox `status.runtime.message` and `Ready=False` condition; `GetSandbox` may report `Unavailable` while no runtime is assigned.

Select that Fastlet image in the Pool. Its Dockerfile compiles only Fastlet and sandbox-init in a Go build stage. `build/Dockerfile.oci-tools` builds fsb-vm, pinned OverlayBD tools and the userspace convertor once. Builder copies the full build toolchain; runtime-agent copies only its packaged node tools, so it does not gain unused convertor dependencies. Fastlet keeps the system libraries and network, mount, and filesystem tools needed to execute runtime operations; it neither builds nor starts ublkd.

Configure these fields on an existing Firecracker Pool, retaining its node settings, agent socket, and storage mounts. This is a configuration fragment; see the [Firecracker sample](../../config/samples/pool-firecracker.yaml) for a complete Pool.

```yaml
spec:
  runtime: firecracker
  fastletTemplate:
    spec:
      containers:
      - name: fastlet
        image: opensandbox/fsb-fastlet:release-<version>
        env:
        - name: FAST_SANDBOX_OCI_ENABLED
          value: "true"
```

One `overlaybd-ublkd` container in the runtime-agent DaemonSet serves all Fastlets on each node. fsb-vm connects directly over HTTP through `/run/fast-sandbox/overlaybd/ublkd.sock`; runtime-agent does not proxy device operations. The daemon and Fastlets must mount the same StateRoot at the same absolute path and share the host `/dev`. If StateRoot is customized, update the agent, daemon, Janitor `--oci-state-root`, runtime environment, and their hostPath mounts together.

StateRoot must be node-local storage, not a cache directory shared by multiple nodes. The daemon caches blocks under `<StateRoot>/overlaybd/cache`. `OVERLAYBD_CACHE_SIZE_GB` configures the node cache capacity (default 16 GiB); it is independent of VM upper layers and fsb-vm metadata caches. `OVERLAYBD_CACHE_REFILL_SIZE` configures `cacheConfig.refillSize` in bytes (default `1048576` / 1 MiB; must be a power of two between `4096` and `67108864`) for remote HTTP Range refills. Larger refill sizes reduce remote Range GET request volume on sequential reads such as `snapfiles`, while increasing per-miss refill memory and small-read amplification for `rootfs`; size the `overlaybd-ublkd` container memory limit accordingly if raising above a few MiB. Changing `OVERLAYBD_CACHE_REFILL_SIZE` across restarts over an existing `<StateRoot>/overlaybd/cache` directory is safe for immutable blobs because the file cache tracks cached extents via sparse files rather than a fixed-granularity bitmap, with only partial boundary misses refetching overlapping ranges. `overlaybd-node` writes `overlaybd-ublkd` logs to `/dev/stdout` by default; set `OVERLAYBD_LOG_PATH` (an absolute file path such as `/var/log/fast-sandbox/overlaybd-ublkd.log`, or `/dev/stderr`) to redirect daemon logs to a mounted file (creating parent directories automatically), and tune `OVERLAYBD_LOG_LEVEL` (`0`–`5`, default `1`), `OVERLAYBD_LOG_SIZE_MB` (`1`–`2047`, default `10`), and `OVERLAYBD_LOG_ROTATE_NUM` (`1`–`100`, default `3`) to bound on-disk log rotation. Fastlet removal preserves the node cache. Each VM still owns separate devices and writable layers under `<StateRoot>/oci/pods/<fastletPodUID>/sandboxes/<sandboxUID>`. Janitor revalidates Pod absence before invoking fsb-vm cleanup for that Pod's retained devices and checkpoint pack resources. Builders retain their own temporary daemon/cache.

### Optional background layer download

The node daemon keeps background download disabled by default. To opt in, set these environment variables on the `overlaybd-ublkd` container in `config/dev/agent-daemonset.yaml` (not on the Fastlet):

| Variable | Default | Meaning |
| --- | --- | --- |
| `OVERLAYBD_DOWNLOAD_ENABLE` | `false` | Accepts only `true` or `false`. |
| `OVERLAYBD_DOWNLOAD_DELAY` | `300` | Base delay in seconds after opening an image; OverlayBD adds 0–29 seconds of jitter. |
| `OVERLAYBD_DOWNLOAD_MAX_MBPS` | `100` | Per-layer download limit in MiB/s; `0` removes the limit. This is not a node-wide limit. |

Both numeric settings accept decimal integers from 0 through 2147483647 without leading zeros. Empty or invalid values fail startup before altering the daemon socket. These fields map to `download.enable`, `download.delay`, and `download.maxMBps` in the service JSON. The pinned [OverlayBD configuration](https://github.com/opensandbox-group/overlaybd/blob/7affd6400bd8575e7991fe2c97d7f69635fa7c63/src/config.h) supplies the remaining defaults: five download attempts and 256 KiB read blocks. Background download still uses sequential range reads; it does not promise a single whole-blob request or a measured throughput improvement.

Deploy matching updated runtime-agent and OCI toolkit images, then recreate Sandboxes whose older device configs lack `lower.dir`. fsb-vm prepares `.download-blobs/<algorithm>/<digest>/` beside each device config, including shared snapfiles configs. The daemon writes `.download`, verifies its SHA-256 digest, renames it to `overlaybd.commit`, and switches subsequent reads to that file. Layers already pinned from the local checkpoint blob cache use `lower.file` and need no download. Empty directories may exist while download is disabled; background layer transfers occur only when enabled.

Downloads are scoped to the device's owning directory, not a node-wide shared download cache. Separate Sandbox rootfs devices can download duplicate blobs; shared snapfiles devices share their downloads. The existing cleanup removes these directories after releasing the devices (including Janitor cleanup); materializing RootfsOnly snapfiles also releases its download files. Downloaded and partial files are **outside** both `OVERLAYBD_CACHE_SIZE_GB` and the local checkpoint blob cache budget. Provision disk for the sum of remote layer sizes per active or retained device, including duplicate layers, and monitor StateRoot free space. There is no additional download quota or eviction policy. Disabling download on the next daemon restart stops new background transfers but does not remove existing downloaded files.

The warm ublk pool opens placeholder images with no remote lowers, so enabling download does not prefetch templates into idle pool slots. Download starts after a real image is attached, and stops when that image is released. A short-lived image may never reach its download delay. This feature does not change Pool `warmImages` metadata prewarming.

P2P remains disabled in the node service. OverlayBD's accelerator expects registry blob/range proxy behavior, including registry authentication and redirected URLs; the bundled DART `GET /dart/<url>` interface has not been validated as that protocol. Do not point `p2pConfig.address` at DART based on URL shape alone.

### Daemon recovery

On Linux >= 6.6 nodes with `UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE`, `overlaybd-node` defaults to `OVERLAYBD_RECOVERY_MODE=auto` (with a fixed 60s startup recovery window; supported modes are `off` and `auto`), persisting a per-node `--instance-tag` under `<StateRoot>/overlaybd/daemon/instance-id` (overridable via `OVERLAYBD_INSTANCE_TAG`) and active device state via `--state-dir` under `<StateRoot>/overlaybd/daemon/state`, detaching active devices gracefully on `SIGTERM`, and reattaching them before re-binding `ublkd.sock` on restart. Keeping `instance-id` and `state/` outside `<StateRoot>/overlaybd/cache` ensures that wiping the block cache while the daemon is stopped (or across a daemon restart) does not break ublk user-recovery ownership or leak active kernel ublk devices. On first startup after upgrading from a release that stored these files under `<StateRoot>/overlaybd/cache/daemon/`, `overlaybd-node` automatically migrates `instance-id` and `state/` to `<StateRoot>/overlaybd/daemon/` so live rolling upgrades proceed without draining. Keep the `firecracker-runtime` DaemonSet at `maxSurge: 0` (with `terminationGracePeriodSeconds: 60`) so the old daemon detaches and releases `daemon.lock` before its replacement starts, and keep `OVERLAYBD_RECOVERY_MODE` aligned on both `overlaybd-ublkd` and `firecracker-agent` so node readiness waits through the fixed 60s recovery window. When upgrading an existing node from an earlier release without user recovery (or switching from `OVERLAYBD_RECOVERY_MODE=off` to `auto`), perform a one-time drain of OCI VMs before rolling out the replacement daemon: legacy devices were created without `UBLK_F_USER_RECOVERY` or persisted recovery state and cannot be reattached. Likewise, drain OCI VMs before rolling back/downgrading to a release without user recovery, switching from `auto` to `off`, or rolling back to a release that still reads recovery state from `<StateRoot>/overlaybd/cache/daemon/`. Rolling updates between recovery-enabled `auto` releases can proceed live without draining. On pre-6.6 kernels that lack user recovery, `overlaybd-ublkd` fails fast unless `OVERLAYBD_RECOVERY_MODE=off` is set; in `off` mode, drain OCI VMs before replacing the daemon or switching tool releases. Remove old per-Pod cache directories only after their daemon, mounts, and VM consumers have exited. Do not delete a running daemon's cache directory or share it between daemon processes.

The examples below assume a Pool named `firecracker-pool` in namespace `fast-sandbox`, with a per-Sandbox profile of 1 CPU and 512Mi memory.

## 2. Configure registry credentials

OCI registry access supports anonymous or username/password authentication. Docker config `auth` entries are supported; identity-token-only credentials are rejected. A token supplied as a username/password credential is treated as a password. Existing public credential fields and other runtimes are unchanged.

Fastlet passes its namespace/Pool registry credentials and the OCI reference directly to `fsb-vm create --prepare-only`. The CLI resolves the pair, caches immutable manifests within the registry credential scope, and returns the metadata needed for restore validation. Fastlets share `<StateRoot>/oci/manifest-cache` on the node, independently of Pod-owned VM state, so replacing a Fastlet preserves both manifest and block caches. The manifest cache evicts least recently used unpinned entries (`Nlink == 1`) above 128 MiB or 4,096 files, skipping hardlink-pinned entries (`Nlink > 1`) retained during in-flight uploads; eviction only causes a registry metadata refetch. Passing `--local-manifest-only` to `fsb-vm create` resolves immutable metadata strictly from the local manifest cache and fails with `local artifact unavailable` on a miss without querying the registry. OCI creation and resume do not require a separate registry account or metadata client on the node runtime-agent. The native S3 delivery path continues to use the agent.

The current node daemon has a service-wide credential context. Use a single credential per repository across Fastlets sharing a node. fsb-vm runs with `--reject-credential-conflicts`, so a second account or anonymous replacement for an already configured repository fails explicitly rather than overriding another VM's credentials. To rotate credentials, drain the node's OCI consumers, stop the daemon, remove `/run/fast-sandbox/overlaybd/cred.json`, update Secrets, and restart. General per-device multi-account isolation requires upstream OverlayBD support and is not provided by this deployment. The socket and credential directory are root-only and shared exclusively with trusted runtime components.

For the simplest setup, use one repository for templates and checkpoints, with one account that has pull and push permissions. Set `REGISTRY_USER` and `REGISTRY_PASSWORD`, then run:

```bash
kubectl -n fast-sandbox create secret docker-registry registry-credentials \
  --docker-server=registry.example.com \
  --docker-username="$REGISTRY_USER" \
  --docker-password="$REGISTRY_PASSWORD"
```

Create this ConfigMap so the Pool uses that account to read templates and publish and restore checkpoints:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: fast-sandbox-registry
  namespace: fast-sandbox
data:
  registries.yaml: |
    registries:
      - host: registry.example.com
        repositoryPrefix: sandbox
        secretRef:
          name: registry-credentials
```

OCI templates require `output.publishSecretRef` with a non-empty Secret name and a `.dockerconfigjson` key. Missing references are rejected before a build Pod is created. The builder preserves an existing `/etc/hosts` in the source image and only supplies defaults when it is absent.

Keep the Secret, ConfigMap, Pool, and template in the same namespace. For private source or execd images, also include their credentials in the Builder's `.dockerconfigjson`.

## 3. Create a template

Save this as `template.yaml`, replace the registry address and image version, then apply it:

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxTemplate
metadata:
  name: alpine-oci
  namespace: fast-sandbox
spec:
  image: alpine:3.19
  execd: opensandbox/execd:release-<version>
  kernel: vmlinux.bin
  machine:
    vcpu: "1"
    memory: 512Mi
  readiness:
    probe: tcp://127.0.0.1:44772
    warmupSeconds: 15
  output:
    rootfsSize: 2Gi
    format: overlaybd
    publish: oci://registry.example.com/sandbox/templates
    publishSecretRef:
      name: registry-credentials
```

```bash
kubectl apply -f template.yaml
kubectl -n fast-sandbox get sandboxtemplate alpine-oci -w
```

Once `status.phase` is `Succeeded`, retrieve the result:

```bash
TEMPLATE_REF=$(kubectl -n fast-sandbox get sandboxtemplate alpine-oci \
  -o jsonpath='{.status.manifestRef}')
```

`output.publish` is the destination repository only: `oci://registry/repository`. A tag such as `:alpine-v1`, a digest such as `@sha256:...`, or a malformed repository causes `InvalidOutput` before a build Pod is launched. The source `spec.image` can still include its normal image tag or digest.

`TEMPLATE_REF` should look like `oci://registry.example.com/sandbox/templates@sha256:...`. Use this immutable `status.manifestRef` when creating Sandboxes. The repository-only `output.publish` is a build destination; it is not a runnable template reference.

### Rebuilds and generated tags

Each build Pod receives a system-generated random UUID. The builder uses it as the shared prefix for the two registry tags:

```text
# First build
registry.example.com/sandbox/templates:<uuid-1>_rootfs
registry.example.com/sandbox/templates:<uuid-1>_snapfiles

# Next build, with the same output.publish
registry.example.com/sandbox/templates:<uuid-2>_rootfs
registry.example.com/sandbox/templates:<uuid-2>_snapfiles
```

Editing the Template spec, for example `spec.image` or `spec.envs`, increments its generation and starts a new build with a new UUID. Applying the same unchanged spec does not trigger another build. Reconciliation retries reuse the existing Pod and its UUID; a replacement build Pod receives a new UUID. Callers do not supply the UUID in the CR.

On success, `status.manifestRef` and `status.artifactDigest` identify the latest build's snapfiles manifest. Rebuilding leaves previously published pairs intact. Save the earlier `manifestRef` before rebuilding if you need to create VMs from that version later.

For an existing OCI Template with a tagged `output.publish`, remove the tag before its next build, for example change `oci://registry.example.com/sandbox/templates:alpine-v1` to `oci://registry.example.com/sandbox/templates`. This spec change triggers a new build. Historical pairs and their digest references remain usable. The standalone `fsb-vm push --destination repository:tag` command continues to accept an explicit tag; automatic UUID allocation belongs to the SandboxTemplate build flow.

### Registry artifact format

Full snapshots and existing paired templates use two image tags:

```text
repository:<id>_rootfs
repository:<id>_snapfiles
```

No third metadata image is published. Both images describe their own layers in their OCI manifests. The snapfiles filesystem contains `vmstate.bin`, `memfile` and a single `manifest.json` using the [shared VM manifest schema](artifact-manifest-reference.md). fsb-vm generates the VM fields; Builder supplies optional platform and network information through `--manifest-extra-file`. No `metadata.json` is produced. Fastlet reads the shared manifest after mounting snapfiles, validates restore admission and imports verified state before data-plane readiness. Create-request bindings seed handler registration; template policy state remains authoritative when carried by the bundle. FastPath does not query the OCI registry or need registry credentials for create. Its OCI manifest carries only pairing and ownership annotations:

- `io.fast-sandbox.template.id`: the shared tag prefix used to find `<id>_rootfs` in the same repository.
- For checkpoints, `io.fast-sandbox.sandbox.uid`, `io.fast-sandbox.sandbox.namespace`, and `io.fast-sandbox.checkpoint.id`: owner and runtime snapshot ID. The latter is the runtime snapshot UUID used as the tag prefix; the control-plane checkpoint task ID is unchanged.

The publisher uploads rootfs first and snapfiles last. It rejects replacing an existing tag with different content; configure registry tag immutability as well, since the two images are paired by ID rather than a third manifest containing both digests. Use a fresh ID for every new checkpoint. A retry with identical contents is allowed.

`manifestRef` and `artifactDigest` identify the snapfiles manifest. On first resolution, fsb-vm resolves `<id>_rootfs` and caches the pair as digest references. A logical `oci://repository:<id>` input also resolves the pair; mutable tag inputs are resolved remotely on each preparation. Rebuild historical OCI templates, including three-image publications with a separate metadata image and dual-file `metadata.json`/`manifest.json` templates: paired artifacts require the unified schemaVersion 1 `snapfiles/manifest.json`. Checkpoints and live snapshots produced by the upgraded Fastlet include this file. Deploy matching Builder/fsb-vm and Fastlet versions before publishing new templates. Existing registry artifacts are not rewritten or deleted.

OverlayBD RootfsOnly snapshots are published directly in the single-image format by `fsb-vm pack --rootfs-only`. Single-image publication writes only `<id>_rootfs`. Its OCI config descriptor binds the VM manifest and optional state files to the published digest. fsb-vm verifies the config, writes the startup files to the Sandbox directory, and attaches only the rootfs block device. Existing two-image RootfsOnly pairs remain readable and deletable alongside Full snapshots.

### Local checkpoint blob cache

After publishing an OCI checkpoint, Fastlet seeds the existing credential-scoped manifest cache and moves newly packed blobs into `<StateRoot>/oci/blobs/sha256/<digest>` with a same-filesystem rename. Publication already verifies these files against their OCI descriptors; retention avoids another full-file hash and copy. OverlayBD uses its existing `lower.file` support to read cached blobs. This does not require a cache-import endpoint or a patched OverlayBD build. Registry publication remains required for durability and cross-node restore.

The local blob cache defaults to 16 GiB and 4096 files, independently of `OVERLAYBD_CACHE_SIZE_GB`. Set `FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES` on Fastlet to change the byte budget; zero disables blob admission and lookup while retaining manifest-cache seeding. Standalone `fsb-vm` exposes `--blob-cache-dir` and `--blob-cache-max-bytes`. Keep staging, the blob cache, and device state on the same filesystem. Cross-filesystem rename/link failures fall back to registry reads without copying the blob.

Fastlet bounds concurrent background OCI registry uploads per Pod to 2 by default (configurable via `FAST_SANDBOX_OCI_MAX_CONCURRENT_UPLOADS`) while still admitting up to 8 queued `Publishing` tasks for immediate local consumption, preventing background blob reads and registry pushes from starving foreground `PauseSandbox` and `CreateSnapshot` packing I/O.

Admission evicts the least recently selected unpinned files and preserves a 1 GiB free-disk reserve. Device configurations keep hard links beside their state, protecting backing files until existing device teardown removes them. This also covers shared snapfiles, whose idle devices remain pinned until shared-cache cleanup. Pinned bytes count against the cache budget; if they prevent admission, the checkpoint remains usable from the registry. Lowering a budget does not forcibly detach devices or immediately reclaim their files. Eviction runs on subsequent admissions and during the pre-capture capacity recovery when snapshot staging needs more free space. That recovery can reclaim old unpinned blobs even when new blob caching is disabled, and rechecks available space before pausing the VM; pinned files remain protected. Cache contents are best effort and may be lost on node failure; missing entries retain the normal digest/size remote configuration.

### Layer commit compression tuning

`fsb-vm` passes stage-specific zfile block sizes and compression worker counts to `overlaybd-commit -z`:

- `--overlaybd-snapfiles-commit-bs` (`FAST_SANDBOX_OVERLAYBD_SNAPFILES_COMMIT_BS` on Fastlet): zfile block size in KiB for snapfiles layers (`4|8|16|32|64`, default `64` for large sequential memory reads).
- `--overlaybd-rootfs-commit-bs` (`FAST_SANDBOX_OVERLAYBD_ROOTFS_COMMIT_BS` on Fastlet): zfile block size in KiB for rootfs layers (`4|8|16|32|64`, default `16` to balance commit throughput against remote on-demand small-file read amplification).
- `--overlaybd-commit-threads` (`FAST_SANDBOX_OVERLAYBD_COMMIT_THREADS` on Fastlet): worker threads passed to `overlaybd-commit --compress_threads` (`1..64`, default `1`). Values `> 1` enable `ZFileBuilderMP` for higher multi-core compression throughput; keep `1` as the safe default until pinned `overlaybd`'s `ZFileBuilderMP` signals sibling workers on write/compress errors instead of deadlocking join.

## 4. Create, pause, and resume through FastPath

Run the examples in Bash from the repository root, with `grpcurl` and `jq` installed. First, forward FastPath in one terminal:

```bash
kubectl -n fast-sandbox-system port-forward svc/fast-sandbox-fastpath 9090:9090
```

In another terminal, retrieve `TEMPLATE_REF` as above, define the helper, and create a Sandbox:

```bash
fp() {
  grpcurl -plaintext -max-time 120 \
    -import-path api/proto/v2 -proto fastpath.proto \
    -d "$2" 127.0.0.1:9090 "fastpath.v2.FastPathService/$1"
}

fp CreateSandbox "{
  \"requestId\": \"oci-create-$(date +%s)-${RANDOM}\",
  \"namespace\": \"fast-sandbox\",
  \"poolRef\": \"firecracker-pool\",
  \"image\": \"$TEMPLATE_REF\",
  \"expiresAtUnixSeconds\": $(( $(date +%s) + 3600 )),
  \"completion\": \"CREATE_COMPLETION_RUNTIME_READY\"
}" > created.json

SANDBOX_REF=$(jq -c '.sandbox.identity |
  {namespacedName: {namespace: .namespace, name: .name}, expectedUid: .uid}' created.json)
```

`RuntimeReady` means the runtime is ready. To wait for aggregate readiness, use `CREATE_COMPLETION_READY` instead.

Pause, then inspect the state:

```bash
fp PauseSandbox "{\"sandbox\": $SANDBOX_REF}"
fp GetSandbox "{\"sandbox\": $SANDBOX_REF}"
```

Pause is asynchronous. **Repeat `GetSandbox` until the runtime state is `RUNTIME_STATE_PAUSED` before resuming.** While pausing or paused, `GetSandbox` returns the controller’s durable state, including during runtime release and assignment cleanup. At that point, the checkpoint is durable and the runtime has been released; assignment cleanup may still be converging.

```bash
CHECKPOINT_ID=$(fp GetSandbox "{\"sandbox\": $SANDBOX_REF}" \
  | jq -r '.sandbox.checkpoint.checkpointId')

fp ResumeSandbox "{
  \"sandbox\": $SANDBOX_REF,
  \"expectedCheckpointId\": \"$CHECKPOINT_ID\"
}"
fp GetSandbox "{\"sandbox\": $SANDBOX_REF}"
```

Wait for the runtime state to return to `RUNTIME_STATE_READY`. Resume restores the same Sandbox; a checkpoint cannot be used as a template to create another Sandbox. The Sandbox expiration time still applies while paused.

Delete the test Sandbox when finished:

```bash
fp DeleteSandbox "{\"sandbox\": $SANDBOX_REF}"
```

## 5. Template and checkpoint destinations

- **Template:** set `SandboxTemplate.spec.output.publish` to `oci://registry/repository`, without a tag or digest. The system generates a UUID pair ID for each build Pod.
- **Checkpoint:** defaults to the repository of the current restore source, which is the template repository on the first pause. The system generates the checkpoint tag.

For a separate checkpoint repository, add this environment variable to the Pool's Fastlet container:

```yaml
env:
- name: FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY
  value: registry.example.com/sandbox/checkpoints
```

Use `registry/repository` without `oci://`, a tag, or a digest. The account must be able to read both repositories and push to the checkpoint repository. For separate read/write accounts, see [Private registries](private-registries.md) and [Sandbox snapshots](sandbox-snapshots.md).

## Recorded policy and state in snapfiles

OCI pause checkpoints and live snapshots use the same recorded-state layout as
native snapshots. Fastlet exports the egress-owned `policy.json` record without
parsing or rewriting it. The snapfiles filesystem carries the unified `manifest.json`, optional opaque `policy.json` and `vault.json`, `vmstate.bin` and `memfile`. `platform.stateFiles` records each state file's digest and size exactly once for verified Fastlet imports. Rootfs remains the other OCI image: no third
artifact or separate policy format is introduced.

Pause exports checkpoint state before releasing the runtime. A live template
snapshot uses the handler's seal-free export capability so the source remains
mutable; a declared handler that lacks this capability causes the snapshot to
fail, matching the native path. On resume, Fastlet verifies the bundled state
and imports it before data-plane readiness. A new VM created from a snapshot
lands the verified state for its first handler registration, under the new VM's
identity. The recorded policy takes precedence over the create-time binding
seed; absent or invalid state follows the same observable fallback as native
restore. As in the native path, create-request `actionBindings` provide the bootstrap seed; the manifest carries no action-binding channel. Declare the handler and pass its seed when cloning a snapshot. OCI snapfiles mounts are private to the Fastlet container.

Within each Fastlet, Sandboxes using the same resolved snapfiles layers and registry credential scope share one read-only device and mount. Each Sandbox retains a durable reference until teardown; writable rootfs devices and uppers remain private. Up to 16 idle snapfiles entries stay warm for 10 minutes and are pruned during subsequent Sandbox deletions. Janitor releases unused entries after their owning Fastlet Pod disappears. Upgrade node Janitor together with fsb-vm and Fastlet to reclaim orphan shared devices.

Standalone `fsb-vm create` shares read-only snapfiles by default within its `--state-dir` and mount namespace; `cleanup-snapfiles` releases entries with no Sandbox references. Idle expiry is checked during subsequent deletes and failed-create rollbacks, without a background timer.

For handler import, Fastlet copies the verified opaque record to a temporary
directory under the shared `<stateRoot>/sandboxes/<uid>/`, then removes that
directory after the handler returns. The egress container must mount the same
state root at the same absolute path. Fastlet never unwraps `policy.json`: the verified
record imported by Fastlet remains authoritative over those bootstrap inputs.

## Usage notes

- Match the Pool's CPU and memory profile to the template. After updating a template, create instances with its new `status.manifestRef`.
- To validate a template reference and its registry access ahead of the first Create, you can add `TEMPLATE_REF` to the Pool's optional `warmImages` list. A cache hit can save manifest requests on Create. OCI `Cached` reports that the latest preparation verified and cached the manifest and startup config for a single-image RootfsOnly template, or the resolved pair and both manifests for a Full or legacy RootfsOnly template. Prewarm accepts up to 1 MiB per manifest and up to 8 MiB for a single-image RootfsOnly config. The node's metadata LRU can evict these entries. Create still attaches devices and reads restore files, rootfs blocks, and memory pages on demand.
- Prefer a digest reference such as `status.manifestRef` for offline metadata reuse. Cache hits are scoped to the repository, registry transport, and selected credential. A tag is resolved against the registry on each preparation and can reuse the cached content of the resulting digest. A digest cache hit with unchanged credentials can still succeed after the registry revokes access.
- If you configure OCI prewarming, deploy a Fastlet and node OCI toolkit built from the same release with `fsb-vm prewarm` support. Fastlet retries failed preparations asynchronously, independently of its Ready condition.
- To measure warm creation latency, fix the template and Fastlet, warm them up, and use a gRPC client that reuses its connection. The `grpcurl` commands above open a new connection for each call and are intended for functional checks.
- See the [FastPath integration guide](pause-resume-snapshot-integration.md) for the full pause/resume state model and concurrency fences.

## Live Snapshot API

Call the gRPC API directly; it creates and drives the `SandboxSnapshot` CR internally. Creating the CR yourself is an alternative entry point to the same flow.

`CreateSandboxSnapshot` supports running OCI Sandboxes. Omit `template_name` on this path: Fastlet generates a random UUID `snapshot_id` and publishes the artifact to `FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY`, or to the source repository when that setting is absent. No third OCI artifact or name index is written. Set `mode = SNAPSHOT_MODE_ROOTFS_ONLY` (CRD: `spec.mode: RootfsOnly`) to persist only the writable rootfs layer: the artifact's manifest records `platform.snapshotMode: rootfsOnly`, consumers cold-boot from the disk instead of restoring in place, and `GetSandboxSnapshot` reports the produced class as `snapshot.mode = ROOT_FS_ONLY`. The mode requires a Fastlet that advertises the rootfs-only capability; an older Fastlet never receives the request, so it cannot silently produce a Full artifact.

```text
CreateSandboxSnapshot(request_id="capture-001", sandbox=<running sandbox>)
GetSandboxSnapshot(snapshot=<capture-001>)  # wait for Succeeded
CreateSandbox(image=<snapshot.manifest_ref>, pool_ref=<firecracker pool>)
```

`manifest_ref` is the immutable `oci://repository@sha256:...` reference, pointing to the rootfs manifest for RootfsOnly snapshots or the snapfiles manifest for pairs. Use it to create one or more new Sandboxes. The API returns `snapshot_id` after Fastlet admits the task. The source VM resumes after capture and continues running through publication. Full capture includes disk and memory state. RootfsOnly capture reuses inherited layers and seals the captured writes in a new layer. Once the inherited rootfs chain reaches `--max-rootfs-layers` (24 by default), `overlaybd-merge` combines the newest `--squash-layers` (16) inherited layers. Template base layers stay shared across Sandboxes. A failed squash publishes the original chain.

Full live snapshots share the two-image format with pause checkpoints. Live template snapshots omit checkpoint-owner annotations and instance-private vault data, allowing a new Sandbox UID to boot from them. Pause checkpoints retain their owner annotations and remain restricted to the original Sandbox. `DeleteSandboxSnapshot` (or deleting the Snapshot CR) deletes the published manifest for a single-image snapshot or both manifests for a pair before removing the CR unless `retain_artifact=true` (annotation `sandbox.fast.io/snapshot-retain-artifact: "true"`) is set. When deleting remote manifests, the controller holds `DeletePair` while any existing `Sandbox` (`spec.image`) or non-terminal child `SandboxSnapshot` (`sandbox.fast.io/snapshot-source-image`) in the namespace still depends on `manifest_ref`, and FastPath rejects new `CreateSandbox` requests against terminating snapshots. To decouple snapshot CR lifetime from remote OCI manifests, declare post-terminal CR expiration on the snapshot request/CR via `ttl_seconds_after_finished` / `spec.ttlSecondsAfterFinished` (which retains the remote manifest by default unless `delete_manifest_on_ttl` / `spec.deleteManifestOnTTL` is explicitly set to `true`; `0` removes the CR immediately upon completion, so callers polling `GetSandboxSnapshot` or relying on `CreateSandboxSnapshot` idempotent retries should set a small positive window such as `60`–`300` seconds; for `RootfsOnly` snapshots whose CRs may expire, callers pass `source.artifact` (`RootfsArtifactSource`) with `source_limits` on `CreateRootfsSandbox` instead of `snapshot_name`) and delete remote manifests explicitly via the synchronous, idempotent `DeleteSnapshotManifest` RPC (returns `FailedPrecondition` while active consumers remain and bounds concurrent deletes per replica). The control plane requires `manifest_ref` to match the source Pool's compiled registry rules before issuing any outbound registry request (configure per-namespace `repositoryPrefix` rules when multiple tenants share a registry host) and uses those credentials even if the source VM is gone. Keep those credentials available until deletion finishes. Registry deletion permission is required; a failed deletion keeps the CR terminating and is retried. Published manifests carry the snapshot ID, so snapshots with identical layer contents can still be deleted independently. Shared layer blobs are not deleted directly: registry garbage collection reclaims blobs no longer referenced by any image.

Native + S3 snapshots keep their existing `template_name` requirement and image-index behavior. OCI snapshots require OCI support to be enabled and registry credentials with permission to read the parent layers and publish to the destination repository.
