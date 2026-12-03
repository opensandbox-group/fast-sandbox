# SandboxTemplate golden-image builds

SandboxTemplate turns an OCI image into a **Firecracker golden image**: a
converted rootfs plus a validated full snapshot, published to an S3-compatible
object store. The Firecracker runtime consumes the artifacts on demand
(`SandboxSpec.Image` → index → manifest → digest-verified pull → restore), so
the template is the build-time half of on-demand loading.

This guide covers the `format: native` object-store pipeline. OverlayBD templates
require a repository-only `output.publish: oci://registry/repository`, without a
tag or digest. The system generates a UUID per build; see the
[OverlayBD OCI guide](overlaybd-oci-sandboxes.md#rebuilds-and-generated-tags).

Only two combinations are supported: `native` + S3-compatible storage, and
`overlaybd` + OCI registry. The default format remains `overlaybd`, so S3
templates must explicitly set `format: native`. OverlayBD + S3 builds and
artifacts are rejected. Rebuild an old S3 template as native, or rebuild and
publish it to OCI; changing a format label does not convert its artifacts.

Builder ships the managed Firecracker bundle and defaults new templates to its latest installed release (currently 1.17.0). Existing templates retain their recorded VMM version. See [managed VMM selection](snapshot-cpu-compatibility.md#managed-firecracker-versions) for explicit pins, paired delivery, and RootfsOnly capture requirements.

## End-to-end workflow

```text
SandboxTemplate CR (spec)
  → controller creates a privileged build Pod on a KVM node
  → convert: OCI layers → sparse ext4 rootfs + runtime injection (execd/init/envs)
  → validate-boot: cold boot + guest readiness
  → snapshot: pause → full snapshot (vmstate.snap + memory.snap) → restore validation
  → manifest.json + SHA256SUMS (content-addressed)
  → publish: s3://<publish>/<sha256(manifest)[:16]>/… + index/<sha256(image)>.json
  → status.manifestRef / status.artifactDigest recorded on the CR
  → runtime-agent PullImage/PinImage resolves SandboxSpec.Image → restore
```

## Prerequisites

| Item | Requirement |
|------|-------------|
| KVM build nodes | Nodes labeled `sandbox.fast.io/kvm=true`, exposing `/dev/kvm` and `/dev/net/tun`; the build Pod is pinned to them via nodeSelector |
| Object store | S3-compatible bucket (MinIO/OSS/S3); reachable from the builder |
| Publish secret | `imagePullSecrets`-style Secret in the **template's namespace** with keys `accessKeyId`, `secretAccessKey`, `endpoint`, `region` |
| Builder RBAC | Provisioned automatically: the controller creates the `sandbox-template-builder` ServiceAccount + Role (`pods/patch`) + RoleBinding in the template's namespace on first build |
| Pod security | The template's namespace must permit **privileged** Pods (e.g. PodSecurityAdmission `allow` privileged), so the builder can mount `/dev/kvm` and `/dev/net/tun` |
| Controller | The SandboxTemplate reconciler must be running (it drives the build Pod and status) |

| Runtime kernels | `firecracker-runtime` DaemonSet running on KVM nodes so guest kernels are populated into `firecracker.kernelPath` (default `/opt/fast-sandbox/firecracker/kernels`) |

The builder image is `build/Dockerfile.sandboxtemplate-builder` (oci2rootfs, firecracker v1.16.1, OverlayBD toolchain, aws CLI v2). Guest kernels are bundled in `build/Dockerfile.firecracker-runtime` (`KERNEL_VERSION`/`KERNEL_URL` build args) and distributed by `firecracker-runtime` into the shared node kernel directory mounted by both builder Pods and Fastlets.

Build it with `make images COMPONENT=sandboxtemplate-builder`. Builder and runtime-agent copy OCI tools from the same artifact image; set `OCI_TOOLS_IMAGE` to the same published digest for both. See [OCI image builds](overlaybd-oci-sandboxes.md#1-prepare-the-pool) for the commands.

## Example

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
  entrypoint:
    - /opt/gem/run.sh
  execd: ghcr.io/opensandbox/execd:v1.0.21
  init: /usr/local/sbin/sandbox-init
  envs:
    - name: SANDBOX_MODE
      value: office
  readiness:
    probe: tcp://127.0.0.1:44772
    warmupSeconds: 60
  output:
    rootfsSize: "30Gi"
    format: native
    # publish is optional when the platform artifact store is configured
    publish: s3://sandbox-images/publish
    publishSecretRef:
      name: sandbox-images-readwrite
```

```sh
kubectl apply -f template.yaml
kubectl -n fast-sandbox get sandboxtemplate ai-office-sandbox -o yaml   # status.phase
```

## Field reference

### `spec.image`

Required. The OCI image reference to convert, e.g.
`registry.example.com/sandbox:v1.0.21`. This exact string becomes the
**consumer-side addressing key**: `SandboxSpec.Image` must be byte-identical
(no default tag, no digest pin, no trimming) — the published index is keyed
by `sha256(image)` verbatim, and both sides reject empty references.

### `spec.kernel`

Required. The guest kernel name or version (default `vmlinux.bin`, or a versioned name such as `6.18.36` / `vmlinux-6.18.36`) resolved from the shared node kernel directory configured by `firecracker.kernelPath` (default `/opt/fast-sandbox/firecracker/kernels`, populated by `firecracker-runtime` from its `KERNEL_VERSION`/`KERNEL_URL` build args; legacy `/usr/local/share/firecracker` remains supported as a fallback). Full snapshots bake the booted kernel into memory, whereas rootfs-only snapshots cold-boot from the same node kernel directory. Its version and digest are recorded in the manifest for compatibility matching.

### `spec.machine`

The reference machine of the golden image — the CPU/memory the snapshot is
created with. Restore requires the same memory as the snapshot (Firecracker
rejects a different `mem_size_mib`), so the request memory must be ≥ this
value. Both are Kubernetes resource quantities.

| Field | Default | Meaning |
| --- | --- | --- |
| `machine.vcpu` | `"1"` | vCPUs of the snapshot VM |
| `machine.memory` | `"2Gi"` | Guest memory of the snapshot VM |

### `spec.entrypoint`

Optional. The guest business command as an argv list; empty defaults to
`["tail", "-f", "/dev/null"]` (the sandbox stays alive as an environment and
work is driven through execd/SDK). An explicit value fully replaces the
default. At runtime `CreateSandboxRequest.entrypoint` overrides the template
value.

For both native and OverlayBD templates, the command starts in the source image's OCI `Config.WorkingDir` (Dockerfile `WORKDIR`). An empty working directory keeps the existing default. A nonempty working directory must be absolute and accessible inside the guest; an inaccessible directory fails startup before the command or readiness checks run. The directory applies only to the template workload command, leaving the init, execd bootstrap, guest control, and readiness commands in their existing directories. The builder does not inherit the source image's `ENTRYPOINT`, `CMD`, or `USER`. Rebuild existing templates to apply this behavior; full snapshots retain the workload's working directory, while RootfsOnly templates apply it on cold boot.

### `spec.execd`

Optional. The OpenSandbox execd image whose runtime files are injected into
the guest rootfs at build time. When set, the guest init probes execd `/ping`
as the default readiness gate.

### `spec.init`

Optional. The injected guest PID 1 path inside the rootfs; empty defaults to
`/usr/local/sbin/sandbox-init`. The init script carries the readiness marker
(`SANDBOX_READY`), the heartbeat loop (`SANDBOX_HEARTBEAT`), mounts, envs, and
the entrypoint. It does **not** re-run after a snapshot restore — that is why
readiness and network are baked into the snapshot.

### `spec.envs`

Optional. Literal `EnvVar` array written verbatim into
`/etc/sandbox-init.env`. `valueFrom` is not supported. The source image's own
OCI `Config.Env` (the merged Dockerfile `ENV`) is inherited the way a
container runtime would; an env here with the same name overrides the
inherited value. Do not place secrets here — they are published
verbatim in the manifest; use `publishSecretRef` for credentials.

### `spec.egressMitmCertificate`

Optional. Bakes the **egress MITM proxy CA certificate** into the golden
image (OSEP-0022), so guest HTTPS verifies against the pinned CA from first
boot — nothing is delivered at sandbox create time.

```yaml
spec:
  egressMitmCertificate:
    secretRef:
      name: opensandbox-mitm-ca   # Secret in the template's namespace
    key: ca.crt                   # default; the certificate entry only
```

| Field | Default | Meaning |
| --- | --- | --- |
| `egressMitmCertificate.secretRef.name` | — (required) | Secret carrying the certificate; must live in the template's namespace |
| `egressMitmCertificate.key` | `ca.crt` | Secret data entry holding the PEM certificate; **only this key** is mounted into the build Pod |

Behavior:

- The controller projects the single configured key (volume `Items`) into the
  build Pod; the rest of the Secret — e.g. the CA private key — never enters
  the build. The builder accepts entries consisting solely of PEM
  `CERTIFICATE` blocks — private keys, other PEM blocks, and trailing
  non-PEM data are rejected — and bakes them re-encoded (canonical PEM), so
  the published bytes are exactly what the lineage fingerprints cover. It
  does not verify CA constraints (`BasicConstraints CA:TRUE`), so the entry
  must hold a properly issued CA certificate.
- The builder writes the certificates into the rootfs at `/opt/opensandbox/mitmproxy-ca-cert.pem` — the path the execd bootstrap script watches — and sets the trust gate (`OPENSANDBOX_EGRESS_MITMPROXY_TRANSPARENT=true`) and `MITM_CA_STABILIZE_WINDOW=0` after `spec.envs` so they win (the CA is statically baked into the VM rootfs rather than dynamically exported by a sidecar, so waiting through the default 15s stabilization window is unnecessary).
- The builder records the baked CA's public-key identity into the manifest
  lineage (`platform.egressMitmCA`): per `CERTIFICATE` block, `certSha256`
  (SHA-256 of the certificate DER — matched byte-for-byte against the egress
  pinned-CA fingerprint exposed on `/healthz`, which is how a template↔pool
  pinning mismatch becomes checkable), `spkiSha256` (the key identity,
  stable across re-issuance with the same key), and `notAfter`. Fingerprints
  only — never the Secret reference, the private key, or certificate bytes;
  absent when this field is unset (consumers treat that as "unknown" and
  skip the comparison). See the
  [artifact manifest reference](artifact-manifest-reference.md).
- At the build's snapshot boot the bootstrap installs the CA into the guest
  trust store (`update-ca-certificates` / `update-ca-trust`, plus NSS and JDK
  keystores), builds the merged bundle (roots + MITM CA), and exports
  `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`, `SSL_CERT_FILE`. These rootfs
  writes and process envs are part of the golden image, so restored sandboxes
  trust the CA across egress restart and pause/resume.
- The CA is cluster-global (one Secret per deployment): one baked template
  works with every pool's egress — the field is pool-agnostic.
- Requires `spec.execd` (the trust installation lives in the bootstrap
  script); without it the build fails — the certificate could be baked but
  never trusted.

### `spec.readiness`

Defines when the guest is considered ready for the snapshot.

| Field | Default | Meaning |
| --- | --- | --- |
| `readiness.probe` | empty | Custom gate, checked first: `tcp://host:port` or `cmd://<command>` |
| `readiness.warmupSeconds` | `60` | Fallback time-based warmup (minimum 0) |
| `readiness.healthCheck` | empty | Fallback health command; empty uses the source image `CMD-SHELL` |

Precedence: custom `probe` → execd `/ping` (when execd is injected) →
`warmupSeconds` + `healthCheck`.

### `spec.output`

| Field | Required | Default | Meaning |
| --- | ---: | --- | --- |
| `output.rootfsSize` | Yes | `"30Gi"` | Logical capacity of the produced `rootfs.ext4` (Kubernetes quantity). Rounded **up** to SI GiB for oci2rootfs (`30Gi` → 33G → ~30.7 GiB sparse file) |
| `output.format` | Yes | `overlaybd` | `native` for S3-compatible storage; `overlaybd` requires an explicit `oci://` target |
| `output.mode` | No | `Full` | Set `RootfsOnly` with `format: native` to boot and probe a private copy of the converted filesystem, then publish the original disk without RAM or VM state. The successful build reports `status.mode: RootfsOnly`. |
| `output.publish` | No for native; yes for OCI | platform store for native | S3-compatible target for `format: native`, e.g. `s3://sandbox-images/publish`. OverlayBD requires `oci://registry/repository` without a tag or digest (the system generates a UUID per build) and a registry credential Secret. For native output, empty defaults to the platform artifact store (`fast-sandbox-artifact-store` ConfigMap); a non-empty value must equal that store or the build fails with an `InvalidOutput` condition, so a template cannot silently publish where no node agent reads. Digest-addressed publication; the builder itself refuses to run with an empty target unless `SANDBOX_TEMPLATE_ALLOW_NO_PUBLISH=1` |
| `output.publishSecretRef` | No | — | Name of the write-credential Secret in the template's namespace (`accessKeyId`/`secretAccessKey`/`endpoint`/`region`); the controller mounts it into the build Pod and the builder reads the keys as files (never env-injected). Without it the build relies on platform-level credentials (IRSA/node metadata). Runtime nodes read with a **separate** read-only credential — write keys never reach them |
| `output.prime` | No | — | Reserved: seed-node cache priming after a successful build; not yet implemented |

The platform store comes from the `fast-sandbox-artifact-store` ConfigMap
(`store`/`endpoint`, see [Configuration reference](../reference/configuration.md#artifact-store)),
which the controller mounts (reading it per build) and injects into build Pods:
the build endpoint and `spec.output.publish` can no longer drift apart from
what the node agents pull.

## Build lifecycle

- **Status machine**: `Pending` → `Building` → `Succeeded` / `Failed`. On
  success `status.manifestRef` (the published manifest URI) and
  `status.artifactDigest` (sha256 of the manifest document) are recorded, with
  `LastBuildTime` and a `BuildSucceeded=True` condition.
- **Rebuild**: edit the spec — the generation bump triggers a new build. A
  mid-build spec change deletes the stale build Pod immediately (concurrent
  privileged builds cannot stack up).
  Reapplying an unchanged spec does not start another build. For OCI output,
  each new build Pod publishes a new UUID pair in the declared repository;
  controller retries reuse the UUID already stored in that Pod. Use the new
  `status.manifestRef` after the build succeeds; earlier published pairs remain
  intact.
- **Build Pods** run in the template's own namespace as
  `<template>-build-<generation>`, owned by the template (deleting the
  template cascades to its Pods via the garbage collector), pinned to
  `sandbox.fast.io/kvm=true` nodes with `/dev/kvm` and `/dev/net/tun` passed
  through; they have a 2 h deadline and a 10 min Pending timeout (a missing
  KVM node fails the build instead of hanging forever). Finished Pods are
  kept 24 h for annotation inspection, then reaped by the controller.
- **Diagnostics**: failed builds surface the container exit reason/message in
  the condition; the Pod logs (`kubectl -n <namespace> logs <build-pod>`)
  carry per-stage timings (`pullMs`, `bootToReadyMs`, `snapshotCreateMs`,
  `restoreToHeartbeatMs`, `manifestMs`, …).

## Published artifacts

```text
s3://sandbox-images/publish/
├── <sha256(manifest)[:16]>/          # per-build digest namespace
│   ├── rootfs.ext4                   # sparse ext4 (native filename: rootfs.img)
│   ├── vmstate.snap
│   ├── memory.snap
│   ├── SHA256SUMS                    # audit copy
│   └── manifest.json                 # uploaded last (commit point)
└── index/<sha256(image)>.json        # image → latest manifestRef, last-writer-wins
```

`manifest.json` records (among others):

- `schemaVersion: 1`, `runtime`, `machine` and `kernel.version` — the shared VM contract; CPU count and MiB sizes use integers.
- `guestNetwork` — the baked NIC and static network; restore replaces only the host tap.
- `files` — native VM artifact names with digest and size; optional state files are described once under `platform.stateFiles`.
- `compatibility` — CPU architecture, capture CPU identity/template, Firecracker version and optional host diagnostics.
- `lineage` — optional source image, original digest and creation time.
- `platform` — optional execd, entrypoint, init, literal environment values, public MITM CA fingerprints, private checkpoint ownership and state-file records.

The full schema and upgrade requirements are in [Artifact manifest reference](artifact-manifest-reference.md).

The consumer-side cache layout is
`<StateRoot>/images/<sha256(image)>/{rootfs.img, vmstate.snap, memory.snap,
manifest.json}` (native filename mapping: `rootfs.ext4` → `rootfs.img`).

New artifact downloads rebuild sparse holes for aligned 32 KiB all-zero
chunks instead of writing those zeros to disk. Logical sizes and SHA256
digests remain unchanged, including trailing zeros. This reduces local
allocation and writes on sparse-capable filesystems, but does not reduce
network traffic or object-store size. Existing matching cache files are
left unchanged; this is not an automatic migration of older dense caches.

## Consuming the artifacts

- Set `SandboxPool.spec.warmImages` to the template's `spec.image` reference
  to pre-warm node caches; sandboxes created with the same `image` restore
  from the published snapshot.
- The image reference must be byte-identical between template and sandbox
  (no normalization).
- The snapshot machine tuple must fit the requested sandbox resources:
  requesting less memory than the snapshot fails explicitly.
- The snapshot carries one baked guest NIC (`guestNetwork`): every restored
  instance resumes with the same guest IP/MAC (clone networking model), and
  the snapshot holds **no active connections** — re-establish connectivity
  after restore.

## Notes and constraints

- **SandboxTemplate is "run an arbitrary OCI image as root on a KVM host"**:
  restrict creation to trusted operators (cluster-admin or a dedicated Role).
- The build bakes a NIC but deliberately not connectivity; snapshots of
  workloads with live connections are out of scope.
- `rootfsSize` is a minimum, not an exact size; the file is sparse.
- Readiness must reflect the real workload: a misconfigured gate can produce a
  "healthy" snapshot that is not actually ready.

## See also

- [E2E: golden-image builder](sandboxtemplate-golden-image-e2e.md)
- [Reference: API](../reference/api.md) (SandboxTemplate CRD fields)
