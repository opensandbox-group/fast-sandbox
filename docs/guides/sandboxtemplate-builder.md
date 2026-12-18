# SandboxTemplate Builder

`SandboxTemplate` declaratively builds a Firecracker golden image from an OCI container image. The controller (`SandboxTemplateReconciler`) launches a privileged build Pod running `sandboxtemplate-builder`, which converts the image, injects the guest runtime, boots and validates a Firecracker VM, and publishes content-addressed artifacts for fast restore.

Two output pipelines are supported:

| Pipeline | `output.format` | `output.publish` | `output.mode` | Execution engine |
| --- | --- | --- | --- | --- |
| OverlayBD OCI (default) | `overlaybd` | `oci://registry/repository` (required, no tag/digest) | `Full` only | `fsb-vm build` + `fsb-vm push` |
| Native object store | `native` | `s3://bucket/prefix` (optional when platform store is configured) | `Full` (default) or `RootfsOnly` | `oci2rootfs` + `sandbox-snapshot-stage` + `aws s3 cp` |

Unsupported combinations (`overlaybd` with object storage, or `RootfsOnly` with OCI) are rejected before the build starts.

## Architecture and pipelines

The controller serializes the resolved `SandboxTemplateSpec` into `SANDBOX_TEMPLATE_SPEC` and creates one deterministic build Pod (`<template>-build-<generation>`) in the template's namespace. When the build finishes, `sandboxtemplate-builder` merge-patches three annotations onto its own Pod (`sandbox.fast.io/manifest-ref`, `sandbox.fast.io/artifact-digest`, `sandbox.fast.io/artifact-mode`) so the controller can update `SandboxTemplate.status`.

### Shared guest preparation

Both pipelines share the same guest contract (`cmd/sandboxtemplate-builder`):

1. **VMM selection (`main.go`)**: Resolves Firecracker from `FAST_SANDBOX_SELECTED_FIRECRACKER` or the managed bundle under `FAST_SANDBOX_VMM_DIR` (currently `1.16.1` and `1.17.0`, defaulting to `1.17.0`; see [managed VMM selection](snapshot-cpu-compatibility.md#managed-firecracker-versions)).
2. **Kernel discovery (`kernel.go`)**: Resolves `spec.kernel` under `FAST_SANDBOX_KERNEL_DIR` (default `/opt/fast-sandbox/firecracker/kernels`, populated by `firecracker-runtime`), falling back to `/usr/local/share/firecracker` for 1.x compatibility. Symlinks and hard-linked aliases (`vmlinux.bin` -> `vmlinux-<version>`) resolve to the versioned filename recorded in the manifest.
3. **Source metadata and execd extraction (`source.go`, `execd.go`)**: Pins platform `linux/amd64`, reads the source image's `Config.Env` and `Config.WorkingDir`, and extracts runtime assets (`/execd`, `/bootstrap.sh`, `/prepare.sh`, `/usr/local/libexec/opensandbox-launcher`, `/usr/local/bin/bwrap`) when `spec.execd` is set. Extraction enforces manifest/config/layer/entry/asset size bounds, validates `linux/amd64` config, honors OCI whiteouts, restricts symlink/hardlink resolution to the whitelisted assets, and fails closed if `/execd` is missing or empty. Registry `plainHTTP` rules come from the optional `fast-sandbox-registry` ConfigMap mounted at `SANDBOX_TEMPLATE_REGISTRY_CONFIG`.
4. **Runtime injection (`inject.go`, `guest_control.go`, `mitm.go`)**:
   - Performs all guest writes through `os.OpenRoot` (`ensureTrustedDirs` and `writeTrustedExecdFile`) on fresh root-owned inodes so image-baked symlinks, hard links, or directory permissions cannot escape the rootfs or hijack writes.
   - Validates and injects the statically linked `fsb-guest-control` helper into `/usr/local/sbin/fsb-guest-control`.
   - Rebuilds `/opt/opensandbox` on a hardened root-owned directory tree and installs staged `execd` assets (failing closed if `spec.execd` is set and the required `execd` binary is absent).
   - Copies static `busybox` into `/usr/local/lib/sandbox-busybox/busybox` as a fallback for loopback, `nc`, and neighbour flush commands.
   - Writes the rendered guest init script (default `/usr/local/sbin/sandbox-init`), merged `/etc/sandbox-init.env` (source image `Config.Env` overridden by `spec.envs`), default `/etc/hosts` (when absent), and `/etc/resolv.conf` pointing at the baked gateway.
   - When `spec.egressMitmCertificate` is set, validates PEM `CERTIFICATE` blocks only, re-encodes them into `/opt/opensandbox/mitmproxy-ca-cert.pem`, records SHA-256/SPKI fingerprints for the manifest, and appends the MITM trust gate overrides to `/etc/sandbox-init.env`.
5. **Guest init boot contract**: The injected PID 1 mounts `/proc`, `/sys`, `/dev`, `/dev/pts`, `/run`, `/tmp`, brings up `lo`, checks kernel free-page reporting support, starts `fsb-guest-control` on vsock port `1234`, sources `/etc/sandbox-init.env`, validates `WorkingDir` (scoped to the user workload), starts `bootstrap.sh` or the entrypoint, waits for readiness, verifies MITM CA trust-store installation when configured, runs `ip neigh flush all` to clear stale build-TAP ARP entries, emits `SANDBOX_READY`, and loops emitting `SANDBOX_HEARTBEAT` every 5 seconds. Fatal guest checks emit `SANDBOX_STARTUP_FAILED <reason>` to fail the build immediately.

### Native object-store pipeline

```text
SandboxTemplate CR (format: native)
  -> pullOCILayout: remote registry (linux/amd64) or SANDBOX_TEMPLATE_IMAGE_TAR + execd assets
  -> stageConvert: oci2rootfs (SI GiB) -> e2fsck -fy -> loop mount -> injectRuntime -> e2fsck -fn
  -> snapshot-stage: fc-build-tap -> pin kernel -> Firecracker cold boot (T2/T2A or host CPUID)
       -> wait SANDBOX_READY -> read FPR -> vsock freeze/thaw probe
       -> [Full] Pause -> /snapshot/create -> restore -> wait SANDBOX_HEARTBEAT -> re-probe helper
       -> [RootfsOnly] boot verified on a private sparse copy; original rootfs.ext4 stays untouched
  -> stageManifest: manifest.json (schema v1 + boot provenance) + SHA256SUMS
  -> publish: upload artifacts & SHA256SUMS -> manifest.json -> index/<sha256(key)>.json
  -> patchPodAnnotations
```

The snapshot stage runs in a self-exec'd subprocess (`sandbox-snapshot-stage` symlink or `snapshot-stage` subcommand) and reports phase timings, effective CPU template, free-page reporting support, pinned kernel SHA-256/cmdline, and verified guest-control metadata via `snapshot-phases.json`.

### OverlayBD OCI pipeline

```text
SandboxTemplate CR (format: overlaybd, publish: oci://registry/repo)
  -> validate-output: validate repository (no tag/digest) and build UUID
  -> prepare-credentials: stage basic-only .dockerconfigjson
  -> prepare-source: read linux/amd64 manifest digest + Config.Env/WorkingDir + execd assets (no layer download)
  -> inject-runtime: stage injected files under workdir/inject
  -> prepare-build: create fc-build-tap + write manifest-extra.json (lineage, guestNetwork, platform)
  -> build: fsb-vm build (OverlayBD conversion, Firecracker boot, SANDBOX_READY, vsock probe, snapshot)
  -> push: fsb-vm push -> <uuid>_rootfs and <uuid>_snapfiles
  -> patch-annotations
```

See the [OverlayBD OCI guide](overlaybd-oci-sandboxes.md) for node-side daemon setup, credential scoping, and pool configuration.

## Prerequisites and builder image

| Item | Requirement |
| --- | --- |
| KVM build nodes | Nodes labeled `sandbox.fast.io/kvm=true` exposing `/dev/kvm` and `/dev/net/tun`; merged with the Firecracker `runtime-environments` nodeSelector when configured, then with the template's optional `sandbox.fast.io/build-node-selector` annotation |
| Pod security | The template's namespace must allow privileged Pods so the builder can access `/dev/kvm`, `/dev/net/tun`, and loop devices (and `/dev` hostPath for OCI builds) |
| Runtime kernels | `firecracker-runtime` DaemonSet distributing guest kernels into `firecracker.kernelPath` (default `/opt/fast-sandbox/firecracker/kernels`) |
| Builder RBAC | Auto-provisioned per template namespace by the controller: `sandbox-template-builder` ServiceAccount, Role (`pods/patch`), and RoleBinding |
| Publish credentials | Secret in the template's namespace: `.dockerconfigjson` (basic auth) for OCI; `accessKeyId`, `secretAccessKey`, `endpoint`, `region` for S3 (or ambient IRSA/node credentials) |
| Registry policy (optional) | `fast-sandbox-registry` ConfigMap in the template's namespace for per-registry `plainHTTP: true` rules |
| Pod scheduling overlay (optional) | `fast-sandbox-builder-pod-template` ConfigMap mounted into the controller (`podSpec.yaml`) to merge `tolerations`, `affinity`, or `topologySpreadConstraints` into build Pods |

Build the builder image (`build/Dockerfile.sandboxtemplate-builder`) with `make images COMPONENT=sandboxtemplate-builder`. It packages `sandboxtemplate-builder`, `fsb-guest-control`, `oci2rootfs`, the managed Firecracker bundle, `aws` CLI v2, and the shared `oci-tools` binaries (`fsb-vm`, `convertor`, OverlayBD libraries). When using a published `OCI_TOOLS_IMAGE`, pin the same digest for both `sandboxtemplate-builder` and `firecracker-runtime`.

## Examples

### OverlayBD OCI template (default format)

```yaml
apiVersion: sandbox.fast.io/v1alpha2
kind: SandboxTemplate
metadata:
  name: python-agent
  namespace: fast-sandbox
spec:
  image: registry.example.com/sandbox/python:v1
  kernel: vmlinux.bin
  machine:
    vcpu: "2"
    memory: "2Gi"
  execd: ghcr.io/opensandbox/execd:v1.0.21
  readiness:
    warmupSeconds: 60
  output:
    rootfsSize: "30Gi"
    format: overlaybd
    publish: oci://registry.example.com/sandbox/templates
    publishSecretRef:
      name: registry-credentials
```

### Native S3 template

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
    mode: Full # or RootfsOnly to publish only the verified rootfs.ext4
    # publish is optional when fast-sandbox-artifact-store is configured
    publish: s3://sandbox-images/publish
    publishSecretRef:
      name: sandbox-images-readwrite
```

Apply and inspect status:

```sh
kubectl apply -f template.yaml
kubectl -n fast-sandbox get sandboxtemplate ai-office-sandbox -o yaml
```

## Spec field reference

| Field | Default | Notes |
| --- | --- | --- |
| `spec.image` | — (required) | Source OCI image reference. For native S3 builds, this exact string (verbatim, no normalization) keys `index/<sha256(image)>.json` |
| `spec.indexKey` | empty | Optional additional S3 index key written alongside `spec.image` so multiple templates sharing a source image can maintain distinct identities |
| `spec.kernel` | — (required) | Kernel filename or version (e.g. `vmlinux.bin`, `6.18.36`, `vmlinux-6.18.36`) resolved from the node kernel directory |
| `spec.machine.vcpu` | `"1"` | Snapshot VM vCPU count (`1`–`32`) |
| `spec.machine.memory` | `"2Gi"` | Snapshot VM memory (minimum `128Mi` at boot); restored sandboxes must request at least this much memory |
| `spec.entrypoint` | `["tail", "-f", "/dev/null"]` | Guest workload argv list; runs in the source image's OCI `Config.WorkingDir` when non-empty (must be absolute and accessible inside the guest). `ENTRYPOINT`, `CMD`, and `USER` from the source image are not inherited |
| `spec.execd` | empty | OpenSandbox execd image injected into `/opt/opensandbox`; enables default `/ping` readiness on port `44772` |
| `spec.init` | `/usr/local/sbin/sandbox-init` | Injected PID 1 path inside the rootfs (must stay inside rootfs) |
| `spec.envs` | empty | Literal `EnvVar` entries merged on top of the source image's `Config.Env` (`valueFrom` is rejected; values are written into `/etc/sandbox-init.env` and the manifest, so never put secrets here) |
| `spec.egressMitmCertificate` | empty | Projects a single PEM certificate key (`secretRef.name`, default key `ca.crt`) into `/opt/opensandbox/mitmproxy-ca-cert.pem`; requires `spec.execd`. Rejects private keys, non-`CERTIFICATE` blocks, and trailing data; sets `OPENSANDBOX_EGRESS_MITMPROXY_TRANSPARENT=true`, `MITM_CA_STABILIZE_WINDOW=0`, and `MITM_CA_WATCH_INTERVAL=0`; verifies trust-store installation before `SANDBOX_READY`; records public fingerprints only under `platform.egressMitmCA` |
| `spec.readiness` | `warmupSeconds: 60` | Precedence: `probe` (`tcp://host:port` or `cmd://<cmd>`) -> `execd` port `44772` -> `warmupSeconds` + optional `healthCheck` |
| `spec.output.rootfsSize` | `"30Gi"` | Minimum logical rootfs capacity. Rounded up to SI GiB (`10^9`) for native `oci2rootfs`, or binary GiB for OverlayBD `fsb-vm` |
| `spec.output.format` | `overlaybd` | `overlaybd` (OCI only) or `native` (S3-compatible object storage only) |
| `spec.output.mode` | `Full` | `Full` (rootfs + VM state + memory snapshot) or `RootfsOnly` (native only; publishes verified `rootfs.ext4` without VM state or memory) |
| `spec.output.publish` | platform store (native) | For `native`: S3 URI; omitted inherits `fast-sandbox-artifact-store` ConfigMap, and a non-empty value must match it. For `overlaybd`: required `oci://registry/repository` without tag or digest |
| `spec.output.publishSecretRef` | empty | Secret in the template's namespace mounted as files (never env-injected). Required for OCI (`.dockerconfigjson`); optional for native S3 |
| `spec.output.prime` | empty | Reserved; currently ignored by the controller |

## Build lifecycle and diagnostics

- **Phases**: `Pending` -> `Building` -> `Succeeded` or `Failed`. Terminal builds update `status.observedGeneration`, `status.lastBuildTime`, `status.manifestRef`, `status.artifactDigest`, `status.mode`, and the `BuildSucceeded` condition.
- **Failure diagnostics**: Failed build Pods set `BuildSucceeded=False` with reason `PodFailed`. The condition message starts with the Pod reason and message, such as `Evicted` and the kubelet's storage limit explanation. It includes distinct container errors and nonzero exit codes. If the Pod has no reason, the controller reports the container failure instead.
- **Rebuilds and fencing**: Editing `spec` bumps `metadata.generation`, deletes any in-flight build Pod from earlier generations immediately, and starts a new Pod. Reapplying an unchanged spec is a no-op.
- **Build Pod metadata**: New build Pods inherit the template's labels and annotations. The controller's `sandbox.fast.io/sandboxtemplate`, `sandbox.fast.io/template-namespace`, and `sandbox.fast.io/generation` labels take precedence. Annotations under `sandbox.fast.io/` and `kubectl.kubernetes.io/last-applied-configuration` are excluded. Metadata edits apply to future build Pods; they leave existing Pods and completed generations unchanged.
- **Timeouts and retention**: Build Pods have `activeDeadlineSeconds: 7200` (2 h) and a 10-minute `Pending` timeout (failing fast if no KVM node matches). Finished Pods remain for `BuildTTL` (24 h) for log inspection before being reaped. Deleting the `SandboxTemplate` cascades to its build Pods via controller owner references.
- **Build node selector**: The build Pod's `nodeSelector` is `sandbox.fast.io/kvm=true` merged with the selected Firecracker `runtime-environments` nodeSelector. The optional `sandbox.fast.io/build-node-selector` annotation on the `SandboxTemplate` narrows it further, for example onto the CPU family whose `SandboxPool` will restore the template (a Firecracker snapshot restores only on a CPU compatible with the host that built it). The value is a JSON object of label keys to label values, e.g. `sandbox.fast.io/build-node-selector: '{"feature.node.kubernetes.io/cpu-model.family":"25"}'`. Its entries are added on top of the runtime-environment selector and win on a key collision; `sandbox.fast.io/kvm=true` is always kept (an annotation entry for that key is ignored). A value that is not a flat JSON string map, or that holds an invalid label key or value, creates no build Pod and fails the template with condition `BuildSucceeded=False`, reason `InvalidBuildNodeSelector`; fixing the annotation retries the same generation. The annotation is read when the build Pod is created, so changing a valid annotation does not rebuild an already built generation (edit `spec` to rebuild). If no node matches, the 10-minute `Pending` timeout fails the build.
- **VirtIO-PCI transport opt-in**: Builds default to MMIO (`pci=off`). The optional `sandbox.fast.io/pci-enabled` annotation on a `SandboxTemplate` accepts `"true"` or `"false"` (absent defaults to `"false"`). When set to `"true"` on a `native` template (`Full` or `RootfsOnly`), the controller injects `FSB_NATIVE_PCI_ENABLED=1` into the build Pod so the builder boots with `--enable-pci` and records `machine.pciEnabled: true` in `manifest.json`. Any other annotation value — or setting `"true"` on an `overlaybd` / `oci://` template before OCI PCI support lands — creates no build Pod and fails the template with condition `BuildSucceeded=False`, reason `InvalidPCIEnabled`; fixing the annotation retries the same generation. Like `sandbox.fast.io/build-node-selector`, the annotation is excluded from build Pod annotations and is read when the build Pod is created, so changing a valid annotation does not rebuild an already built generation (edit `spec` to rebuild).
- **Retryable store setup**: If a native template omits `output.publish` before the platform artifact store ConfigMap exists, the controller sets condition reason `ArtifactStoreUnconfigured` and retries every minute until the ConfigMap is created.
- **Structured logs**: All key build lifecycle events print at default verbosity (`V(0)`) with per-stage aggregation to avoid noisy per-item output. Every run starts with `sandbox template build started` (pipeline, format, mode, image, kernel, machine, VMM, execd/MITM flags) and logs one `runtime injection completed` summary (guest control, injected/missing execd assets, busybox, env count/skipped count, MITM cert count, guest network). Native builds emit one `native build stage completed` (or `native build stage failed`) line per stage (`pull`, `convert`, `snapshot`, `manifest`, `publish`), `snapshot stage phases` (including `mode`, `cpuTemplate`, `freePageReporting`, `guestControlVersion`, and boot/snapshot/restore timings, plus `snapshot stage phase failed` on error), and the final `sandbox template build stages` summary; S3 upload retries are logged on occurrence and summarized under `retries`. OCI builds emit per-phase `OCI template build stage` transitions and a final `OCI template build summary`. See [Component file logging and rotation](component-logging.md) for log file placement and `alsoStderr` mirroring.

### Build Pod storage

The build Pod requests `5Gi` of ephemeral storage. The controller sets the limit to `max(10Gi, rootfsSize + 2 × machine.memory + 2Gi)` for OverlayBD and `max(10Gi, rootfsSize + machine.memory + 2Gi)` for native output.

During OverlayBD capture, the original memory snapshot and its writable upper can each approach the guest's memory size. After the snapshot device detaches, `fsb-vm build` removes the original memory and VM state files before sealing the upper into a layer. It removes the upper after installing the layer. The `--keep-work-dir` flag disables this cleanup.

A large OCI source image can push an OverlayBD build over its limit even if the guest makes few changes to the rootfs. The builder retains per-layer conversion files through snapshot capture and sealing. A heavily modified rootfs can also exceed the budget when its upper and sealed layer coexist with the installed snapshot.

Allow extra node capacity for concurrent builds because the scheduler uses the request. Kubelet can evict a Pod that exceeds the limit.

## Published artifacts and consumption

### Native object-store layout

```text
s3://<publish>/
├── <sha256(manifest)[:16]>/
│   ├── rootfs.ext4        # sparse ext4 (cached locally as rootfs.img)
│   ├── vmstate.snap       # omitted in RootfsOnly mode
│   ├── memory.snap        # omitted in RootfsOnly mode
│   ├── SHA256SUMS
│   └── manifest.json      # uploaded after artifacts and checksums
└── index/<sha256(key)>.json   # uploaded last; written for spec.image and optional spec.indexKey
```

`manifest.json` follows schema version 1 (`internal/artifacts/manifest.go`) and records `machine`, `kernel` (`version`, `sha256`, `cmdline`), `guestControl`, `guestNetwork`, `compatibility` (architecture, CPU identity/template, Firecracker version, host kernel), `freePageReporting`, `lineage`, `platform`, and `files`. See [Artifact manifest reference](artifact-manifest-reference.md) for the full contract.

### OverlayBD OCI layout

Each build Pod receives a fixed UUID in `SANDBOX_TEMPLATE_BUILD_ID` (reused on Pod retries, regenerated on new generations) and pushes `<uuid>_rootfs` and `<uuid>_snapfiles` to the declared repository. `status.manifestRef` records the immutable `oci://registry/repository@sha256:...` digest reference.

### Consumer contract

- **Guest network**: The builder bakes a static `eth0` (`02:00:00:00:00:01`, MTU `1500`) derived from `FAST_SANDBOX_NETWORK_CIDR` (default `172.30.0.0/24` -> guest `172.30.0.3`, gateway `172.30.0.1`). Restored sandboxes keep that guest address and swap only the host TAP. Snapshots carry no live TCP connections.
- **Addressing**: Native consumers match `SandboxSpec.Image` byte-for-byte against `spec.image` (or `spec.indexKey`). OCI consumers pass the immutable `status.manifestRef`.
- **Resource fit**: Restored sandboxes must request at least `spec.machine.memory` (Firecracker requires exact memory size compatibility on restore).

## Local and standalone E2E testing

`scripts/sandboxtemplate-e2e.sh` exercises the native `sandboxtemplate-builder` pipeline directly on an `x86_64` Linux host with `/dev/kvm` without Kubernetes:

```bash
# Docker mode: builds build/Dockerfile.sandboxtemplate-builder and runs an offline native build
./scripts/sandboxtemplate-e2e.sh

# Local mode: compiles cmd/sandboxtemplate-builder on the host and runs against host tools
./scripts/sandboxtemplate-e2e.sh --local --image <ref-or-tar>
```

Standalone runs pass `SANDBOX_TEMPLATE_ALLOW_NO_PUBLISH=1` to skip S3 upload and optionally `SANDBOX_TEMPLATE_IMAGE_TAR=/path/to/image.tar` to convert a local `docker save` archive (native format only). Outside a Kubernetes cluster, Pod annotation patching is skipped automatically.

## See also

- [OverlayBD OCI quick start](overlaybd-oci-sandboxes.md)
- [Artifact manifest reference](artifact-manifest-reference.md)
- [Snapshot CPU compatibility](snapshot-cpu-compatibility.md)
- [Memory reclamation](memory-reclamation.md)
- [Private registries](private-registries.md)
- [API reference](../reference/api.md)
- [Configuration reference](../reference/configuration.md)
