# Configuration reference

Fast Sandbox configuration is split between Kubernetes CRDs, deployment flags,
and platform-owned runtime implementation details.

## Shared component logging

The controller binary (roles `controller`, `fastpath`, and `all`), Fastlet, Fastlet Proxy, Sandbox Proxy, Firecracker runtime agent, and janitor use one YAML schema through `internal/componentlog`, with klog calls and lumberjack v2.2.1 rotation. This policy controls component application logs, not one-shot `sandboxtemplate-builder` Pods, per-VM Firecracker logs, guest serial files, or external subprocess logging. See [Component file logging and rotation](../guides/component-logging.md) for the complete scope, deployment examples, storage planning, and inspection commands.

| YAML field | Default | Meaning |
|---|---|---|
| `directory` | `/var/log/fast-sandbox` | Absolute, writable output directory shared by the components' distinct files |
| `maxSizeMB` | `100` | Positive integer; rotation size in MiB (1,048,576 bytes) |
| `maxBackups` | `10` | Nonnegative integer; maximum retained backups per component; `0` disables the count cap |
| `maxAgeDays` | `7` | Nonnegative integer; maximum backup age in 24-hour days; `0` disables the age cap |
| `compress` | `true` | Gzip rotated backups asynchronously |
| `alsoStderr` | `false` | Mirror application logs to stderr in addition to files |

The default file is `/etc/fast-sandbox/logging/logging.yaml`. `FAST_SANDBOX_LOG_CONFIG` is the sole configuration-path override; there are no per-component logging environment-variable sets or logging fields in `agent.yaml` or Fastlet settings. An absent default file uses the same built-in file logging defaults, not a stderr fallback. An explicitly selected missing file, invalid configuration, or unwritable output fails startup with a stderr diagnostic. Runtime write failures also produce stderr diagnostics.

The optional `fast-sandbox-logging` ConfigMap supplies the `logging.yaml` key through the read-only `component-log-config` volume at `/etc/fast-sandbox/logging`. It is namespaced: operators deploy the same name/schema in each tenant namespace, with no automatic cross-namespace copying or inheritance. `config/logging/configmap.yaml` and `config/logging/kustomization.yaml` are included by `config/default` and inherited by the development/all-in-one overlays. The controller injects the logging mounts into dynamic Fastlet/Proxy Pods.

The disk-backed, Pod-local `component-logs` emptyDir mounts at `/var/log/fast-sandbox`. A different `directory` requires matching writable mount changes; the supplied mounts do not move with the YAML setting. Active filenames are fixed: `controller.log`, `fastpath.log`, `all.log`, `fastlet.log`, `fastlet-proxy.log`, `sandbox-proxy.log`, `firecracker-runtime.log`, and `janitor.log`. The controller role selects the first three alternatives. There is no filename override. Colocated components share the directory, not files; separate Pod volumes isolate replicas.

The configuration is read only at startup, with no hot reload or automatic rollout. Apply changes through normal deployment/Pool lifecycle restarts; deleting a live Fastlet Pod destroys its live Sandboxes. The default log volume survives container restarts but not Pod deletion/replacement or node loss.

Both retention caps set to zero allow unbounded historical retention. Backup cleanup runs on log opening/rotation, not a guaranteed daily schedule, and age limits do not apply to the active file. Do not let multiple processes, replicas, or external `logrotate` rotate the same file.

Klog verbosity flags `-v` and `-vmodule` keep their existing behavior across all covered binaries. Legacy output flags `-log_file`, `-log_dir`, `-log_file_max_size`, `-logtostderr`, `-alsologtostderr`, `-stderrthreshold`, `-one_output`, and `-skip_log_headers` are no longer exposed; output is configured only by the shared YAML.

## Controller roles

| Flag | Default | Meaning |
|---|---|---|
| `--role` | `all` | `fastpath`, `controller`, or `all` |
| `--metrics-bind-address` | `:9091` | Prometheus endpoint |
| `--health-probe-bind-address` | `:5758` | Health endpoint |
| `--fastpath-bind-address` | `:9090` | FastPath gRPC listener |
| `--fastpath-http-port` | `0` (disabled) | TCP port for the optional [gRPC-Web listener](api.md#grpc-web-over-http11) in the `fastpath` and `all` roles |
| `--fastpath-auth-enabled` | `false` | Enable FastPath caller authentication and verified TLS |
| `--fastpath-auth-policy-file` | *(empty)* | Required FastPath caller authorization policy JSON file when `--fastpath-auth-enabled` is `true` |
| `--fastpath-tls-cert-file` | *(empty)* | Required FastPath serving certificate PEM file when `--fastpath-auth-enabled` is `true` |
| `--fastpath-tls-key-file` | *(empty)* | Required FastPath serving private key PEM file when `--fastpath-auth-enabled` is `true` |
| `--fastlet-port` | `5758` | Fastlet control port |
| `--fastlet-heartbeat-interval` | `20s` | Jittered heartbeat base interval |
| `--fastlet-heartbeat-timeout` | `5s` | One heartbeat timeout |
| `--fastlet-heartbeat-concurrency` | `8` | Heartbeat concurrency limit |
| `--fastlet-drain-timeout` | `5m` | Drain deadline before failure policy |
| `--fastlet-proxy-image` | `fast-sandbox/fastlet-proxy:dev` | Image injected as the platform-owned Fastlet Proxy sidecar (env fallback `FASTLET_PROXY_IMAGE`) |
| `--fastlet-proxy-request-cpu` | `50m` | CPU request for the injected Fastlet Proxy sidecar |
| `--fastlet-proxy-request-memory` | `64Mi` | Memory request for the injected Fastlet Proxy sidecar |
| `--fastlet-proxy-limit-cpu` | `250m` | CPU limit for the injected Fastlet Proxy sidecar |
| `--fastlet-proxy-limit-memory` | `256Mi` | Memory limit for the injected Fastlet Proxy sidecar |
| `--sandboxtemplate-builder-image` | `fast-sandbox/sandboxtemplate-builder:dev` | Image that executes `SandboxTemplate` golden-image builds |
| `--sandbox-reconcile-workers` | `32` | Concurrent `Sandbox` reconcilers (per-key serialization is guaranteed by the workqueue) |
| `--snapshot-reconcile-workers` | `8` | Concurrent `SandboxSnapshot` reconcilers (per-key serialization is guaranteed by the workqueue) |
| `--route-credential-ttl` | `5m` | Caller route credential lifetime |
| `--route-verify-public-key` | *(empty)* | Comma-separated base64 Ed25519 public keys injected into data-plane proxies (env fallback `FAST_SANDBOX_ROUTE_VERIFY_PUBLIC_KEY`) |
| `--route-signing-private-key` | *(empty)* | Base64 Ed25519 seed/private key used only by FastPath (env fallback `FAST_SANDBOX_ROUTE_SIGNING_PRIVATE_KEY`) |
| `--sandbox-proxy-base-url` | cluster Service URL | Client-visible proxy base URL |
| `--runtime-environment-namespace` | `fast-sandbox-system` | Namespace of the platform runtime environment ConfigMap |
| `--runtime-environment-configmap` | `fast-sandbox-runtime-environments` | Platform runtime environment ConfigMap name |
| `--resource-aware-static-admission` | `true` | Enable Fastlet CPU and memory commitment admission for ResourceAware Pools |
| `--resource-aware-memory-admission` | `true` | Enable the Fastlet dynamic memory-pressure gate |
| `--resource-aware-placement` | `true` | Enable FastPath resource eligibility and ranking |
| `--resource-aware-pool-scaling` | `true` | Enable ResourceAware effective-capacity Pool scaling |
| `--resource-aware-fastlet-startup-grace` | `2m` | Time a new Fastlet without a heartbeat contributes nominal capacity |
| `--resource-aware-scale-down-stabilization` | `1m` | Continuous excess-capacity period required before scale-down |
| `--namespaces` | *(empty = whole cluster)* | Comma-separated namespaces the informer cache watches |
| `--kube-client-qps` | `100` | API-server client rate limit in queries per second (`0` keeps the `controller-runtime` default) |
| `--kube-client-burst` | `200` | API-server client burst budget for the rate limiter (`0` keeps the `controller-runtime` default) |
| `--default-paused-retention` | `2160h` (90 days) | Default paused checkpoint retention materialized on `CreateSandbox` when `paused_retention` is omitted (`0` selects `Unlimited`) |
| `--max-paused-retention` | `0` (uncapped) | Cluster maximum paused retention; when `> 0`, rejects `Unlimited` and oversized `Duration` on FastPath `CreateSandbox` and clamps direct-CRD policies to the cap (keep strictly below artifact-store GC TTL) |
| `--default-resume-timeout` | `30m` | Fresh runtime window granted when `ResumeSandbox` omits `expires_at_unix_seconds` on a Sandbox with a prior runtime deadline |
| `--pause-timeout` | `5m` | Maximum time a pre-release `PAUSING` Sandbox may retry before rolling back `spec.state` to `Running` |
| `--pause-rollback-grace` | `2m` | One-shot recovery grace window applied when a `PAUSING` failure or timeout rolls back past or near the original runtime `expireTime` (`0` disables grace) |
| `--fastlet-auth-subjects` | *(platform ServiceAccounts in the control plane's own namespace)* | Comma-separated ServiceAccount subjects allowed to call the Fastlet control API, injected into Fastlet Pods; set it only when the deployment uses identities that do not follow the platform naming convention (env fallback `FASTLET_AUTH_SUBJECTS`) |

Configure `--default-paused-retention`, `--max-paused-retention`, `--default-resume-timeout`, `--pause-timeout`, and `--pause-rollback-grace` identically across all Controller and FastPath replicas. Existing Sandboxes created without `spec.pausedRetention` dynamically follow `--default-paused-retention`, direct-CRD policies exceeding `--max-paused-retention` (including `Unlimited`) are clamped to `--max-paused-retention` at enforcement time, and `--default-paused-retention` / `--max-paused-retention` must remain strictly below the backing OCI/S3 store's GC TTL; see [Pause, Resume, and Snapshot Integration](../guides/pause-resume-snapshot-integration.md#upgrade-and-compatibility) for upgrade, behavioral-change, and rollback details.

Fastlet control authentication is always enabled: every call to the Fastlet
control API carries an audience-bound ServiceAccount token minted through the
TokenRequest API for the role's own ServiceAccount, and the Pool Controller
injects the issuer anchor into Fastlet Pods. Three environment overrides cover
processes running outside a Pod (integration tooling):
`FASTLET_AUTH_NAMESPACE` and `FASTLET_AUTH_SERVICE_ACCOUNT` pin the minting
identity; `FASTLET_AUTH_AUDIENCE` overrides the token audience on both sides;
`FASTLET_AUTH_KEYFETCH_TOKEN` supplies the credential attached to issuer key
fetches (OIDC discovery and JWKS) for a Fastlet process running outside a Pod.
Inside a Pod that credential is the dedicated `fast-sandbox-fastlet`
ServiceAccount's projected token and needs no configuration.

Resource-aware placement requires static admission. Resource-aware Pool
scaling requires placement. These constraints prevent a downstream component
from acting on capacity that an upstream authority does not enforce.

Fastlet Proxy requests and limits must be positive Kubernetes resource quantities, and each request must not exceed its matching limit. The flags apply only to `controller` and `all` roles. A resource change alters the Fastlet Pod template hash and follows the existing surge-and-drain replacement flow; for ResourceAware Pools, the configured proxy memory limit is also included in the aggregate Pod memory observer budget.

### Cache scoping and client rate limiting

By default every controller and FastPath replica watches Pods, ConfigMaps,
and Secrets cluster-wide, and the initial cache sync has to LIST all of them.
On large shared clusters that sync can exceed the controller memory budget
and OOM-kill the Pod during startup.

`--namespaces` scopes the informer cache to the listed namespaces, for
example `--namespaces=tenant-a,tenant-b`. The set must cover every
namespace that holds SandboxPool, Sandbox, or SandboxTemplate objects, plus
the runtime environment namespace (`--runtime-environment-namespace`); the
controller refuses to start otherwise. Empty keeps cluster-wide semantics
for multi-tenant deployments. Label selectors are not enough for this: the
ConfigMaps and Secrets the Pool controller reads have no distinguishing
label.

`--kube-client-qps` and `--kube-client-burst` tune the shared API-server
client's rate limiter (they must be set together, and `0` keeps the client-go
default). Raising them speeds up the initial cache-sync LISTs on large
clusters; watches are exempt from the limiter.

Image, route-key, and cluster network settings can also be supplied by environment:

- `FASTLET_PROXY_IMAGE`;
- `FAST_SANDBOX_ROUTE_VERIFY_PUBLIC_KEY`;
- `FAST_SANDBOX_ROUTE_SIGNING_PRIVATE_KEY`;
- `FAST_SANDBOX_PROXY_BASE_URL`;
- `FAST_SANDBOX_NETWORK_CIDR`.

Only Fast-Path receives the route-signing private key. Controllers and proxies use verification public keys.

### Guest network CIDR (`FAST_SANDBOX_NETWORK_CIDR`)

`FAST_SANDBOX_NETWORK_CIDR` is a controller-level, cluster-bootstrap environment setting (valid IPv4 CIDR from `/8` through `/29`, default `172.30.0.0/24`). The controller validates it at startup (failing fast on malformed, non-IPv4, or out-of-range CIDRs) and propagates it consistently to both `sandboxtemplate-builder` Pods and `SandboxPool` Fastlet Pods, stripping any `FAST_SANDBOX_NETWORK_CIDR` entry declared in a Pool template's `env`. Sizing this CIDR at cluster bootstrap (for example `172.30.0.0/20` for >126 Firecracker sandboxes per Fastlet) keeps template guest network masks and Fastlet slot IPAM aligned without drift.

> **Warning: Changing `FAST_SANDBOX_NETWORK_CIDR` on a live cluster is disruptive.**
> - **Fastlet Pods roll automatically:** changing the value alters the Fastlet Pod template hash (`AnnotationPodTemplateHash`), triggering a surge-and-drain rollout of `SandboxPool` Fastlet Pods onto the new CIDR. In `LegacySlot` mode, draining Pods that do not empty before `--fastlet-drain-timeout` are deleted along with any remaining running Sandboxes.
> - **Existing Firecracker `SandboxTemplate`s are not automatically rebuilt:** `Succeeded` templates with `ObservedGeneration == Generation` remain terminal, so their baked `guestNetwork` (`ip`, `gateway`, `netmask`), `/etc/resolv.conf`, and memory snapshots stay pinned to the previous CIDR.
> - **New creates and checkpoint/snapshot restores fail until templates are rebuilt:** once traffic moves to Fastlet Pods on the new CIDR, creating Firecracker Sandboxes from existing templates fails `validateManifestGuestNetwork`, so every existing Firecracker `SandboxTemplate` must be manually rebuilt. Checkpoints and snapshots captured under the previous CIDR cannot be restored on the new CIDR.

## Artifact store

The S3-compatible golden-image store is platform-owned and deployed as the
`fast-sandbox-artifact-store` ConfigMap in `fast-sandbox-system`
(`config/artifact-store`). The controller and the runtime-agent **mount** it
(one projected file per key) and read it at use time — the controller per
reconcile, the agent per pull — so an edit applies without restarting
anything and no ConfigMap RBAC is involved. Builds receive the resolved
values from the controller when their Pod is created.

| Key | Meaning |
|---|---|
| `store` | Store root, `s3://bucket/prefix`. The controller defaults an empty `SandboxTemplate.spec.output.publish` with it and fails a template that names a different store |
| `endpoint` | Optional S3-compatible endpoint (`scheme://host:port`); empty derives it from the credential |

There is no flag or environment override for these values: the mount is the
single source. Credentials stay separate — builds use the template's
`output.publishSecretRef` (write) and agents use the pool-compiled registry
Secret (read).

## Fastlet configuration

Fastlet configuration is delivered by level:

- **Pool-declared declarative settings** (warmImages, actionHandlers,
  sandboxResources) travel in an immutable, content-addressed
  `<pool>-settings-<revision>` ConfigMap mounted at
  `/etc/fast-sandbox/settings` as `warm-images.json`,
  `action-handlers.json`, `resource-profile.json`, and, for ResourceAware
  Pools, `resource-admission.json`. The ConfigMap name is
  embedded in the Pod template hash, so any settings change rolls Fastlet
  Pods. The `FAST_SANDBOX_SETTINGS_DIR` environment variable points the
  Fastlet at the mount; when the mount is absent (local runs without the
  control plane) the Fastlet falls back to the legacy
  `FAST_SANDBOX_WARM_IMAGES`, `FAST_SANDBOX_ACTION_HANDLERS`, and
  `FAST_SANDBOX_RESOURCE_*` environment variables.
- **Identity and coordination values** stay environment variables: pod
  identity via the Downward API (`POD_NAME`, `POD_UID`, `POD_IP`,
  `NODE_NAME`, `NAMESPACE`), pod resources (`CPU_LIMIT`, `MEMORY_LIMIT`),
  and simple scalars/paths (`FASTLET_CAPACITY`, `FAST_SANDBOX_RUNTIME`,
  `FAST_SANDBOX_RUNTIME_PROFILE_HASH`, `FAST_SANDBOX_INFRA_REVISION`, and
  the `*_PATH` pointers to the mounted plans below).
- **Resolved runtime and infra plans** stay in their own revisioned
  ConfigMaps (`runtime-plan`, `infra-plan`); the Fastlet reads the full
  containerd socket, snapshotter, and kubelet root from the runtime plan
  file rather than duplicated environment variables.
- **Registry credentials** stay in the compiled Secret.

The Pool Controller injects the remaining platform-owned environment groups:

For ResourceAware Pools, `resource-admission.json` is the single resolved
contract shared by Fastlet admission and the runtime boundary. Its `capacity`
is the pure Sandbox commitment capacity; `sandboxRuntimeBudget` is the maximum
aggregate child-runtime budget and cannot be consumed by fixed Fastlet cost;
`runtimeEnvelope` adds the runtime profile's one-per-Pod `fastletOverhead`;
`podMemoryBudget` adds all long-running regular sidecar and restartable
init-sidecar memory limits for runtimes whose pressure observer reads the
aggregate Pod cgroup. One-shot init containers are excluded. This
observer-only budget never changes Sandbox commitment capacity.
The Controller passes the compiled capacity directly to the Pool scaler and
projects that same value through a platform-owned Pod annotation for Registry
bootstrap, FastPath placement, and status. No consumer re-derives capacity
from the first container's Kubernetes request.

Per-Sandbox limits are compiled through the same resolver for FastPath,
declarative reconciliation, and Pool scaling. A direct CRD whose limits exceed
one Fastlet's `sandboxRuntimeBudget` remains visible with
`ResourceResolved=False`, but is excluded from admissible pending demand so it
cannot suppress scale-out for valid Sandboxes or the configured buffer.

Each runtime binding in `fast-sandbox-runtime-environments` may configure
`fastletOverhead.cpu` and `.memory`. The Controller adds it exactly once when
deriving the first Fastlet container's equal Kubernetes requests and limits.
Node-level runtime-agent, OverlayBD, and janitor DaemonSet resources are
separate workload budgets and never enter a SandboxPool commitment ledger.

### Runtime

- `FAST_SANDBOX_RUNTIME`;
- `FAST_SANDBOX_RUNTIME_PROFILE_HASH`;
- `FAST_SANDBOX_SETTINGS_DIR`;
- `FAST_SANDBOX_RUNTIME_PLAN_PATH`.

### Infra

- `FAST_SANDBOX_INFRA_REVISION`;
- `FAST_SANDBOX_INFRA_PLAN_PATH`;
- `FAST_SANDBOX_INFRA_STORE_ROOT`;
- `FAST_SANDBOX_INFRA_HOST_ROOT`;
- `FAST_SANDBOX_SANDBOX_INIT_PATH`;
- `FAST_SANDBOX_SANDBOX_TUNNEL_PATH`.

### Registry

- `FAST_SANDBOX_REGISTRY_CONFIG_PATH`.

The default file is the Pool Controller's read-only compiled Secret projection
at `/etc/fast-sandbox/registry/registry.json`. See
[Private registries](../guides/private-registries.md).

### Network

- `FAST_SANDBOX_NETWORK_CIDR` (propagated from the controller; valid IPv4 `/8`–`/29`, default `172.30.0.0/24`; see [Guest network CIDR](#guest-network-cidr-fast_sandbox_network_cidr) for bootstrap guidance and in-place change impact);
- `FAST_SANDBOX_NETWORK_BRIDGE`;
- `FAST_SANDBOX_NETWORK_EGRESS_DEVICE`;
- `FAST_SANDBOX_NETWORK_STATE_ROOT`;
- `FAST_SANDBOX_NETWORK_NETNS_ROOT`;
- `FAST_SANDBOX_NETWORK_HOST_NETNS_ROOT`;
- `FAST_SANDBOX_NETWORK_MTU`.

Pool templates cannot override these variables or other platform-owned containers, mounts, runtime handlers, and security settings. Fastlet Pods keep `automountServiceAccountToken: false` and hold exactly one Kubernetes credential: the dedicated `fast-sandbox-fastlet` ServiceAccount's projected token, mounted as a platform-owned volume into the Fastlet container alone and used only to read the issuer's OIDC discovery and JWKS endpoints (the identity holds no resource-API permissions). The key-fetch token file is re-read on every fetch, so kubelet's token rotation is followed without restarts; control-plane components reach Fastlet over the Pod network and authenticate with ServiceAccount tokens the Pool Controller anchors at Pod creation.

### Control authentication

Fastlet control authentication is always on. The Pool Controller injects
the authentication environment into every Fastlet Pod:

- `FASTLET_AUTH_ISSUER`;
- `FASTLET_AUTH_CA_BUNDLE` (base64-encoded PEM);
- `FASTLET_AUTH_ALLOWED_SUBJECTS`;
- `FASTLET_AUTH_AUDIENCE`.

The Fastlet verifies each control call's bearer token against the issuer's
published signing keys and rejects callers whose ServiceAccount is not on the
allow list. The allow list defaults to the platform `fast-sandbox-fastpath`
and `fast-sandbox-controller` ServiceAccounts in the control plane's own
namespace, so same-convention deployments in any namespace need no override.
Set `--fastlet-auth-subjects` only when the deployment uses other identities.
All four injected variables are runtime-owned: Pool templates cannot override
them through `env` entries (stripped) or through `envFrom` (an explicit env
entry resolves over an envFrom key of the same name regardless of value), so
a Pool can neither weaken the allow list nor redirect the issuer anchor or
audience. Other `envFrom` inputs a Pool template relies on keep working.
The injected CA bundle extends — never replaces — the system trust roots, so
issuers served with publicly trusted certificates verify alongside
cluster-internal ones.

`FASTLET_AUTH_AUDIENCE` overrides the token audience on both sides. The
`/livez`, `/readyz`, `/metrics`, and `/api/v2/fastlet/heartbeat` endpoints
stay unauthenticated; every other control endpoint requires a valid token.
For the required release sequence when upgrading a mixed-version cluster, see
[Deployment](../guides/deployment.md#control-authentication-rollout).

The control channel itself is plaintext HTTP on the Fastlet control port.
NetworkPolicy strictness is a required compensating control, not an
optimization: the policy restricting port 5758 to control-plane Pods is what
protects the bearer token on the pod network, where a captured token remains
a valid Fastlet control credential for up to its one-hour lifetime.

### Firecracker image cache

Set `FAST_SANDBOX_IMAGE_CACHE_LIMIT_BYTES` on the Fastlet container in a SandboxPool to tune garbage collection (GC) for the native Firecracker image cache under `<StateRoot>/images`. For example, this configuration sets a 50 GiB target.

```yaml
spec:
  fastletTemplate:
    spec:
      containers:
        - name: fastlet
          env:
            - name: FAST_SANDBOX_IMAGE_CACHE_LIMIT_BYTES
              value: "53687091200"
```

Fastlet reads the value at startup. If unset, it defaults to 20 GiB. Use a positive decimal byte count up to `9223372036854775807`. Invalid values, including empty strings, zero, negative numbers, and values above this maximum, trigger a warning and fall back to 20 GiB. Zero does not disable GC.

Use the same limit for Fastlets that share a node's `StateRoot`. Each Fastlet runs GC on the shared cache using its own limit.

GC counts the apparent size of each cached `rootfs.img`. Other files and metadata can increase actual disk usage. The limit is a soft eviction target. Images in use or pinned for publishing still count toward the limit and cannot be evicted, so the cache can exceed the target.

## Proxy configuration

Sandbox Proxy flags:

- `--bind-address`;
- `--metrics-bind-address`;
- `--route-verify-public-key`;
- `--fastlet-proxy-port`.

Fastlet Proxy environment:

- `FAST_SANDBOX_ROUTE_VERIFY_PUBLIC_KEY`;
- `FASTLET_PROXY_CONTROL_SOCKET`;
- `FASTLET_PROXY_DATA_ADDRESS`;
- `FASTLET_PROXY_METRICS_ADDRESS`.

Data and metrics listeners are separate.

## NodeJanitor

| Flag | Default |
|---|---|
| `--kubeconfig` | *(empty = in-cluster)* |
| `--node-name` | `NODE_NAME` |
| `--containerd-socket` | `/run/containerd/containerd.sock` |
| `--control-socket` | `/run/fast-sandbox/janitor/control.sock` |
| `--orphan-timeout` | `30s` |
| `--scan-interval` | `2m` |
| `--network-state-root` | `/run/fast-sandbox/network` |
| `--oci-state-root` | *(empty = disabled)* |
| `--volume-mount-path` | *(empty = disabled)* |
| `--volume-driver` | *(empty; `auto`, `nfs4`, `juicefs`, `cephfs`, or `posix`)* |
| `--volume-delivery-mode` | *(empty; `hostpath` or `csi-pvc`)* |
| `--volume-sweep-interval` | `5m` |
| `--metrics-address` | `:9092` |
| `--runtime-environments-file` | `/etc/fast-sandbox/runtime-environments/runtime-environments.yaml` |
| `--kube-client-qps` | `50` |
| `--kube-client-burst` | `100` |

`--kube-client-qps` and `--kube-client-burst` must be set together (`0` keeps the `client-go` default).

## OpenTelemetry

Standard OTLP/gRPC environment variables configure tracing:

- `OTEL_EXPORTER_OTLP_ENDPOINT`;
- `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`;
- `OTEL_SERVICE_NAME`;
- `OTEL_RESOURCE_ATTRIBUTES`;
- `OTEL_SDK_DISABLED`.

See [Observability](../guides/observability.md).

## Ownership

Configuration follows this rule:

- Pool users select stable runtime, resource, inline Infra Component, and
  capacity values.
- Platform operators own backend binaries, handlers, paths, security settings,
  route keys, and Registry credentials.
- Runtime capability probes decide whether the node satisfies the selected profile.

See the [Infra Components reference](infra-components.md) for the Pool-owned
artifact, process, health, and endpoint fields.
