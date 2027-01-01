# Observability

Fast Sandbox uses Prometheus metrics for bounded SLO signals, OpenTelemetry traces for cross-process causality, and structured logs for lifecycle identity.

## Logging conventions

First-party Kubernetes services use shared file logging and rotation, with optional stderr mirroring. See [Component file logging and rotation](component-logging.md) for configuration, covered processes, retention, and inspection commands; `kubectl logs` does not read component log files.

All services log through `k8s.io/klog/v2`. One style applies everywhere:

- Messages are constant strings starting lowercase — except when the first
  word is an acronym, a proper noun, or an environment-variable name (e.g.
  `S3 PUT succeeded after retries`, `P2P gateway enabled`, `POD_UID is
  not set`) — and carry no trailing punctuation. Values never interpolate
  into the message; they travel as key-value pairs
  (`klog.InfoS("firecracker agent pull completed", "image", ref)`).
- Call-site keys are camelCase (`sandboxName`, `attempt`). The error value
  of `ErrorS` is always the first argument, and a secondary `err` key, when
  present, is always last.
- Debug details use `klog.V(2)` / `klog.V(4)`; warnings use `klog.Warningf`
  (klog has no structured warning call).
- Code running inside request or reconcile scopes logs through the
  contextual logger (`klog.FromContext(ctx).Info(...)` / `.Error(err, ...)`)
  so injected identity fields ride along.
- `fastctl` logs via klog (`klog.V(4).InfoS` for tracing, `klog.ErrorS` for
  failures), prints user-facing results with `fmt`, and terminates through
  `exitWithError` / `exitWithErrorf` so klog and OTLP buffers flush before
  `os.Exit`.
- The self-contained `sandbox-init` binary intentionally writes startup
  failures directly to stderr instead of pulling in klog.

Lifecycle identity keys injected by `internal/observability` are the
exception to camelCase: they are snake_case and mirror the span attributes
one-to-one (see the table below). Do not rename them at call sites.

## Trace propagation

Processes propagate W3C Trace Context through `traceparent` and `tracestate`. Baggage is not propagated.

Synchronous chains include:

```text
fastctl / Go SDK / Python SDK
  -> Fast-Path gRPC (CreateSandbox / PauseSandbox / CreateSandboxSnapshot)
  -> Fastlet control API
  -> Firecracker VMM API (per-call CLIENT spans)
  -> runtime-agent UDS API -> S3 PUT (native artifact publish)
  -> OCI Registry push (OCI blob/manifest CLIENT spans)

Infra SDK
  -> Sandbox Proxy
  -> Fastlet Proxy
  -> Infra Component
```

Fastlet work that outlives the request which started it keeps that request's trace context while dropping its cancellation, so the backend shows one trace per request rather than a detached root span per worker. Detached background worker spans (`fastlet.snapshot.worker`, `fastlet.delete.worker`, and `fastlet.delete.reaper`) record `fast_sandbox.execution_mode=background` so APM views and trace-latency tooling can separate background work from synchronous API latency:

- the snapshot dump and publish worker of a `CreateSandboxSnapshot` continues the request that admitted it, whether the Fast-Path or a Controller reconcile triggered it (the Controller side through the trace persisted on the intent, see below). A pause checkpoint is different: it is always triggered by the `Sandbox` controller's pause reconcile, which persists no trace and runs under `WithoutTracing`, so that worker is not traced;
- the asynchronous deletion worker continues the `DeleteSandbox` request that retired the Sandbox;
- the image boot worker continues the Create request that parked a cold Sandbox, so an asynchronous boot is the tail of that Create;
- the runtime probe of an Inspect continues the Inspect request;
- data-plane convergence (Infra Component initialization and route publication) continues a Create request only while that request is still open, which a `READY` Create waits for. Once the request has returned, after a cold boot hands off to it, or once readiness was observed, further retries and the steady-state health probes record root spans, so a Component that never becomes ready cannot grow one trace without bound.

The periodic Fastlet heartbeat is not traced on either side, and the per-Sandbox recovery probes it triggers record nothing either: it is fleet-wide traffic that would drown the low-volume lifecycle spans next to it.

Kubernetes watches trigger asynchronous reconciliation. Reconciles run under `WithoutTracing`: they record no spans and propagate an unsampled `traceparent` rather than pretending to be synchronous children of the RPC that wrote the intent, and Lifecycle identity fields correlate their logs. The `SandboxSnapshot` trigger is the one exception, because it is not background work: it races the Fast-Path trigger for the same intent, and the Fastlet spawns the snapshot worker for whoever arrives first. The Fast-Path therefore persists the request's `traceparent` and `tracestate` in the `sandbox.fast.io/traceparent` and `sandbox.fast.io/tracestate` annotations when it creates the intent, and only when that trace is sampled, and a Controller trigger continues that trace, vendor state included, instead of running the worker under an unsampled context that would never be exported. Observe and cleanup reconciles stay untraced, an intent without a sampled annotation is triggered untraced, and an idempotent replay never rewrites the annotation.

## Propagating traces from callers

External services and SDKs calling Fast-Path gRPC (`CreateSandbox`, `PauseSandbox`, `ResumeSandbox`, `CreateSandboxSnapshot`, and other `FastPathService` RPCs) attach their trace context using **W3C Trace Context** in gRPC request metadata.

### Wire contract

| Key (lowercase in gRPC metadata) | Required | Format / notes |
|---|---|---|
| `traceparent` | Yes | `00-<32-hex-trace-id>-<16-hex-parent-span-id>-<2-hex-flags>` (for example, `00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01`) |
| `tracestate` | Optional | W3C vendor key-value pairs forwarded across hops |

- Only W3C Trace Context is extracted; B3 (`x-b3-*`), Jaeger (`uber-trace-id`), and W3C `baggage` headers are ignored.
- Fast Sandbox uses the OpenTelemetry default `ParentBased(AlwaysSample)` sampler. Set the sampled flag to `01` in `traceparent` to record downstream spans; if a caller sends `00` (unsampled), Fast Sandbox honors the parent decision and records no spans for that request.
- For data-plane HTTP traffic sent through Sandbox Proxy, pass the same `traceparent` / `tracestate` headers as standard HTTP headers.

### Caller integration examples

**Go (`google.golang.org/grpc`)**: configure W3C propagation once at startup and attach the standard `otelgrpc` client handler (or inject `traceparent` into outgoing `metadata.MD` when not using `otelgrpc`):

```go
otel.SetTextMapPropagator(propagation.TraceContext{})

conn, err := grpc.NewClient(
    endpoint,
    grpc.WithTransportCredentials(creds),
    grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
)
```

Without `otelgrpc`, inject the active span context into outgoing gRPC metadata before calling the stub:

```go
carrier := propagation.MapCarrier{}
propagation.TraceContext{}.Inject(ctx, carrier)
md := metadata.New(carrier)
ctx = metadata.NewOutgoingContext(ctx, md)
resp, err := client.CreateSandboxSnapshot(ctx, req)
```

**Python (`fast-sandbox` SDK or raw `grpcio`)**: install the `telemetry` extra (`pip install 'fast-sandbox[telemetry]'`) so `Client` methods automatically inject the active OpenTelemetry context into gRPC metadata. For RPCs called directly on `client.stub` (such as `PauseSandbox`, `ResumeSandbox`, or `CreateSandboxSnapshot`), pass the injected metadata explicitly:

```python
from fast_sandbox.telemetry import grpc_metadata

response = client.stub.CreateSandboxSnapshot(
    request,
    metadata=grpc_metadata(),
)
```

If you do not use the Python SDK, pass lowercase W3C metadata tuples directly to `grpcio`:

```python
metadata = (("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),)
response = stub.CreateSandbox(request, metadata=metadata)
```

**Manual testing (`grpcurl`)**:

```bash
grpcurl -plaintext \
  -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{"request_id":"demo-1","pool_ref":"default","image":"python:3.12"}' \
  localhost:9090 fastpath.v2.FastPathService/CreateSandbox
```

### Trace continuity vs. asynchronous correlation

| Operation | Same `trace_id` as caller | Background reconciliation |
|---|---|---|
| `CreateSandbox` | Fast-Path `crd_create` / retry `assignment_cas`, Fastlet `oci.prepare`, `runtime.prepare`, `vm.launch`, `vm.snapshot_load`, `vm.guest_clock_sync`, `ready_wait`, async Action Handler `SetBinding` and lifecycle hooks (`sandbox.runtime-ready`, `sandbox.data-plane-ready`), cold-boot `EnsureSandbox` | K8s Controller reconcilers run under `WithoutTracing` (propagating an unsampled W3C `traceparent` with flag `00`) so background reconcile loops do not emit orphan Fastlet traces |
| `CreateSandboxSnapshot` | Fast-Path `intent_create` / `status_patch`, Fastlet `fastlet.snapshot.worker` with flat stages (`capture` with online `pre_flush` + the freeze window `guest_freeze` -> `vm_pause` -> `flush` -> `cut` (per-file `upper_copy`) -> `vm_resume` -> `guest_thaw` for RootfsOnly; `dump` + `manifest_assemble` for Full; `state_export` -> egress; `oci_pack` + `oci_push` or native `runtime-agent /v1/images/publish` -> `s3.put`) | K8s `SandboxSnapshot` controller observe/cleanup reconciles run under `WithoutTracing` (unsampled `traceparent`); the trigger reconcile continues the request trace persisted in the `sandbox.fast.io/traceparent` / `tracestate` annotations |
| `PauseSandbox` / `ResumeSandbox` | Fast-Path gRPC server span (with Sandbox identity attached), plus one-shot `Sandbox` controller pause transitions (`triggerPause`, runtime release, `reconciler.pause.finalize`, and `reconciler.pause.publish_lost`) when the Pause request trace is sampled | Intermediate `Sandbox` controller observe/reconcile polls run under `WithoutTracing` (unsampled `traceparent`); correlate background logs via `sandbox_uid` / `checkpoint_id` |
| `DeleteSandbox` | Fast-Path gRPC server span and `fastpath.delete.crd_delete` | K8s `Sandbox` controller deletion reconciles run under `WithoutTracing` (unsampled `traceparent`); correlate background logs via `sandbox_uid` |
| `InvokeHandlerAction` | Fast-Path gRPC server span, Fastlet HTTP server span, and Action Handler `action.handler.relay` (CLIENT, propagates W3C `traceparent` to the Handler over loopback) | None (fully synchronous end to end) |

## Lifecycle identity

| Span attribute | Log key |
|---|---|
| `fast_sandbox.request_id` | `request_id` |
| `fast_sandbox.namespace` | `namespace` |
| `fast_sandbox.sandbox_name` | `sandbox_name` |
| `fast_sandbox.sandbox_uid` | `sandbox_uid` |
| `fast_sandbox.fastlet_pod_uid` | `fastlet_pod_uid` |
| `fast_sandbox.instance_generation` | `instance_generation` |
| `fast_sandbox.assignment_attempt` | `assignment_attempt` |
| `fast_sandbox.route_generation` | `route_generation` |
| `fast_sandbox.target_port` | `target_port` |

These values are high-cardinality fields. They belong in logs and traces, not Prometheus labels.

Prometheus labels are restricted to bounded values such as runtime, profile, result, reason, and state.

## OTLP configuration

An OTLP/gRPC exporter is installed only when an endpoint is configured:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.observability.svc:4317
OTEL_SERVICE_NAME=fast-sandbox-fastpath
OTEL_RESOURCE_ATTRIBUTES=deployment.environment=prod,service.namespace=fast-sandbox
```

`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is also supported. Use the standard OTLP gRPC header, TLS, insecure, and timeout environment variables. Set `OTEL_SDK_DISABLED=true` to disable export. On `SandboxPool` Pods, the controller automatically forwards `OTEL_*` environment variables (excluding `OTEL_SERVICE_NAME`) from the Fastlet container in `fastletTemplate` to the injected `fastlet-proxy` sidecar so both containers export to the same Collector while keeping distinct service names.

Default service names are:

| Process | `service.name` |
|---|---|
| Fast-Path | `fast-sandbox-fastpath` |
| Controller | `fast-sandbox-controller` |
| All-in-one | `fast-sandbox-all` |
| Fastlet | `fast-sandbox-fastlet` |
| Firecracker Runtime Agent | `firecracker-runtime` |
| Sandbox Proxy | `fast-sandbox-proxy` |
| Fastlet Proxy | `fast-sandbox-fastlet-proxy` |
| fastctl | `fastctl` |

The process allows up to five seconds to flush spans during shutdown. An unavailable Collector does not change Sandbox request semantics, but invalid exporter configuration fails process startup.

## Metrics

Important metric families cover:

- Create and DataPlaneReady latency;
- Registry candidate count and heartbeat age;
- image affinity and Top-K retries;
- Fastlet admission and active slots;
- runtime, network, Infra, and cache operations;
- both proxy hops and streaming lifetime;
- NodeJanitor cleanup.

`fast_sandbox_warm_image_pull_total{result}` records actual cache pull results without image, Pool, Pod, or Sandbox labels.

The synchronous Create trace is decomposed without changing the public RPC boundary:

| Process | Bounded stages |
|---|---|
| Fast-Path | CRD create (`fastpath.create.crd_create`), idempotent intent adoption (with its idempotency read), assignment CAS (with the projection wait), rollback (`candidate_selection` and `fastlet_create` remain in Prometheus stage histograms only) |
| Fastlet | READY wait (`fastlet.create.ready_wait`), volume lease preparation and mount confirmation (`fastlet.volume.{prepare,mark_mounted}` when volumes are attached), and Action Handler calls (`action.handler.{invoke,relay,exec}`); `validation`, `admission`, `binding_registration`, and `runtime_ensure` remain in Prometheus stage histograms only |
| Firecracker | Flat stages directly under the Fastlet HTTP server span: `oci.prepare`, `runtime.prepare` (combining network slot acquire/guest apply, rootfs/instance prep, Infra prep, state save, and cgroup; records `fast_sandbox.network_acquire_ms`, `fast_sandbox.network_apply_ms`, and `fast_sandbox.infra_prepare_ms` attributes while keeping per-stage network/Infra Prometheus histograms unchanged), `vm.launch`, `vm.snapshot_load` (or `vm.configure` for RootfsOnly), `vm.guest_clock_sync`, optional guest volume mount or thaw (`volume.mount` or `volume.thaw` when volumes are attached), and `firecracker.api GET /version` on Inspect |
| containerd | existing-runtime inspect, image, spec, container, log, task create, task start |

Pause, snapshot, and delete traces follow the same flat, high-signal decomposition (targeting 3–15 spans and depth <= 5 per critical path) without adding high-cardinality Prometheus labels:

| Process | Traced stages |
|---|---|
| Fast-Path | `fastpath.delete.crd_delete`, `fastpath.snapshot.{intent_create,status_patch}` (`fastlet.client /api/v2/fastlet/{inspect,snapshots/inspect}` records `fast_sandbox.fastlet_error_code=NotFound` without marking the span as error) |
| Controller | Reconciler entry points (`Sandbox`, `SandboxSnapshot`, `SandboxPool`, `SandboxTemplate`) run under `WithoutTracing` and inject an unsampled W3C `traceparent` (`00`) on outbound Fastlet HTTP requests; one-shot trigger and terminal transitions (`SandboxSnapshot` trigger, `Sandbox` pause trigger/release/`reconciler.pause.finalize`/`reconciler.pause.publish_lost`) continue the sampled request trace persisted in `sandbox.fast.io/traceparent` / `tracestate` while intermediate observe polls stay suppressed |
| Fastlet | `fastlet.snapshot.{worker,delete}`, `fastlet.delete.{action_retire,worker,reaper,action_confirm}` (detached background worker spans `fastlet.snapshot.worker`, `fastlet.delete.worker`, and `fastlet.delete.reaper` carry `fast_sandbox.execution_mode=background`), optional volume pause/release (`fastlet.volume.{sync_pause,release}` when volumes are attached), `action.handler.{relay,invoke}` (CLIENT, injects W3C `traceparent`) |
| Firecracker | Flat stages directly under `fastlet.snapshot.worker` (Full: `snapshot.dump` (with per-file `snapshot.upper_copy` for every Full snapshot of an OCI-backed Sandbox, template or checkpoint), `snapshot.state_export`, `snapshot.manifest_assemble`, optional RWO guest freeze (`volume.quiesce`); RootfsOnly: `snapshot.capture` with online `snapshot.pre_flush` followed by the freeze-window stages `snapshot.guest_freeze`, `snapshot.vm_pause`, `snapshot.flush`, `snapshot.cut` (per-file `snapshot.upper_copy`), `snapshot.vm_resume`, `snapshot.guest_thaw`; OCI publish: `snapshot.oci_pack`, `snapshot.oci_push`) and under `fastlet.delete.worker` (optional RWO guest unmount `volume.quiesce`, `delete.kill_vm`, `delete.network_release`, `delete.oci_release`) |
| Artifact push (native) | `runtime-agent /v1/images/publish` (CLIENT -> SERVER), `runtime-agent.publish`, per-file `runtime-agent.publish.file`, `runtime-agent.publish.index`, and per-attempt `s3.put` CLIENT spans (`/v1/health` probes are silent) |
| Artifact push (OCI) | Flattened onto `fastlet.firecracker.snapshot.oci_push` with attributes (`oci_registry`, `oci_repository`, `oci_image_count`, `inherited_blobs_count`, `reused_blobs_count`, `uploaded_blobs_count`, `uploaded_bytes`, `snapshot_mode`, `snapshot_type`, `diff_memory`, `memory_logical_bytes`, `memory_allocated_bytes`) and `ocitemplate.blob_uploaded` span events for slow or large blob transfers |

The RootfsOnly freeze window is the only interval in which the source VM is paused, and its duration scales with the dirty upper rather than with the template, so its stages split the window by cause. `snapshot.pre_flush` drains dirty host pages online while the source VM is still running (before writing the on-disk capture journal fence, before `snapshot.guest_freeze`, and outside the guest freeze lease): on OCI-backed uppers it first runs chunked `sync_file_range` on the `/dev/ublkb*` block device (pushing block-device page-cache dirties into `overlaybd-ublkd` without submitting a monolithic `UBLK_IO_OP_FLUSH` barrier that would stall Firecracker's shared `Sync` VMM event loop) and then runs chunked `sync_file_range` plus `fdatasync` on the backing host upper files, leaving `snapshot.flush` inside `VM.Pause` to commit only the small incremental delta written after pre-flush; note that pre-flush shifts writeback out of the paused window rather than shortening total `snapshot_create` latency, and sustained heavy guest writes (or unsynced guest page cache flushed during `guest_freeze`) can still leave incremental dirty bytes for `snapshot.flush`. `snapshot.vm_pause` and `snapshot.vm_resume` bound the time the source vCPUs stay stopped, which is the stall the source Sandbox observes. `snapshot.flush` is the device fsync (`unix.Fsync` on the ublk device, `Sync` on a native image) and `snapshot.cut` is the upper capture; each `snapshot.upper_copy` under `cut` (or under `dump` for any Full snapshot of an OCI-backed Sandbox) records which path actually moved one file. `fast_sandbox.upper_copy_method` is `reflink` (metadata-only clone), `extent_copy` (walks the allocated extents only), or `sparse_scan` (reads the whole logical file in blocks on a filesystem without `SEEK_DATA`/`SEEK_HOLE`, so its cost tracks the virtual disk size instead of the dirty bytes); it is also reported when the copy failed partway, and absent only when no path had been selected yet. `fast_sandbox.upper_file` names the staged file, and `fast_sandbox.upper_logical_bytes` / `fast_sandbox.upper_allocated_bytes` are measured on the source after the fsync, so they are the bytes a copy had to consider where the pre-capture capacity estimate behind `fast_sandbox.size_bytes` may still be far smaller. When a clone fails on a reflink-qualified node (where `StateRoot` passed the startup `FICLONE` probe), byte-copy fallback is rejected by default (`fast_sandbox.reflink_fallback_rejected=true`) so the source VM resumes immediately unless explicitly overridden via `FAST_SANDBOX_SNAPSHOT_ALLOW_COPY_FALLBACK=true` or bounded by `FAST_SANDBOX_SNAPSHOT_COPY_FALLBACK_MAX_BYTES`; every refusal or fallback records `fast_sandbox.reflink_error` (`EXDEV` across mounts, `ENOTSUP` without reflink), logs a warning, and increments `fast_sandbox_firecracker_snapshot_upper_reflink_fallback_total{reason,outcome}`. A failed stage sets the error status on itself and its ancestors, never on its siblings inside the window, so the stage that broke a capture is read directly from the trace.

Full-mode `snapshot.dump` and `snapshot.oci_push` also record `fast_sandbox.diff_memory` (`bool`), `fast_sandbox.snapshot_type` (`Diff` or `Full`), `fast_sandbox.memory_logical_bytes`, and `fast_sandbox.memory_allocated_bytes` (mirrored into `manifest.json` under `memorySnapshot`). `memory_allocated_bytes` is read in `O(1)` from `st_blocks * 512` (clamped to `memory_logical_bytes`) outside the pause window; on tmpfs/ext4 it matches dirty page blocks, while filesystems with cluster allocation (ext4 `bigalloc`) or speculative preallocation (XFS) may round block counts upward without affecting sparse hole fidelity.

Stage names and results are safe Prometheus labels. Request, Sandbox, and Fastlet identities remain trace/log fields only. The `fastpath.create.*` Kubernetes write stages (`intent_adopt`, `assignment_cas`, `rollback`), the Firecracker sub-stages, and the VMM API calls are trace-only; the latency histograms keep the bounded stage set below. Each component additionally logs one summary line per Create with the big stages only (Fast-Path: `prep` and `runtime`; Fastlet: `admission`, `runtime`, and `readyWait`; Firecracker: `acquire`, `rootfs`, `infra`, `launch`, `configure`, and `boot`), and one completion summary line per Snapshot/Publish (`pauseWindow` and `publish` on Firecracker, `elapsed` on runtime-agent); the sub-stage breakdown lives in the span tree.

See [Performance](performance.md) for the complete latency boundary and benchmark contract.

## Diagnostics

ResourceAware direct Firecracker exports `fast_sandbox_runtime_cgroup_memory_limit_bytes` for the shared pool and each live Sandbox leaf. An empty `sandbox_uid` selects the bounded pool; a leaf with `memory.max=max` reports `+Inf`, rather than omitting the series. A missing series therefore does not represent an unlimited memory ceiling.

```bash
bin/fastctl --endpoint localhost:9090 \
  diagnostics sandbox <sandbox-name>
```

Diagnostics combine CRD state with a bounded Fastlet lifecycle event ring. They remain available when Execd is absent or unhealthy and do not represent user process stdout.

### Fastlet memory admission

When memory admission is enabled, Fastlet exposes four gauges without custom labels on `/metrics` after the first valid sample. Each scrape returns all four values from the same observer sample without rereading the cgroup.

| Gauge | Meaning |
|---|---|
| `fast_sandbox_fastlet_memory_admission_raw_usage_bytes` | `memory.current` for the cgroup the observer monitors. |
| `fast_sandbox_fastlet_memory_admission_adjusted_usage_bytes` | Usage after excluding estimated reclaimable file cache, floored at zero. If `memory.stat` is absent, this equals raw usage. |
| `fast_sandbox_fastlet_memory_admission_effective_limit_bytes` | The smaller of the cgroup's numeric `memory.max` and the admission budget. With `memory.max=max`, the observer uses the budget. |
| `fast_sandbox_fastlet_memory_admission_last_success_timestamp_seconds` | Unix time in seconds of the last valid admission sample. |

The admission budget depends on the observed cgroup. Fastlet uses `sandboxRuntimeBudget.memory` for the shared runtime subtree, `podMemoryBudget` for the entire Pod, and `runtimeEnvelope.memory` for its own cgroup.

Every valid sample updates the gauges, even if the admission state stays `UNKNOWN` or publishing a state change fails. A read error, a zero effective limit, or missing required host memory data leaves all four values unchanged. Check the sample age in seconds with `time() - fast_sandbox_fastlet_memory_admission_last_success_timestamp_seconds` before interpreting usage.

Use this ratio to compare usage with the admission watermarks.

```promql
fast_sandbox_fastlet_memory_admission_adjusted_usage_bytes
/
fast_sandbox_fastlet_memory_admission_effective_limit_bytes
```

The difference below estimates how many bytes of file cache the admission policy excludes. It does not measure how much memory the kernel actually freed.

```promql
fast_sandbox_fastlet_memory_admission_raw_usage_bytes
-
fast_sandbox_fastlet_memory_admission_adjusted_usage_bytes
```

## Validation

Trace tests must verify:

- W3C HTTP and gRPC propagation;
- correct client/server span kinds;
- lifecycle identity attributes;
- one trace ID across both proxy hops and the final upstream;
- one trace ID across each Fastlet worker boundary (snapshot worker, image boot worker, data-plane convergence, Inspect runtime probe);
- one trace ID across the Controller snapshot trigger, so a trigger that wins the race with the Fast-Path still records the Fastlet worker subtree;
- the freeze-window stages of a RootfsOnly capture nest under `snapshot.capture` in order, with only the capture journal's durability barriers between them left untraced, and a failed stage marks only itself and its ancestors as error.

Cluster validation should connect a temporary Collector and confirm that Create, asynchronous Reconcile, and Infra proxy traces can be found independently.

## Assignment projection convergence

`fast_sandbox_create_stage_latency_seconds{stage="assignment_projection_wait",result}` measures the bounded wait used only when a rejected candidate's current durable assignment has not yet been projected into status. Logs record the Sandbox, expected attempt and route generation, and the final error; the wait itself is the stage span and metric. The complete annotation is compared before status; a real assignment change aborts immediately. An exhausted projection wait returns `Aborted` with `assignment status projection did not converge`, distinguishing it from `assignment changed concurrently`. This stage is included in Create RPC latency, not Firecracker runtime stage latency. Absent samples mean no projection wait occurred.

The colocated Controller still projects status during an active Fast-Path
Create, but defers runtime ensure/reassignment using a process-local tracker.
The tracker does not add a Kubernetes IO or a persisted lease, and is released
on every RPC exit. It is not shared across separate processes; assignment
changes from another writer remain fenced and abort the switch.
