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

Fastlet work that outlives the request which started it keeps that request's trace context while dropping its cancellation, so the backend shows one trace per request rather than a detached root span per worker:

- the snapshot dump and publish worker continues the `CreateSandboxSnapshot` (or pause checkpoint) request that admitted it;
- the asynchronous deletion worker continues the `DeleteSandbox` request that retired the Sandbox;
- the image boot worker continues the Create request that parked a cold Sandbox, so an asynchronous boot is the tail of that Create;
- the runtime probe of an Inspect continues the Inspect request;
- data-plane convergence (Infra Component initialization and route publication) continues a Create request only while that request is still open, which a `READY` Create waits for. Once the request has returned, after a cold boot hands off to it, or once readiness was observed, further retries and the steady-state health probes record root spans, so a Component that never becomes ready cannot grow one trace without bound.

The periodic Fastlet heartbeat is not traced on either side, and the per-Sandbox recovery probes it triggers record nothing either: it is fleet-wide traffic that would drown the low-volume lifecycle spans next to it.

Kubernetes watches trigger asynchronous reconciliation. A Reconcile creates a new root span rather than pretending to be a synchronous child of the Create RPC. Lifecycle identity fields correlate the traces.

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

| Operation | Same `trace_id` as caller | Separate correlated trace (OTel Span Link + Identity) |
|---|---|---|
| `CreateSandbox` | Fast-Path stages, Fastlet create/READY wait, Firecracker/containerd boot, VMM API calls, READY `data_plane.reconcile` while request is open, async Action Handler `SetBinding` and lifecycle hooks (`sandbox.runtime-ready`, `sandbox.data-plane-ready`), cold-boot `EnsureSandbox` | Post-return `data_plane.reconcile` retries; active Controller `Sandbox` reconciles (linked via `sandbox.fast.io/traceparent` Span Link; steady-state Ready/Paused observe reconciles emit no spans) |
| `CreateSandboxSnapshot` | Fast-Path stages, Fastlet `fastlet.snapshot.create`, async `fastlet.snapshot.worker` (including when the Controller watch triggers first via `sandbox.fast.io/traceparent`), Firecracker capture (Full / RootfsOnly), VMM API calls, Native S3 (`runtime-agent` -> `s3.put`) and OCI Registry (`ocitemplate.push.*`) artifact publish | Controller `SandboxSnapshot` observe, trigger, and deletion reconciles (linked via `sandbox.fast.io/traceparent` Span Link; terminal snapshots emit no spans; also correlate via `fast_sandbox.sandbox_uid` / `fast_sandbox.snapshot_name` / `fast_sandbox.snapshot_id`) |
| `PauseSandbox` / `ResumeSandbox` | Fast-Path gRPC server span and `fastpath.{pause,resume}.patch_state` | Controller pause FSM (`controller.pause.trigger` -> checkpoint dump & S3/OCI artifact publish -> `persist_checkpoint` -> `release_runtime`) and Controller resume ensure (linked via `sandbox.fast.io/traceparent` Span Link and `fast_sandbox.sandbox_uid` / `fast_sandbox.checkpoint_id`) |
| `DeleteSandbox` | Fast-Path gRPC server span and `fastpath.delete.crd_delete` | Controller deletion (`controller.delete.sandbox` -> `controller.delete.ensure_runtime` -> Fastlet `fastlet.delete Sandbox` -> async `fastlet.delete.worker` -> Firecracker resource reclamation & `fastlet.network.release` -> `controller.delete.finalizer_remove`; linked via `sandbox.fast.io/traceparent` Span Link and `fast_sandbox.sandbox_uid`) |
| `InvokeHandlerAction` | Fast-Path `fastpath.handler_relay.fastlet_invoke`, Fastlet `fastlet.handler.invoke`, Action Handler `action.handler.relay` (CLIENT, propagates W3C `traceparent` to the Handler over loopback) | None (fully synchronous end to end) |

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
| Fast-Path | candidate selection, CRD create, idempotent intent adoption (with its idempotency read), assignment CAS (with the projection wait), rollback (`fastlet_create` remains in Prometheus stage histograms without duplicating `fastlet.client`) |
| Fastlet | READY wait (`validation`, `admission`, `binding_registration`, and `runtime_ensure` remain in Prometheus stage histograms without adding micro-spans or 1:1 runtime wrappers) |
| Network | slot acquire (`fastlet.network.acquire`) and guest data-plane apply (`fastlet.network.guest_apply` with `route_replace` and `nat_apply`; sub-millisecond lookup/lock/ARP/persist steps remain metrics-only) |
| Infra | per-instance config/state persistence (`fastlet.infra.prepare_instance`) |
| Firecracker | OCI attach (`oci.attach`), rootfs preparation (`kernel_pin`, `rootfs_copy`, `instance_prepare`), provenance, cgroup, launch (process exec, API socket wait), configure, resume, guest clock sync, state import, and one CLIENT span per VMM API call |
| containerd | existing-runtime inspect, network acquire, image, spec, container, log, task create, task start |

Pause, snapshot, and delete traces follow the same trace-only decomposition without adding high-cardinality Prometheus labels:

| Process | Traced stages |
|---|---|
| Fast-Path | `fastpath.pause.patch_state`, `fastpath.resume.patch_state`, `fastpath.delete.crd_delete`, `fastpath.handler_relay.fastlet_invoke`, `fastpath.snapshot.{live_check,reentrancy_check,intent_create,intent_adopt,fastlet_trigger,status_patch}` |
| Controller | `controller.pause.{trigger,observe,persist_checkpoint,release_runtime,retry}`, `controller.delete.{sandbox,ensure_runtime,finalizer_remove}`, `controller.snapshot.{trigger,observe,delete_remote,delete_local}` |
| Fastlet | `fastlet.snapshot.{create,worker,delete}`, `fastlet.delete Sandbox`, `fastlet.delete.{action_retire,worker,action_confirm,route_remove,runtime_delete}`, `fastlet.handler.invoke`, `action.handler.{relay,invoke}` (CLIENT, injects W3C `traceparent`) |
| Network | `fastlet.network.release` |
| Firecracker | `fastlet.firecracker.snapshot` with Full stages (`capacity_check`, `reclaim_blobs`, `dump`, `rootfs_clone`, `pause_window`, `rootfs_copy`, `oci_upper_capture`, `spill_move`, `state_export`, `manifest_assemble`), RootfsOnly stages (`qualify`, `capture`, `verify_lease`, `guest_freeze`, `flush`, `cut`, `recover`, `guest_thaw`, `prepare_publication`), publication (`publish`, `oci_pack`, `oci_push`, `cache_commit`), per-call `firecracker.api` CLIENT spans, and `fastlet.firecracker.delete` (`capture_reconcile`, `kill_vm`, `network_release`, `infra_cleanup`, `agent_release`, `cgroup_remove`, `oci_release`, `state_cleanup`) |
| Artifact push (native) | `runtime-agent /v1/images/publish` (CLIENT -> SERVER), `runtime-agent.publish`, per-file `runtime-agent.publish.file`, `runtime-agent.publish.index`, and per-attempt `s3.put` CLIENT spans (`/v1/health` probes are silent) |
| Artifact push (OCI) | `ocitemplate.push`, per-image `ocitemplate.push.image` (recording `inherited_blobs_count`, `reused_blobs_count`, `uploaded_blobs_count`, and `uploaded_bytes`), `ocitemplate.push.blob` CLIENT spans for blobs transferred over the network, and `ocitemplate.push.manifest` CLIENT spans |

Stage names and results are safe Prometheus labels. Request, Sandbox, and Fastlet identities remain trace/log fields only. The `fastpath.create.*` Kubernetes write stages (`intent_adopt`, `assignment_cas`, `rollback`), the Firecracker sub-stages, and the VMM API calls are trace-only; the latency histograms keep the bounded stage set below. Each component additionally logs one summary line per Create with the big stages only (Fast-Path: `prep` and `runtime`; Fastlet: `admission`, `runtime`, and `readyWait`; Firecracker: `acquire`, `rootfs`, `infra`, `launch`, `configure`, and `boot`), and one completion summary line per Snapshot/Publish (`pauseWindow` and `publish` on Firecracker, `elapsed` on runtime-agent); the sub-stage breakdown lives in the span tree.

See [Performance](performance.md) for the complete latency boundary and benchmark contract.

## Diagnostics

ResourceAware direct Firecracker exports `fast_sandbox_runtime_cgroup_memory_limit_bytes` for the shared pool and each live Sandbox leaf. An empty `sandbox_uid` selects the bounded pool; a leaf with `memory.max=max` reports `+Inf`, rather than omitting the series. A missing series therefore does not represent an unlimited memory ceiling.

```bash
bin/fastctl --endpoint localhost:9090 \
  diagnostics sandbox <sandbox-name>
```

Diagnostics combine CRD state with a bounded Fastlet lifecycle event ring. They remain available when Execd is absent or unhealthy and do not represent user process stdout.

## Validation

Trace tests must verify:

- W3C HTTP and gRPC propagation;
- correct client/server span kinds;
- lifecycle identity attributes;
- one trace ID across both proxy hops and the final upstream;
- one trace ID across each Fastlet worker boundary (snapshot worker, image boot worker, data-plane convergence, Inspect runtime probe).

Cluster validation should connect a temporary Collector and confirm that Create, asynchronous Reconcile, and Infra proxy traces can be found independently.

## Assignment projection convergence

`fast_sandbox_create_stage_latency_seconds{stage="assignment_projection_wait",result}` measures the bounded wait used only when a rejected candidate's current durable assignment has not yet been projected into status. Logs record the Sandbox, expected attempt and route generation, and the final error; the wait itself is the stage span and metric. The complete annotation is compared before status; a real assignment change aborts immediately. An exhausted projection wait returns `Aborted` with `assignment status projection did not converge`, distinguishing it from `assignment changed concurrently`. This stage is included in Create RPC latency, not Firecracker runtime stage latency. Absent samples mean no projection wait occurred.

The colocated Controller still projects status during an active Fast-Path
Create, but defers runtime ensure/reassignment using a process-local tracker.
The tracker does not add a Kubernetes IO or a persisted lease, and is released
on every RPC exit. It is not shared across separate processes; assignment
changes from another writer remain fenced and abort the switch.
