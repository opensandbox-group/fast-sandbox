# Architecture

Fast Sandbox is a Kubernetes-native runtime plane for creating many isolated execution environments from warm runtime pools. It separates the latency-sensitive Create path, declarative lifecycle convergence, and user data protocols.

![Fast Sandbox system overview](../assets/system-overview.svg)

## System boundary

Fast Sandbox owns:

- Sandbox lifecycle state, identity, and placement;
- Pool capacity and fixed per-Sandbox resources;
- runtime creation through runtime Backend implementations;
- per-Sandbox private networking and access handles;
- Infra Component injection and readiness;
- endpoint resolution, route credentials, and transparent proxying;
- cleanup after a Fastlet Pod or node disappears.

Fast Sandbox does not define an Exec/File/PTY protocol. An injected component such as OpenSandbox Execd owns those semantics. Fast Sandbox also does not provide cross-Fastlet instance survival (a Fastlet Pod loss still destroys the live instance), persistent Sandbox storage, or live migration. Snapshots publish a Sandbox as a bootable image, and pause/resume checkpoints one Sandbox instance for cross-host resume.

## Deployment topology

```mermaid
flowchart LR
  Client["fastctl / Go SDK / Python SDK"]
  API["Kubernetes API<br/>Sandbox and SandboxPool CRDs"]
  FP["Fast-Path Servers<br/>multi-active"]
  RC["Reconcilers<br/>leader-elected"]
  SP["Sandbox Proxy<br/>multi-active"]
  FPOD["Fastlet Pod<br/>Fastlet + Fastlet Proxy"]
  Backend["Runtime Backend"]
  Runtime["runc / gVisor / Kata / Firecracker"]
  Infra["Private network<br/>Infra Components"]
  Janitor["NodeJanitor<br/>per node"]

  Client -->|"imperative Create"| FP
  Client -->|"declarative objects"| API
  FP -->|"persist intent"| API
  RC <-->|"watch and reconcile"| API
  FP -->|"authenticated atomic Create"| FPOD
  RC -->|"authenticated inspect / delete / drain"| FPOD
  Client -->|"component protocol"| SP
  SP -->|"authenticated route"| FPOD
  FPOD --> Backend --> Runtime --> Infra
  Janitor -->|"orphan cleanup"| Runtime
```

## Deployment units

| Unit | Availability | Responsibility |
|---|---|---|
| Fast-Path Server | Multi-active Deployment | gRPC API, idempotent Create, local Registry, Top-K placement, route credentials |
| Sandbox and Pool Reconcilers | Leader-elected Deployment | Declarative lifecycle, Pool scaling and drain, recovery, status projection |
| Sandbox Proxy | Multi-active Deployment | Authenticated transparent HTTP and streaming proxy |
| Fastlet Pod | Pool-managed Pod | Atomic admission, runtime/network/Infra orchestration, local Fastlet Proxy |
| NodeJanitor | Per-node DaemonSet | Fenced cleanup that a lost Fastlet can no longer perform |

One `controller` binary provides three deployment roles:

- `--role=fastpath` runs multi-active Fast-Path replicas without leader election;
- `--role=controller` runs leader-elected Reconcilers;
- `--role=all` co-locates both in Active-Standby mode (`--leader-elect=true` by default; `1` replica for local development or `2`–`3` replicas for compact production HA, where only the elected Leader serves Fast-Path RPCs, runs Reconcilers, and advertises `fast-sandbox.io/leader=true` while Standby replicas stay warm).

## Control and data paths

Lifecycle and data traffic are separate:

```text
Lifecycle:
client -> Fast-Path or Kubernetes API -> CRD -> Reconciler/Fastlet

Data:
upstream SDK -> Sandbox Proxy or trusted direct ingress
             -> Fastlet Proxy -> private address -> Infra Component
```

Create is the only synchronous imperative lifecycle operation. Delete, reset, expiry, and recovery are declarative CRD transitions.

## Source of truth

The Kubernetes API stores desired lifecycle state and durable placement identity. Fastlet owns authoritative local admission and runtime state. Fast-Path and Reconcilers maintain independent, eventually convergent scheduling Registries.

This split avoids a distributed Registry lock:

- Registry state proposes a candidate;
- the assignment stored with the Sandbox fences the chosen generation;
- Fastlet atomically decides whether capacity and identity can be admitted;
- Reconciliation resumes incomplete work from durable state.

See [Control plane](control-plane.md), [Sandbox lifecycle](sandbox-lifecycle.md), and [Scheduling and capacity](scheduling-and-capacity.md) for the detailed contracts.

## Fastlet Pod

```mermaid
flowchart TB
  subgraph Pod["Fastlet Pod"]
    Control["Fastlet<br/>lifecycle control"]
    Proxy["Fastlet Proxy<br/>data traffic"]
    Backend["Runtime Backend<br/>containerd / DirectVM (Firecracker)"]
    Sandboxes["Sandbox 1 ... N"]

    Control --> Backend --> Sandboxes
    Proxy --> Sandboxes
  end
```

A Fastlet Pod contains:

- the Fastlet control server;
- an atomic admission store;
- Runtime, Network, Infra, and cache managers;
- a Fastlet Proxy sidecar.

The Fastlet Pod UID is a physical ownership fence. Reusing a Pod name never makes an old runtime or route valid.

## Source layout

Deployable binaries are composition roots under `cmd`. Internal packages are
organized by architectural ownership rather than by executable name:

```text
internal/
  controlplane/          Fast-Path, reconcilers, assignment, placement
  dataplane/             shared contract, route auth, both proxies
  fastlet/               admission, lifecycle, network, Infra, cache, server
  runtime/               neutral contract, factory, containerd, DirectVM, Firecracker
  sandbox/               in-Sandbox supervisor
  catalog/               platform-owned Runtime profiles and Infra helpers
  protocol/fastlet/      Controller-to-Fastlet control protocol
  janitor/               node cleanup
  observability/         tracing and identity propagation
```

The dependency direction is intentional:

```text
cmd -> control/lifecycle orchestration -> neutral contracts <- adapters
```

Data-plane protocols do not depend on Fastlet implementation packages, and
runtime adapters do not own Fastlet admission.

## NodeJanitor

NodeJanitor runs on trusted nodes and cleans orphan containerd resources, network namespaces and rules, Infra instance state, and residual runtime processes. It performs a fresh Kubernetes ownership check and an orphan-age check before deletion.

## Further reading

- [Control plane](control-plane.md)
- [Private networking](networking.md)
- [Data plane](data-plane.md)
- [Infra Components](infra-components.md)
- [OpenSandbox integration](../guides/opensandbox-integration.md)
- [Deployment guide](../guides/deployment.md)
