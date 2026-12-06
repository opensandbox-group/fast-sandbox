# Testing

Pure Go and generated-file checks can run on any supported development host. Kubernetes, kind, containerd, Linux networking, gVisor, Kata, Firecracker, and E2E validation require Linux.

## Public test interface

```bash
make verify
make test
make test SCOPE=race
make test SCOPE=network
```

`make generate` updates protobuf, Python protobuf, deepcopy, and CRD output. Generated output must be committed with its source change.

## E2E interface

Run every Kubernetes suite:

```bash
make e2e
```

Run one suite:

```bash
make e2e SUITE=controlplane
make e2e SUITE=proxy
make e2e SUITE=infra
make e2e SUITE=drain
make e2e SUITE=quickstart
```

Run runtime capability gates:

```bash
make e2e SUITE=runtime RUNTIME=container
make e2e SUITE=runtime RUNTIME=gvisor
make e2e SUITE=runtime RUNTIME=kata
```

A skipped runtime test is not a passing capability gate. The Kata Firecracker
test is a positive runtime, network, Infra, proxy, and recovery test.

The Kubernetes suite also checks that a direct Firecracker pool without a
ready Fastlet heartbeat keeps sandboxes unassigned. This readiness check does
not boot or restore a Firecracker VM.

Direct Firecracker uses separate host-level suites, outside `make e2e`:
`scripts/firecracker-e2e.sh` validates the driver lifecycle, and
`scripts/firecracker-chain-e2e.sh` validates the builder, artifact store,
runtime-agent, and driver restore chain. These require root, `/dev/kvm`,
`/dev/net/tun`, and an XFS StateRoot with reflink enabled. See
[Firecracker runtime driver E2E](firecracker-runtime-e2e.md) and
[Firecracker full-chain E2E](firecracker-chain-e2e.md) for setup and commands.

For FSEP-0006, run the public Pause/Resume test on a prepared Firecracker cluster. Set `FSB_TEST_FIRECRACKER_OCI_TEMPLATE` to a Full OCI template running the [in-memory marker service](../../test/e2e/testdata/firecracker-marker/main.go) on port 18080. Build its static binary for the guest with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o fsep-http-fixture ./test/e2e/testdata/firecracker-marker` and start it before capturing the template. Each test writes a fresh value through the proxy after the Sandbox starts. The test waits for a durable Checkpoint and old runtime release before resuming, then reads the same marker through the proxy.

The OCI Checkpoint-chain test accepts `FSB_TEST_OCI_FULL_ROOTFS_CAPTURE=1` on a dedicated node with a managed Firecracker release, the standard StateRoot, an attested OverlayBD daemon, and a Full fixture with guest control. It verifies that capture uses the restored instance’s writable attachment, then starts new sandboxes from both the published Full template and the RootfsOnly image. Set `FSB_TEST_OCI_RESTORE_INFRA=1` with the marker-service template to verify that both the Full-template guest and the Checkpoint-restored guest can read the Infra payload written for that attempt. The `TestFirecrackerRunningCommitRecoveryE2E` case uses the same Full fixture and a disposable `FSB_TEST_RUNNING_RECOVERY_DIR` to exercise real `SIGKILL` before and after the runtime commit.

For cross-node orphan cleanup, point the cleanupjanitor suite at a prepared two-node kind cluster and set `FSB_TEST_JANITOR_SOURCE_NODE` and `FSB_TEST_JANITOR_REPLACEMENT_NODE`. The test checks containerd on both nodes after the same Sandbox is assigned to another Fastlet. To test inventory read failure and stale deletion against a live local containerd daemon, set `FSB_TEST_CONTAINERD_ROOTFS` to a disposable Linux rootfs containing `/bin/sleep` and run `go test -count=1 ./internal/runtime/containerd -run TestLiveInventoryHoldsBoundSlotWhenContainerdGetFails` as root.

## Suite coverage

| Suite | Coverage |
|---|---|
| `basicvalidation` | CRDs, namespace isolation, private networking, Proxy, Infra |
| `controlplane` | multi-active Fast-Path, leader election, idempotency, concurrent admission |
| `lifecycle` | create, delete, and graceful shutdown |
| `scheduling` | Pool selection, capacity, image affinity, autoscaling |
| `cliintegration` | fastctl lifecycle, diagnostics, and SDK adapters |
| `secureruntime` | container, gVisor, Kata (including Kata Firecracker), and direct Firecracker heartbeat gating |
| `drain` | scale-down, ready surge, and persisted drain |
| `faultrecovery` | Pod loss and generation fencing |
| `cleanupjanitor` | orphan cleanup backends |
| `advancedfeatures` | additional lifecycle behavior |

## Focused Go tests

E2E suites remain normal Go tests:

```bash
go test ./test/e2e/suites/controlplane/... \
  -run '^TestMultiActiveControlPlane$' -v -count=1

go test ./test/e2e/suites/basicvalidation/... \
  -run '^TestPoolWarmImagesReachRuntimeCacheInventory$' -v -count=1

go test ./test/e2e/suites/drain/... \
  -run '^TestPoolPlannedUpgradeUsesReadySurgeAndDurableDrain$' -v -count=1
```

## Environment preparation

Prepare a profile without running a test:

```bash
make env PROFILE=basic
make env PROFILE=gvisor
make env PROFILE=kata-qemu
make env PROFILE=kata-clh
make env PROFILE=kata-fc
make env PROFILE=kata-dragonball
```

The Kata profiles use the pinned upstream `kata-deploy` image as their artifact
source. gVisor defaults to the pinned `20260714` release and verifies upstream
checksums. Production installation and the independent RuntimeClass smoke gates
are covered by [Runtime node installation](runtime-node-installation.md).

## Manifest checks

```bash
kubectl kustomize config/default >/tmp/fast-sandbox-default.yaml
kubectl kustomize config/dev >/tmp/fast-sandbox-dev.yaml
kubectl kustomize config/all-in-one >/tmp/fast-sandbox-all-in-one.yaml
kubectl apply --dry-run=client --validate=false -k config/crd
kubectl apply --dry-run=client --validate=false -k config/default
kubectl apply --dry-run=client --validate=false \
  -f config/network-policy/default.yaml
```

Canonical samples should also pass server-side dry-run against a cluster with the CRDs installed.

## Reporting results

Record:

- exact command and exit status;
- commit SHA and whether uncommitted files were synchronized;
- cluster profile and runtime;
- key pass or failure output;
- skipped or unavailable gates and their reason;
- resources intentionally created or removed.

See [Performance](performance.md) for benchmark reporting.
