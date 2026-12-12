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

## Direct Dragonball cold-boot gate

Run this gate on a dedicated Linux x86_64 node as root, or inside a privileged local Docker container with the node's KVM, TUN, loop devices, and writable cgroup v2 delegation available. The cgroup parent must already delegate the `cpu`, `memory`, and `pids` controllers to children. Set `DB_KVM_CGROUP_ROOT` if the delegated parent differs from `/sys/fs/cgroup`. Install the Go toolchain in `go.mod`, Rust 1.93.0, a C/C++ toolchain, CMake, Bash, iproute2, iptables, util-linux, and coreutils. Running this gate explicitly with a missing prerequisite fails.

1. Build the pinned launcher from the repository root on Linux. The Rust toolchain file applies when Cargo runs from the launcher directory.

   ```bash
   (cd cmd/dragonball-launcher && cargo build --locked --release)
   DB_LAUNCHER="$PWD/cmd/dragonball-launcher/target/release/dragonball-launcher"
   ```

2. Stage a trusted uncompressed x86_64 ELF `vmlinux` as `DB_KERNEL`. Use a kernel configured for Dragonball at Kata 3.31.0 or build an equivalent kernel with built-in virtio-mmio, virtio-mmio command-line device support, virtio-blk, virtio-net, ext4, devtmpfs, and IPv4 kernel IP autoconfiguration (`CONFIG_IP_PNP`). Keep the source kernel and rootfs in a root-owned directory and leave both immutable throughout the gate.
3. Prepare a raw, unpartitioned ext4 guest image as `DB_ROOTFS`. A minimal fixture can use an x86_64 static BusyBox installed at `/bin/busybox`. Place an executable `/init` in the rootfs tree, create `/dev`, `/proc`, `/sys`, `/run` and `/tmp`, then run `truncate -s 128M "$DB_ROOTFS"` and `mkfs.ext4 -F -d "$rootfs_tree" "$DB_ROOTFS"`. The kernel sets the guest IPv4 address from the boot command line. The gate copies the repository's `sandbox-init` and pinned Execd into each writable instance disk.

   ```sh
   #!/bin/busybox sh
   /bin/busybox mount -t devtmpfs devtmpfs /dev
   /bin/busybox mount -t proc proc /proc
   /bin/busybox mount -t sysfs sysfs /sys
   /bin/busybox ip link set lo up
   exec /.fast/bin/sandbox-init -- /bin/busybox sleep 86400
   ```

4. Stage a real Linux x86_64 `/execd` binary from a trusted, digest-pinned [OpenSandbox Execd carrier](opensandbox-execd.md#declare-execd) as `DB_EXECD`. Use a static executable or include its dynamic loader and libraries in the guest image. Verify the upstream assets against their publisher's checksums or your build record, then save the four verified digests in a manifest. The second field is the asset role.

   ```bash
   DB_ASSETS_SHA256="$PWD/dragonball-assets.sha256"
   printf '%s launcher\n%s kernel\n%s rootfs\n%s execd\n' \
     "$(sha256sum < "$DB_LAUNCHER" | cut -d ' ' -f 1)" \
     "$(sha256sum < "$DB_KERNEL" | cut -d ' ' -f 1)" \
     "$(sha256sum < "$DB_ROOTFS" | cut -d ' ' -f 1)" \
     "$(sha256sum < "$DB_EXECD" | cut -d ' ' -f 1)" > "$DB_ASSETS_SHA256"
   sudo env DB_LAUNCHER="$DB_LAUNCHER" DB_KERNEL="$DB_KERNEL" \
     DB_ROOTFS="$DB_ROOTFS" DB_EXECD="$DB_EXECD" \
     DB_ASSETS_SHA256="$DB_ASSETS_SHA256" ./scripts/dragonball-kvm-e2e.sh
   ```

The `dragonball_kvm`-tagged `TestDragonballColdBootKVM` injects the backend into a Fastlet HTTP test process and sends credentialed requests through Fastlet Proxy to guest Execd. It cold-boots a 256 MiB VM, checks that same-Pod restart preserves the original PID, and verifies that an unavailable status socket holds capacity and suspends an existing route until the launcher can be verified. It also checks interrupted startup and removal of the VM, disk, cgroup, slot, and route. The script prints the asset digests, host and toolchain versions, and the directory containing the test transcript and Fastlet logs. It uses private network, mount, and PID namespaces. The only accepted boot reference is `dragonball-local:ext4`. Dragonball accepts memory limits in 2 MiB increments from 2 MiB to 1 TiB. Public runtime enablement and qualification of Full templates, RootfsOnly templates, and private Checkpoints are separate gates.

The Docker gate also passed on a Tencent Cloud `S6.LARGE8` running CubeSandbox PVM host kernel `6.6.117-opencloudos9.cubesandbox.pvm.host-g5dd52ed4f065`. To reproduce that run, set `DB_KERNEL` to the uncompressed `vmlinux-pvm-amd64` from [CubeSandbox kernel release 260812-1](https://github.com/TencentCloud/CubeSandbox/releases/tag/kernel-release-260812-1) and verify its SHA-256 is `f9ecd86a05ddefc56dc6ae4b5c3448bb6c96c46ccc82fe344c5199560d7adb71` before pinning it in the asset manifest.

## Suite coverage

| Suite | Coverage |
|---|---|
| `containerd` | Fast-Path-driven containerd lifecycle, ResourceAware cgroup v2 enforcement, Proxy + Execd, unsupported snapshot/pause capability bounds, Fastlet restart survival, and SIGKILL force teardown |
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

When running multiple suites against a cluster already prepared by `make env`, set `FAST_SANDBOX_E2E_SKIP_ENSURE=1` to reuse the existing cluster and images instead of rebuilding and redeploying before each suite.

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
