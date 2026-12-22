---
title: Firecracker memory reclamation
description: Default free-page reporting with existing Fastlet memory observation and admission.
---

# Firecracker memory reclamation

Free-page reporting (FPR) returns unused guest pages to the host while the sandbox keeps running. It does not change configured RAM, static resource commitments, or checkpoint pause/resume. New golden snapshots (both object-store and OCI/OverlayBD builds via `fsb-vm build`) enable FPR by default without a SandboxTemplate field. Existing snapshots retain their saved device state; rebuild a template to acquire reporting.

Both the object-store builder and `fsb-vm build` install a zero-sized balloon with FPR before boot and park `stats_polling_interval_s` at `65535` (~18.2 hours). Because Firecracker only negotiates `VIRTIO_BALLOON_F_STATS_VQ` when `stats_polling_interval_s > 0` at boot and rejects `0 <-> non-zero` runtime transitions, parking at `65535` keeps idle overhead negligible while allowing Fastlet's optional soft memory reclaimer to shorten and re-park stats polling at runtime. Fastlet continues to observe host cgroup memory usage for admission. The Firecracker binary must support `free_page_reporting`; an unsupported VMM fails the build. The guest needs built-in VIRTIO_BALLOON and PAGE_REPORTING. A custom kernel without either interface can still boot: its console reports `SANDBOX_FREE_PAGE_REPORTING_UNAVAILABLE`, and the builder logs a warning. Standalone `fsb-vm build` invocations that supply a custom `--init-script-file` must emit `SANDBOX_FREE_PAGE_REPORTING_READY` on the serial console to record guest support as `true`.

The builder logs the detected guest kernel support and records it in the manifest's optional `freePageReporting` field (object-store builds also record it in `snapshot-phases.json`). New builds record `true` when the required guest kernel interfaces are detected and `false` otherwise; an absent field means the result was not recorded. This is build provenance, not a runtime toggle or a reclamation metric. Snapshot and checkpoint manifests inherit it, `RootfsOnly` cold boots attach the FPR balloon when `freePageReporting` is `true`, and Firecracker preserves the saved balloon device and guest state on Full restores. Reporting cannot be disabled on a live VM; rollback selects an older template.

## Feedback to Fastlet and FastPath

FPR releases backing pages from the Firecracker process. For ResourceAware direct Firecracker, the resulting change is visible in the Pod's shared `fast-sandbox` cgroup. Fastlet's memory observer reads cgroup usage, PSI, OOM events, and host available memory. Cgroup usage excludes clean, unmapped page cache that the kernel can drop without writeback, so cache left by checkpoint and restore I/O does not block admission. It uses watermarks and recovery hysteresis to update resource admission state. Fastlet reports that state and its revision to FastPath through heartbeats and Create responses.

This feature adds no separate pressure policy, admission gate, or Fastlet-to-FastPath protocol. Configure ResourceAware Pools and the existing memory observer as described in [Resource-aware overcommit tuning](resource-aware-overcommit-tuning.md). LegacySlot Pools retain their existing admission behavior. Guest free-memory statistics are not admission headroom and do not change the static commitment ledger.

Compare old snapshots and reporting snapshots at identical density. Measure cgroup usage, PSI, OOMs, aggregate VMM PSS, CPU cost, and tail latency after idle. Verify process and file state through snapshot and cross-host resume. Do not raise overcommit merely because a guest reports free pages or a single reclaim sample succeeds.

## FPR and deployment density

FPR is enabled by default for supported new golden snapshots, but it does not automatically increase deployment density. It reduces physical memory use without changing VM memory limits, Kubernetes requests, static commitments, or available slots. To place more VMs per node while retaining larger per-VM limits, explicitly tune the Pool's memory overcommit ratio and slot count, then verify the derived runtime budget. A fully committed Pool cannot admit another VM merely because FPR returned pages to the host.

Whether to enable memory overcommit depends on the workload's concurrent memory demand. FPR can help workloads that release memory between independent bursts, but it cannot reclaim live working sets when many VMs grow at the same time. Follow the [workload selection and OOM precautions](resource-aware-overcommit-tuning.md#choose-memory-overcommit-by-workload) before increasing density; default FPR does not make a particular overcommit ratio safe.

## Compatibility and limits

Upgrade the builder (including `fsb-vm`) and rebuild templates; no new CRD field is required. Existing Firecracker runtimes that support reporting restore the saved balloon device state. Verify the deployed Firecracker version and storage backend before rollout. Existing Fastlet memory admission and FastPath feedback remain responsible for placement and admission decisions.

- **Firecracker version redline (CVE-2026-122192 / upstream `#6174`)**: On `File` (`MAP_PRIVATE`) snapshot-restored VMs, balloon and FPR discards use `mmap(MAP_FIXED | MAP_ANONYMOUS | MAP_PRIVATE)`. Firecracker `1.16.1` omitted `MAP_NORESERVE` on that mapping, which can unmap guest RAM on `ENOMEM` under memory overcommit on host kernels `< 6.12`. New managed builds already select Firecracker `1.17.0` via `catalog.json`; rebuild any legacy `1.16.1` templates on `1.17.0+` before combining memory overcommit with active FPR or L1 balloon reclamation.
- **Host `vm.max_map_count` headroom**: Because each non-contiguous discard on a `File` (`MAP_PRIVATE`) restore splits the VMM's VMAs, set `vm.max_map_count >= 262144` on production Firecracker nodes (especially when running large-RAM sandboxes or 4 KiB-granularity L1 balloon inflation). Both the `firecracker-runtime` host-readiness loop and `scripts/firecracker-host-check.sh` emit a non-blocking `vm-max-map-count` warning below `262144`.

Only pages already freed by the guest are reported. FPR does not actively evict cold file cache, reclaim live anonymous working sets, configure DAMON, or automatically pause sandboxes. A resident kernel, browser, or JVM can retain its working set during inactivity. Shared pmem/DAX layers are a separate storage optimization.

Native pause removes the VMM but can leave checkpoint file cache charged to the Fastlet cgroup. FPR does not evict host checkpoint cache, so a fall in VMM PSS alone does not establish a fall in total cgroup memory. Idle detection and automatic pause scheduling remain the caller's responsibility.

## Experimental L1 soft memory reclamation

Fastlet includes an opt-in, watermark-driven L1 soft memory reclaimer for short-idle Firecracker microVMs (disabled by default; enable with `FAST_SANDBOX_EXPERIMENTAL_SOFT_MEMORY_RECLAIM=true`). When disabled, Fastlet starts zero background reclamation goroutines and `fastlet-proxy` performs a single atomic check on the request path.

When enabled on ResourceAware bounded Firecracker pools:

- **Watermark coordination**: Reuses the admission observer's shared Pod runtime cgroup accounting (`withoutReclaimableFileCache`) and derives its activation/target watermarks directly below the observer's `FAST_SANDBOX_MEMORY_LOW_WATERMARK` (`low - 0.05` and `soft - 0.03`, with proportional floor scaling for low thresholds; `0.75` and `0.72` at the default `0.80` low watermark). Below the soft watermark, the reclaimer performs zero per-sandbox cgroup reads unless an already-inflated VM must be watched for CPU rebound. Above the soft watermark, it prioritizes already-activated idle sandboxes whose stats wait window has elapsed (then longest-idle first among unactivated sandboxes with `cpu.stat < 2%` and quiet for `>= 3s`) until usage drops to the target watermark.
- **Dual-channel reclamation & backoff**:
  1. *Bounded virtio-balloon inflation*: switches `stats_polling_interval_s` from `65535` to `2`, waits at least one active polling interval for fresh guest statistics (and `2 * stats_polling_interval_s` after each inflation step so periodic `available_memory` refreshes after `actual_mib` converges), then iteratively steps `target_mib` relative to converged `actual_mib` while preserving at least `256 MiB` of guest `available_memory`. Deflates immediately on inbound request activity (via `InvokeHandler` and `fastlet-proxy` UDS activity watch), CPU rebound (`> 10%`), guest OOM or host-observed `deflate_on_oom` (`actual_mib < target_mib` without forward progress, entering a `60s` cooldown), or before snapshots.
  2. *Bounded cgroup `memory.reclaim`*: writes `64 MiB` per step to `<leaf>/memory.reclaim` to evict cold unmodified `file_mapped` pages when `file_mapped >= 16 MiB` and requires at least `1 MiB` of observed `file_mapped` reduction to count as progress. Gracefully disables itself on kernels lacking `memory.reclaim` (`Linux < 5.19`).
  3. *Saturation parking & exponential backoff*: when both channels have no remaining reclaimable headroom on an idle sandbox, Fastlet parks `stats_polling_interval_s` back to `65535` and applies exponential backoff (`30s -> 60s -> 120s`, immediately cleared on activity, CPU rebound, or snapshot) so saturated VMs neither starve other sandboxes nor churn `GET /balloon/statistics`.
- **Legacy template compatibility**: Pre-existing golden snapshots built with `stats_polling_interval_s=0` cannot enable `VIRTIO_BALLOON_F_STATS_VQ` post-boot. Fastlet detects `stats_polling_interval_s=0` via `GET /balloon`, skips blind balloon inflation to preserve 0 OOM, and falls back to leaf cgroup `memory.reclaim` only (skipping the sandbox directly once `memory.reclaim` is also unavailable). Rebuild golden templates (or use `RootfsOnly` cold boots) to enable virtio-balloon soft reclamation.
- **Snapshot & incremental Diff coordination**: Before `CreateSnapshot` pauses a VM (for both Full snapshots and `#337` incremental `Diff` Pause/Resume checkpoints), Fastlet fences the sandbox out of reclamation, synchronously deflates any inflated balloon to `0 MiB` (with a bounded `1s` wait for `actual_mib == 0`), and parks `stats_polling_interval_s` back to `65535` so snapshots do not inherit inflated balloons or short polling timers. For `Full` snapshots, a probe/deflate/park error or `wait_deflate` timeout fails closed (`BalloonDeflateFailed`, recording the `wait_deflate` timeout metric) before pausing the VM so a stalled guest cannot hang `PauseSandbox` indefinitely or persist stale balloon state; for `RootfsOnly` snapshots, Fastlet keeps the reclaim fence active and logs a warning without aborting disk capture.
- **Observability**: Exports `fast_sandbox_soft_memory_reclaimed_bytes_total`, `fast_sandbox_soft_memory_reclaim_balloon_inflated_mib`, `fast_sandbox_soft_memory_reclaim_sandboxes`, `fast_sandbox_soft_memory_reclaim_balloon_api_duration_seconds`, and `fast_sandbox_soft_memory_reclaim_oom_events_total` (`scope` = `aggregate` / `leaf` / `guest`).

### Configuration

While this feature is experimental, Fastlet exposes a single opt-in feature flag and derives or fixes the internal tuning defaults (`softWatermark = lowWatermark - 0.05`, `targetWatermark = softWatermark - 0.03`, `2s` tick interval, `3s` idle duration, `256 MiB` guest safety floor, and `4` mutated sandboxes per tick):

| Environment variable | Default | Description |
| --- | --- | --- |
| `FAST_SANDBOX_EXPERIMENTAL_SOFT_MEMORY_RECLAIM` | `false` | Opt-in feature flag; when `false` or unset, zero reclaim loops start |
