// Package memoryreclaim implements Fastlet's experimental, opt-in L1 soft
// memory reclaimer for short-idle Firecracker sandboxes (fast-sandbox#341).
//
// It reclaims cold Guest Page Cache / reclaimable slabs via bounded
// virtio-balloon inflation and evicts cold unmodified file_mapped snapshot
// pages via cgroup v2 <leaf>/memory.reclaim without pausing vCPUs or breaking
// live in-sandbox connections.
package memoryreclaim
