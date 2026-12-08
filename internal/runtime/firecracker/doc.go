// Package firecracker implements the direct Firecracker runtime for Fastlet:
// one microVM per Sandbox (restored from a golden snapshot or instance
// checkpoint, or cold-booted from a RootfsOnly artifact), launched as a child
// process (jailer-chrooted when configured) with an immutable per-Sandbox
// identity matching the NodeJanitor residual-process contract ("firecracker" +
// "--id").
//
// Networking comes from the pre-provisioned Fastlet slot: the slot carries
// the pod-side IP and the guest tap prepared by GuestVMNetNSDriver, so a create
// performs no ip/iptables commands. Local per-instance writable rootfs copies
// and quiesced rootfs cuts are managed by LocalFileStorage (local_storage.go),
// offline guest Infra delivery is handled by GuestInfraDeliverer
// (infra_delivery.go), native cache and OCI/OverlayBD joint artifact
// resolution, preparation, recovery, and publication are unified in
// ArtifactStore (artifact_store.go), and durable state in
// StateRoot/sandboxes/<id>/meta.json anchors idempotent create, delete, and
// Fastlet-restart recovery; FileInstanceStore exposes the
// directvm.InstanceStore contract over the same layout while preserving
// compatibility with legacy SandboxState records.
//
// The runtime optionally delegates image pulls and device leases to the
// node-level firecracker runtime-agent over a UDS socket (agent_wiring.go);
// without a socket it runs in local mode. The HostCapabilityProber gates the
// runtime on the node assets (KVM, /dev/net/tun, firecracker binary,
// kernel, rootfs) before any driver is built.
package firecracker
