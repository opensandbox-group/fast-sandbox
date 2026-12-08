// Package firecracker implements the direct Firecracker runtime for Fastlet:
// one microVM per Sandbox (restored from a golden snapshot or instance
// checkpoint, or cold-booted from a RootfsOnly artifact), launched as a child
// process (jailer-chrooted when configured) with an immutable per-Sandbox
// identity matching the NodeJanitor residual-process contract ("firecracker" +
// "--id").
//
// FSEP-0006 DirectVM assembly (OpenBackend in backend.go) composes the runtime
// into directvm.Coordinator from focused, independently testable components:
//   - VMMEngine (vmm_engine.go): implements directvm.VMM and directvm.VMMState
//     (binary version verification, launch/restore/inspect/stop/cleanup,
//     Full/Checkpoint dump with spill/diff memory support, and quiesced
//     RootfsOnly capture & journal recovery).
//   - ArtifactStore (artifact_store.go): unifies native host-cached artifacts
//     and OCI/OverlayBD joint attachments, including FSEP-0007 local pinning
//     and same-Pod Publishing recovery.
//   - LocalFileStorage (local_storage.go) and GuestInfraDeliverer
//     (infra_delivery.go): wired via thin adapters for directvm.InstanceStorage,
//     directvm.RootfsCutter, directvm.GuestInfraDeliverer, and
//     directvm.RestoreInfraQualifier.
//   - FileInstanceStore (instance_store.go): implements directvm.InstanceStore
//     over StateRoot/sandboxes/<id>/meta.json while preserving backward
//     compatibility with legacy SandboxState records.
//
// Networking comes from the pre-provisioned Fastlet slot (GuestVMNetNSDriver),
// image pulls and device leases optionally delegate to the node-level
// firecracker runtime-agent over UDS (agent_wiring.go), and OpenBackend
// returns an independently wired ProbeFunc alongside a single idempotent Close
// that terminates tracked microVMs and stops the image cache GC worker. The
// legacy Driver remains in place during the staged FSEP-0006 migration until
// factory and cmd/fastlet switch to OpenBackend.
package firecracker
