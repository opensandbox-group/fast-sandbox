// Package containerd implements the Fast Sandbox runtime contract for the
// runc, gVisor, and Kata shim profiles. All profiles share one lifecycle
// core: Sandbox replacement and deletion serialize per Sandbox UID, and a
// durable owner anchor tracks UID-keyed resources through teardown — container
// labels disappear with the container, so the anchor lets a crash
// mid-teardown be converged by restart recovery before destructive network
// slot reconciliation.
//
// The package exposes two faces over that core. Driver is the legacy
// factory-wired interface (Initialize plus SetXxx setters); it stays until
// the Fastlet factory switches to the Backend assembly and is deleted
// afterwards. OpenBackend assembles the same core into a
// runtimecontract.Backend from explicit construction-time dependencies
// (BackendConfig), keeping the Fastlet Kubernetes namespace separate from the
// containerd daemon namespace. The assembled SandboxRuntime projects
// containerd task states into typed runtimecontract.ObservationState values,
// fences single-instance operations on the exact SandboxIdentity inside the
// per-UID deletion boundary, gates Recover on the independent health probe
// plus a complete inventory and owner-anchor load, and derives route
// eligibility from the verified running attempt and its bound network slot.
// Assembly exposes one independent probe and one Close that releases only the
// containerd client the assembly opened itself.
package containerd
