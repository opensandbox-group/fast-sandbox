// Package containerd implements the runtime contract for runc, gVisor, and
// Kata. Sandbox replacement and deletion serialize per Sandbox UID, and a
// durable owner anchor tracks UID-keyed resources through teardown: container
// labels disappear with the container, so the anchor lets a crash mid-teardown
// be converged by restart recovery before destructive slot reconciliation.
package containerd
