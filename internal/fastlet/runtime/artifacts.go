package runtime

import (
	"context"

	"fast-sandbox/internal/artifacts"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// ArtifactRef pins boot input by reference and digest. Recovery uses the recorded content.
type ArtifactRef struct {
	Reference string
	Digest    string
}

// BootParameters holds verified boot inputs. Engine state requires a pinned manifest for compatibility checks.
type BootParameters struct {
	Machine      Machine
	Kernel       Kernel
	Manifest     *ArtifactRef
	GuestNetwork *artifacts.VMGuestNetwork
}

// BootArtifact carries staged capture inputs for publication.
type BootArtifact struct {
	RootFS      ArtifactRef
	StateBundle *ArtifactRef
	Boot        BootParameters
}

// VMStateFiles are local engine inputs prepared for Full restore.
type VMStateFiles struct {
	StatePath  string
	MemoryPath string
}

// PreparedBoot describes verified local inputs after preparation under the attempt's durable owner.
// AttachedRootDisk is set when the artifact and writable disk share one attachment transaction.
type PreparedBoot struct {
	Parameters       BootParameters
	RootFS           ArtifactRef
	AttachedRootDisk *DiskAttachment
	BundleDir        string
	State            *VMStateFiles
}

// ArtifactStore is bound to backend-specific compatibility rules at assembly.
// The coordinator, rather than the VMM, manages the lifetime of prepared inputs.
type ArtifactStore interface {
	// ResolveBoot checks the request and resolves its source without creating instance resources.
	ResolveBoot(ctx context.Context, config fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
	// PrepareBoot runs after ownership is recorded. It validates local metadata, selects compatible engine inputs,
	// and protects in-use files. For a joint attachment it owns both devices and their rollback.
	PrepareBoot(ctx context.Context, attempt VMRef, source ArtifactRef, config fastletapi.RuntimeSandboxConfig) (PreparedBoot, error)
	// RecoverBoot reestablishes cache protection and verifies the recorded local inputs for a surviving instance.
	// An uncertain attachment leaves the attempt fenced. Recovery must never replace a disk under a live instance.
	RecoverBoot(ctx context.Context, attempt VMRef, source ArtifactRef, prepared PreparedBoot) error
	// ReleaseBoot reconciles the same attempt even after a lost PrepareBoot response. Call after VM-private cleanup.
	ReleaseBoot(ctx context.Context, attempt VMRef) error
	PublishTemplate(ctx context.Context, templateName string, artifact BootArtifact) (ArtifactRef, error)
	PublishCheckpoint(ctx context.Context, owner artifacts.CheckpointOwner, artifact BootArtifact) (ArtifactRef, error)
}
