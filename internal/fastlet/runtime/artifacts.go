package runtime

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// ArtifactRef pins boot input by reference and digest. Recovery uses the recorded content.
type ArtifactRef struct {
	Reference string
	Digest    string
}

// BootParameters holds verified boot inputs. Engine state requires a pinned manifest for compatibility checks.
type BootParameters struct {
	Machine  Machine
	Kernel   Kernel
	Manifest *ArtifactRef
}

// BootArtifact covers cold boot, RootfsOnly, and Full. StateBundle contains engine-specific memory and device state.
type BootArtifact struct {
	RootFS      ArtifactRef
	StateBundle *ArtifactRef
	Boot        BootParameters
	GuestIP     string
	GuestMAC    string
}

// ArtifactStore resolves, validates, and publishes templates and private checkpoints.
// Assembly binds backend-specific compatibility rules. Backends can share indexes, caches, and publishing.
type ArtifactStore interface {
	// ResolveBoot validates the requested image, pinned template, or private checkpoint before host side effects.
	ResolveBoot(ctx context.Context, config fastletapi.RuntimeSandboxConfig) (BootArtifact, error)
	PublishTemplate(ctx context.Context, templateName string, artifact BootArtifact) (ArtifactRef, error)
	PublishCheckpoint(ctx context.Context, source fastletapi.SandboxIdentity, artifact BootArtifact) (ArtifactRef, error)
}
