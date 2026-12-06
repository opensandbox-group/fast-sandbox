package directvm

import (
	"context"
	"fmt"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type BootArtifact struct {
	StagingDir     string
	SizeBytes      int64
	ResourceLimits *fastletapi.SandboxResourceVector
}

// SnapshotEngine stages a complete artifact after restoring the source VM
// from its capture fence. The engine owns quiescence and capture recovery.
type SnapshotEngine interface {
	Capture(context.Context, *runtimecontract.SnapshotInput) (BootArtifact, error)
}

// CaptureRecovery handles the durable fence for an identified attempt.
type CaptureRecovery interface {
	RecoverCapture(context.Context, VMRef) error
}

type SnapshotPublisher interface {
	PublishTemplate(context.Context, *runtimecontract.SnapshotInput, BootArtifact) (*runtimecontract.SnapshotResult, error)
	PublishCheckpoint(context.Context, *runtimecontract.SnapshotInput, BootArtifact) (*runtimecontract.SnapshotResult, error)
}

// Capture sequences state capture and publication. The publisher signals
// OnPublishing after its format-specific staging (for example OCI pack)
// completes and before it starts upload.
func Capture(ctx context.Context, engine SnapshotEngine, publisher SnapshotPublisher, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	switch input.Kind {
	case "", fastletapi.SnapshotKindTemplate:
	case fastletapi.SnapshotKindCheckpoint:
		if input.TemplateName != "" {
			return nil, fmt.Errorf("%w: templateName must be empty for checkpoints", runtimecontract.ErrInvalidConfig)
		}
		if fastletapi.NormalizeSnapshotMode(input.Mode) == fastletapi.SnapshotModeRootfsOnly {
			return nil, fmt.Errorf("%w: checkpoints require full VM state", runtimecontract.ErrInvalidConfig)
		}
	default:
		return nil, fmt.Errorf("%w: unknown snapshot kind", runtimecontract.ErrInvalidConfig)
	}
	artifact, err := engine.Capture(ctx, input)
	if err != nil {
		return nil, err
	}
	var result *runtimecontract.SnapshotResult
	if input.Kind == fastletapi.SnapshotKindCheckpoint {
		result, err = publisher.PublishCheckpoint(ctx, input, artifact)
	} else {
		result, err = publisher.PublishTemplate(ctx, input, artifact)
	}
	if err == nil && result != nil {
		result.ResourceLimits = artifact.ResourceLimits
	}
	return result, err
}

// RootfsCutter owns the disk-specific cut while the engine owns the freeze,
// flush, and verified resume window.
type RootfsCutter interface {
	CutRootFS(context.Context, DiskRef, string) (ArtifactRef, error)
}
