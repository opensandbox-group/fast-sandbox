package directvm

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type ArtifactRef struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest,omitempty"`
}

type DiskRef struct {
	VM VMRef
}

type DiskAttachment struct {
	Path        string
	BlockDevice bool
}

type PreparedBoot[BootInputs any] struct {
	Mode          BootMode
	Inputs        BootInputs
	GuestNetwork  *GuestNetwork
	PlatformState PlatformState
	Disk          DiskAttachment
}

// ArtifactStore owns boot inputs up to release by the exact attempt. Some
// formats, such as a joint rootfs/snapfiles attachment, also own the writable
// disk. A lost preparation response is recovered by VMRef, even without
// PreparedBoot.
type ArtifactStore[BootInputs any] interface {
	Source(fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
	ResolveBoot(context.Context, fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
	PrepareBoot(context.Context, VMRef, ArtifactRef, fastletapi.RuntimeSandboxConfig) (PreparedBoot[BootInputs], error)
	RecoverBoot(context.Context, VMRef, ArtifactRef) (PlatformState, error)
	ReleaseBoot(context.Context, VMRef, ArtifactRef) error
	ConfirmPreviousOwnerAbsent(context.Context, VMRef) error
}

// RootfsCutter holds the verified attachment from binding through a frozen cut.
type RootfsCutter interface {
	Cut(context.Context, string) error
	Close()
}

type InstanceStorage interface {
	Prepare(context.Context, DiskRef, ArtifactRef) (DiskAttachment, error)
	Recover(context.Context, DiskRef) (DiskAttachment, error)
	Release(context.Context, DiskRef) error
}

// PlatformState is the handoff from the artifact provider to Fastlet's egress
// state importer. The provider verifies format-specific artifact provenance.
type PlatformState struct {
	TemplateDirectory   string
	CheckpointDirectory string
}

type PlatformStateImporter interface {
	ImportTemplate(context.Context, fastletapi.RuntimeSandboxConfig, ArtifactRef, string)
	ImportCheckpoint(context.Context, fastletapi.RuntimeSandboxConfig, ArtifactRef, string)
}
