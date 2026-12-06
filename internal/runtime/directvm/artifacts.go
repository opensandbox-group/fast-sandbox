package directvm

import (
	"context"

	"fast-sandbox/internal/artifacts"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type ArtifactRef struct {
	Reference string
	Digest    string
}

type DiskRef struct {
	VM VMRef
}

type DiskAttachment struct {
	Path string
}

type PreparedBoot struct {
	Manifest       artifacts.VMManifest
	State          VMStateFiles
	AttachedRootfs *DiskAttachment
}

// ArtifactStore owns boot inputs up to release by the exact attempt. Some
// formats, such as a joint rootfs/snapfiles attachment, also own the writable
// disk. A lost preparation response is recovered by VMRef, even without
// PreparedBoot.
type ArtifactStore interface {
	ResolveBoot(context.Context, fastletapi.RuntimeSandboxConfig) (ArtifactRef, error)
	PrepareBoot(context.Context, VMRef, ArtifactRef, fastletapi.RuntimeSandboxConfig) (PreparedBoot, error)
	RecoverBoot(context.Context, VMRef, ArtifactRef, *PreparedBoot) error
	ReleaseBoot(context.Context, VMRef) error
}

type InstanceStorage interface {
	Prepare(context.Context, DiskRef, ArtifactRef) (DiskAttachment, error)
	Recover(context.Context, DiskRef) (DiskAttachment, error)
	Release(context.Context, DiskRef) error
}
