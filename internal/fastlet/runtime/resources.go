package runtime

import (
	"context"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// DiskRef is committed before disk preparation so a lost response can be reconciled against the original owner.
type DiskRef struct {
	Identity fastletapi.SandboxIdentity
	WorkDir  string
}

// DiskAttachment is a writable instance file or block device that the VMM can attach.
type DiskAttachment struct {
	Path        string
	BlockDevice bool
}

// InstanceStorage manages writable disks. File clones and block attachments retain their ownership and cleanup rules.
type InstanceStorage interface {
	Prepare(ctx context.Context, disk DiskRef, source ArtifactRef) (DiskAttachment, error)
	// Recover finds the owned attachment. An uncertain attachment result returns an error and retains ownership.
	Recover(ctx context.Context, disk DiskRef) (DiskAttachment, error)
	// Release requires confirmed VMM exit and cleanup of private mounts.
	Release(ctx context.Context, disk DiskRef) error
}

// GuestInfraDelivery installs prepared components. Fastlet owns readiness checks, diagnostics, and routing.
type GuestInfraDelivery func(context.Context, DiskAttachment, fastletinfra.PreparedInstance) error
