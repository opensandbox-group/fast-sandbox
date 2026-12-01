package runtime

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// Sandbox is an observed runtime instance. It shares the existing representation during migration.
type Sandbox = runtimecontract.Metadata

// SandboxRuntime is the SandboxManager contract. Instance operations use the complete attempt identity.
type SandboxRuntime interface {
	EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*Sandbox, error)
	InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*Sandbox, error)
	DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error
	ListSandboxes(ctx context.Context) ([]*Sandbox, error)
	// Recover returns reconciled inventory. It keeps uncertain attempts fenced and retains their records and resources.
	Recover(ctx context.Context, retireOwner runtimecontract.ResourceRecoveryOwnerRetirer) ([]*Sandbox, error)
}

// Capabilities collects backend operations. Fastlet uses node and profile eligibility to advertise them in heartbeats.
type Capabilities struct {
	Snapshots          runtimecontract.Snapshotter
	Cache              runtimecontract.ArtifactCache
	ImageDelivery      runtimecontract.ImageDelivery
	CheckpointDelivery runtimecontract.CheckpointDelivery
	Access             runtimecontract.AccessDescriptorProvider
	ResourceAdmission  runtimecontract.ResourceAdmission
}

// Backend carries the configured runtime and optional operations for SandboxManager.
type Backend struct {
	Runtime      SandboxRuntime
	Capabilities Capabilities
}
