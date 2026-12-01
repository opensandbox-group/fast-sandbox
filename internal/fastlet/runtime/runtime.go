// Package runtime contains the compilable FSEP-0006 draft of the Fastlet runtime contracts.
package runtime

import (
	"context"
	"errors"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

var (
	// ErrNotImplemented marks a stub for a host operation.
	ErrNotImplemented = errors.New("运行时草案尚未实现")
	// ErrIdentityMismatch means the stored identity differs from the requested owner of the host resources.
	ErrIdentityMismatch = errors.New("运行实例的归属不匹配")
)

// InstancePhase is a durable local phase. Running represents a committed launch.
type InstancePhase string

const (
	InstancePreparing InstancePhase = "preparing"
	InstanceStarting  InstancePhase = "starting"
	InstanceRunning   InstancePhase = "running"
	InstanceDeleting  InstancePhase = "deleting"
	InstanceFailed    InstancePhase = "failed"
)

// InstanceRecord tracks an attempt and its resources. VM and disk ownership allow recovery before a PID is saved.
type InstanceRecord struct {
	Config     fastletapi.RuntimeSandboxConfig
	Phase      InstancePhase
	VM         VMRef
	Disk       DiskRef
	Artifact   BootArtifact
	Allocation fastletapi.RuntimeAllocation
	PID        int
}

// InstanceStore is used by the direct coordinator. Writes and deletes are serialized by Sandbox UID.
type InstanceStore interface {
	// List returns records this Fastlet can reconcile. A partial read returns an error to preserve unobserved resources.
	List(ctx context.Context) ([]InstanceRecord, error)
	// Current finds the record for this UID that needs startup recovery or adoption.
	Current(ctx context.Context, sandboxUID string) (*InstanceRecord, error)
	// FindExact uses the full identity. A nil record with no error confirms the exact attempt left no resources.
	// Return errors for failed reads, uncertain ownership, or unverified migration. A newer attempt does not prove cleanup.
	FindExact(ctx context.Context, identity fastletapi.SandboxIdentity) (*InstanceRecord, error)
	// Commit records enough for recovery before the next irreversible effect and preserves any unresolved owner for the UID.
	Commit(ctx context.Context, record InstanceRecord) error
	// Forget removes only the expected identity once resource release and any required terminal state are confirmed.
	Forget(ctx context.Context, identity fastletapi.SandboxIdentity) error
}
