// Package runtime contains the compilable FSEP-0006 draft of the Fastlet runtime contracts.
package runtime

import (
	"context"
	"errors"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

var (
	// ErrNotImplemented marks a stub for a host operation.
	ErrNotImplemented = errors.New("runtime draft operation is not implemented")
	// ErrIdentityMismatch means the stored identity differs from the requested owner of the host resources.
	ErrIdentityMismatch = errors.New("runtime attempt identity mismatch")
	// ErrAccessUnavailable indicates the attempt cannot safely serve traffic.
	ErrAccessUnavailable = errors.New("runtime access is unavailable")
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

// InstanceRecord tracks an attempt and its resources. Reserve both owner references in the first commit so recovery
// can find a launch or a separately managed disk even when preparation ended before returning a result.
type InstanceRecord struct {
	Config       fastletapi.RuntimeSandboxConfig
	Phase        InstancePhase
	VM           VMRef
	Disk         DiskRef
	BootSource   ArtifactRef
	Boot         PreparedBoot
	Allocation   fastletapi.RuntimeAllocation
	PID          int
	AccessFenced bool
	// TerminalAckPending keeps an interrupted start visible until explicit deletion acknowledges it.
	TerminalAckPending bool
}

// InstanceStore is used by the direct coordinator. Writes and deletes are serialized by Sandbox UID.
// All reads are scoped to the Fastlet Pod and namespace selected at assembly.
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
	// Forget removes only the expected identity after resource release and any required terminal acknowledgement.
	Forget(ctx context.Context, identity fastletapi.SandboxIdentity) error
}
