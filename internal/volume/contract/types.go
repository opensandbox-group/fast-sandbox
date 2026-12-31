// Package contract defines the storage-backend-neutral volume lifecycle
// boundary consumed by Fastlet and runtime coordinators. Concrete storage
// driver identifiers live in internal/volume/catalog so adding new built-in or
// external drivers requires zero contract changes.
package contract

import (
	"context"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// DriverKind is an open identifier for a volume driver implementation.
// Concrete built-in driver names are owned by internal/volume/catalog.
type DriverKind string

// DriverKindAuto instructs the volume factory to select an eligible driver
// from the catalog based on the target mount filesystem.
const DriverKindAuto DriverKind = "auto"

// AttachmentKind tells VMMEngine how to stage PreparedVolume.HostSource into a
// jailed VMM without leaking storage backend internals into VMM code.
type AttachmentKind string

const (
	// AttachmentFileBind bind-mounts a regular block-image file into
	// jailRoot/volumes/vol-<i>.img.
	AttachmentFileBind AttachmentKind = "file-bind"
	// AttachmentBlockDevice exposes a host block device node (such as
	// /dev/rbdN or /dev/ublkbN) into the jail.
	AttachmentBlockDevice AttachmentKind = "block-device"
)

const (
	CacheTypeUnsafe    = "Unsafe"
	CacheTypeWriteback = "Writeback"

	IOEngineSync  = "Sync"
	IOEngineAsync = "Async"
)

type CapabilityState string

const (
	CapabilityReady       CapabilityState = "Ready"
	CapabilityDegraded    CapabilityState = "Degraded"
	CapabilityUnsupported CapabilityState = "Unsupported"
)

// CapabilityReport is the independently probed health and readiness view of
// an assembled volume backend.
type CapabilityReport struct {
	Driver  DriverKind      `json:"driver,omitempty"`
	State   CapabilityState `json:"state"`
	Reason  string          `json:"reason,omitempty"`
	Message string          `json:"message,omitempty"`
	Missing []string        `json:"missing,omitempty"`
}

func (r CapabilityReport) Ready() bool {
	return r.State == CapabilityReady
}

// VolumeRequest describes one volume attachment requested for a Sandbox.
type VolumeRequest struct {
	ClaimName string
	// DefaultFSUUID is stamped into a newly provisioned ext4 superblock and
	// initial meta.json. On existing claims, durable meta.json.fsUuid remains
	// authoritative even when it differs from DefaultFSUUID.
	DefaultFSUUID       string
	SizeBytes           int64
	ReadOnly            bool
	CreateIfNotExists   bool
	DeleteOnTermination bool
	CacheType           string
}

// PreparedVolume is the storage-agnostic attachment descriptor returned by a
// VolumeDriver for VMMEngine staging and guest mounting.
type PreparedVolume struct {
	ClaimName     string
	HostSource    string
	Kind          AttachmentKind
	FSUUID        string
	ReadOnly      bool
	IOEngine      string
	CacheType     string
	NeedsRecovery bool
	VolumeEpoch   uint64
}

// PausedVolumeHandle captures the durable epoch and identity returned by
// SyncPause and verified by PrepareResume across same-node or cross-node
// checkpoint restores.
type PausedVolumeHandle struct {
	ClaimName   string `json:"claimName"`
	FSUUID      string `json:"fsUuid"`
	ReadOnly    bool   `json:"readOnly,omitempty"`
	CacheType   string `json:"cacheType,omitempty"`
	VolumeEpoch uint64 `json:"volumeEpoch"`
}

// PersistedVolumeAttachment records an active volume attachment persisted in
// Fastlet instance state so same-Pod restart recovery can re-acquire locks and
// verify the durable epoch.
type PersistedVolumeAttachment struct {
	ClaimName   string         `json:"claimName"`
	HostSource  string         `json:"hostSource"`
	Kind        AttachmentKind `json:"kind"`
	FSUUID      string         `json:"fsUuid"`
	ReadOnly    bool           `json:"readOnly,omitempty"`
	CacheType   string         `json:"cacheType,omitempty"`
	VolumeEpoch uint64         `json:"volumeEpoch"`
}

// ReleaseOptions customizes volume teardown behavior on Release.
type ReleaseOptions struct {
	DeleteOnTermination bool
	// NeedsRecovery marks the volume as requiring in-guest recovery on its next
	// RWO mount (for example when pre-stop guest unmount timed out).
	NeedsRecovery bool
}

// VolumeDriver is the FSEP-0006-style volume lifecycle boundary driven by
// directvm.Coordinator. Every mutating call is fenced by SandboxIdentity.
type VolumeDriver interface {
	Name() DriverKind
	Prepare(ctx context.Context, owner fastletapi.SandboxIdentity, req VolumeRequest) (PreparedVolume, error)
	MarkMounted(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) error
	SyncPause(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) (PausedVolumeHandle, error)
	PrepareResume(ctx context.Context, owner fastletapi.SandboxIdentity, handle PausedVolumeHandle) (PreparedVolume, error)
	Recover(ctx context.Context, owner fastletapi.SandboxIdentity, persisted PersistedVolumeAttachment) (PreparedVolume, error)
	Release(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string, opts ReleaseOptions) error
}

// ProbeFunc is wired independently of VolumeDriver so transient storage daemon
// reloads report CapabilityDegraded without crash-looping Fastlet or tearing
// down running VMs.
type ProbeFunc func(ctx context.Context) CapabilityReport

// AssembledVolumeBackend holds a configured VolumeDriver together with its
// independently wired ProbeFunc and LIFO Close callback.
type AssembledVolumeBackend struct {
	Driver       VolumeDriver
	Probe        ProbeFunc
	ProbeBounded bool
	Close        func() error
}

// SandboxLivenessFunc reports whether the referenced Sandbox still owns an
// active or resumable volume lease. Implementations must execute a direct
// uncached Kubernetes API GET and return (false, nil) only when the Sandbox
// returns 404 NotFound, has a different UID, or is an unassigned deleting
// Sandbox with no in-flight expiration cleanup. Any API or transport error
// must return a non-nil error so callers fail closed.
type SandboxLivenessFunc = func(ctx context.Context, ns, name, uid string) (bool, error)

// FastletPodLivenessFunc reports whether the Fastlet Pod with fastletPodUID in
// ns may still hold an active runtime or volume handle. Implementations must
// return (false, nil) only when the exact Pod UID is confirmed absent or in a
// terminal phase (PodSucceeded or PodFailed), and return a non-nil error on
// API or transport failures so callers fail closed.
type FastletPodLivenessFunc = func(ctx context.Context, ns, fastletPodUID string) (bool, error)

// VolumeClaimReconcileRequest scopes an on-demand dead-lease verification
// request to one (Namespace, ClaimName), optionally targeting one expected
// dead SandboxUID (for example during unassigned Paused CR deletion).
type VolumeClaimReconcileRequest struct {
	Namespace          string `json:"namespace"`
	ClaimName          string `json:"claimName"`
	ExpectedSandboxUID string `json:"expectedSandboxUID,omitempty"`
}

// VolumeClaimReconcileResult summarizes the outcome of reconciling one claim.
type VolumeClaimReconcileResult struct {
	ReclaimedLeases int  `json:"reclaimedLeases,omitempty"`
	MarkedRecovery  bool `json:"markedRecovery,omitempty"`
	DeletedClaim    bool `json:"deletedClaim,omitempty"`
}

// VolumeOrphanReconciler is an optional extension implemented by drivers that
// support fenced orphan lease reclamation (consumed by NodeJanitor).
type VolumeOrphanReconciler interface {
	ReconcileClaim(ctx context.Context, req VolumeClaimReconcileRequest, isSandboxAlive SandboxLivenessFunc, isFastletPodAlive FastletPodLivenessFunc) (VolumeClaimReconcileResult, error)
	ReconcileOrphans(ctx context.Context, isSandboxAlive SandboxLivenessFunc, isFastletPodAlive FastletPodLivenessFunc) error
}

// VolumeCloner is an optional Phase 2 extension for O(1) volume forking.
type VolumeCloner interface {
	CloneVolume(ctx context.Context, namespace, srcClaim, dstClaim string) error
}

// SeedInitializer is an optional extension implemented by file-backed drivers
// so host readiness admission can populate pre-formatted seed images using the
// driver's own lock primitive and mount guards.
type SeedInitializer interface {
	EnsureSeeds(ctx context.Context, sizes []int64) error
}
