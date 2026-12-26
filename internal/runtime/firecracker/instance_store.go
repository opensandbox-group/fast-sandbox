package firecracker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

const (
	engineMetaVMMVersion        = "firecracker.vmm.version"
	engineMetaVMMBinaryPath     = "firecracker.vmm.binaryPath"
	engineMetaVMMJailerPath     = "firecracker.vmm.jailerPath"
	engineMetaDirtyPagesTracked = "firecracker.dirtyPagesTracked"
	engineMetaBootCompatibility = "firecracker.bootCompatibility"
	engineMetaBoolTrue          = "true"
	engineMetaBoolFalse         = "false"
	legacyOCIDiskProvider       = "oci"
)

var _ directvm.InstanceStore = (*FileInstanceStore)(nil)

// FileInstanceStoreConfig configures a FileInstanceStore rooted at StateRoot.
// PodUID and Namespace optionally scope reads and mutations to one Fastlet Pod
// and namespace; empty values disable filtering on that dimension.
type FileInstanceStoreConfig struct {
	StateRoot string
	PodUID    string
	Namespace string
}

type instanceLockEntry struct {
	ch   chan struct{}
	refs int
}

// FileInstanceStore implements directvm.InstanceStore on top of Firecracker's
// per-Sandbox <StateRoot>/sandboxes/<sandboxUID>/meta.json layout.
//
// It preserves full backward compatibility with legacy SandboxState records
// written by older Firecracker drivers and serializes per-UID operations using
// an in-process refcounted channel mutex (never the cross-operation flock used
// by legacy lifecycle locks).
type FileInstanceStore struct {
	stateRoot string
	podUID    string
	namespace string

	locksMu sync.Mutex
	locks   map[string]*instanceLockEntry
}

// NewFileInstanceStore validates cfg and constructs a FileInstanceStore.
func NewFileInstanceStore(cfg FileInstanceStoreConfig) (*FileInstanceStore, error) {
	stateRoot := strings.TrimSpace(cfg.StateRoot)
	if stateRoot == "" {
		return nil, fmt.Errorf("%w: instance store state root is required", ErrInvalidConfig)
	}
	return &FileInstanceStore{
		stateRoot: filepath.Clean(stateRoot),
		podUID:    cfg.PodUID,
		namespace: cfg.Namespace,
		locks:     make(map[string]*instanceLockEntry),
	}, nil
}

// List scans <StateRoot>/sandboxes/ and returns all in-scope InstanceRecords
// sorted deterministically by SandboxUID.
//
// Fail-closed invariant: any readable-directory entry with corrupt JSON,
// invalid phase, missing identity, or an orphaned rootfs-capture journal
// without meta.json fails the entire call so recovery never runs destructive
// cleanup against an incomplete inventory. Directories without meta.json (and
// without a capture journal) carry no committed ownership — they arise during
// concurrent Commit/Forget on the node-shared sandboxes directory or from
// interrupted pre-commit legacy creates — and are ignored.
func (s *FileInstanceStore) List(ctx context.Context) ([]directvm.InstanceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directories, err := listSandboxDirs(s.stateRoot)
	if err != nil {
		return nil, fmt.Errorf("list sandbox directories under %s: %w", s.stateRoot, err)
	}
	if len(directories) == 0 {
		return nil, nil
	}

	records := make([]directvm.InstanceRecord, 0, len(directories))
	for _, directory := range directories {
		uid := filepath.Base(directory)
		unlock, err := s.lockSandbox(ctx, uid)
		if err != nil {
			return nil, err
		}
		state, readErr := readStateLocked(directory, uid)
		unlock()
		if readErr != nil {
			return nil, readErr
		}
		if state == nil {
			// Directory was removed by a concurrent Forget between ReadDir and lock.
			continue
		}
		if !s.inScope(state.Config.Identity) {
			continue
		}
		record, err := sandboxStateToRecord(s.stateRoot, state, directory)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}

	slices.SortFunc(records, func(a, b directvm.InstanceRecord) int {
		return cmp.Compare(a.Config.Identity.SandboxUID, b.Config.Identity.SandboxUID)
	})
	return records, nil
}

// Current returns the in-scope durable record for sandboxUID, or (nil, nil)
// when no directory exists or the record belongs to another Pod/namespace.
func (s *FileInstanceStore) Current(ctx context.Context, sandboxUID string) (*directvm.InstanceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directory, err := sandboxDir(s.stateRoot, sandboxUID)
	if err != nil {
		return nil, err
	}
	unlock, err := s.lockSandbox(ctx, sandboxUID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	state, err := readStateLocked(directory, sandboxUID)
	if err != nil {
		return nil, err
	}
	if state == nil || !s.inScope(state.Config.Identity) {
		return nil, nil //nolint:nilnil // absent or out-of-scope record reports no active attempt
	}
	record, err := sandboxStateToRecord(s.stateRoot, state, directory)
	if err != nil {
		return nil, err
	}
	return &record, nil
}

// FindExact returns the durable record only when its complete runtime identity
// matches identity; missing, out-of-scope, or mismatched attempts return (nil, nil).
func (s *FileInstanceStore) FindExact(ctx context.Context, identity fastletapi.SandboxIdentity) (*directvm.InstanceRecord, error) {
	record, err := s.Current(ctx, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	if record == nil || !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return nil, nil //nolint:nilnil // absent, out-of-scope, or stale attempt reports no exact match
	}
	return record, nil
}

// Commit atomically persists record into <StateRoot>/sandboxes/<uid>/meta.json.
// Intermediate create phases (Preparing, Starting) use atomic rename without
// fsync on the hot path; committed Running, TerminalFailed, and released states
// fsync both file and parent directory.
func (s *FileInstanceStore) Commit(ctx context.Context, record directvm.InstanceRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	uid := record.Config.Identity.SandboxUID
	if err := validateSandboxID(uid); err != nil {
		return err
	}
	if _, err := instancePhaseToVMPhase(record.Phase); err != nil {
		return err
	}
	if record.Attempt.Identity.SandboxUID != "" &&
		!runtimecontract.SameRuntimeIdentity(record.Attempt.Identity, record.Config.Identity) {
		return fmt.Errorf("%w: sandbox %s attempt identity (%s) disagrees with config identity (%s)",
			ErrInvalidConfig, uid, formatIdentitySummary(record.Attempt.Identity), formatIdentitySummary(record.Config.Identity))
	}
	if !s.inScope(record.Config.Identity) {
		return fmt.Errorf("%w: cannot commit out-of-scope sandbox %s (pod=%q ns=%q, store pod=%q ns=%q)",
			directvm.ErrIdentityMismatch, uid,
			record.Config.Identity.FastletPodUID, record.Config.Identity.Namespace,
			s.podUID, s.namespace)
	}

	unlock, err := s.lockSandbox(ctx, uid)
	if err != nil {
		return err
	}
	defer unlock()

	directory, err := sandboxDir(s.stateRoot, uid)
	if err != nil {
		return err
	}
	// Refuse to overwrite a corrupt, out-of-scope, or different-identity
	// attempt on disk; callers must explicitly Forget the previous attempt
	// before committing a new runtime identity for the same SandboxUID.
	existing, err := readStateLocked(directory, uid)
	if err != nil {
		return err
	}
	if existing != nil {
		if _, err := sandboxStateToRecord(s.stateRoot, existing, directory); err != nil {
			return err
		}
		if !s.inScope(existing.Config.Identity) {
			return fmt.Errorf("%w: refusing to overwrite out-of-scope sandbox %s in %s (recorded pod=%q ns=%q, store pod=%q ns=%q)",
				directvm.ErrIdentityMismatch, uid, directory,
				existing.Config.Identity.FastletPodUID, existing.Config.Identity.Namespace,
				s.podUID, s.namespace)
		}
		if !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, record.Config.Identity) {
			return fmt.Errorf("%w: refusing to overwrite sandbox %s in %s (recorded %s != requested %s)",
				directvm.ErrIdentityMismatch, uid, directory,
				formatIdentitySummary(existing.Config.Identity), formatIdentitySummary(record.Config.Identity))
		}
	}

	createdDir := existing == nil
	directory, err = ensureSandboxDir(s.stateRoot, uid)
	if err != nil {
		return fmt.Errorf("ensure sandbox %s directory: %w", uid, err)
	}
	state, err := recordToSandboxState(record, existing)
	if err != nil {
		if createdDir {
			_ = os.Remove(directory)
		}
		return err
	}
	if err := writeSandboxState(directory, state, shouldSyncRecord(record)); err != nil {
		if createdDir {
			_ = os.Remove(directory)
		}
		return fmt.Errorf("write sandbox %s state in %s: %w", uid, directory, err)
	}
	return nil
}

// Forget removes the sandbox directory only when the persisted identity matches
// identity exactly. Absent or uncommitted (missing meta.json without capture
// journal) directories return nil without deleting unowned paths; corrupt
// records fail closed; mismatched or out-of-scope identities return
// directvm.ErrIdentityMismatch without deleting the directory.
func (s *FileInstanceStore) Forget(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	uid := identity.SandboxUID
	directory, err := sandboxDir(s.stateRoot, uid)
	if err != nil {
		return err
	}
	unlock, err := s.lockSandbox(ctx, uid)
	if err != nil {
		return err
	}
	defer unlock()

	existing, err := readStateLocked(directory, uid)
	if err != nil {
		return err
	}
	if existing == nil {
		return nil
	}
	if _, err := sandboxStateToRecord(s.stateRoot, existing, directory); err != nil {
		return err
	}
	if !s.inScope(existing.Config.Identity) {
		return fmt.Errorf("%w: refusing to forget out-of-scope sandbox %s in %s (recorded pod=%q ns=%q, store pod=%q ns=%q)",
			directvm.ErrIdentityMismatch, uid, directory,
			existing.Config.Identity.FastletPodUID, existing.Config.Identity.Namespace,
			s.podUID, s.namespace)
	}
	if !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, identity) {
		return fmt.Errorf("%w: refusing to forget sandbox %s in %s (recorded %s != requested %s)",
			directvm.ErrIdentityMismatch, uid, directory,
			formatIdentitySummary(existing.Config.Identity), formatIdentitySummary(identity))
	}
	if err := removeSandboxDir(directory); err != nil {
		return fmt.Errorf("remove sandbox %s directory %s: %w", uid, directory, err)
	}
	return nil
}

// ConsumeDirtyEpoch atomically advances the sandbox's KVM dirty-tracking epoch
// and invalidates the active baseline before Firecracker CreateSnapshot resets
// the kernel dirty bitmap.
func (s *FileInstanceStore) ConsumeDirtyEpoch(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	snapshotID string,
	diffMemory bool,
) (string, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, false, err
	}
	uid := identity.SandboxUID
	directory, err := sandboxDir(s.stateRoot, uid)
	if err != nil {
		return "", 0, false, err
	}
	unlock, err := s.lockSandbox(ctx, uid)
	if err != nil {
		return "", 0, false, err
	}
	defer unlock()

	existing, err := readStateLocked(directory, uid)
	if err != nil {
		return "", 0, false, err
	}
	if existing == nil {
		return "", 0, false, fmt.Errorf("%w: %s", runtimecontract.ErrSandboxNotFound, uid)
	}
	if !s.inScope(existing.Config.Identity) || !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, identity) {
		return "", 0, false, fmt.Errorf("%w: sandbox %s identity changed before snapshot capture", directvm.ErrIdentityMismatch, uid)
	}
	snapshotType, epoch, trackingEnabled, changed := applyDirtyEpochConsumption(existing, snapshotID, diffMemory)
	if changed {
		if err := writeSandboxState(directory, existing, false); err != nil {
			return "", 0, false, fmt.Errorf("persist dirty-page tracking consumption: %w", err)
		}
	}
	return snapshotType, epoch, trackingEnabled, nil
}

// AdvanceDirtyBaseline atomically binds a live sandbox's dirty-page baseline to
// parent if and only if the sandbox still has the same runtime identity and
// matches epoch. Returns advanced=false when the sandbox was deleted, replaced,
// or already advanced to a newer snapshot epoch.
func (s *FileInstanceStore) AdvanceDirtyBaseline(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	epoch uint64,
	snapshotID string,
	parent ocitemplate.SnapfilesParent,
	localOnlyDigests []string,
	remoteConfirmed bool,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if epoch == 0 {
		return false, nil
	}
	if err := parent.Validate(); err != nil {
		return false, err
	}
	uid := identity.SandboxUID
	directory, err := sandboxDir(s.stateRoot, uid)
	if err != nil {
		return false, err
	}
	unlock, err := s.lockSandbox(ctx, uid)
	if err != nil {
		return false, err
	}
	defer unlock()

	existing, err := readStateLocked(directory, uid)
	if err != nil {
		return false, err
	}
	if existing == nil || !s.inScope(existing.Config.Identity) || !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, identity) {
		return false, nil
	}
	if !applyDirtyBaselineAdvance(existing, epoch, snapshotID, parent, localOnlyDigests, remoteConfirmed) {
		return false, nil
	}
	if err := writeSandboxState(directory, existing, false); err != nil {
		return false, fmt.Errorf("persist dirty-page baseline advance: %w", err)
	}
	return true, nil
}

func applyDirtyEpochConsumption(state *SandboxState, snapshotID string, diffMemory bool) (snapshotType string, epoch uint64, trackingEnabled bool, changed bool) {
	wasTracked := state.DirtyPagesTracked || (state.DirtyBaseline != nil && state.DirtyBaseline.TrackingEnabled)
	if wasTracked {
		var nextEpoch uint64 = 1
		if state.DirtyBaseline != nil {
			nextEpoch = state.DirtyBaseline.Epoch + 1
		}
		state.DirtyPagesTracked = false
		if state.Direct != nil && state.Direct.Prepared != nil &&
			state.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] == engineMetaBoolTrue {
			state.Direct.Prepared = clonePreparedWithDirtyTracking(state.Direct.Prepared, engineMetaBoolFalse)
		}
		state.DirtyBaseline = &DirtySnapshotBaseline{
			TrackingEnabled: true,
			Epoch:           nextEpoch,
			Ready:           false,
			SnapshotID:      snapshotID,
		}
		epoch = nextEpoch
		trackingEnabled = true
		changed = true
	}
	if diffMemory {
		return "Diff", epoch, trackingEnabled, changed
	}
	return "Full", epoch, trackingEnabled, changed
}

func applyDirtyBaselineAdvance(state *SandboxState, epoch uint64, snapshotID string, parent ocitemplate.SnapfilesParent, localOnlyDigests []string, remoteConfirmed bool) bool {
	if state == nil || state.DirtyBaseline == nil || !state.DirtyBaseline.TrackingEnabled || state.DirtyBaseline.Epoch != epoch {
		return false
	}
	state.DirtyBaseline.Ready = true
	state.DirtyBaseline.Parent = cloneSnapfilesParent(&parent)
	if remoteConfirmed || state.DirtyBaseline.RemoteConfirmed {
		state.DirtyBaseline.RemoteConfirmed = true
		state.DirtyBaseline.LocalOnlyDigests = nil
	} else {
		state.DirtyBaseline.RemoteConfirmed = false
		if len(localOnlyDigests) > 0 {
			state.DirtyBaseline.LocalOnlyDigests = append([]string(nil), localOnlyDigests...)
		} else {
			state.DirtyBaseline.LocalOnlyDigests = nil
		}
	}
	if snapshotID != "" {
		state.DirtyBaseline.SnapshotID = snapshotID
	}
	state.DirtyPagesTracked = true
	if state.Direct != nil && state.Direct.Prepared != nil &&
		state.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] != engineMetaBoolTrue {
		state.Direct.Prepared = clonePreparedWithDirtyTracking(state.Direct.Prepared, engineMetaBoolTrue)
	}
	return true
}

func (s *FileInstanceStore) inScope(identity fastletapi.SandboxIdentity) bool {
	if s.podUID != "" && identity.FastletPodUID != "" && identity.FastletPodUID != s.podUID {
		return false
	}
	if s.namespace != "" && identity.Namespace != "" && identity.Namespace != s.namespace {
		return false
	}
	return true
}

func (s *FileInstanceStore) lockSandbox(ctx context.Context, sandboxUID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.locksMu.Lock()
	entry := s.locks[sandboxUID]
	if entry == nil {
		entry = &instanceLockEntry{ch: make(chan struct{}, 1)}
		s.locks[sandboxUID] = entry
	}
	entry.refs++
	s.locksMu.Unlock()

	select {
	case entry.ch <- struct{}{}:
		return func() {
			<-entry.ch
			s.releaseLockRef(sandboxUID, entry)
		}, nil
	case <-ctx.Done():
		s.releaseLockRef(sandboxUID, entry)
		return nil, ctx.Err()
	}
}

func (s *FileInstanceStore) releaseLockRef(sandboxUID string, entry *instanceLockEntry) {
	s.locksMu.Lock()
	entry.refs--
	if entry.refs == 0 && s.locks[sandboxUID] == entry {
		delete(s.locks, sandboxUID)
	}
	s.locksMu.Unlock()
}

// readStateLocked loads meta.json while holding the per-UID lock.
//
// <StateRoot>/sandboxes/ is shared across all Fastlet Pods on the node, so a
// directory without meta.json (sibling Pod between ensureSandboxDir and rename
// or mid-RemoveAll, or a legacy pre-boot residue) represents no committed
// sandbox and returns (nil, nil), matching loadState and image GC. An orphaned
// rootfs-capture journal without meta.json still fails closed because an active
// capture fence cannot be attributed.
func readStateLocked(directory, sandboxUID string) (*SandboxState, error) {
	state, err := loadState(directory)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Stat(directory); errors.Is(statErr, os.ErrNotExist) {
				return nil, nil //nolint:nilnil // absent directory indicates no persisted sandbox
			} else if statErr != nil {
				return nil, fmt.Errorf("stat sandbox %s directory %s: %w", sandboxUID, directory, statErr)
			}
			captureDir := filepath.Join(directory, "rootfs-capture")
			if _, captureErr := os.Lstat(captureDir); captureErr == nil {
				return nil, fmt.Errorf("incomplete sandbox %s directory %s has %s without %s: %w", sandboxUID, directory, "rootfs-capture", sandboxMetaName, err)
			} else if !errors.Is(captureErr, os.ErrNotExist) {
				return nil, fmt.Errorf("stat sandbox %s capture journal %s: %w", sandboxUID, captureDir, captureErr)
			}
			return nil, nil //nolint:nilnil // directory without meta.json has no committed sandbox state
		}
		return nil, fmt.Errorf("read sandbox %s state in %s: %w", sandboxUID, directory, err)
	}
	if state.Config.Identity.SandboxUID != sandboxUID {
		return nil, fmt.Errorf("%w: sandbox directory %s contains mismatched sandbox UID %q",
			ErrInvalidConfig, directory, state.Config.Identity.SandboxUID)
	}
	return state, nil
}

func shouldSyncRecord(record directvm.InstanceRecord) bool {
	if record.ResourcesReleased || record.RWORecoveryAll || len(record.RWORecoveryClaims) > 0 {
		return true
	}
	switch record.Phase {
	case directvm.InstancePhaseRunning, directvm.InstancePhaseReaping, directvm.InstancePhaseTerminalFailed:
		return true
	default:
		return false
	}
}

func instancePhaseToVMPhase(phase directvm.InstancePhase) (VMPhase, error) {
	switch phase {
	case directvm.InstancePhasePreparing, directvm.InstancePhaseStarting:
		return PhaseStarting, nil
	case directvm.InstancePhaseRunning:
		return PhaseRunning, nil
	case directvm.InstancePhaseReaping:
		return PhaseStopped, nil
	case directvm.InstancePhaseTerminalFailed:
		return PhaseFailed, nil
	default:
		return "", fmt.Errorf("%w: invalid directvm instance phase %q", ErrInvalidConfig, phase)
	}
}

func recordToSandboxState(record directvm.InstanceRecord, existing *SandboxState) (*SandboxState, error) {
	vmPhase, err := instancePhaseToVMPhase(record.Phase)
	if err != nil {
		return nil, err
	}

	state := &SandboxState{
		Config:           record.Config,
		Allocation:       record.Allocation,
		Phase:            vmPhase,
		PID:              record.PID,
		APIAddress:       record.Attempt.ControlEndpoint,
		CreatedAt:        record.CreatedAt,
		FailureMessage:   record.FailureMessage,
		InfraServices:    record.InfraServices,
		InfraDiagnostics: record.InfraDiagnostics,
		Volumes:          clonePersistedVolumes(record.Volumes),
		Direct: &directInstanceEnvelope{
			Attempt:                    record.Attempt,
			Phase:                      record.Phase,
			Source:                     record.Source,
			Prepared:                   record.Prepared,
			SeparateDisk:               record.SeparateDisk,
			CgroupPath:                 record.CgroupPath,
			UserProcessStartedAt:       record.UserProcessStartedAt,
			UserProcessStartSource:     record.UserProcessStartSource,
			PendingPlatformStateImport: record.PendingPlatformStateImport,
			RecoveryRequired:           record.RecoveryRequired,
			BootRecoveryPending:        record.BootRecoveryPending,
			CaptureFenced:              record.CaptureFenced,
			PausedForCheckpoint:        record.PausedForCheckpoint,
			PendingCheckpointExport:    record.PendingCheckpointExport,
			PausedVolumes:              clonePausedVolumeHandles(record.PausedVolumes),
			RollbackCheckpointVolumes:  record.RollbackCheckpointVolumes,
			RWORecoveryAll:             record.RWORecoveryAll,
			RWORecoveryClaims:          slices.Clone(record.RWORecoveryClaims),
			ResourcesReleased:          record.ResourcesReleased,
		},
	}

	if record.Prepared != nil {
		populateLegacyBootFields(state, record.Prepared.Boot)
	}

	sameAttempt := existing != nil && runtimecontract.SameRuntimeIdentity(existing.Config.Identity, record.Config.Identity)
	if sameAttempt {
		mergePreservedLegacyFields(state, existing)
	}
	if record.BootRecoveryPending {
		if sameAttempt && existing.BootRecoveryError != "" {
			state.BootRecoveryError = existing.BootRecoveryError
		} else if record.FailureMessage != "" {
			state.BootRecoveryError = record.FailureMessage
		} else {
			state.BootRecoveryError = "boot recovery pending"
		}
	}

	return state, nil
}

func sandboxStateToRecord(stateRoot string, state *SandboxState, directory string) (directvm.InstanceRecord, error) {
	if state.Direct != nil {
		return directEnvelopeToRecord(state, directory)
	}
	return legacyStateToRecord(stateRoot, state, directory)
}

func directEnvelopeToRecord(state *SandboxState, directory string) (directvm.InstanceRecord, error) {
	env := state.Direct
	expectedVMPhase, err := instancePhaseToVMPhase(env.Phase)
	if err != nil {
		return directvm.InstanceRecord{}, fmt.Errorf("invalid direct record in %s: %w", directory, err)
	}
	if expectedVMPhase != state.Phase {
		return directvm.InstanceRecord{}, fmt.Errorf("%w: direct phase %q (expected top-level %q) diverges from top-level phase %q in %s",
			ErrInvalidConfig, env.Phase, expectedVMPhase, state.Phase, directory)
	}
	if env.Attempt.Identity.SandboxUID != "" &&
		!runtimecontract.SameRuntimeIdentity(env.Attempt.Identity, state.Config.Identity) {
		return directvm.InstanceRecord{}, fmt.Errorf("%w: direct attempt identity in %s disagrees with config identity",
			ErrInvalidConfig, directory)
	}

	attempt := env.Attempt
	if attempt.Identity.SandboxUID == "" {
		attempt.Identity = state.Config.Identity
	}
	if attempt.Dir == "" {
		attempt.Dir = directory
	}
	if attempt.ContainerID == "" {
		attempt.ContainerID = defaultContainerID(state.Config.Identity)
	}
	if attempt.ControlEndpoint == "" {
		attempt.ControlEndpoint = state.APIAddress
	}

	prepared := env.Prepared
	if !state.DirtyPagesTracked && prepared != nil &&
		prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] == engineMetaBoolTrue {
		prepared = clonePreparedWithDirtyTracking(prepared, engineMetaBoolFalse)
	}

	return directvm.InstanceRecord{
		Attempt:                    attempt,
		Config:                     state.Config,
		Phase:                      env.Phase,
		Source:                     env.Source,
		Prepared:                   prepared,
		SeparateDisk:               env.SeparateDisk,
		Allocation:                 state.Allocation,
		CgroupPath:                 env.CgroupPath,
		PID:                        state.PID,
		CreatedAt:                  state.CreatedAt,
		UserProcessStartedAt:       env.UserProcessStartedAt,
		UserProcessStartSource:     env.UserProcessStartSource,
		InfraServices:              state.InfraServices,
		InfraDiagnostics:           state.InfraDiagnostics,
		Volumes:                    clonePersistedVolumes(state.Volumes),
		PendingPlatformStateImport: env.PendingPlatformStateImport,
		RecoveryRequired:           env.RecoveryRequired,
		BootRecoveryPending:        env.BootRecoveryPending,
		CaptureFenced:              env.CaptureFenced,
		PausedForCheckpoint:        env.PausedForCheckpoint,
		PendingCheckpointExport:    env.PendingCheckpointExport,
		PausedVolumes:              clonePausedVolumeHandles(env.PausedVolumes),
		RollbackCheckpointVolumes:  env.RollbackCheckpointVolumes,
		RWORecoveryAll:             env.RWORecoveryAll,
		RWORecoveryClaims:          slices.Clone(env.RWORecoveryClaims),
		FailureMessage:             state.FailureMessage,
		ResourcesReleased:          env.ResourcesReleased,
	}, nil
}

// legacyStateToRecord upgrades a pre-DirectVM meta.json record into a
// directvm.InstanceRecord without losing ownership, allocation, or recovery
// signals during an in-place Fastlet Pod upgrade.
func legacyStateToRecord(stateRoot string, state *SandboxState, directory string) (directvm.InstanceRecord, error) {
	var (
		phase             directvm.InstancePhase
		resourcesReleased bool
	)
	switch state.Phase {
	case PhaseStarting:
		phase = directvm.InstancePhaseStarting
	case PhaseRunning:
		phase = directvm.InstancePhaseRunning
	case PhaseStopped:
		// Map legacy Stopped to non-terminal Running so Coordinator.Recover
		// confirms exit via VMM.Inspect and runs full teardown rather than
		// dropping allocated resources without verification.
		phase = directvm.InstancePhaseRunning
	case PhaseFailed:
		phase = directvm.InstancePhaseTerminalFailed
		resourcesReleased = state.PID == 0 && state.APIAddress == "" && state.Allocation.Network.SlotID == ""
	default:
		return directvm.InstanceRecord{}, fmt.Errorf("%w: unknown legacy sandbox phase %q in %s",
			ErrInvalidConfig, state.Phase, directory)
	}

	source := deriveLegacySource(state.Config.Desired)
	prepared := deriveLegacyPreparedBoot(state, source)
	separateDisk, attachedDisk := deriveLegacyDiskAttachment(state, directory, source, resourcesReleased)
	if attachedDisk != nil {
		if prepared == nil {
			prepared = &directvm.PreparedBoot{Source: source}
		}
		prepared.AttachedRootDisk = attachedDisk
	}

	var (
		pendingImport    bool
		recoveryRequired bool
	)
	if state.Phase == PhaseStarting {
		carriedFiles, pending, fence := resolveLegacyPendingPlatformState(stateRoot, state, source)
		pendingImport = pending
		recoveryRequired = fence
		if len(carriedFiles) > 0 {
			if prepared == nil {
				prepared = &directvm.PreparedBoot{Source: source}
			}
			prepared.PlatformState = carriedFiles
		}
	}

	record := directvm.InstanceRecord{
		Attempt: directvm.VMRef{
			Identity:        state.Config.Identity,
			Dir:             directory,
			ContainerID:     defaultContainerID(state.Config.Identity),
			ControlEndpoint: state.APIAddress,
		},
		Config:                     state.Config,
		Volumes:                    clonePersistedVolumes(state.Volumes),
		Phase:                      phase,
		Source:                     source,
		Prepared:                   prepared,
		SeparateDisk:               separateDisk,
		Allocation:                 state.Allocation,
		PID:                        state.PID,
		CreatedAt:                  state.CreatedAt,
		InfraServices:              state.InfraServices,
		InfraDiagnostics:           state.InfraDiagnostics,
		PendingPlatformStateImport: pendingImport,
		RecoveryRequired:           recoveryRequired,
		BootRecoveryPending:        state.BootRecoveryError != "",
		FailureMessage:             state.FailureMessage,
		ResourcesReleased:          resourcesReleased,
	}
	return record, nil
}

// resolveLegacyPendingPlatformState checks whether an interrupted legacy
// PhaseStarting VM still needs vault/policy carry imported before adoption into
// Running (matching finishVerifiedRootfsAdoption / restore import semantics).
//
// When the committed native cache manifest proves carried files exist and pass
// size/sha256 provenance checks, their paths are returned with pendingImport=true
// so Coordinator.Recover imports them before committing Running. When carry
// provenance cannot be verified in the store (OCI bundle, corrupt/missing
// manifest on RootfsOnly/Restore, or failed carry verification), it retains
// RecoveryRequired=true so adoption never silently skips carried state.
func resolveLegacyPendingPlatformState(
	stateRoot string,
	state *SandboxState,
	source directvm.ArtifactRef,
) (carried map[runtimecontract.StateKind]string, pendingImport, recoveryRequired bool) {
	desired := state.Config.Desired
	requiresProvenance := desired.RootfsBootDigest != "" || desired.Restore != nil

	ref, err := restoreReference(desired)
	if err != nil {
		if requiresProvenance {
			return nil, true, true
		}
		return nil, false, false
	}
	if ref == "" {
		ref = source.Ref
	}
	if isOCICheckpointOrTemplateRef(ref) {
		return nil, true, true
	}
	if ref == "" || stateRoot == "" {
		if requiresProvenance {
			return nil, true, true
		}
		return nil, false, false
	}

	manifestFile := cachedManifestPath(stateRoot, ref)
	raw, err := os.ReadFile(manifestFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !requiresProvenance {
			return nil, false, false
		}
		return nil, true, true
	}
	document, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, true, true
	}
	if document.Platform == nil || len(document.Platform.StateFiles) == 0 {
		return nil, false, false
	}

	bundleDir := filepath.Dir(manifestFile)
	specs := []struct {
		kind     runtimecontract.StateKind
		name     string
		maxBytes int64
	}{
		{runtimecontract.StateKindVault, vaultBundleName, maxVaultBundleBytes},
		{runtimecontract.StateKindPolicy, policyBundleName, maxPolicyBundleBytes},
	}
	files := make(map[runtimecontract.StateKind]string, len(specs))
	for _, spec := range specs {
		entry, listed := document.Platform.StateFiles[spec.name]
		if !listed {
			continue
		}
		path := filepath.Join(bundleDir, spec.name)
		if !verifyLegacyCarryFile(path, entry, spec.maxBytes) {
			return nil, true, true
		}
		files[spec.kind] = path
	}
	if len(files) == 0 {
		return nil, false, false
	}
	return files, true, false
}

func verifyLegacyCarryFile(path string, expected artifacts.ManifestFile, maxBytes int64) bool {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxBytes {
		return false
	}
	if expected.SizeBytes > 0 && info.Size() != expected.SizeBytes {
		return false
	}
	data, err := os.ReadFile(path)
	if err != nil || int64(len(data)) > maxBytes {
		return false
	}
	if expected.SHA256 != "" && artifacts.SHA256Of(data) != expected.SHA256 {
		return false
	}
	return true
}

// deriveLegacyDiskAttachment reconstructs the writable root disk from a legacy
// Firecracker layout so adopted VMs keep snapshot and teardown disk ownership.
// Native file-backed rootfs.img maps to SeparateDisk (owned by InstanceStorage);
// OCI/OverlayBD rootfs.dev maps to AttachedRootDisk (owned by ArtifactStore).
func deriveLegacyDiskAttachment(
	state *SandboxState,
	directory string,
	source directvm.ArtifactRef,
	resourcesReleased bool,
) (separate, attached *directvm.DiskAttachment) {
	if resourcesReleased {
		return nil, nil
	}
	isOCI := isOCICheckpointOrTemplateRef(source.Ref) ||
		(state.BootMachine != nil && filepath.Base(state.BootMachine.RootfsDrivePath) == rootfsDeviceName)
	if isOCI {
		for _, candidate := range legacyDiskCandidates(state, directory, rootfsDeviceName) {
			info, err := os.Lstat(candidate)
			if err != nil || info.IsDir() {
				continue
			}
			device := candidate
			if info.Mode()&os.ModeSymlink != 0 {
				if target, linkErr := os.Readlink(candidate); linkErr == nil && target != "" {
					device = target
				}
			}
			return nil, &directvm.DiskAttachment{
				Ref: directvm.DiskRef{
					Identity: state.Config.Identity,
					Path:     candidate,
					Device:   device,
					Provider: legacyOCIDiskProvider,
				},
				Path: candidate,
			}
		}
		return nil, nil
	}
	for _, candidate := range legacyDiskCandidates(state, directory, instanceRootfsName) {
		info, err := os.Stat(candidate)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		return &directvm.DiskAttachment{
			Ref: directvm.DiskRef{
				Identity: state.Config.Identity,
				Path:     candidate,
				Provider: captureBackendNative,
			},
			Path: candidate,
		}, nil
	}
	return nil, nil
}

func legacyDiskCandidates(state *SandboxState, directory, filename string) []string {
	candidates := make([]string, 0, 2)
	if state.APIAddress != "" {
		// Covers both jailed (<jailRoot>/api.sock) and unjailed (<sandboxDir>/api.sock).
		candidates = append(candidates, filepath.Join(filepath.Dir(state.APIAddress), filename))
	}
	fallback := filepath.Join(directory, filename)
	if len(candidates) == 0 || candidates[0] != fallback {
		candidates = append(candidates, fallback)
	}
	return candidates
}

func deriveLegacySource(desired fastletapi.SandboxDesiredSpec) directvm.ArtifactRef {
	if desired.Restore != nil && (desired.Restore.ManifestRef != "" || desired.Restore.ArtifactDigest != "") {
		return directvm.ArtifactRef{
			Ref:    desired.Restore.ManifestRef,
			Digest: desired.Restore.ArtifactDigest,
		}
	}
	ref := directvm.ArtifactRef{
		Ref:    desired.Image,
		Digest: desired.RootfsBootDigest,
	}
	if desired.RootfsBootDigest != "" {
		ref.Mode = fastletapi.SnapshotModeRootfsOnly
	}
	return ref
}

func deriveLegacyPreparedBoot(state *SandboxState, source directvm.ArtifactRef) *directvm.PreparedBoot {
	if !state.BootPCIEnabled && state.BootMachine == nil && state.BootKernelSHA256 == "" &&
		state.VMM == nil && state.BootCompatibility == nil && !state.DirtyPagesTracked {
		return nil
	}
	boot := directvm.BootParameters{
		KernelSHA256: state.BootKernelSHA256,
	}
	if state.BootMachine != nil {
		boot.VCPUCount = state.BootMachine.VCPUCount
		boot.MemoryMiB = state.BootMachine.MemoryMiB
		boot.RootfsSizeMiB = state.BootMachine.RootfsSizeMiB
		boot.RootfsDriveID = state.BootMachine.RootfsDriveID
		boot.RootfsDrivePath = state.BootMachine.RootfsDrivePath
	}
	meta := make(map[string]string)
	if state.VMM != nil {
		if state.VMM.Version != "" {
			meta[engineMetaVMMVersion] = state.VMM.Version
		}
		if state.VMM.BinaryPath != "" {
			meta[engineMetaVMMBinaryPath] = state.VMM.BinaryPath
		}
		if state.VMM.JailerPath != "" {
			meta[engineMetaVMMJailerPath] = state.VMM.JailerPath
		}
	}
	if state.BootPCIEnabled {
		meta[EngineMetadataPCIEnabled] = engineMetaBoolTrue
	}
	if state.DirtyPagesTracked {
		meta[engineMetaDirtyPagesTracked] = engineMetaBoolTrue
	}
	if state.BootCompatibility != nil {
		if raw, err := json.Marshal(state.BootCompatibility); err == nil {
			meta[engineMetaBootCompatibility] = string(raw)
		}
	}
	if len(meta) > 0 {
		boot.EngineMetadata = meta
	}
	return &directvm.PreparedBoot{
		Source: source,
		Boot:   boot,
	}
}

func populateLegacyBootFields(state *SandboxState, boot directvm.BootParameters) {
	state.BootPCIEnabled = boot.EngineMetadata[EngineMetadataPCIEnabled] == engineMetaBoolTrue
	if boot.KernelSHA256 != "" {
		state.BootKernelSHA256 = boot.KernelSHA256
	}
	if boot.VCPUCount > 0 || boot.MemoryMiB > 0 || boot.RootfsSizeMiB > 0 ||
		boot.RootfsDriveID != "" || boot.RootfsDrivePath != "" {
		state.BootMachine = &artifacts.VMMachine{
			PCIEnabled:      state.BootPCIEnabled,
			VCPUCount:       boot.VCPUCount,
			MemoryMiB:       boot.MemoryMiB,
			RootfsSizeMiB:   boot.RootfsSizeMiB,
			RootfsDriveID:   boot.RootfsDriveID,
			RootfsDrivePath: boot.RootfsDrivePath,
		}
	}
	if len(boot.EngineMetadata) == 0 {
		return
	}
	ver := boot.EngineMetadata[engineMetaVMMVersion]
	bin := boot.EngineMetadata[engineMetaVMMBinaryPath]
	jailer := boot.EngineMetadata[engineMetaVMMJailerPath]
	if ver != "" || bin != "" || jailer != "" {
		state.VMM = &firecrackervmm.Selection{
			Version:    ver,
			BinaryPath: bin,
			JailerPath: jailer,
		}
	}
	if boot.EngineMetadata[engineMetaDirtyPagesTracked] == engineMetaBoolTrue {
		state.DirtyPagesTracked = true
	}
	if raw := boot.EngineMetadata[engineMetaBootCompatibility]; raw != "" {
		var compat artifacts.SnapshotCompatibility
		if err := json.Unmarshal([]byte(raw), &compat); err == nil {
			state.BootCompatibility = &compat
		}
	}
}

func mergePreservedLegacyFields(dst, existing *SandboxState) {
	if dst.VMM == nil {
		dst.VMM = existing.VMM
	}
	if dst.BootMachine == nil {
		dst.BootMachine = existing.BootMachine
	}
	if dst.Direct.Prepared == nil {
		dst.BootPCIEnabled = existing.BootPCIEnabled
	}
	if dst.BootKernelSHA256 == "" {
		dst.BootKernelSHA256 = existing.BootKernelSHA256
	}
	if dst.BootCompatibility == nil {
		dst.BootCompatibility = existing.BootCompatibility
	}
	if existing.DirtyBaseline != nil {
		dst.DirtyBaseline = cloneDirtySnapshotBaseline(existing.DirtyBaseline)
	}
	// DirtyPagesTracked reflects whether the current dirty-page baseline is
	// ready for a Diff capture. Once boot metadata has been persisted, a
	// consumed (unready) state stays false across stale boot-time Commits, while
	// an epoch-advanced ready baseline stays true across stale consumed Commits.
	if existing.DirtyBaseline != nil {
		if existing.DirtyBaseline.Ready {
			dst.DirtyPagesTracked = true
			if dst.Direct != nil && dst.Direct.Prepared != nil &&
				dst.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] != engineMetaBoolTrue {
				dst.Direct.Prepared = clonePreparedWithDirtyTracking(dst.Direct.Prepared, engineMetaBoolTrue)
			}
		} else {
			dst.DirtyPagesTracked = false
			if dst.Direct != nil && dst.Direct.Prepared != nil &&
				dst.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] == engineMetaBoolTrue {
				dst.Direct.Prepared = clonePreparedWithDirtyTracking(dst.Direct.Prepared, engineMetaBoolFalse)
			}
		}
	} else if dirtyTrackingInitialized(existing) {
		if !existing.DirtyPagesTracked {
			dst.DirtyPagesTracked = false
			if dst.Direct != nil && dst.Direct.Prepared != nil &&
				dst.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] == engineMetaBoolTrue {
				dst.Direct.Prepared = clonePreparedWithDirtyTracking(dst.Direct.Prepared, engineMetaBoolFalse)
			}
		} else if !explicitDirtyTrackingDisabled(dst) {
			dst.DirtyPagesTracked = true
		}
	}
	if dst.StageDurations == nil {
		dst.StageDurations = existing.StageDurations
	}
}

func dirtyTrackingInitialized(existing *SandboxState) bool {
	return existing.Direct == nil || existing.Direct.Prepared != nil
}

func explicitDirtyTrackingDisabled(state *SandboxState) bool {
	if state.Direct == nil || state.Direct.Prepared == nil {
		return false
	}
	return state.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked] == engineMetaBoolFalse
}

func clonePreparedWithDirtyTracking(prepared *directvm.PreparedBoot, value string) *directvm.PreparedBoot {
	copied := *prepared
	meta := make(map[string]string, len(prepared.Boot.EngineMetadata))
	for k, v := range prepared.Boot.EngineMetadata {
		meta[k] = v
	}
	meta[engineMetaDirtyPagesTracked] = value
	copied.Boot.EngineMetadata = meta
	return &copied
}

func defaultContainerID(identity fastletapi.SandboxIdentity) string {
	if identity.RuntimeInstanceID != "" {
		return identity.RuntimeInstanceID
	}
	return identity.SandboxUID
}

func formatIdentitySummary(id fastletapi.SandboxIdentity) string {
	return fmt.Sprintf("ns=%q name=%q pod=%q gen=%d attempt=%d runtimeId=%q routeGen=%d",
		id.Namespace, id.Name, id.FastletPodUID, id.InstanceGeneration,
		id.AssignmentAttempt, id.RuntimeInstanceID, id.RouteGeneration)
}
