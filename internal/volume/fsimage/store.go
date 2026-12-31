package fsimage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
)

const maxClaimLockRetries = 8

var (
	errClaimLockStale     = errors.New("claim directory replaced while acquiring lock")
	errROPrepareNeedsExcl = errors.New("read-only prepare requires exclusive control lock")
	errStoreClosed        = errors.New("volume store is closed")
)

// StoreConfig configures a reusable file-backed VolumeDriver engine.
type StoreConfig struct {
	DriverKind volumecontract.DriverKind
	MountPath  string
	NodeName   string
	IOEngine   string
	Locker     Locker
	Provision  ProvisionOptions
	// CheckMountReady, when non-nil, is invoked before mutating operations such
	// as Prepare/PrepareResume/Recover so an unmounted host path cannot silently
	// write onto the host root filesystem.
	CheckMountReady func() error
	// OnLeaseConflict, when non-nil, is invoked by Prepare after dropping both
	// leases/.ctl.lock and <claimDir>/lock whenever residual leases block
	// admission so Fastlet can ask NodeJanitor for fenced dead-lease recovery.
	OnLeaseConflict func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error
	// ForeignLeaseStaleAfter controls how old an unlocked foreign-node lease (or
	// leftover staged .deleting-* directory) must be before ReconcileOrphans
	// sweeps it. Zero defaults to DefaultForeignLeaseStaleAfter (15m).
	ForeignLeaseStaleAfter time.Duration
	Now                    func() time.Time
}

type handleKey struct {
	namespace  string
	claimName  string
	sandboxUID string
}

type sandboxFence struct {
	instanceGeneration int64
	assignmentAttempt  int64
	runtimeInstanceID  string
	fastletPodUID      string
}

func fenceFromIdentity(owner fastletapi.SandboxIdentity) sandboxFence {
	return sandboxFence{
		instanceGeneration: owner.InstanceGeneration,
		assignmentAttempt:  owner.AssignmentAttempt,
		runtimeInstanceID:  owner.RuntimeInstanceID,
		fastletPodUID:      owner.FastletPodUID,
	}
}

func fenceFromLease(rec LeaseRecord) sandboxFence {
	return sandboxFence{
		instanceGeneration: rec.InstanceGeneration,
		assignmentAttempt:  rec.AssignmentAttempt,
		runtimeInstanceID:  rec.RuntimeInstanceID,
		fastletPodUID:      rec.FastletPodUID,
	}
}

func (f sandboxFence) canResumeTo(next sandboxFence) bool {
	if next.instanceGeneration > f.instanceGeneration {
		return true
	}
	if next.instanceGeneration < f.instanceGeneration {
		return false
	}
	if next.assignmentAttempt > f.assignmentAttempt {
		return true
	}
	if next.assignmentAttempt < f.assignmentAttempt {
		return false
	}
	return next == f
}

func leaseRecordFor(owner fastletapi.SandboxIdentity, node, cacheType string, state LeaseState, epoch uint64, updatedAt time.Time) LeaseRecord {
	return LeaseRecord{
		SandboxUID:         owner.SandboxUID,
		SandboxName:        owner.Name,
		InstanceGeneration: owner.InstanceGeneration,
		AssignmentAttempt:  owner.AssignmentAttempt,
		RuntimeInstanceID:  owner.RuntimeInstanceID,
		FastletPodUID:      owner.FastletPodUID,
		Node:               node,
		CacheType:          cacheType,
		State:              state,
		Epoch:              epoch,
		UpdatedAt:          updatedAt,
	}
}

type activeHandle struct {
	lock          LockHandle
	readOnly      bool
	cacheType     string
	needsRecovery bool
	fence         sandboxFence
}

// Store implements the shared fsimage VolumeDriver lifecycle (seed cloning,
// superblock UUID stamping, meta.json v1 persistence, data-plane seatbelt
// locks, RWO/ROX leases, pause/resume epoch fencing, recovery, and safe
// autoDelete cleanup).
type Store struct {
	kind                   volumecontract.DriverKind
	layout                 Layout
	nodeName               string
	ioEngine               string
	locker                 Locker
	provision              ProvisionOptions
	checkMountReady        func() error
	onLeaseConflict        func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error
	foreignLeaseStaleAfter time.Duration
	now                    func() time.Time
	syncPath               func(string) error

	mu          sync.Mutex
	closed      bool
	handles     map[handleKey]*activeHandle
	handleOrder []handleKey
}

var _ volumecontract.VolumeOrphanReconciler = (*Store)(nil)

func NewStore(cfg StoreConfig) (*Store, error) {
	if cfg.DriverKind == "" {
		return nil, fmt.Errorf("%w: driver kind is required", volumecontract.ErrInvalidVolumeRequest)
	}
	if cfg.MountPath == "" {
		return nil, fmt.Errorf("%w: volume mount path is required", volumecontract.ErrInvalidVolumeRequest)
	}
	locker := cfg.Locker
	if locker == nil {
		locker = NewOFDLocker()
	}
	ioEngine := cfg.IOEngine
	if ioEngine == "" {
		ioEngine = volumecontract.IOEngineSync
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	syncPath := forceSyncPath
	if cfg.DriverKind == "posix" {
		// Local kernel VFS mounts have no remote server attribute/dentry cache.
		syncPath = nil
	}
	return &Store{
		kind:                   cfg.DriverKind,
		layout:                 Layout{Root: cfg.MountPath},
		nodeName:               cfg.NodeName,
		ioEngine:               ioEngine,
		locker:                 locker,
		provision:              cfg.Provision,
		checkMountReady:        cfg.CheckMountReady,
		onLeaseConflict:        cfg.OnLeaseConflict,
		foreignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
		now:                    nowFn,
		syncPath:               syncPath,
		handles:                make(map[handleKey]*activeHandle),
	}, nil
}

func (s *Store) Name() volumecontract.DriverKind {
	return s.kind
}

func (s *Store) Layout() Layout {
	return s.layout
}

// EnsureSeeds initializes missing read-only ext4 seed images under
// <mountPath>/.seeds/ using this store's configured Locker and mount guards.
func (s *Store) EnsureSeeds(ctx context.Context, sizes []int64) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return errStoreClosed
	}
	return EnsureSeeds(ctx, s.layout, s.locker, sizes, s.provision)
}

func (s *Store) Locker() Locker {
	return s.locker
}

func (s *Store) Prepare(ctx context.Context, owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest) (volumecontract.PreparedVolume, error) {
	if err := s.checkOpen(); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if err := s.verifyMountReady(); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if err := validatePrepareRequest(owner, req); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	cacheType, err := normalizeCacheType(req.CacheType)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}

	prepared, leaseConflict, err := s.prepareOnce(ctx, owner, req, cacheType)
	if err == nil || !leaseConflict || s.onLeaseConflict == nil {
		return prepared, err
	}

	// Both leases/.ctl.lock and <claimDir>/lock have been unlocked by prepareOnce
	// before calling NodeJanitor so a held ROX shared lock never blocks
	// NodeJanitor's non-blocking exclusive lock with self-EAGAIN.
	reconcileErr := s.onLeaseConflict(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace: owner.Namespace,
		ClaimName: req.ClaimName,
	})
	if reconcileErr != nil {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w (dead-lease verification failed: %w)", err, reconcileErr)
	}
	prepared, _, err = s.prepareOnce(ctx, owner, req, cacheType)
	return prepared, err
}

func (s *Store) prepareOnce(ctx context.Context, owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest, cacheType string) (volumecontract.PreparedVolume, bool, error) {
	key := handleKey{namespace: owner.Namespace, claimName: req.ClaimName, sandboxUID: owner.SandboxUID}
	if existing, ok := s.getHandle(key); ok {
		prepared, err := s.prepareAlreadyHeld(owner, req, existing, cacheType)
		return prepared, false, err
	}

	alreadyProvisioned, err := s.preflightPrepareExistence(owner.Namespace, req)
	if err != nil {
		return volumecontract.PreparedVolume{}, false, err
	}

	if req.ReadOnly && alreadyProvisioned {
		prepared, leaseConflict, prepErr := s.prepareWithControlLock(ctx, key, owner, req, cacheType, LockShared)
		if !errors.Is(prepErr, errROPrepareNeedsExcl) {
			return prepared, leaseConflict, prepErr
		}
	}
	return s.prepareWithControlLock(ctx, key, owner, req, cacheType, LockExclusive)
}

func (s *Store) prepareWithControlLock(
	ctx context.Context,
	key handleKey,
	owner fastletapi.SandboxIdentity,
	req volumecontract.VolumeRequest,
	cacheType string,
	ctlMode LockMode,
) (volumecontract.PreparedVolume, bool, error) {
	claimLock, ctlLock, err := s.acquireClaimAndControlLocks(ctx, owner.Namespace, req.ClaimName, req.ReadOnly, req.CreateIfNotExists, ctlMode)
	if err != nil {
		return volumecontract.PreparedVolume{}, false, err
	}

	keepLock := false
	cleanupOrphanDir := false
	defer func() {
		if ctlLock != nil {
			_ = ctlLock.Unlock()
		}
		if !keepLock && claimLock != nil {
			_ = claimLock.Unlock()
		}
		if cleanupOrphanDir {
			s.cleanupEmptyClaimDir(owner.Namespace, req.ClaimName)
		}
	}()

	if existing, ok := s.getHandle(key); ok {
		prepared, err := s.prepareAlreadyHeld(owner, req, existing, cacheType)
		return prepared, false, err
	}

	now := s.now().UTC()
	var meta ClaimMeta
	if ctlMode == LockShared {
		var sharedErr error
		meta, cleanupOrphanDir, sharedErr = s.prepareExistingReadOnlyUnderSharedCtl(owner, req, cacheType, now)
		if sharedErr != nil {
			leaseConflict := errors.Is(sharedErr, volumecontract.ErrVolumeInUse) && !errors.Is(sharedErr, volumecontract.ErrVolumeRecoveryRequired)
			return volumecontract.PreparedVolume{}, leaseConflict, sharedErr
		}
	} else {
		var exclConflict bool
		meta, cleanupOrphanDir, exclConflict, err = s.prepareExclusiveUnderControlLock(ctx, owner, req, cacheType, now)
		if err != nil {
			return volumecontract.PreparedVolume{}, exclConflict, err
		}
	}

	newHandle := &activeHandle{
		lock:          claimLock,
		readOnly:      req.ReadOnly,
		cacheType:     cacheType,
		needsRecovery: !req.ReadOnly && meta.NeedsRecovery,
		fence:         fenceFromIdentity(owner),
	}
	prev, installed, err := s.installHandle(key, newHandle)
	if err != nil {
		return volumecontract.PreparedVolume{}, false, err
	}
	if !installed {
		// Another concurrent retry already installed a live lock handle for
		// this key; keep the existing lock and let defer unlock our duplicate fd.
		if prev.fence != newHandle.fence {
			return volumecontract.PreparedVolume{}, false, fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, req.ClaimName)
		}
		if prev.readOnly != req.ReadOnly {
			return volumecontract.PreparedVolume{}, false, fmt.Errorf("%w: sandbox %q already holds claim %q with readOnly=%v", volumecontract.ErrVolumeInUse, owner.SandboxUID, req.ClaimName, prev.readOnly)
		}
		return s.preparedVolume(owner.Namespace, req.ClaimName, meta, req.ReadOnly, cacheType), false, nil
	}
	keepLock = true
	return s.preparedVolume(owner.Namespace, req.ClaimName, meta, req.ReadOnly, cacheType), false, nil
}

func (s *Store) prepareExistingReadOnlyUnderSharedCtl(
	owner fastletapi.SandboxIdentity,
	req volumecontract.VolumeRequest,
	cacheType string,
	now time.Time,
) (ClaimMeta, bool, error) {
	diskExists, err := s.regularFileExists(s.layout.ClaimDiskPath(owner.Namespace, req.ClaimName))
	if err != nil {
		return ClaimMeta{}, false, err
	}
	metaPath := s.layout.ClaimMetaPath(owner.Namespace, req.ClaimName)
	metaExists, err := s.regularFileExists(metaPath)
	if err != nil {
		return ClaimMeta{}, false, err
	}
	if !diskExists || !metaExists {
		if !diskExists && !metaExists && !req.CreateIfNotExists {
			return ClaimMeta{}, true, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, req.ClaimName)
		}
		return ClaimMeta{}, false, errROPrepareNeedsExcl
	}
	meta, err := s.readMeta(metaPath)
	if err != nil {
		return ClaimMeta{}, false, err
	}
	if req.CreateIfNotExists && req.SizeBytes > 0 && req.SizeBytes > meta.SizeBytes {
		return ClaimMeta{}, false, fmt.Errorf("%w: requested %d bytes exceeds existing %d bytes for claim %s/%s", volumecontract.ErrVolumeCapacityMismatch, req.SizeBytes, meta.SizeBytes, owner.Namespace, req.ClaimName)
	}
	meta, err = s.admitPrepareROLeaseShared(owner, req, cacheType, meta, now)
	return meta, false, err
}

func (s *Store) preflightPrepareExistence(namespace string, req volumecontract.VolumeRequest) (bool, error) {
	diskPath := s.layout.ClaimDiskPath(namespace, req.ClaimName)
	diskInfo, err := s.statPath(diskPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("stat claim disk %q: %w", diskPath, err)
		}
		if !req.CreateIfNotExists {
			return false, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, namespace, req.ClaimName)
		}
		metaExists, metaErr := s.regularFileExists(s.layout.ClaimMetaPath(namespace, req.ClaimName))
		if metaErr != nil {
			return false, fmt.Errorf("stat claim meta for %s/%s: %w", namespace, req.ClaimName, metaErr)
		}
		if !metaExists && req.SizeBytes <= 0 {
			return false, fmt.Errorf("%w: createIfNotExists requires positive sizeBytes for claim %q", volumecontract.ErrInvalidVolumeRequest, req.ClaimName)
		}
		return false, nil
	}
	if !req.ReadOnly {
		return diskInfo.Mode().IsRegular(), nil
	}
	metaExists, metaErr := s.regularFileExists(s.layout.ClaimMetaPath(namespace, req.ClaimName))
	if metaErr != nil {
		return false, fmt.Errorf("stat claim meta for %s/%s: %w", namespace, req.ClaimName, metaErr)
	}
	return diskInfo.Mode().IsRegular() && metaExists, nil
}

func (s *Store) prepareAlreadyHeld(owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest, existing *activeHandle, cacheType string) (volumecontract.PreparedVolume, error) {
	if existing.fence != fenceFromIdentity(owner) {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, req.ClaimName)
	}
	if existing.readOnly != req.ReadOnly {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: sandbox %q already holds claim %q with readOnly=%v", volumecontract.ErrVolumeInUse, owner.SandboxUID, req.ClaimName, existing.readOnly)
	}
	meta, err := s.readMeta(s.layout.ClaimMetaPath(owner.Namespace, req.ClaimName))
	if err != nil {
		return volumecontract.PreparedVolume{}, fmt.Errorf("read existing meta for prepared claim %q: %w", req.ClaimName, err)
	}
	if req.CreateIfNotExists && req.SizeBytes > 0 && req.SizeBytes > meta.SizeBytes {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: requested %d bytes exceeds existing %d bytes for claim %q", volumecontract.ErrVolumeCapacityMismatch, req.SizeBytes, meta.SizeBytes, req.ClaimName)
	}
	return s.preparedVolume(owner.Namespace, req.ClaimName, meta, req.ReadOnly, cacheType), nil
}

// acquireClaimAndControlLocks acquires <claimDir>/lock and leases/.ctl.lock and
// re-verifies under ctlLock that claimLock still refers to the live lock inode.
// If a concurrent Release autoDelete renamed claimDir in between, both locks
// are released, any recreated empty directory is cleaned up, and the sequence
// retries cleanly.
func (s *Store) acquireClaimAndControlLocks(ctx context.Context, namespace, claimName string, readOnly, allowCreate bool, ctlMode LockMode) (LockHandle, LockHandle, error) {
	lockPath := s.layout.ClaimLockPath(namespace, claimName)
	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(namespace, claimName)
	diskPath := s.layout.ClaimDiskPath(namespace, claimName)

	for range maxClaimLockRetries {
		if !allowCreate {
			if exists, err := s.regularFileExists(diskPath); err != nil {
				return nil, nil, err
			} else if !exists {
				return nil, nil, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, namespace, claimName)
			}
		}

		claimLock, err := s.acquireClaimLock(namespace, claimName, readOnly)
		if err != nil {
			return nil, nil, err
		}

		ctlLock, err := s.lockControlForClaim(ctx, claimLock, lockPath, ctlLockPath, ctlMode)
		if err == nil {
			return claimLock, ctlLock, nil
		}
		_ = claimLock.Unlock()
		if errors.Is(err, errClaimLockStale) {
			s.cleanupEmptyClaimDir(namespace, claimName)
			continue
		}
		return nil, nil, err
	}
	return nil, nil, fmt.Errorf("%w: claim %s/%s changed concurrently during lock acquisition", volumecontract.ErrVolumeInUse, namespace, claimName)
}

func (s *Store) lockControlForClaim(ctx context.Context, claimLock LockHandle, lockPath, ctlLockPath string, ctlMode LockMode) (LockHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	same, err := claimLock.SameFile(lockPath)
	if err != nil {
		return nil, err
	}
	if !same {
		return nil, errClaimLockStale
	}
	backoff := 2 * time.Millisecond
	const maxBackoff = 50 * time.Millisecond
	for {
		ctlLock, err := s.locker.TryLock(ctlLockPath, ctlMode)
		if err == nil {
			// Single top-down ancestor revalidation to ctlLockPath covers both
			// lockPath (claims/<ns>/<claim>) and ctlLockPath (.../leases).
			revalidateAncestors(s.layout.ClaimsDir(), ctlLockPath, s.syncPath)
			sameAfter, checkErr := claimLock.SameFile(lockPath)
			if checkErr != nil {
				_ = ctlLock.Unlock()
				return nil, checkErr
			}
			ctlSame, ctlErr := ctlLock.SameFile(ctlLockPath)
			if ctlErr != nil {
				_ = ctlLock.Unlock()
				return nil, ctlErr
			}
			if !sameAfter || !ctlSame {
				_ = ctlLock.Unlock()
				return nil, errClaimLockStale
			}
			return ctlLock, nil
		}
		if !errors.Is(err, ErrLockContended) {
			return nil, err
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("acquire %s lock %q: %w", s.locker.Name(), ctlLockPath, ctx.Err())
		case <-time.After(backoff):
			if backoff < maxBackoff {
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
		}
	}
}

func (s *Store) acquireClaimLock(namespace, claimName string, readOnly bool) (LockHandle, error) {
	lockMode := LockExclusive
	if readOnly {
		lockMode = LockShared
	}
	claimLock, err := s.locker.TryLock(s.layout.ClaimLockPath(namespace, claimName), lockMode)
	if err != nil {
		if errors.Is(err, ErrLockContended) {
			return nil, fmt.Errorf("%w: claim %s/%s lock held", volumecontract.ErrVolumeInUse, namespace, claimName)
		}
		return nil, err
	}
	return claimLock, nil
}

// cleanupEmptyClaimDir best-effort removes lock-only directories left behind by
// a failed initial creation or a raced autoDelete. It acquires non-blocking
// exclusive locks on existing lock and leases/.ctl.lock files and re-verifies
// SameFile and absence of disk.ext4/meta.json/leases before unlinking so a
// concurrent first-time Prepare cannot have its active lock inodes unlinked.
func (s *Store) cleanupEmptyClaimDir(namespace, claimName string) {
	claimDir := s.layout.ClaimDir(namespace, claimName)
	if _, err := s.lstatPath(claimDir); err != nil {
		return
	}

	lockPath := s.layout.ClaimLockPath(namespace, claimName)
	claimLock, err := s.tryLockExisting(lockPath, LockExclusive)
	if err != nil {
		return
	}
	if claimLock != nil {
		defer func() { _ = claimLock.Unlock() }()
	}

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(namespace, claimName)
	ctlLock, err := s.tryLockExisting(ctlLockPath, LockExclusive)
	if err != nil {
		return
	}
	if ctlLock != nil {
		defer func() { _ = ctlLock.Unlock() }()
	}

	if !s.lockMatchesOrAbsent(claimLock, lockPath) || !s.lockMatchesOrAbsent(ctlLock, ctlLockPath) {
		return
	}

	diskExists, diskErr := s.regularFileExists(s.layout.ClaimDiskPath(namespace, claimName))
	metaExists, metaErr := s.regularFileExists(s.layout.ClaimMetaPath(namespace, claimName))
	tmpExists, tmpErr := s.regularFileExists(s.layout.ClaimDiskPath(namespace, claimName) + ".tmp")
	inv, invErr := s.readLeaseInventory(s.layout.ClaimLeasesDir(namespace, claimName))
	if diskErr != nil || metaErr != nil || tmpErr != nil || invErr != nil || diskExists || metaExists || tmpExists || !inv.Empty() {
		return
	}

	if ctlLock != nil {
		_ = removeIfExists(ctlLockPath)
	}
	_ = os.Remove(s.layout.ClaimLeasesDir(namespace, claimName))
	if claimLock != nil {
		_ = removeIfExists(lockPath)
	}
	_ = os.Remove(claimDir)
}

func (s *Store) lockMatchesOrAbsent(handle LockHandle, path string) bool {
	current, err := s.checkLockMatchesOrAbsent(handle, path)
	return err == nil && current
}

// checkLockMatchesOrAbsent reports whether handle still locks the file at
// path, or, without a handle, whether path is absent. It returns an error when
// that cannot be determined, so callers that must not guess can retry.
func (s *Store) checkLockMatchesOrAbsent(handle LockHandle, path string) (bool, error) {
	if handle != nil {
		return s.sameLockFile(handle, path)
	}
	_, err := s.lstatPath(path)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	return false, err
}

func (s *Store) prepareExclusiveUnderControlLock(
	ctx context.Context,
	owner fastletapi.SandboxIdentity,
	req volumecontract.VolumeRequest,
	cacheType string,
	now time.Time,
) (meta ClaimMeta, cleanupOrphanDir bool, leaseConflict bool, err error) {
	diskPath := s.layout.ClaimDiskPath(owner.Namespace, req.ClaimName)
	metaPath := s.layout.ClaimMetaPath(owner.Namespace, req.ClaimName)

	diskExists, err := s.regularFileExists(diskPath)
	if err != nil {
		return ClaimMeta{}, false, false, err
	}
	metaExists, err := s.regularFileExists(metaPath)
	if err != nil {
		return ClaimMeta{}, false, false, err
	}

	existed := false
	if diskExists && metaExists {
		meta, err = s.readMeta(metaPath)
		if err != nil {
			return ClaimMeta{}, false, false, err
		}
		if req.CreateIfNotExists && req.SizeBytes > 0 && req.SizeBytes > meta.SizeBytes {
			return ClaimMeta{}, false, false, fmt.Errorf("%w: requested %d bytes exceeds existing %d bytes for claim %s/%s", volumecontract.ErrVolumeCapacityMismatch, req.SizeBytes, meta.SizeBytes, owner.Namespace, req.ClaimName)
		}
		existed = true
	} else if diskExists != metaExists {
		recoveredMeta, recovered, recErr := s.recoverInterruptedCreation(owner.Namespace, req, diskExists, metaExists)
		if recErr != nil {
			return ClaimMeta{}, false, false, recErr
		}
		if recovered {
			meta = recoveredMeta
			existed = true
		}
	}

	if existed {
		meta, err = s.admitPrepareLease(owner, req, cacheType, meta, true, now)
		if err != nil {
			conflict := errors.Is(err, volumecontract.ErrVolumeInUse) && !errors.Is(err, volumecontract.ErrVolumeRecoveryRequired)
			return ClaimMeta{}, false, conflict, err
		}
		return meta, false, false, nil
	}

	if !req.CreateIfNotExists {
		return ClaimMeta{}, true, false, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, req.ClaimName)
	}
	if req.SizeBytes <= 0 {
		return ClaimMeta{}, true, false, fmt.Errorf("%w: createIfNotExists requires positive sizeBytes for claim %q", volumecontract.ErrInvalidVolumeRequest, req.ClaimName)
	}
	if err := s.checkPrepareLeaseConflicts(owner, req, ClaimMeta{}); err != nil {
		conflict := errors.Is(err, volumecontract.ErrVolumeInUse) && !errors.Is(err, volumecontract.ErrVolumeRecoveryRequired)
		return ClaimMeta{}, true, conflict, err
	}

	meta, err = s.provisionAndCommitColdClaim(ctx, owner, req, cacheType, diskPath, metaPath, now)
	if err != nil {
		return ClaimMeta{}, true, false, err
	}
	return meta, false, false, nil
}

func (s *Store) provisionAndCommitColdClaim(
	ctx context.Context,
	owner fastletapi.SandboxIdentity,
	req volumecontract.VolumeRequest,
	cacheType, diskPath, metaPath string,
	now time.Time,
) (ClaimMeta, error) {
	fsUUID := req.DefaultFSUUID
	if fsUUID == "" {
		fsUUID = uuid.NewString()
	}
	meta := ClaimMeta{
		SchemaVersion:       MetaSchemaVersion,
		FSUUID:              fsUUID,
		SizeBytes:           req.SizeBytes,
		VolumeEpoch:         1,
		CreatedAt:           now,
		CreatedBySandboxUID: owner.SandboxUID,
		AutoDelete:          req.DeleteOnTermination,
		NeedsRecovery:       false,
	}
	rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, now)
	leasePath := s.layout.ClaimRWLeasePath(owner.Namespace, req.ClaimName)
	if req.ReadOnly {
		leasePath = s.layout.ClaimROLeasePath(owner.Namespace, req.ClaimName, owner.SandboxUID)
	}

	metaBytes, err := marshalMeta(meta)
	if err != nil {
		return ClaimMeta{}, err
	}
	leaseBytes, err := marshalLease(rec)
	if err != nil {
		return ClaimMeta{}, err
	}

	claimDir := s.layout.ClaimDir(owner.Namespace, req.ClaimName)
	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, req.ClaimName)
	tmpDisk := diskPath + ".tmp"

	// Stage and fdatasync disk.ext4.tmp, meta.json.tmp, and the lease temp file
	// concurrently so object-store-backed filesystems overlap all three slice
	// uploads into one network RTT before committing ordered atomic renames.
	var (
		wg                    sync.WaitGroup
		diskErr, mErr, lErr   error
		metaTmpPath, leaseTmp string
	)
	wg.Add(3)
	go func() {
		defer wg.Done()
		_, diskErr = ProvisionDisk(ctx, s.layout, tmpDisk, req.SizeBytes, fsUUID, s.provision)
	}()
	go func() {
		defer wg.Done()
		metaTmpPath, mErr = stageAtomicFile(metaPath, metaBytes, filePerm)
	}()
	go func() {
		defer wg.Done()
		leaseTmp, lErr = stageAtomicFile(leasePath, leaseBytes, filePerm)
	}()
	wg.Wait()

	if stageErr := errors.Join(diskErr, mErr, lErr); stageErr != nil {
		_ = removeIfExists(tmpDisk)
		if metaTmpPath != "" {
			_ = removeIfExists(metaTmpPath)
		}
		if leaseTmp != "" {
			_ = removeIfExists(leaseTmp)
		}
		return ClaimMeta{}, stageErr
	}

	// Commit disk.ext4 before meta.json, and meta.json before the lease file,
	// preserving the exact two-phase crash-recovery invariants.
	if err := os.Rename(tmpDisk, diskPath); err != nil {
		_ = removeIfExists(tmpDisk)
		_ = removeIfExists(metaTmpPath)
		_ = removeIfExists(leaseTmp)
		return ClaimMeta{}, fmt.Errorf("commit disk image %q: %w", diskPath, err)
	}
	if err := os.Rename(metaTmpPath, metaPath); err != nil {
		_ = removeIfExists(metaTmpPath)
		_ = removeIfExists(leaseTmp)
		_ = removeIfExists(diskPath)
		return ClaimMeta{}, fmt.Errorf("commit claim meta %q: %w", metaPath, err)
	}
	if err := syncDir(claimDir); err != nil {
		_ = removeIfExists(leaseTmp)
		_ = removeIfExists(metaPath)
		_ = removeIfExists(diskPath)
		return ClaimMeta{}, err
	}
	if err := os.Rename(leaseTmp, leasePath); err != nil {
		_ = removeIfExists(leaseTmp)
		return ClaimMeta{}, errors.Join(err, s.discardUnleasedClaim(owner.Namespace, req.ClaimName))
	}
	if err := syncDir(leasesDir); err != nil {
		return ClaimMeta{}, errors.Join(err, s.discardUnleasedClaim(owner.Namespace, req.ClaimName))
	}
	return meta, nil
}

func (s *Store) checkPrepareLeaseConflicts(owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest, meta ClaimMeta) error {
	if req.ReadOnly {
		_, _, err := s.checkPrepareROConflicts(owner, req.ClaimName, meta)
		return err
	}
	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, req.ClaimName)
	s.refreshDir(leasesDir)
	roCount, err := countROLeaseFiles(leasesDir, "")
	if err != nil {
		return err
	}
	if roCount > 0 {
		return fmt.Errorf("%w: claim %s/%s has %d active/paused ROX lease(s)", volumecontract.ErrVolumeInUse, owner.Namespace, req.ClaimName, roCount)
	}
	rwRec, hasRW, err := readOptionalLeaseFile(s.layout.ClaimRWLeasePath(owner.Namespace, req.ClaimName))
	if err != nil {
		return err
	}
	if hasRW {
		if rwRec.SandboxUID != owner.SandboxUID {
			return fmt.Errorf("%w: claim %s/%s has RWO lease held by %q", volumecontract.ErrVolumeInUse, owner.Namespace, req.ClaimName, rwRec.SandboxUID)
		}
		if fenceFromLease(rwRec) != fenceFromIdentity(owner) {
			return fmt.Errorf("%w: claim %s/%s RWO lease belongs to a different instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, req.ClaimName)
		}
	}
	return nil
}

// discardUnleasedClaim removes a claim that the current Prepare created but
// could not lease. Release and ReconcileOrphans only act on leased claims, so
// nothing else would ever delete it. A lease published before its write failed
// is kept for Release to handle. The caller holds claimLock + ctlLock.
func (s *Store) discardUnleasedClaim(namespace, claimName string) error {
	inv, err := s.readLeaseInventory(s.layout.ClaimLeasesDir(namespace, claimName))
	if err != nil {
		return err
	}
	if !inv.Empty() {
		return nil
	}
	// Without meta.json, a disk that cannot be removed is still an uncommitted
	// creation that the next Prepare re-provisions.
	if err := removeIfExists(s.layout.ClaimMetaPath(namespace, claimName)); err != nil {
		return err
	}
	return removeIfExists(s.layout.ClaimDiskPath(namespace, claimName))
}

// recoverInterruptedCreation heals an unleased partial two-file commit under
// claimLock + ctlLock: promotes a staged disk.ext4.tmp whose superblock UUID
// matches meta.json, or discards uncommitted files so CreateIfNotExists can
// re-provision cleanly.
func (s *Store) recoverInterruptedCreation(namespace string, req volumecontract.VolumeRequest, diskExists, metaExists bool) (ClaimMeta, bool, error) {
	inv, err := s.readLeaseInventory(s.layout.ClaimLeasesDir(namespace, req.ClaimName))
	if err != nil {
		return ClaimMeta{}, false, err
	}
	if !req.CreateIfNotExists || !inv.Empty() {
		return ClaimMeta{}, false, fmt.Errorf("claim %s/%s has incomplete state (disk=%v, meta=%v)", namespace, req.ClaimName, diskExists, metaExists)
	}

	diskPath := s.layout.ClaimDiskPath(namespace, req.ClaimName)
	metaPath := s.layout.ClaimMetaPath(namespace, req.ClaimName)
	tmpDisk := diskPath + ".tmp"
	claimDir := s.layout.ClaimDir(namespace, req.ClaimName)

	if metaExists && !diskExists {
		meta, metaErr := s.readMeta(metaPath)
		if metaErr == nil && stagedDiskMatchesUUID(tmpDisk, meta.FSUUID) {
			if err := os.Rename(tmpDisk, diskPath); err != nil {
				return ClaimMeta{}, false, fmt.Errorf("promote staged disk %q: %w", diskPath, err)
			}
			if err := syncDir(claimDir); err != nil {
				return ClaimMeta{}, false, err
			}
			if req.SizeBytes > 0 && req.SizeBytes > meta.SizeBytes {
				return ClaimMeta{}, false, fmt.Errorf("%w: requested %d bytes exceeds existing %d bytes for claim %s/%s", volumecontract.ErrVolumeCapacityMismatch, req.SizeBytes, meta.SizeBytes, namespace, req.ClaimName)
			}
			return meta, true, nil
		}
		if err := removeIfExists(metaPath); err != nil {
			return ClaimMeta{}, false, err
		}
		if err := removeIfExists(tmpDisk); err != nil {
			return ClaimMeta{}, false, err
		}
		return ClaimMeta{}, false, nil
	}

	// diskExists && !metaExists with no leases: creation crashed before meta.json
	// was committed; discard uncommitted files and re-provision cleanly.
	if err := removeIfExists(diskPath); err != nil {
		return ClaimMeta{}, false, err
	}
	if err := removeIfExists(tmpDisk); err != nil {
		return ClaimMeta{}, false, err
	}
	return ClaimMeta{}, false, nil
}

func stagedDiskMatchesUUID(path, wantUUID string) bool {
	f, err := openNoFollow(path, os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	gotUUID, err := ReadSuperblockUUID(f)
	return err == nil && gotUUID == wantUUID
}

func (s *Store) checkPrepareROConflicts(owner fastletapi.SandboxIdentity, claimName string, meta ClaimMeta) (LeaseRecord, bool, error) {
	if meta.NeedsRecovery {
		return LeaseRecord{}, false, fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
	}
	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, claimName)
	s.refreshDir(leasesDir)
	rwRec, hasRW, err := readOptionalLeaseFile(s.layout.ClaimRWLeasePath(owner.Namespace, claimName))
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if hasRW {
		return LeaseRecord{}, false, fmt.Errorf("%w: claim %s/%s has active/paused RWO lease held by %q", volumecontract.ErrVolumeInUse, owner.Namespace, claimName, rwRec.SandboxUID)
	}
	roRec, hasRO, err := readOptionalLeaseFile(s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID))
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if hasRO && fenceFromLease(roRec) != fenceFromIdentity(owner) {
		return LeaseRecord{}, false, fmt.Errorf("%w: claim %s/%s ROX lease belongs to a different instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
	}
	return roRec, hasRO, nil
}

func (s *Store) admitPrepareROLeaseShared(owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest, cacheType string, meta ClaimMeta, now time.Time) (ClaimMeta, error) {
	_, hasRO, err := s.checkPrepareROConflicts(owner, req.ClaimName, meta)
	if err != nil {
		return ClaimMeta{}, err
	}
	if hasRO {
		return ClaimMeta{}, errROPrepareNeedsExcl
	}
	rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, now)
	if err := WriteLeaseExclusive(s.layout.ClaimROLeasePath(owner.Namespace, req.ClaimName, owner.SandboxUID), rec); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ClaimMeta{}, errROPrepareNeedsExcl
		}
		return ClaimMeta{}, err
	}
	return meta, nil
}

func (s *Store) admitPrepareLease(owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest, cacheType string, meta ClaimMeta, existed bool, now time.Time) (ClaimMeta, error) {
	if req.ReadOnly {
		if _, _, err := s.checkPrepareROConflicts(owner, req.ClaimName, meta); err != nil {
			return ClaimMeta{}, err
		}
		rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, now)
		if err := WriteLease(s.layout.ClaimROLeasePath(owner.Namespace, req.ClaimName, owner.SandboxUID), rec); err != nil {
			return ClaimMeta{}, err
		}
		return meta, nil
	}

	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, req.ClaimName)
	s.refreshDir(leasesDir)
	roCount, err := countROLeaseFiles(leasesDir, "")
	if err != nil {
		return ClaimMeta{}, err
	}
	if roCount > 0 {
		return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s has %d active/paused ROX lease(s)", volumecontract.ErrVolumeInUse, owner.Namespace, req.ClaimName, roCount)
	}
	rwRec, hasRW, err := readOptionalLeaseFile(s.layout.ClaimRWLeasePath(owner.Namespace, req.ClaimName))
	if err != nil {
		return ClaimMeta{}, err
	}
	ownerFence := fenceFromIdentity(owner)
	if hasRW {
		if rwRec.SandboxUID != owner.SandboxUID {
			return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s has RWO lease held by %q", volumecontract.ErrVolumeInUse, owner.Namespace, req.ClaimName, rwRec.SandboxUID)
		}
		if fenceFromLease(rwRec) != ownerFence {
			return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s RWO lease belongs to a different instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, req.ClaimName)
		}
	}
	if existed && (!hasRW || rwRec.State != LeaseStateRunning) {
		meta.VolumeEpoch++
		rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, now)
		if err := s.writeMetaAndLeaseConcurrently(
			s.layout.ClaimMetaPath(owner.Namespace, req.ClaimName),
			meta,
			s.layout.ClaimRWLeasePath(owner.Namespace, req.ClaimName),
			rec,
		); err != nil {
			return ClaimMeta{}, err
		}
		return meta, nil
	}
	rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, now)
	if err := WriteLease(s.layout.ClaimRWLeasePath(owner.Namespace, req.ClaimName), rec); err != nil {
		return ClaimMeta{}, err
	}
	return meta, nil
}

func (s *Store) writeMetaAndLeaseConcurrently(metaPath string, meta ClaimMeta, leasePath string, rec LeaseRecord) error {
	metaBytes, err := marshalMeta(meta)
	if err != nil {
		return err
	}
	leaseBytes, err := marshalLease(rec)
	if err != nil {
		return err
	}
	var (
		wg                sync.WaitGroup
		mErr, lErr        error
		metaTmp, leaseTmp string
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		metaTmp, mErr = stageAtomicFile(metaPath, metaBytes, filePerm)
	}()
	go func() {
		defer wg.Done()
		leaseTmp, lErr = stageAtomicFile(leasePath, leaseBytes, filePerm)
	}()
	wg.Wait()
	if stageErr := errors.Join(mErr, lErr); stageErr != nil {
		if metaTmp != "" {
			_ = removeIfExists(metaTmp)
		}
		if leaseTmp != "" {
			_ = removeIfExists(leaseTmp)
		}
		return stageErr
	}
	if err := os.Rename(metaTmp, metaPath); err != nil {
		_ = removeIfExists(metaTmp)
		_ = removeIfExists(leaseTmp)
		return err
	}
	if err := syncDir(filepath.Dir(metaPath)); err != nil {
		_ = removeIfExists(leaseTmp)
		return err
	}
	if err := os.Rename(leaseTmp, leasePath); err != nil {
		_ = removeIfExists(leaseTmp)
		return err
	}
	return syncDir(filepath.Dir(leasePath))
}

func (s *Store) MarkMounted(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := validateOwnerAndClaim(owner, claimName); err != nil {
		return err
	}
	ownerFence := fenceFromIdentity(owner)
	key := handleKey{namespace: owner.Namespace, claimName: claimName, sandboxUID: owner.SandboxUID}
	active, ok := s.getHandle(key)
	if !ok {
		return fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
	}
	if active.fence != ownerFence {
		return fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
	}
	// ROX mounts use ext4 ro,noload and never replay the journal, and clean RWO
	// attachments prepared with NeedsRecovery=false have nothing to clear in
	// meta.json; the live data-plane handle already proves active ownership.
	if active.readOnly || !active.needsRecovery {
		return nil
	}

	ctlMode := LockExclusive
	if active.readOnly {
		ctlMode = LockShared
	}
	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(owner.Namespace, claimName)
	ctlLock, err := s.pollLockExisting(ctx, ctlLockPath, ctlMode)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
		}
		return err
	}
	defer func() { _ = ctlLock.Unlock() }()

	if same, err := s.sameLockFile(ctlLock, ctlLockPath); err != nil {
		return err
	} else if !same {
		return fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
	}

	current, _, err := s.revalidateActiveLeaseUnderCtlLock(key, owner, ownerFence, claimName, false)
	if err != nil {
		return err
	}

	metaPath := s.layout.ClaimMetaPath(owner.Namespace, claimName)
	meta, err := s.readMeta(metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, claimName)
		}
		return err
	}
	// ROX mounts use ext4 ro,noload and never replay the journal, so only a
	// successful RWO mount may clear needsRecovery (which always holds LockExclusive).
	if !current.readOnly && meta.NeedsRecovery {
		if ctlMode != LockExclusive {
			return fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeInUse, owner.Namespace, claimName)
		}
		meta.NeedsRecovery = false
		if err := WriteMeta(metaPath, meta); err != nil {
			return err
		}
	}
	s.clearHandleNeedsRecovery(key, ownerFence)
	return nil
}

func (s *Store) SyncPause(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) (volumecontract.PausedVolumeHandle, error) {
	if err := s.checkOpen(); err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}
	if err := validateOwnerAndClaim(owner, claimName); err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}
	ownerFence := fenceFromIdentity(owner)
	key := handleKey{namespace: owner.Namespace, claimName: claimName, sandboxUID: owner.SandboxUID}
	active, hasActive := s.getHandle(key)
	if hasActive {
		if active.fence != ownerFence {
			return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
		}
		diskPath := s.layout.ClaimDiskPath(owner.Namespace, claimName)
		if err := FlushAndEvict(diskPath, !active.readOnly); err != nil {
			return volumecontract.PausedVolumeHandle{}, err
		}
	}

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(owner.Namespace, claimName)
	ctlLock, err := s.pollLockExisting(ctx, ctlLockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
		}
		return volumecontract.PausedVolumeHandle{}, err
	}
	unlockCtl := makeOnceUnlocker(&ctlLock)
	defer func() { _ = unlockCtl() }()

	if same, err := s.sameLockFile(ctlLock, ctlLockPath); err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	} else if !same {
		return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
	}

	// If this instance's handle is no longer in memory, check whether an
	// identical-fence SyncPause already completed on disk so lost-result retries
	// return the same PausedVolumeHandle idempotently.
	if _, stillActive := s.getHandle(key); !stillActive {
		return s.reconstructCompletedPauseUnderCtlLock(owner, ownerFence, claimName)
	}

	current, alreadyPaused, err := s.revalidateActiveLeaseUnderCtlLock(key, owner, ownerFence, claimName, true)
	if err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}

	meta, err := s.readMeta(s.layout.ClaimMetaPath(owner.Namespace, claimName))
	if err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}

	if alreadyPaused {
		// Retry after a prior WriteLease renamed the Paused lease but failed on
		// its trailing syncDir: re-sync the leases directory and finish dropping
		// the active lock handle.
		if err := syncDir(s.layout.ClaimLeasesDir(owner.Namespace, claimName)); err != nil {
			return volumecontract.PausedVolumeHandle{}, err
		}
	} else {
		rec := leaseRecordFor(owner, s.nodeName, current.cacheType, LeaseStatePaused, meta.VolumeEpoch, s.now().UTC())
		leasePath := s.layout.ClaimRWLeasePath(owner.Namespace, claimName)
		if current.readOnly {
			leasePath = s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID)
		}
		if err := WriteLease(leasePath, rec); err != nil {
			return volumecontract.PausedVolumeHandle{}, err
		}
	}

	// Remove the active handle while still holding ctlLock so an overlapping
	// SyncPause retry immediately observes the paused state rather than rolling
	// back a later resumed generation.
	removed, found, fenced := s.deleteHandleMatchingFence(key, ownerFence)
	ctlErr := unlockCtl()
	if fenced {
		return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: sandbox %q claim %q superseded during SyncPause", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
	}
	var lockErr error
	if found {
		lockErr = removed.lock.Unlock()
	}
	if err := errors.Join(ctlErr, lockErr); err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}

	return volumecontract.PausedVolumeHandle{
		ClaimName:   claimName,
		FSUUID:      meta.FSUUID,
		ReadOnly:    current.readOnly,
		CacheType:   current.cacheType,
		VolumeEpoch: meta.VolumeEpoch,
	}, nil
}

func (s *Store) reconstructCompletedPauseUnderCtlLock(owner fastletapi.SandboxIdentity, ownerFence sandboxFence, claimName string) (volumecontract.PausedVolumeHandle, error) {
	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, claimName)
	s.refreshDir(leasesDir)
	rwRec, hasRW, err := readOptionalLeaseFile(s.layout.ClaimRWLeasePath(owner.Namespace, claimName))
	if err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}
	roRec, hasRO, err := readOptionalLeaseFile(s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID))
	if err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}
	meta, err := s.readMeta(s.layout.ClaimMetaPath(owner.Namespace, claimName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, claimName)
		}
		return volumecontract.PausedVolumeHandle{}, err
	}

	var rec LeaseRecord
	var readOnly bool
	switch {
	case hasRW && rwRec.SandboxUID == owner.SandboxUID:
		rec = rwRec
		readOnly = false
	case hasRO:
		rec = roRec
		readOnly = true
	default:
		return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
	}

	if fenceFromLease(rec) != ownerFence {
		return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: claim %s/%s lease belongs to another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
	}
	if rec.State != LeaseStatePaused {
		return volumecontract.PausedVolumeHandle{}, fmt.Errorf("%w: lease for %s/%s is %s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName, rec.State)
	}
	cacheType := rec.CacheType
	if cacheType == "" {
		cacheType = volumecontract.CacheTypeUnsafe
	}
	return volumecontract.PausedVolumeHandle{
		ClaimName:   claimName,
		FSUUID:      meta.FSUUID,
		ReadOnly:    readOnly,
		CacheType:   cacheType,
		VolumeEpoch: rec.Epoch,
	}, nil
}

func (s *Store) revalidateActiveLeaseUnderCtlLock(key handleKey, owner fastletapi.SandboxIdentity, ownerFence sandboxFence, claimName string, allowPaused bool) (*activeHandle, bool, error) {
	current, ok := s.getHandle(key)
	if !ok {
		return nil, false, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
	}
	if current.fence != ownerFence {
		return nil, false, fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
	}
	s.refreshDir(s.layout.ClaimLeasesDir(owner.Namespace, claimName))
	var rec LeaseRecord
	if current.readOnly {
		roRec, exists, err := readOptionalLeaseFile(s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID))
		if err != nil {
			return nil, false, err
		}
		if !exists {
			return nil, false, fmt.Errorf("%w: ROX lease missing for %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
		}
		rec = roRec
	} else {
		rwRec, exists, err := readOptionalLeaseFile(s.layout.ClaimRWLeasePath(owner.Namespace, claimName))
		if err != nil {
			return nil, false, err
		}
		if !exists || rwRec.SandboxUID != owner.SandboxUID {
			return nil, false, fmt.Errorf("%w: RWO lease missing for %s/%s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName)
		}
		rec = rwRec
	}
	if fenceFromLease(rec) != ownerFence {
		return nil, false, fmt.Errorf("%w: claim %s/%s lease belongs to another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
	}
	if rec.State == LeaseStatePaused && allowPaused {
		return current, true, nil
	}
	if rec.State != LeaseStateRunning {
		return nil, false, fmt.Errorf("%w: lease for %s/%s is %s", volumecontract.ErrVolumeNotPrepared, owner.Namespace, claimName, rec.State)
	}
	return current, false, nil
}

func (s *Store) PrepareResume(ctx context.Context, owner fastletapi.SandboxIdentity, handle volumecontract.PausedVolumeHandle) (volumecontract.PreparedVolume, error) {
	if err := s.checkOpen(); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if err := s.verifyMountReady(); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if err := validateOwnerAndClaim(owner, handle.ClaimName); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	cacheType, err := normalizeCacheType(handle.CacheType)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	return s.reattach(ctx, owner, handle.ClaimName, handle.ReadOnly, cacheType, handle.VolumeEpoch, handle.FSUUID, true)
}

func (s *Store) Recover(ctx context.Context, owner fastletapi.SandboxIdentity, persisted volumecontract.PersistedVolumeAttachment) (volumecontract.PreparedVolume, error) {
	if err := s.checkOpen(); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if err := s.verifyMountReady(); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if err := validateOwnerAndClaim(owner, persisted.ClaimName); err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	cacheType, err := normalizeCacheType(persisted.CacheType)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	return s.reattach(ctx, owner, persisted.ClaimName, persisted.ReadOnly, cacheType, persisted.VolumeEpoch, persisted.FSUUID, false)
}

func (s *Store) reattach(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string, readOnly bool, cacheType string, expectedEpoch uint64, expectedFSUUID string, allowFenceAdvance bool) (volumecontract.PreparedVolume, error) {
	key := handleKey{namespace: owner.Namespace, claimName: claimName, sandboxUID: owner.SandboxUID}
	if _, ok := s.getHandle(key); ok {
		vol, handled, err := s.reattachAlreadyHeld(ctx, key, owner, claimName, readOnly, cacheType, expectedEpoch, expectedFSUUID)
		if handled || err != nil {
			return vol, err
		}
	}

	claimLock, ctlLock, err := s.acquireClaimAndControlLocks(ctx, owner.Namespace, claimName, readOnly, false, LockExclusive)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	keepLock := false
	cleanupOrphanDir := false
	defer func() {
		_ = ctlLock.Unlock()
		if !keepLock {
			_ = claimLock.Unlock()
		}
		if cleanupOrphanDir {
			s.cleanupEmptyClaimDir(owner.Namespace, claimName)
		}
	}()

	// Recheck the in-memory handle under ctlLock before mutating durable leases
	// so a racing ROX PrepareResume with a newer fence cannot overwrite the
	// already-installed attachment's lease and then fail in installHandle.
	if existing, ok := s.getHandle(key); ok {
		return s.reattachAlreadyHeldUnderCtlLock(owner, claimName, readOnly, cacheType, expectedEpoch, expectedFSUUID, existing)
	}

	meta, err := s.admitReattachLease(owner, claimName, readOnly, cacheType, expectedEpoch, expectedFSUUID, allowFenceAdvance)
	if err != nil {
		cleanupOrphanDir = errors.Is(err, volumecontract.ErrVolumeNotFound)
		return volumecontract.PreparedVolume{}, err
	}

	newHandle := &activeHandle{
		lock:          claimLock,
		readOnly:      readOnly,
		cacheType:     cacheType,
		needsRecovery: !readOnly && meta.NeedsRecovery,
		fence:         fenceFromIdentity(owner),
	}
	prev, installed, err := s.installHandle(key, newHandle)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if !installed {
		if prev.fence != newHandle.fence {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
		}
		if prev.readOnly != readOnly {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: sandbox %q already holds claim %q with readOnly=%v", volumecontract.ErrVolumeInUse, owner.SandboxUID, claimName, prev.readOnly)
		}
		return s.preparedVolume(owner.Namespace, claimName, meta, readOnly, cacheType), nil
	}
	keepLock = true
	return s.preparedVolume(owner.Namespace, claimName, meta, readOnly, cacheType), nil
}

func (s *Store) reattachAlreadyHeld(ctx context.Context, key handleKey, owner fastletapi.SandboxIdentity, claimName string, readOnly bool, cacheType string, expectedEpoch uint64, expectedFSUUID string) (volumecontract.PreparedVolume, bool, error) {
	// Acquire ctlLock (preserving claimLock -> ctlLock order because the active
	// handle already holds claimLock) so we can safely inspect and reconcile
	// the durable lease back to Running if a prior SyncPause wrote Paused and
	// failed its trailing syncDir before removing the handle.
	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(owner.Namespace, claimName)
	ctlLock, err := s.pollLockExisting(ctx, ctlLockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return volumecontract.PreparedVolume{}, true, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, claimName)
		}
		return volumecontract.PreparedVolume{}, true, err
	}
	defer func() { _ = ctlLock.Unlock() }()

	if same, err := s.sameLockFile(ctlLock, ctlLockPath); err != nil {
		return volumecontract.PreparedVolume{}, true, err
	} else if !same {
		return volumecontract.PreparedVolume{}, true, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, claimName)
	}

	existing, ok := s.getHandle(key)
	if !ok {
		return volumecontract.PreparedVolume{}, false, nil
	}
	vol, err := s.reattachAlreadyHeldUnderCtlLock(owner, claimName, readOnly, cacheType, expectedEpoch, expectedFSUUID, existing)
	return vol, true, err
}

func (s *Store) reattachAlreadyHeldUnderCtlLock(owner fastletapi.SandboxIdentity, claimName string, readOnly bool, cacheType string, expectedEpoch uint64, expectedFSUUID string, existing *activeHandle) (volumecontract.PreparedVolume, error) {
	ownerFence := fenceFromIdentity(owner)
	if existing.fence != ownerFence {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
	}
	if existing.readOnly != readOnly {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: sandbox %q already holds claim %q with readOnly=%v", volumecontract.ErrVolumeInUse, owner.SandboxUID, claimName, existing.readOnly)
	}
	meta, err := s.readMeta(s.layout.ClaimMetaPath(owner.Namespace, claimName))
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	if readOnly && meta.NeedsRecovery {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
	}
	if expectedFSUUID == "" || meta.FSUUID != expectedFSUUID {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: claim %s/%s has fsUuid %q, want %q", volumecontract.ErrVolumeFSUUIDMismatch, owner.Namespace, claimName, meta.FSUUID, expectedFSUUID)
	}
	if expectedEpoch == 0 || meta.VolumeEpoch != expectedEpoch {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: claim %s/%s has epoch %d, want %d", volumecontract.ErrVolumeEpochMismatch, owner.Namespace, claimName, meta.VolumeEpoch, expectedEpoch)
	}

	s.refreshDir(s.layout.ClaimLeasesDir(owner.Namespace, claimName))
	rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, s.now().UTC())
	if readOnly {
		roPath := s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID)
		existingRO, ok, err := readOptionalLeaseFile(roPath)
		if err != nil {
			return volumecontract.PreparedVolume{}, err
		}
		if !ok {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: missing ROX lease for sandbox %q on claim %s/%s", volumecontract.ErrVolumeNotPrepared, owner.SandboxUID, owner.Namespace, claimName)
		}
		if fenceFromLease(existingRO) != ownerFence {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: claim %s/%s ROX lease belongs to another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
		}
		if existingRO.State != LeaseStateRunning {
			if err := WriteLease(roPath, rec); err != nil {
				return volumecontract.PreparedVolume{}, err
			}
		}
	} else {
		rwPath := s.layout.ClaimRWLeasePath(owner.Namespace, claimName)
		existingRW, ok, err := readOptionalLeaseFile(rwPath)
		if err != nil {
			return volumecontract.PreparedVolume{}, err
		}
		if !ok || existingRW.SandboxUID != owner.SandboxUID {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: RWO lease on claim %s/%s is not owned by %q", volumecontract.ErrVolumeInUse, owner.Namespace, claimName, owner.SandboxUID)
		}
		if fenceFromLease(existingRW) != ownerFence {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: claim %s/%s RWO lease belongs to another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
		}
		if existingRW.State != LeaseStateRunning {
			if err := WriteLease(rwPath, rec); err != nil {
				return volumecontract.PreparedVolume{}, err
			}
		}
	}
	return s.preparedVolume(owner.Namespace, claimName, meta, readOnly, cacheType), nil
}

func (s *Store) admitReattachLease(owner fastletapi.SandboxIdentity, claimName string, readOnly bool, cacheType string, expectedEpoch uint64, expectedFSUUID string, allowFenceAdvance bool) (ClaimMeta, error) {
	meta, err := s.readMeta(s.layout.ClaimMetaPath(owner.Namespace, claimName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ClaimMeta{}, fmt.Errorf("%w: %s/%s", volumecontract.ErrVolumeNotFound, owner.Namespace, claimName)
		}
		return ClaimMeta{}, err
	}
	if readOnly && meta.NeedsRecovery {
		return ClaimMeta{}, fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
	}
	if expectedFSUUID == "" || meta.FSUUID != expectedFSUUID {
		return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s has fsUuid %q, want %q", volumecontract.ErrVolumeFSUUIDMismatch, owner.Namespace, claimName, meta.FSUUID, expectedFSUUID)
	}
	if expectedEpoch == 0 || meta.VolumeEpoch != expectedEpoch {
		return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s has epoch %d, want %d", volumecontract.ErrVolumeEpochMismatch, owner.Namespace, claimName, meta.VolumeEpoch, expectedEpoch)
	}

	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, claimName)
	s.refreshDir(leasesDir)
	rwPath := s.layout.ClaimRWLeasePath(owner.Namespace, claimName)
	rwRec, hasRW, err := readOptionalLeaseFile(rwPath)
	if err != nil {
		return ClaimMeta{}, err
	}

	ownerFence := fenceFromIdentity(owner)
	rec := leaseRecordFor(owner, s.nodeName, cacheType, LeaseStateRunning, meta.VolumeEpoch, s.now().UTC())
	if readOnly {
		if hasRW {
			return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s has RWO lease held by %q", volumecontract.ErrVolumeInUse, owner.Namespace, claimName, rwRec.SandboxUID)
		}
		roPath := s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID)
		existingRO, ok, err := readOptionalLeaseFile(roPath)
		if err != nil {
			return ClaimMeta{}, err
		}
		if !ok {
			return ClaimMeta{}, fmt.Errorf("%w: missing ROX lease for sandbox %q on claim %s/%s", volumecontract.ErrVolumeNotPrepared, owner.SandboxUID, owner.Namespace, claimName)
		}
		if err := validateReattachFence(existingRO, ownerFence, allowFenceAdvance, owner.Namespace, claimName); err != nil {
			return ClaimMeta{}, err
		}
		if err := WriteLease(roPath, rec); err != nil {
			return ClaimMeta{}, err
		}
		return meta, nil
	}

	roCount, err := countROLeaseFiles(leasesDir, "")
	if err != nil {
		return ClaimMeta{}, err
	}
	if roCount > 0 {
		return ClaimMeta{}, fmt.Errorf("%w: claim %s/%s has active ROX leases", volumecontract.ErrVolumeInUse, owner.Namespace, claimName)
	}
	if !hasRW || rwRec.SandboxUID != owner.SandboxUID {
		return ClaimMeta{}, fmt.Errorf("%w: RWO lease on claim %s/%s is not owned by %q", volumecontract.ErrVolumeInUse, owner.Namespace, claimName, owner.SandboxUID)
	}
	if err := validateReattachFence(rwRec, ownerFence, allowFenceAdvance, owner.Namespace, claimName); err != nil {
		return ClaimMeta{}, err
	}
	if err := WriteLease(rwPath, rec); err != nil {
		return ClaimMeta{}, err
	}
	return meta, nil
}

func validateReattachFence(stored LeaseRecord, incoming sandboxFence, allowFenceAdvance bool, namespace, claimName string) error {
	storedFence := fenceFromLease(stored)
	if storedFence == incoming {
		return nil
	}
	if !allowFenceAdvance {
		return fmt.Errorf("%w: claim %s/%s lease identity does not match recovery identity",
			volumecontract.ErrVolumeIdentityFenced, namespace, claimName)
	}
	// Advancing a lease to a newer generation/attempt is only legal from a
	// Paused lease; a Running lease (notably ROX under a shared lock) may still
	// be active on another Store/node and must not be hijacked.
	if stored.State != LeaseStatePaused {
		return fmt.Errorf("%w: claim %s/%s lease is %s under another instance identity",
			volumecontract.ErrVolumeIdentityFenced, namespace, claimName, stored.State)
	}
	if !storedFence.canResumeTo(incoming) {
		return fmt.Errorf("%w: claim %s/%s lease generation %d/%d is newer than resume identity %d/%d",
			volumecontract.ErrVolumeIdentityFenced, namespace, claimName,
			storedFence.instanceGeneration, storedFence.assignmentAttempt,
			incoming.instanceGeneration, incoming.assignmentAttempt)
	}
	return nil
}

func (s *Store) Release(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string, opts volumecontract.ReleaseOptions) error {
	if err := validateOwnerAndClaim(owner, claimName); err != nil {
		return err
	}
	ownerFence := fenceFromIdentity(owner)
	key := handleKey{namespace: owner.Namespace, claimName: claimName, sandboxUID: owner.SandboxUID}

	// Refuse immediately without disturbing the live handle if a newer/different
	// incarnation of the same SandboxUID holds this claim in-process.
	active, held := s.getHandle(key)
	if held && active.fence != ownerFence {
		return fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
	}
	// With the store unmounted every claim looks missing, so a claim this
	// process holds would pass for released while its lease stays on the
	// share. A claim it does not hold has nothing local to give up, which is
	// also how a Prepare that failed this same check is rolled back.
	if held {
		if err := s.verifyMountReady(); err != nil {
			return err
		}
	}

	releaseLocalHandle := func() error {
		removed, found, fenced := s.deleteHandleMatchingFence(key, ownerFence)
		if fenced {
			return fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
		}
		if !found || removed.lock == nil {
			return nil
		}
		return removed.lock.Unlock()
	}

	claimDir := s.layout.ClaimDir(owner.Namespace, claimName)
	if _, err := s.statPath(claimDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.Join(releaseLocalHandle(), s.cleanupStagedDeletingDirs(owner.Namespace, claimName, owner.SandboxUID))
		}
		return fmt.Errorf("stat claim dir %q: %w", claimDir, err)
	}

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(owner.Namespace, claimName)
	// Lock only an already-existing .ctl.lock so a concurrent Release racing
	// behind autoDelete never recreates an orphan claims/<ns>/<claim>/leases/ dir.
	ctlLock, err := s.pollLockExisting(ctx, ctlLockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.Join(releaseLocalHandle(), s.cleanupStagedDeletingDirs(owner.Namespace, claimName, owner.SandboxUID))
		}
		return err
	}
	unlockCtl := makeOnceUnlocker(&ctlLock)
	defer func() { _ = unlockCtl() }()

	if same, err := s.sameLockFile(ctlLock, ctlLockPath); err != nil {
		return err
	} else if !same {
		return errors.Join(unlockCtl(), releaseLocalHandle(), s.cleanupStagedDeletingDirs(owner.Namespace, claimName, owner.SandboxUID))
	}

	active, hadActive := s.getHandle(key)
	if hadActive && active.fence != ownerFence {
		return fmt.Errorf("%w: sandbox %q claim %q held by another instance generation", volumecontract.ErrVolumeIdentityFenced, owner.SandboxUID, claimName)
	}

	activeRWO := hadActive && !active.readOnly
	deletingDir, evictRODisk, sweepStaged, err := s.releaseUnderControlLock(owner, ownerFence, claimName, hadActive, activeRWO, opts)
	if err != nil {
		return err
	}

	// Only drop the local handle after durable teardown (lease removal or
	// atomic auto-delete staging rename) succeeds so transient errors remain
	// safely retryable.
	handleErr := releaseLocalHandle()
	ctlErr := unlockCtl()
	var evictErr error
	if evictRODisk {
		diskPath := s.layout.ClaimDiskPath(owner.Namespace, claimName)
		if err := FlushAndEvict(diskPath, false); err != nil && !errors.Is(err, os.ErrNotExist) {
			evictErr = err
		}
	}
	var rmErr error
	if deletingDir != "" {
		rmErr = os.RemoveAll(deletingDir)
	}
	var sweepErr error
	if sweepStaged || rmErr != nil {
		sweepErr = s.cleanupStagedDeletingDirs(owner.Namespace, claimName, owner.SandboxUID)
	}
	return errors.Join(ctlErr, handleErr, evictErr, rmErr, sweepErr)
}

// cleanupStagedDeletingDirs sweeps any leftover staged .deleting-* directories
// created for (claimName, sandboxUID) whose prior os.RemoveAll failed, so
// retrying Release always converges teardown cleanly.
func (s *Store) cleanupStagedDeletingDirs(namespace, claimName, sandboxUID string) error {
	nsDir := s.layout.NamespaceDir(namespace)
	entries, err := os.ReadDir(nsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	prefix := ClaimDeletingPrefix(claimName, sandboxUID)
	var errs []error
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}
		stagedDir := filepath.Join(nsDir, entry.Name())
		if meta, metaErr := ReadMeta(filepath.Join(stagedDir, "meta.json")); metaErr == nil && meta.CreatedBySandboxUID != sandboxUID {
			continue
		}
		if rmErr := os.RemoveAll(stagedDir); rmErr != nil {
			errs = append(errs, rmErr)
		}
	}
	return errors.Join(errs...)
}

func (s *Store) releaseUnderControlLock(owner fastletapi.SandboxIdentity, ownerFence sandboxFence, claimName string, hadActive, activeRWO bool, opts volumecontract.ReleaseOptions) (string, bool, bool, error) {
	leasesDir := s.layout.ClaimLeasesDir(owner.Namespace, claimName)
	s.refreshDir(leasesDir)
	rwRec, hasRW, err := readOptionalLeaseFile(s.layout.ClaimRWLeasePath(owner.Namespace, claimName))
	if err != nil {
		return "", false, false, err
	}
	roRec, hasRO, err := readOptionalLeaseFile(s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID))
	if err != nil {
		return "", false, false, err
	}
	ownedRW, ownedRO, err := checkReleaseLeaseOwnership(rwRec, hasRW, roRec, hasRO, owner, ownerFence, claimName)
	if err != nil {
		return "", false, false, err
	}

	// Idempotent no-op when this incarnation holds neither an active handle nor
	// an on-disk lease (prevents a late Release after a newer generation released
	// from mutating NeedsRecovery or triggering autoDelete). Sweep any staged
	// .deleting-* directories left by a prior attempt of this same sandboxUID.
	if !hadActive && !ownedRW && !ownedRO {
		return "", false, true, nil
	}

	metaPath := s.layout.ClaimMetaPath(owner.Namespace, claimName)
	meta, metaErr := s.readMeta(metaPath)
	metaExists := metaErr == nil
	if metaErr != nil && !errors.Is(metaErr, os.ErrNotExist) {
		return "", false, false, metaErr
	}

	autoDelete, err := shouldAutoDeleteOnRelease(leasesDir, meta, metaExists, hasRW, ownedRW, owner.SandboxUID, opts)
	if err != nil {
		return "", false, false, err
	}
	if autoDelete {
		claimDir := s.layout.ClaimDir(owner.Namespace, claimName)
		deletingDir := s.layout.ClaimDeletingDir(owner.Namespace, claimName, owner.SandboxUID)
		// Stage the atomic auto-delete rename before unlinking the lease and
		// without flushing dirty disk.ext4 blocks or rewriting meta.json onto an
		// object-store-backed share that is about to be removed immediately.
		if err := os.Rename(claimDir, deletingDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", false, false, fmt.Errorf("stage auto-delete rename %q -> %q: %w", claimDir, deletingDir, err)
		}
		return deletingDir, false, false, nil
	}

	isRWO := ownedRW || activeRWO
	diskPath := s.layout.ClaimDiskPath(owner.Namespace, claimName)
	exists, err := s.regularFileExists(diskPath)
	if err != nil {
		return "", false, false, fmt.Errorf("stat disk image %q before flush: %w", diskPath, err)
	}
	if exists && isRWO {
		if err := FlushAndEvict(diskPath, true); err != nil {
			return "", false, false, err
		}
	}

	if isRWO && opts.NeedsRecovery && metaExists && !meta.NeedsRecovery {
		meta.NeedsRecovery = true
		if err := WriteMeta(metaPath, meta); err != nil {
			return "", false, false, err
		}
	}

	if ownedRW {
		if err := removeIfExists(s.layout.ClaimRWLeasePath(owner.Namespace, claimName)); err != nil {
			return "", false, false, err
		}
	}
	if ownedRO {
		if err := removeIfExists(s.layout.ClaimROLeasePath(owner.Namespace, claimName, owner.SandboxUID)); err != nil {
			return "", false, false, err
		}
	}
	return "", exists && !isRWO, false, nil
}

func shouldAutoDeleteOnRelease(leasesDir string, meta ClaimMeta, metaExists, hasRW, ownedRW bool, sandboxUID string, opts volumecontract.ReleaseOptions) (bool, error) {
	if !metaExists || (!opts.DeleteOnTermination && !meta.AutoDelete) || meta.CreatedBySandboxUID != sandboxUID {
		return false, nil
	}
	if hasRW && !ownedRW {
		return false, nil
	}
	otherROCount, err := countROLeaseFiles(leasesDir, sandboxUID)
	if err != nil {
		return false, err
	}
	return otherROCount == 0, nil
}

func checkReleaseLeaseOwnership(rwRec LeaseRecord, hasRW bool, roRec LeaseRecord, hasRO bool, owner fastletapi.SandboxIdentity, ownerFence sandboxFence, claimName string) (ownedRW, ownedRO bool, err error) {
	if hasRW && rwRec.SandboxUID == owner.SandboxUID {
		if fenceFromLease(rwRec) != ownerFence {
			return false, false, fmt.Errorf("%w: claim %s/%s RWO lease belongs to a different instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
		}
		ownedRW = true
	}
	if hasRO {
		if fenceFromLease(roRec) != ownerFence {
			return false, false, fmt.Errorf("%w: claim %s/%s ROX lease belongs to a different instance generation", volumecontract.ErrVolumeIdentityFenced, owner.Namespace, claimName)
		}
		ownedRO = true
	}
	return ownedRW, ownedRO, nil
}

func makeOnceUnlocker(handle *LockHandle) func() error {
	return func() error {
		if *handle == nil {
			return nil
		}
		err := (*handle).Unlock()
		*handle = nil
		return err
	}
}

// Close releases all held data-plane lock handles in LIFO order and fences
// subsequent Prepare/reattach calls against acquiring new lock handles.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closed = true
	order := append([]handleKey(nil), s.handleOrder...)
	handles := s.handles
	s.handles = make(map[handleKey]*activeHandle)
	s.handleOrder = nil
	s.mu.Unlock()

	var errs []error
	for i := len(order) - 1; i >= 0; i-- {
		if h, ok := handles[order[i]]; ok && h.lock != nil {
			if err := h.lock.Unlock(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Store) checkOpen() error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return errStoreClosed
	}
	return nil
}

func (s *Store) verifyMountReady() error {
	if s.checkMountReady == nil {
		return nil
	}
	return s.checkMountReady()
}

func (s *Store) preparedVolume(namespace, claimName string, meta ClaimMeta, readOnly bool, cacheType string) volumecontract.PreparedVolume {
	return volumecontract.PreparedVolume{
		ClaimName:     claimName,
		HostSource:    s.layout.ClaimDiskPath(namespace, claimName),
		Kind:          volumecontract.AttachmentFileBind,
		FSUUID:        meta.FSUUID,
		ReadOnly:      readOnly,
		IOEngine:      s.ioEngine,
		CacheType:     cacheType,
		NeedsRecovery: meta.NeedsRecovery,
		VolumeEpoch:   meta.VolumeEpoch,
	}
}

func (s *Store) getHandle(key handleKey) (*activeHandle, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.handles[key]
	if !ok {
		return nil, false
	}
	copied := *h
	return &copied, true
}

func (s *Store) clearHandleNeedsRecovery(key handleKey, fence sandboxFence) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h, ok := s.handles[key]; ok && h.fence == fence {
		h.needsRecovery = false
	}
}

func (s *Store) installHandle(key handleKey, h *activeHandle) (existing *activeHandle, installed bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, errStoreClosed
	}
	if prev, exists := s.handles[key]; exists {
		return prev, false, nil
	}
	s.handleOrder = append(s.handleOrder, key)
	s.handles[key] = h
	return nil, true, nil
}

func (s *Store) deleteHandleMatchingFence(key handleKey, fence sandboxFence) (removed *activeHandle, found bool, fenced bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.handles[key]
	if !ok {
		return nil, false, false
	}
	if h.fence != fence {
		return nil, true, true
	}
	delete(s.handles, key)
	for i, existing := range s.handleOrder {
		if existing == key {
			s.handleOrder = append(s.handleOrder[:i], s.handleOrder[i+1:]...)
			break
		}
	}
	return h, true, false
}

func validatePrepareRequest(owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest) error {
	if err := validateOwnerAndClaim(owner, req.ClaimName); err != nil {
		return err
	}
	if req.SizeBytes < 0 {
		return fmt.Errorf("%w: sizeBytes must not be negative (%d)", volumecontract.ErrInvalidVolumeRequest, req.SizeBytes)
	}
	if req.DefaultFSUUID != "" {
		if _, err := uuid.Parse(req.DefaultFSUUID); err != nil {
			return fmt.Errorf("%w: invalid defaultFSUUID %q: %w", volumecontract.ErrInvalidVolumeRequest, req.DefaultFSUUID, err)
		}
	}
	return nil
}

func validateOwnerAndClaim(owner fastletapi.SandboxIdentity, claimName string) error {
	if err := ValidatePathSegment("namespace", owner.Namespace); err != nil {
		return err
	}
	if err := ValidatePathSegment("sandboxUID", owner.SandboxUID); err != nil {
		return err
	}
	return ValidatePathSegment("claimName", claimName)
}

func normalizeCacheType(raw string) (string, error) {
	switch raw {
	case "", volumecontract.CacheTypeUnsafe:
		return volumecontract.CacheTypeUnsafe, nil
	case volumecontract.CacheTypeWriteback:
		return volumecontract.CacheTypeWriteback, nil
	default:
		return "", fmt.Errorf("%w: unsupported cache type %q", volumecontract.ErrInvalidVolumeRequest, raw)
	}
}

func (s *Store) revalidateNegativePath(path string) {
	revalidateAncestors(s.layout.Root, path, s.syncPath)
}

// sameLockFile reports whether handle still locks the file at path. It first
// refreshes the directories leading to path, because a cached lookup keeps
// resolving a claim directory that another node has renamed or removed, and
// would match the lock inode that moved with it.
func (s *Store) sameLockFile(handle LockHandle, path string) (bool, error) {
	revalidateAncestors(s.layout.ClaimsDir(), path, s.syncPath)
	return handle.SameFile(path)
}

func (s *Store) refreshDir(dir string) {
	if s.syncPath == nil {
		return
	}
	if err := s.syncPath(dir); errors.Is(err, os.ErrNotExist) {
		s.revalidateNegativePath(dir)
		_ = s.syncPath(dir)
	}
}

func (s *Store) statPath(path string) (os.FileInfo, error) {
	info, err := os.Stat(path)
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		return info, err
	}
	s.revalidateNegativePath(path)
	return os.Stat(path)
}

func (s *Store) lstatPath(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		return info, err
	}
	s.revalidateNegativePath(path)
	return os.Lstat(path)
}

func (s *Store) regularFileExists(path string) (bool, error) {
	info, err := s.statPath(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

func (s *Store) readMeta(path string) (ClaimMeta, error) {
	meta, err := ReadMeta(path)
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		return meta, err
	}
	s.revalidateNegativePath(path)
	return ReadMeta(path)
}

func (s *Store) readLeaseInventory(leasesDir string) (LeaseInventory, error) {
	s.refreshDir(leasesDir)
	return ReadLeaseInventory(leasesDir)
}

func (s *Store) tryLockExisting(path string, mode LockMode) (LockHandle, error) {
	handle, err := tryLockExisting(s.locker, path, mode)
	if err != nil || handle != nil {
		return handle, err
	}
	s.revalidateNegativePath(path)
	return tryLockExisting(s.locker, path, mode)
}

func (s *Store) pollLockExisting(ctx context.Context, path string, mode LockMode) (LockHandle, error) {
	handle, err := pollLockExisting(ctx, s.locker, path, mode)
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		return handle, err
	}
	s.revalidateNegativePath(path)
	return pollLockExisting(ctx, s.locker, path, mode)
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
