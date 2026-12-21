package fsimage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	volumecontract "fast-sandbox/internal/volume/contract"
)

// DefaultForeignLeaseStaleAfter bounds when a NodeJanitor periodic sweep may
// inspect an unlocked lease recorded on another node (or remove a leftover
// staged .deleting-* directory left by a crashed node).
const DefaultForeignLeaseStaleAfter = 15 * time.Minute

func (s *Store) foreignStaleDuration() time.Duration {
	if s.foreignLeaseStaleAfter > 0 {
		return s.foreignLeaseStaleAfter
	}
	return DefaultForeignLeaseStaleAfter
}

// ReconcileClaim executes fenced dead-lease verification and reclamation for a
// single (namespace, claimName) using the driver's uniform lock primitive.
func (s *Store) ReconcileClaim(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
) (volumecontract.VolumeClaimReconcileResult, error) {
	if err := s.checkOpen(); err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if err := s.verifyMountReady(); err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if err := ValidatePathSegment("namespace", req.Namespace); err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if err := ValidatePathSegment("claimName", req.ClaimName); err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if req.ExpectedSandboxUID != "" {
		if err := ValidatePathSegment("expectedSandboxUID", req.ExpectedSandboxUID); err != nil {
			return volumecontract.VolumeClaimReconcileResult{}, err
		}
	}
	if isSandboxAlive == nil {
		return volumecontract.VolumeClaimReconcileResult{}, fmt.Errorf("%w: sandbox liveness checker is required", volumecontract.ErrInvalidVolumeRequest)
	}
	return s.reconcileClaim(ctx, req, nil, isSandboxAlive, false)
}

// ReconcileOrphans runs a node-sharded sweep across <mountPath>/claims/. It
// inspects leases belonging to this node (lease.node == NODE_NAME) immediately
// and foreign-node leases only when unlocked and stale beyond
// ForeignLeaseStaleAfter (default 15m). It also cleans up expired leftover
// staged .deleting-* directories.
func (s *Store) ReconcileOrphans(ctx context.Context, isSandboxAlive volumecontract.SandboxLivenessFunc) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.verifyMountReady(); err != nil {
		return err
	}
	if isSandboxAlive == nil {
		return fmt.Errorf("%w: sandbox liveness checker is required", volumecontract.ErrInvalidVolumeRequest)
	}

	claimsRoot := s.layout.ClaimsDir()
	nsEntries, err := os.ReadDir(claimsRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read volume claims root %q: %w", claimsRoot, err)
	}

	now := s.now().UTC()
	staleAfter := s.foreignStaleDuration()
	shouldInspect := func(rec LeaseRecord) bool {
		if s.nodeName != "" && rec.Node == s.nodeName {
			return true
		}
		return !rec.UpdatedAt.IsZero() && now.Sub(rec.UpdatedAt) >= staleAfter
	}

	var errs []error
	for _, nsEntry := range nsEntries {
		if ctx != nil && ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		if !nsEntry.IsDir() || strings.HasPrefix(nsEntry.Name(), ".") {
			continue
		}
		namespace := nsEntry.Name()
		nsDir := s.layout.NamespaceDir(namespace)
		claimEntries, readErr := os.ReadDir(nsDir)
		if readErr != nil {
			if !errors.Is(readErr, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("read namespace claims dir %q: %w", nsDir, readErr))
			}
			continue
		}

		for _, claimEntry := range claimEntries {
			if ctx != nil && ctx.Err() != nil {
				errs = append(errs, ctx.Err())
				break
			}
			if !claimEntry.IsDir() {
				continue
			}
			name := claimEntry.Name()
			if strings.HasPrefix(name, ".deleting-") {
				if sweepErr := s.sweepStaleDeletingDir(filepath.Join(nsDir, name), now, staleAfter); sweepErr != nil {
					errs = append(errs, sweepErr)
				}
				continue
			}
			if strings.HasPrefix(name, ".") {
				continue
			}

			inv, invErr := ReadLeaseInventory(s.layout.ClaimLeasesDir(namespace, name))
			if invErr != nil {
				if !errors.Is(invErr, os.ErrNotExist) {
					errs = append(errs, fmt.Errorf("read leases for %s/%s: %w", namespace, name, invErr))
				}
				continue
			}
			if !hasMatchingLease(inv, shouldInspect) {
				continue
			}
			_, recErr := s.reconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
				Namespace: namespace,
				ClaimName: name,
			}, shouldInspect, isSandboxAlive, true)
			if recErr != nil {
				errs = append(errs, recErr)
			}
		}
	}
	return errors.Join(errs...)
}

func hasMatchingLease(inv LeaseInventory, match func(LeaseRecord) bool) bool {
	if inv.RW != nil && match(*inv.RW) {
		return true
	}
	for _, rec := range inv.RO {
		if match(rec) {
			return true
		}
	}
	return false
}

func (s *Store) sweepStaleDeletingDir(stagedDir string, now time.Time, staleAfter time.Duration) error {
	info, err := os.Lstat(stagedDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if now.Sub(info.ModTime()) < staleAfter {
		return nil
	}
	claimLock, err := tryLockExisting(s.locker, filepath.Join(stagedDir, "lock"), LockExclusive)
	if err != nil {
		if errors.Is(err, ErrLockContended) {
			return nil
		}
		return err
	}
	if claimLock != nil {
		_ = claimLock.Unlock()
	}
	if err := os.RemoveAll(stagedDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale deleting claim dir %q: %w", stagedDir, err)
	}
	return nil
}

func (s *Store) reconcileClaim(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	skipContended bool,
) (volumecontract.VolumeClaimReconcileResult, error) {
	claimDir := s.layout.ClaimDir(req.Namespace, req.ClaimName)
	if _, err := os.Lstat(claimDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if req.ExpectedSandboxUID != "" {
				return volumecontract.VolumeClaimReconcileResult{}, s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
			}
			return volumecontract.VolumeClaimReconcileResult{}, nil
		}
		return volumecontract.VolumeClaimReconcileResult{}, fmt.Errorf("stat claim dir %q: %w", claimDir, err)
	}

	lockPath := s.layout.ClaimLockPath(req.Namespace, req.ClaimName)
	claimLock, err := tryLockExisting(s.locker, lockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, ErrLockContended) {
			return s.reconcileContendedClaim(ctx, req, filter, isSandboxAlive, skipContended)
		}
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	unlockClaim := makeOnceUnlocker(&claimLock)
	defer func() { _ = unlockClaim() }()

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(req.Namespace, req.ClaimName)
	ctlLock, err := pollLockExisting(ctx, s.locker, ctlLockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if req.ExpectedSandboxUID != "" {
				return volumecontract.VolumeClaimReconcileResult{}, errors.Join(unlockClaim(), s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID))
			}
			return volumecontract.VolumeClaimReconcileResult{}, nil
		}
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	unlockCtl := makeOnceUnlocker(&ctlLock)
	defer func() { _ = unlockCtl() }()

	if !lockMatchesOrAbsent(claimLock, lockPath) || !lockMatchesOrAbsent(ctlLock, ctlLockPath) {
		return volumecontract.VolumeClaimReconcileResult{}, nil
	}

	res, deletingDir, autoDeleteUID, err := s.reconcileClaimUnderExclusiveLocks(ctx, req, filter, isSandboxAlive)
	if err != nil && deletingDir == "" {
		return res, err
	}
	if deletingDir != "" {
		ctlErr := unlockCtl()
		claimErr := unlockClaim()
		rmErr := os.RemoveAll(deletingDir)
		sweepErr := s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, autoDeleteUID)
		return res, errors.Join(err, ctlErr, claimErr, rmErr, sweepErr)
	}
	if req.ExpectedSandboxUID != "" {
		ctlErr := unlockCtl()
		claimErr := unlockClaim()
		sweepErr := s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
		return res, errors.Join(err, ctlErr, claimErr, sweepErr)
	}
	return res, err
}

// reconcileContendedClaim handles claims whose <claimDir>/lock is currently
// held by at least one live process:
//   - Never removes a Running lease or rw.json, and never triggers autoDelete.
//   - When ExpectedSandboxUID is set and no lease for that UID remains on disk,
//     returns idempotent success so deleting an already-cleaned Sandbox is never
//     stalled by a newer sandbox holding the claim lock.
//   - When a non-blocking shared lock succeeds (proving no live RWO writer
//     exists, only live ROX readers), safely removes verified-dead Paused
//     ro-<uid>.json leases under leases/.ctl.lock so live ROX readers never
//     block deletion of unrelated Paused ROX sandboxes.
func (s *Store) reconcileContendedClaim(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	skipContended bool,
) (volumecontract.VolumeClaimReconcileResult, error) {
	lockPath := s.layout.ClaimLockPath(req.Namespace, req.ClaimName)
	sharedLock, sharedErr := tryLockExisting(s.locker, lockPath, LockShared)
	hasSharedLock := sharedErr == nil
	if hasSharedLock && sharedLock != nil {
		defer func() { _ = sharedLock.Unlock() }()
	} else if sharedErr != nil && !errors.Is(sharedErr, ErrLockContended) {
		return volumecontract.VolumeClaimReconcileResult{}, sharedErr
	}

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(req.Namespace, req.ClaimName)
	ctlLock, err := pollLockExisting(ctx, s.locker, ctlLockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if req.ExpectedSandboxUID != "" {
				return volumecontract.VolumeClaimReconcileResult{}, s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
			}
			return volumecontract.VolumeClaimReconcileResult{}, nil
		}
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	unlockCtl := makeOnceUnlocker(&ctlLock)
	defer func() { _ = unlockCtl() }()

	if !lockMatchesOrAbsent(ctlLock, ctlLockPath) || (hasSharedLock && !lockMatchesOrAbsent(sharedLock, lockPath)) {
		return volumecontract.VolumeClaimReconcileResult{}, nil
	}

	inv, err := ReadLeaseInventory(s.layout.ClaimLeasesDir(req.Namespace, req.ClaimName))
	if err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}

	if req.ExpectedSandboxUID != "" {
		hasExpectedRW := inv.RW != nil && inv.RW.SandboxUID == req.ExpectedSandboxUID
		expectedRO, hasExpectedRO := inv.RO[req.ExpectedSandboxUID]
		if !hasExpectedRW && !hasExpectedRO {
			ctlErr := unlockCtl()
			sweepErr := s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
			return volumecontract.VolumeClaimReconcileResult{}, errors.Join(ctlErr, sweepErr)
		}
		if hasExpectedRW || !hasSharedLock || expectedRO.State != LeaseStatePaused {
			if skipContended {
				return volumecontract.VolumeClaimReconcileResult{}, nil
			}
			return volumecontract.VolumeClaimReconcileResult{}, fmt.Errorf("%w: claim %s/%s lock held", ErrLockContended, req.Namespace, req.ClaimName)
		}
		alive, checkErr := isSandboxAlive(ctx, req.Namespace, expectedRO.SandboxName, expectedRO.SandboxUID)
		if checkErr != nil {
			return volumecontract.VolumeClaimReconcileResult{}, checkErr
		}
		if alive {
			return volumecontract.VolumeClaimReconcileResult{}, nil
		}
		if err := removeIfExists(s.layout.ClaimROLeasePath(req.Namespace, req.ClaimName, expectedRO.SandboxUID)); err != nil {
			return volumecontract.VolumeClaimReconcileResult{}, err
		}
		ctlErr := unlockCtl()
		sweepErr := s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
		return volumecontract.VolumeClaimReconcileResult{ReclaimedLeases: 1}, errors.Join(ctlErr, sweepErr)
	}

	if !hasSharedLock {
		return volumecontract.VolumeClaimReconcileResult{}, nil
	}

	var res volumecontract.VolumeClaimReconcileResult
	var checkErrs []error
	for uid, rec := range inv.RO {
		if rec.State != LeaseStatePaused {
			continue
		}
		if filter != nil && !filter(rec) {
			continue
		}
		alive, checkErr := isSandboxAlive(ctx, req.Namespace, rec.SandboxName, rec.SandboxUID)
		if checkErr != nil {
			checkErrs = append(checkErrs, checkErr)
			continue
		}
		if alive {
			continue
		}
		if err := removeIfExists(s.layout.ClaimROLeasePath(req.Namespace, req.ClaimName, uid)); err != nil {
			checkErrs = append(checkErrs, err)
			continue
		}
		res.ReclaimedLeases++
	}
	return res, errors.Join(checkErrs...)
}

func (s *Store) reconcileClaimUnderExclusiveLocks(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
) (res volumecontract.VolumeClaimReconcileResult, deletingDir string, autoDeleteUID string, retErr error) {
	inv, err := ReadLeaseInventory(s.layout.ClaimLeasesDir(req.Namespace, req.ClaimName))
	if err != nil {
		return res, "", "", err
	}
	if inv.Empty() {
		return res, "", "", nil
	}

	metaPath := s.layout.ClaimMetaPath(req.Namespace, req.ClaimName)
	meta, metaErr := ReadMeta(metaPath)
	metaExists := metaErr == nil
	if metaErr != nil && !errors.Is(metaErr, os.ErrNotExist) {
		return res, "", "", metaErr
	}

	var checkErrs []error
	deadRW := false
	crashedRunningRWO := false
	deadROUIDs := make(map[string]struct{})
	deadUIDs := make(map[string]struct{})

	matchesTarget := func(rec LeaseRecord) bool {
		if req.ExpectedSandboxUID != "" && rec.SandboxUID != req.ExpectedSandboxUID {
			return false
		}
		if filter != nil && !filter(rec) {
			return false
		}
		return true
	}

	if inv.RW != nil && matchesTarget(*inv.RW) {
		alive, checkErr := isSandboxAlive(ctx, req.Namespace, inv.RW.SandboxName, inv.RW.SandboxUID)
		if checkErr != nil {
			checkErrs = append(checkErrs, checkErr)
		} else if !alive {
			deadRW = true
			deadUIDs[inv.RW.SandboxUID] = struct{}{}
			if inv.RW.State == LeaseStateRunning {
				crashedRunningRWO = true
			}
		}
	}

	for uid, rec := range inv.RO {
		if !matchesTarget(rec) {
			continue
		}
		alive, checkErr := isSandboxAlive(ctx, req.Namespace, rec.SandboxName, rec.SandboxUID)
		if checkErr != nil {
			checkErrs = append(checkErrs, checkErr)
			continue
		}
		if !alive {
			deadROUIDs[uid] = struct{}{}
			deadUIDs[rec.SandboxUID] = struct{}{}
		}
	}

	reclaimedCount := len(deadROUIDs)
	if deadRW {
		reclaimedCount++
	}
	if reclaimedCount == 0 {
		return res, "", "", errors.Join(checkErrs...)
	}

	remainingRW := inv.RW != nil && !deadRW
	remainingRO := len(inv.RO) - len(deadROUIDs)
	leasesEmptyAfter := !remainingRW && remainingRO == 0

	if len(checkErrs) == 0 && leasesEmptyAfter && metaExists && meta.AutoDelete && meta.CreatedBySandboxUID != "" {
		if _, creatorReclaimed := deadUIDs[meta.CreatedBySandboxUID]; creatorReclaimed {
			claimDir := s.layout.ClaimDir(req.Namespace, req.ClaimName)
			stagedDir := s.layout.ClaimDeletingDir(req.Namespace, req.ClaimName, meta.CreatedBySandboxUID)
			// Stage atomic rename before unlinking leases so a failed rename or
			// node crash preserves the lease for deterministic retry.
			if err := os.Rename(claimDir, stagedDir); err != nil && !errors.Is(err, os.ErrNotExist) {
				return res, "", "", fmt.Errorf("stage auto-delete rename %q -> %q: %w", claimDir, stagedDir, err)
			}
			res.ReclaimedLeases = reclaimedCount
			res.MarkedRecovery = crashedRunningRWO
			res.DeletedClaim = true
			return res, stagedDir, meta.CreatedBySandboxUID, nil
		}
	}

	// Persist needsRecovery before unlinking rw.json so a crash mid-reclaim
	// can never drop crash-recovery fencing for subsequent ROX attachments.
	if crashedRunningRWO && metaExists && !meta.NeedsRecovery {
		meta.NeedsRecovery = true
		if err := WriteMeta(metaPath, meta); err != nil {
			return res, "", "", errors.Join(append(checkErrs, err)...)
		}
		res.MarkedRecovery = true
	}

	if deadRW {
		if err := removeIfExists(s.layout.ClaimRWLeasePath(req.Namespace, req.ClaimName)); err != nil {
			return res, "", "", errors.Join(append(checkErrs, err)...)
		}
		res.ReclaimedLeases++
	}
	for uid := range deadROUIDs {
		if err := removeIfExists(s.layout.ClaimROLeasePath(req.Namespace, req.ClaimName, uid)); err != nil {
			checkErrs = append(checkErrs, err)
			continue
		}
		res.ReclaimedLeases++
	}
	return res, "", "", errors.Join(checkErrs...)
}
