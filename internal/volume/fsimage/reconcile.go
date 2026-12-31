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
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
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
	return s.reconcileClaim(ctx, req, nil, isSandboxAlive, isFastletPodAlive, false)
}

// ReconcileOrphans runs a node-sharded sweep across <mountPath>/claims/. It
// inspects leases belonging to this node (lease.node == NODE_NAME) immediately
// and foreign-node leases only when unlocked and stale beyond
// ForeignLeaseStaleAfter (default 15m). It also cleans up expired leftover
// staged .deleting-* directories.
func (s *Store) ReconcileOrphans(
	ctx context.Context,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
) error {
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
	s.refreshDir(claimsRoot)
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
		if ctxErr := contextErr(ctx); ctxErr != nil {
			errs = append(errs, ctxErr)
			break
		}
		if !nsEntry.IsDir() || strings.HasPrefix(nsEntry.Name(), ".") {
			continue
		}
		if nsErr := s.reconcileNamespaceOrphans(ctx, nsEntry.Name(), now, staleAfter, shouldInspect, isSandboxAlive, isFastletPodAlive); nsErr != nil {
			errs = append(errs, nsErr)
		}
	}
	return errors.Join(errs...)
}

func contextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

func (s *Store) reconcileNamespaceOrphans(
	ctx context.Context,
	namespace string,
	now time.Time,
	staleAfter time.Duration,
	shouldInspect func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
) error {
	nsDir := s.layout.NamespaceDir(namespace)
	s.refreshDir(nsDir)
	claimEntries, err := os.ReadDir(nsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read namespace claims dir %q: %w", nsDir, err)
	}

	var errs []error
	for _, entry := range claimEntries {
		if ctxErr := contextErr(ctx); ctxErr != nil {
			errs = append(errs, ctxErr)
			break
		}
		if !entry.IsDir() {
			continue
		}
		if entryErr := s.reconcileOrphanDirEntry(ctx, namespace, nsDir, entry.Name(), now, staleAfter, shouldInspect, isSandboxAlive, isFastletPodAlive); entryErr != nil {
			errs = append(errs, entryErr)
		}
	}
	return errors.Join(errs...)
}

func (s *Store) reconcileOrphanDirEntry(
	ctx context.Context,
	namespace, nsDir, name string,
	now time.Time,
	staleAfter time.Duration,
	shouldInspect func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
) error {
	if strings.HasPrefix(name, ".deleting-") {
		return s.sweepStaleDeletingDir(filepath.Join(nsDir, name), now, staleAfter)
	}
	if strings.HasPrefix(name, ".") {
		return nil
	}
	inv, err := s.readLeaseInventory(s.layout.ClaimLeasesDir(namespace, name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read leases for %s/%s: %w", namespace, name, err)
	}
	if !hasMatchingLease(inv, shouldInspect) {
		return nil
	}
	_, err = s.reconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace: namespace,
		ClaimName: name,
	}, shouldInspect, isSandboxAlive, isFastletPodAlive, true)
	return err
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
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
	skipContended bool,
) (volumecontract.VolumeClaimReconcileResult, error) {
	claimDir := s.layout.ClaimDir(req.Namespace, req.ClaimName)
	if _, err := s.lstatPath(claimDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if req.ExpectedSandboxUID != "" {
				return volumecontract.VolumeClaimReconcileResult{}, s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
			}
			return volumecontract.VolumeClaimReconcileResult{}, nil
		}
		return volumecontract.VolumeClaimReconcileResult{}, fmt.Errorf("stat claim dir %q: %w", claimDir, err)
	}

	lockPath := s.layout.ClaimLockPath(req.Namespace, req.ClaimName)
	claimLock, err := s.tryLockExisting(lockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, ErrLockContended) {
			return s.reconcileContendedClaim(ctx, req, filter, isSandboxAlive, isFastletPodAlive, skipContended)
		}
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	unlockClaim := makeOnceUnlocker(&claimLock)
	defer func() { _ = unlockClaim() }()

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(req.Namespace, req.ClaimName)
	ctlLock, err := s.pollLockExisting(ctx, ctlLockPath, LockExclusive)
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

	if current, err := s.checkLockMatchesOrAbsent(claimLock, lockPath); err != nil || !current {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if current, err := s.checkLockMatchesOrAbsent(ctlLock, ctlLockPath); err != nil || !current {
		return volumecontract.VolumeClaimReconcileResult{}, err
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
//   - Never removes rw.json and never triggers autoDelete.
//   - When ExpectedSandboxUID is set and no lease for that UID remains on disk,
//     returns idempotent success so deleting an already-cleaned Sandbox is never
//     stalled by a newer sandbox holding the claim lock.
//   - When a non-blocking shared lock succeeds (proving no live RWO writer
//     exists, only live ROX readers), safely removes verified-dead
//     ro-<uid>.json leases under leases/.ctl.lock: Paused ROX leases require
//     isSandboxAlive == false, while Running ROX leases additionally require
//     isFastletPodAlive == false for the lease's FastletPodUID so a still-live
//     or terminating Fastlet container cannot have its ROX lease unlinked while
//     sibling ROX readers hold LOCK_SH.
func (s *Store) reconcileContendedClaim(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
	skipContended bool,
) (volumecontract.VolumeClaimReconcileResult, error) {
	lockPath := s.layout.ClaimLockPath(req.Namespace, req.ClaimName)
	sharedLock, sharedErr := s.tryLockExisting(lockPath, LockShared)
	hasSharedLock := sharedErr == nil
	if hasSharedLock && sharedLock != nil {
		defer func() { _ = sharedLock.Unlock() }()
	} else if sharedErr != nil && !errors.Is(sharedErr, ErrLockContended) {
		return volumecontract.VolumeClaimReconcileResult{}, sharedErr
	}

	ctlLockPath := s.layout.ClaimLeaseCtlLockPath(req.Namespace, req.ClaimName)
	ctlLock, err := s.pollLockExisting(ctx, ctlLockPath, LockExclusive)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return volumecontract.VolumeClaimReconcileResult{}, s.cleanupExpectedStagedDirs(req)
		}
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	unlockCtl := makeOnceUnlocker(&ctlLock)
	defer func() { _ = unlockCtl() }()

	if current, err := s.checkLockMatchesOrAbsent(ctlLock, ctlLockPath); err != nil || !current {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if hasSharedLock {
		if current, err := s.checkLockMatchesOrAbsent(sharedLock, lockPath); err != nil || !current {
			return volumecontract.VolumeClaimReconcileResult{}, err
		}
	}

	inv, err := s.readLeaseInventory(s.layout.ClaimLeasesDir(req.Namespace, req.ClaimName))
	if err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	if req.ExpectedSandboxUID != "" {
		return s.reconcileContendedExpectedUID(ctx, req, inv, hasSharedLock, skipContended, unlockCtl, isSandboxAlive, isFastletPodAlive)
	}
	if !hasSharedLock {
		return volumecontract.VolumeClaimReconcileResult{}, nil
	}
	return s.reconcileContendedROX(ctx, req, inv, filter, isSandboxAlive, isFastletPodAlive)
}

func (s *Store) cleanupExpectedStagedDirs(req volumecontract.VolumeClaimReconcileRequest) error {
	if req.ExpectedSandboxUID == "" {
		return nil
	}
	return s.cleanupStagedDeletingDirs(req.Namespace, req.ClaimName, req.ExpectedSandboxUID)
}

func contendedClaimResult(req volumecontract.VolumeClaimReconcileRequest, skipContended bool) (volumecontract.VolumeClaimReconcileResult, error) {
	if skipContended {
		return volumecontract.VolumeClaimReconcileResult{}, nil
	}
	return volumecontract.VolumeClaimReconcileResult{}, fmt.Errorf("%w: claim %s/%s lock held", ErrLockContended, req.Namespace, req.ClaimName)
}

func canReclaimContendedROLease(rec LeaseRecord, isFastletPodAlive volumecontract.FastletPodLivenessFunc) bool {
	switch rec.State {
	case LeaseStatePaused:
		return true
	case LeaseStateRunning:
		return isFastletPodAlive != nil && rec.FastletPodUID != ""
	default:
		return false
	}
}

func (s *Store) reconcileContendedExpectedUID(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	inv LeaseInventory,
	hasSharedLock, skipContended bool,
	unlockCtl func() error,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
) (volumecontract.VolumeClaimReconcileResult, error) {
	hasExpectedRW := inv.RW != nil && inv.RW.SandboxUID == req.ExpectedSandboxUID
	expectedRO, hasExpectedRO := inv.RO[req.ExpectedSandboxUID]
	if !hasExpectedRW && !hasExpectedRO {
		return volumecontract.VolumeClaimReconcileResult{}, errors.Join(unlockCtl(), s.cleanupExpectedStagedDirs(req))
	}
	if hasExpectedRW || !hasSharedLock || !canReclaimContendedROLease(expectedRO, isFastletPodAlive) {
		return contendedClaimResult(req, skipContended)
	}
	alive, checkErr := isSandboxAlive(ctx, req.Namespace, expectedRO.SandboxName, expectedRO.SandboxUID)
	if checkErr != nil {
		return volumecontract.VolumeClaimReconcileResult{}, checkErr
	}
	if alive {
		if expectedRO.State == LeaseStateRunning {
			return contendedClaimResult(req, skipContended)
		}
		return volumecontract.VolumeClaimReconcileResult{}, nil
	}
	if expectedRO.State == LeaseStateRunning {
		podAlive, podErr := isFastletPodAlive(ctx, req.Namespace, expectedRO.FastletPodUID)
		if podErr != nil {
			return volumecontract.VolumeClaimReconcileResult{}, podErr
		}
		if podAlive {
			return contendedClaimResult(req, skipContended)
		}
	}
	if err := removeIfExists(s.layout.ClaimROLeasePath(req.Namespace, req.ClaimName, expectedRO.SandboxUID)); err != nil {
		return volumecontract.VolumeClaimReconcileResult{}, err
	}
	return volumecontract.VolumeClaimReconcileResult{ReclaimedLeases: 1}, errors.Join(unlockCtl(), s.cleanupExpectedStagedDirs(req))
}

func (s *Store) reconcileContendedROX(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	inv LeaseInventory,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
	isFastletPodAlive volumecontract.FastletPodLivenessFunc,
) (volumecontract.VolumeClaimReconcileResult, error) {
	var res volumecontract.VolumeClaimReconcileResult
	var checkErrs []error
	podAliveCache := make(map[string]bool)
	for uid, rec := range inv.RO {
		if !canReclaimContendedROLease(rec, isFastletPodAlive) || (filter != nil && !filter(rec)) {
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
		if rec.State == LeaseStateRunning {
			podAlive, cached := podAliveCache[rec.FastletPodUID]
			if !cached {
				var podErr error
				podAlive, podErr = isFastletPodAlive(ctx, req.Namespace, rec.FastletPodUID)
				if podErr != nil {
					checkErrs = append(checkErrs, podErr)
					continue
				}
				podAliveCache[rec.FastletPodUID] = podAlive
			}
			if podAlive {
				continue
			}
		}
		if err := removeIfExists(s.layout.ClaimROLeasePath(req.Namespace, req.ClaimName, uid)); err != nil {
			checkErrs = append(checkErrs, err)
			continue
		}
		res.ReclaimedLeases++
	}
	return res, errors.Join(checkErrs...)
}

type leaseReclaimPlan struct {
	deadRW            bool
	crashedRunningRWO bool
	deadROUIDs        map[string]struct{}
	deadUIDs          map[string]struct{}
	checkErrs         []error
}

func (p *leaseReclaimPlan) reclaimedCount() int {
	n := len(p.deadROUIDs)
	if p.deadRW {
		n++
	}
	return n
}

func (s *Store) classifyClaimLeases(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	inv LeaseInventory,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
) leaseReclaimPlan {
	plan := leaseReclaimPlan{
		deadROUIDs: make(map[string]struct{}),
		deadUIDs:   make(map[string]struct{}),
	}
	matchesTarget := func(rec LeaseRecord) bool {
		if req.ExpectedSandboxUID != "" && rec.SandboxUID != req.ExpectedSandboxUID {
			return false
		}
		return filter == nil || filter(rec)
	}

	if inv.RW != nil && matchesTarget(*inv.RW) {
		alive, checkErr := isSandboxAlive(ctx, req.Namespace, inv.RW.SandboxName, inv.RW.SandboxUID)
		if checkErr != nil {
			plan.checkErrs = append(plan.checkErrs, checkErr)
		} else if !alive {
			plan.deadRW = true
			plan.deadUIDs[inv.RW.SandboxUID] = struct{}{}
			plan.crashedRunningRWO = inv.RW.State == LeaseStateRunning
		}
	}

	for uid, rec := range inv.RO {
		if !matchesTarget(rec) {
			continue
		}
		alive, checkErr := isSandboxAlive(ctx, req.Namespace, rec.SandboxName, rec.SandboxUID)
		if checkErr != nil {
			plan.checkErrs = append(plan.checkErrs, checkErr)
			continue
		}
		if !alive {
			plan.deadROUIDs[uid] = struct{}{}
			plan.deadUIDs[rec.SandboxUID] = struct{}{}
		}
	}
	return plan
}

func (s *Store) reconcileClaimUnderExclusiveLocks(
	ctx context.Context,
	req volumecontract.VolumeClaimReconcileRequest,
	filter func(LeaseRecord) bool,
	isSandboxAlive volumecontract.SandboxLivenessFunc,
) (res volumecontract.VolumeClaimReconcileResult, deletingDir string, autoDeleteUID string, retErr error) {
	inv, err := s.readLeaseInventory(s.layout.ClaimLeasesDir(req.Namespace, req.ClaimName))
	if err != nil || inv.Empty() {
		return res, "", "", err
	}

	metaPath := s.layout.ClaimMetaPath(req.Namespace, req.ClaimName)
	meta, metaErr := s.readMeta(metaPath)
	metaExists := metaErr == nil
	if metaErr != nil && !errors.Is(metaErr, os.ErrNotExist) {
		return res, "", "", metaErr
	}

	plan := s.classifyClaimLeases(ctx, req, inv, filter, isSandboxAlive)
	if plan.reclaimedCount() == 0 {
		return res, "", "", errors.Join(plan.checkErrs...)
	}

	if shouldStageAutoDelete(inv, meta, metaExists, plan) {
		stagedDir, renameErr := s.stageAutoDeleteRename(req.Namespace, req.ClaimName, meta.CreatedBySandboxUID)
		if renameErr != nil {
			return res, "", "", renameErr
		}
		res.ReclaimedLeases = plan.reclaimedCount()
		res.MarkedRecovery = plan.crashedRunningRWO
		res.DeletedClaim = true
		return res, stagedDir, meta.CreatedBySandboxUID, nil
	}

	return s.applyClaimReclamation(req, metaPath, meta, metaExists, plan)
}

func shouldStageAutoDelete(inv LeaseInventory, meta ClaimMeta, metaExists bool, plan leaseReclaimPlan) bool {
	if len(plan.checkErrs) != 0 || !metaExists || !meta.AutoDelete || meta.CreatedBySandboxUID == "" {
		return false
	}
	remainingRW := inv.RW != nil && !plan.deadRW
	remainingRO := len(inv.RO) - len(plan.deadROUIDs)
	if remainingRW || remainingRO != 0 {
		return false
	}
	_, creatorReclaimed := plan.deadUIDs[meta.CreatedBySandboxUID]
	return creatorReclaimed
}

func (s *Store) stageAutoDeleteRename(namespace, claimName, creatorUID string) (string, error) {
	claimDir := s.layout.ClaimDir(namespace, claimName)
	stagedDir := s.layout.ClaimDeletingDir(namespace, claimName, creatorUID)
	// Stage atomic rename before unlinking leases so a failed rename or node
	// crash preserves the lease for deterministic retry.
	if err := os.Rename(claimDir, stagedDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("stage auto-delete rename %q -> %q: %w", claimDir, stagedDir, err)
	}
	return stagedDir, nil
}

func (s *Store) applyClaimReclamation(
	req volumecontract.VolumeClaimReconcileRequest,
	metaPath string,
	meta ClaimMeta,
	metaExists bool,
	plan leaseReclaimPlan,
) (res volumecontract.VolumeClaimReconcileResult, deletingDir string, autoDeleteUID string, retErr error) {
	// Persist needsRecovery before unlinking rw.json so a crash mid-reclaim
	// can never drop crash-recovery fencing for subsequent ROX attachments.
	if plan.crashedRunningRWO && metaExists && !meta.NeedsRecovery {
		meta.NeedsRecovery = true
		if err := WriteMeta(metaPath, meta); err != nil {
			return res, "", "", errors.Join(append(plan.checkErrs, err)...)
		}
		res.MarkedRecovery = true
	}

	if plan.deadRW {
		if err := removeIfExists(s.layout.ClaimRWLeasePath(req.Namespace, req.ClaimName)); err != nil {
			return res, "", "", errors.Join(append(plan.checkErrs, err)...)
		}
		res.ReclaimedLeases++
	}
	for uid := range plan.deadROUIDs {
		if err := removeIfExists(s.layout.ClaimROLeasePath(req.Namespace, req.ClaimName, uid)); err != nil {
			plan.checkErrs = append(plan.checkErrs, err)
			continue
		}
		res.ReclaimedLeases++
	}
	return res, "", "", errors.Join(plan.checkErrs...)
}
