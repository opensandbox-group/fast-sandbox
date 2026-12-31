package fastpath

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	clientgocache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	// DefaultVolumeReleaseWaitTimeout bounds how long CreateSandbox waits for
	// a Releasing holder's finalizer cleanup before returning ReasonVolumeInUse.
	DefaultVolumeReleaseWaitTimeout = 8 * time.Second

	defaultAmbiguousProbeTimeout = 2 * time.Second
	defaultAmbiguousPollInterval = 250 * time.Millisecond
	maxAmbiguousPollInterval     = 2 * time.Second
	maxReleasedUIDTombstones     = 4096
	defaultReleasingPollInterval = 100 * time.Millisecond
)

type claimKey struct {
	namespace string
	claimName string
}

type activeClaimHolder struct {
	namespace   string
	sandboxName string
	uid         types.UID
	specHash    string
	readOnly    bool
}

type releasingClaimHolder struct {
	namespace   string
	sandboxName string
	uid         types.UID
	readOnly    bool
	done        chan struct{}
}

type pendingClaimHold struct {
	token       uint64
	namespace   string
	sandboxName string
	specHash    string
	readOnly    bool
}

type claimEntry struct {
	active    map[types.UID]activeClaimHolder
	releasing map[types.UID]*releasingClaimHolder
	pending   map[uint64]pendingClaimHold
}

func newClaimEntry() *claimEntry {
	return &claimEntry{
		active:    make(map[types.UID]activeClaimHolder),
		releasing: make(map[types.UID]*releasingClaimHolder),
		pending:   make(map[uint64]pendingClaimHold),
	}
}

func (e *claimEntry) empty() bool {
	return len(e.active) == 0 && len(e.releasing) == 0 && len(e.pending) == 0
}

type sandboxClaimRecord struct {
	namespace   string
	sandboxName string
	claims      []claimRequest
}

type pendingReservationRecord struct {
	namespace   string
	sandboxName string
	specHash    string
	volumes     []claimRequest
	ambiguous   bool
}

type claimRequest struct {
	key      claimKey
	readOnly bool
}

// VolumeClaimTracker enforces backend-independent RWO/ROX mutual exclusion in
// FastPath before persisting Sandbox CRs to etcd.
//
// Per-UID lifecycle transitions are strictly monotonic:
//
//	Active -> Releasing -> Released
//
// so stale Informer events cannot regress a deleting or released Sandbox back
// into Active ownership. In multi-replica FastPath deployments, each replica
// stays synchronized via the Sandbox Informer; sub-millisecond cross-replica
// races are fenced by Fastlet's data-plane volume lock seatbelt
// (ErrorVolumeInUse -> rollbackRejectedCreate) per OSEP-0037 Section 5, with
// shared control-plane ownership planned for Phase 2's first-class
// SandboxVolume CRD.
type VolumeClaimTracker struct {
	// ReleaseWaitTimeout overrides DefaultVolumeReleaseWaitTimeout when > 0.
	ReleaseWaitTimeout time.Duration
	// ambiguousPollInterval overrides defaultAmbiguousPollInterval in tests.
	ambiguousPollInterval time.Duration
	// ambiguousProbeTimeout overrides defaultAmbiguousProbeTimeout in tests.
	ambiguousProbeTimeout time.Duration

	trackedCount atomic.Int64

	mu            sync.Mutex
	claims        map[claimKey]*claimEntry
	bySandbox     map[types.UID]sandboxClaimRecord
	nextToken     uint64
	pending       map[uint64]pendingReservationRecord
	releasedUIDs  map[types.UID]struct{}
	releasedOrder []types.UID
	handlerReg    clientgocache.ResourceEventHandlerRegistration
	lifeCtx       context.Context
	closeOnce     sync.Once
	closedCh      chan struct{}
}

// VolumeClaimReservation represents an in-flight Reserve call. Callers must
// defer Cancel() and call Commit(sandbox) once the Sandbox CR is persisted.
type VolumeClaimReservation struct {
	tracker   *VolumeClaimTracker
	token     uint64
	directUID types.UID
	done      bool
}

// NewVolumeClaimTracker constructs an empty VolumeClaimTracker ready for
// startup hydration and Informer registration.
func NewVolumeClaimTracker() *VolumeClaimTracker {
	return &VolumeClaimTracker{
		claims:       make(map[claimKey]*claimEntry),
		bySandbox:    make(map[types.UID]sandboxClaimRecord),
		pending:      make(map[uint64]pendingReservationRecord),
		releasedUIDs: make(map[types.UID]struct{}),
		closedCh:     make(chan struct{}),
	}
}

// Close stops any background ambiguous-create reconciliation probes.
func (t *VolumeClaimTracker) Close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.initLocked()
	closedCh := t.closedCh
	t.mu.Unlock()
	t.closeOnce.Do(func() {
		close(closedCh)
	})
}

func (t *VolumeClaimTracker) initLocked() {
	if t.claims == nil {
		t.claims = make(map[claimKey]*claimEntry)
	}
	if t.bySandbox == nil {
		t.bySandbox = make(map[types.UID]sandboxClaimRecord)
	}
	if t.pending == nil {
		t.pending = make(map[uint64]pendingReservationRecord)
	}
	if t.releasedUIDs == nil {
		t.releasedUIDs = make(map[types.UID]struct{})
	}
	if t.closedCh == nil {
		t.closedCh = make(chan struct{})
	}
}

func (t *VolumeClaimTracker) releaseWaitTimeout() time.Duration {
	if t != nil && t.ReleaseWaitTimeout > 0 {
		return t.ReleaseWaitTimeout
	}
	return DefaultVolumeReleaseWaitTimeout
}

// Hydrate populates the tracker from all existing Sandbox CRs visible through
// reader before FastPath serves traffic.
func (t *VolumeClaimTracker) Hydrate(ctx context.Context, reader client.Reader) error {
	if t == nil || reader == nil {
		return nil
	}
	var list apiv1alpha2.SandboxList
	if err := reader.List(ctx, &list); err != nil {
		return fmt.Errorf("list Sandboxes for volume claim hydration: %w", err)
	}
	for index := range list.Items {
		t.SyncSandbox(&list.Items[index])
	}
	return nil
}

type releasingHolderRef struct {
	namespace   string
	sandboxName string
	uid         types.UID
}

// RefreshReleasing queries reader directly for any Sandbox currently tracked in
// Releasing state and updates or releases its claims. Used during post-handoff
// detached RPC draining after the controller-runtime Sandbox informer has
// stopped so an in-flight Reserve wait still observes finalizer removal by the
// newly promoted leader.
func (t *VolumeClaimTracker) RefreshReleasing(ctx context.Context, reader client.Reader) {
	if t == nil || reader == nil {
		return
	}
	t.mu.Lock()
	var targets []releasingHolderRef
	seen := make(map[types.UID]struct{})
	for _, entry := range t.claims {
		for uid, rel := range entry.releasing {
			if _, ok := seen[uid]; ok {
				continue
			}
			seen[uid] = struct{}{}
			targets = append(targets, releasingHolderRef{
				namespace:   rel.namespace,
				sandboxName: rel.sandboxName,
				uid:         uid,
			})
		}
	}
	t.mu.Unlock()

	for _, target := range targets {
		if ctx.Err() != nil {
			return
		}
		var live apiv1alpha2.Sandbox
		err := reader.Get(ctx, types.NamespacedName{Namespace: target.namespace, Name: target.sandboxName}, &live)
		switch {
		case apierrors.IsNotFound(err):
			t.Release(target.namespace, target.sandboxName, target.uid)
		case err == nil:
			if live.UID != target.uid {
				t.Release(target.namespace, target.sandboxName, target.uid)
			}
			t.SyncSandbox(&live)
		}
	}
}

// PollReleasing periodically runs RefreshReleasing until ctx is cancelled.
func (t *VolumeClaimTracker) PollReleasing(ctx context.Context, reader client.Reader, interval time.Duration) {
	if t == nil || reader == nil {
		return
	}
	if interval <= 0 {
		interval = defaultReleasingPollInterval
	}
	t.RefreshReleasing(ctx, reader)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.RefreshReleasing(ctx, reader)
		}
	}
}

// RegisterInformer subscribes the tracker to Sandbox Informer events so claim
// ownership stays synchronized across both all-in-one and split-role
// (--role=fastpath / --role=controller) deployments.
func (t *VolumeClaimTracker) RegisterInformer(ctx context.Context, c ctrlcache.Cache) error {
	if t == nil || c == nil {
		return nil
	}
	t.mu.Lock()
	if t.handlerReg != nil {
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()

	informer, err := c.GetInformer(ctx, &apiv1alpha2.Sandbox{})
	if err != nil {
		return fmt.Errorf("get Sandbox informer for VolumeClaimTracker: %w", err)
	}
	reg, err := informer.AddEventHandler(clientgocache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if sb := sandboxFromEvent(obj); sb != nil {
				t.SyncSandbox(sb)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			sb := sandboxFromEvent(newObj)
			if sb == nil {
				return
			}
			// A delete and re-create under the same name can arrive as one
			// update after a relist; the old UID gets no DeleteFunc call.
			if old := sandboxFromEvent(oldObj); old != nil && old.UID != sb.UID {
				t.Release(old.Namespace, old.Name, old.UID)
			}
			t.SyncSandbox(sb)
		},
		DeleteFunc: func(obj any) {
			if sb := sandboxFromEvent(obj); sb != nil {
				t.Release(sb.Namespace, sb.Name, sb.UID)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("register Sandbox event handler for VolumeClaimTracker: %w", err)
	}
	t.mu.Lock()
	t.handlerReg = reg
	t.lifeCtx = ctx
	t.mu.Unlock()
	return nil
}

func sandboxFromEvent(obj any) *apiv1alpha2.Sandbox {
	if obj == nil {
		return nil
	}
	if tombstone, ok := obj.(clientgocache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	sb, _ := obj.(*apiv1alpha2.Sandbox)
	return sb
}

// SyncSandbox reconciles one Sandbox CR's lifecycle state into the tracker.
func (t *VolumeClaimTracker) SyncSandbox(sandbox *apiv1alpha2.Sandbox) {
	if t == nil || sandbox == nil || sandbox.UID == "" {
		return
	}
	if len(sandbox.Spec.Volumes) == 0 && t.trackedCount.Load() == 0 {
		return
	}
	t.mu.Lock()
	t.initLocked()
	_, alreadyReleased := t.releasedUIDs[sandbox.UID]
	_, tracked := t.bySandbox[sandbox.UID]
	t.mu.Unlock()
	if alreadyReleased {
		return
	}
	if len(sandbox.Spec.Volumes) == 0 && !tracked {
		return
	}
	hasFinalizer := slices.Contains(sandbox.Finalizers, assignment.CleanupFinalizer)
	specHash := sandbox.Annotations[assignment.AnnotationCreateSpecHash]
	if sandbox.DeletionTimestamp != nil {
		if hasFinalizer {
			t.MarkReleasing(sandbox)
		} else {
			t.Release(sandbox.Namespace, sandbox.Name, sandbox.UID)
		}
		t.absorbMatchingAmbiguousPending(sandbox.Namespace, sandbox.Name, specHash)
		return
	}
	if isTerminalSandboxState(sandbox.Status.Runtime.State) && !hasFinalizer {
		t.Release(sandbox.Namespace, sandbox.Name, sandbox.UID)
		t.absorbMatchingAmbiguousPending(sandbox.Namespace, sandbox.Name, specHash)
		return
	}

	reqs := buildClaimRequests(sandbox.Namespace, sandbox.Spec.Volumes)

	t.mu.Lock()
	defer t.mu.Unlock()
	t.initLocked()
	if _, released := t.releasedUIDs[sandbox.UID]; released {
		return
	}
	t.removeMatchingAmbiguousPendingLocked(sandbox.Namespace, sandbox.Name, specHash)
	// Do not regress a UID that has already entered Releasing back to Active.
	if t.isReleasingLocked(sandbox.UID) {
		return
	}
	t.upsertActiveLocked(sandbox.Namespace, sandbox.Name, sandbox.UID, specHash, reqs)
}

func isTerminalSandboxState(state apiv1alpha2.RuntimeState) bool {
	return state == apiv1alpha2.RuntimeStopped || state == apiv1alpha2.RuntimeFailed
}

// Reserve atomically checks RWO/ROX mutual exclusion across all requested
// volumes and records a reservation. If any requested volume conflicts with an
// Active holder, Reserve fails fast with codes.AlreadyExists and
// fastpathv2.ReasonVolumeInUse. If all conflicts are Releasing holders, Reserve
// waits up to min(ctx.Deadline, ReleaseWaitTimeout) without pre-holding any
// other volume, then re-checks atomically.
func (t *VolumeClaimTracker) Reserve(
	ctx context.Context,
	namespace, sandboxName string,
	sandboxUID types.UID,
	specHash string,
	volumes []apiv1alpha2.SandboxVolumeSpec,
) (*VolumeClaimReservation, error) {
	if t == nil || len(volumes) == 0 {
		return &VolumeClaimReservation{done: true}, nil
	}
	reqs, err := normalizeClaimRequests(namespace, volumes)
	if err != nil {
		return nil, err
	}

	var waitTimer *time.Timer
	defer func() {
		if waitTimer != nil {
			waitTimer.Stop()
		}
	}()

	for {
		t.mu.Lock()
		t.initLocked()

		conflictClaim, conflictMsg, waitCh, waitClaim, reentrant := t.evaluateRequestsLocked(
			namespace, sandboxName, sandboxUID, specHash, reqs,
		)
		if conflictMsg != "" {
			t.mu.Unlock()
			return nil, VolumeInUseError(namespace, conflictClaim, conflictMsg)
		}
		if waitCh == nil {
			res := t.commitReservationLocked(namespace, sandboxName, sandboxUID, specHash, reqs, reentrant)
			t.mu.Unlock()
			return res, nil
		}
		t.mu.Unlock()

		if waitTimer == nil {
			waitTimer = time.NewTimer(t.releaseWaitTimeout())
		}
		select {
		case <-waitCh:
			continue
		case <-waitTimer.C:
			return nil, VolumeInUseError(
				namespace,
				waitClaim,
				fmt.Sprintf("volume claim %s/%s is still releasing after %s", namespace, waitClaim, t.releaseWaitTimeout()),
			)
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, VolumeInUseError(
					namespace,
					waitClaim,
					fmt.Sprintf("timed out waiting for releasing volume claim %s/%s", namespace, waitClaim),
				)
			}
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
}

func (t *VolumeClaimTracker) evaluateRequestsLocked(
	namespace, sandboxName string,
	sandboxUID types.UID,
	specHash string,
	reqs []claimRequest,
) (activeConflictClaim, activeConflictMsg string, waitCh <-chan struct{}, waitClaim string, reentrant bool) {
	allMatchedExisting := len(reqs) > 0
	for _, req := range reqs {
		conflictMsg, releasingCh, matchedExisting := evaluateClaimLocked(
			t.claims[req.key], namespace, sandboxName, sandboxUID, specHash, req,
		)
		if conflictMsg != "" {
			return req.key.claimName, conflictMsg, nil, "", false
		}
		if !matchedExisting {
			allMatchedExisting = false
		}
		if waitCh == nil && releasingCh != nil {
			waitCh = releasingCh
			waitClaim = req.key.claimName
		}
	}
	return "", "", waitCh, waitClaim, allMatchedExisting && waitCh == nil
}

func evaluateClaimLocked(
	entry *claimEntry,
	namespace, sandboxName string,
	sandboxUID types.UID,
	specHash string,
	req claimRequest,
) (conflictMsg string, releasingCh <-chan struct{}, matchedExisting bool) {
	if entry == nil {
		return "", nil, false
	}
	for _, holder := range entry.active {
		if isSameActiveHolder(holder, namespace, sandboxName, sandboxUID, specHash, req.readOnly) {
			matchedExisting = true
			continue
		}
		if conflicts(req.readOnly, holder.readOnly) {
			return formatConflictMessage(req.key, req.readOnly, holder.sandboxName, holder.readOnly), nil, false
		}
	}
	for _, pending := range entry.pending {
		if isSamePendingHolder(pending, namespace, sandboxName, specHash, req.readOnly) {
			continue
		}
		if conflicts(req.readOnly, pending.readOnly) {
			return formatConflictMessage(req.key, req.readOnly, pending.sandboxName, pending.readOnly), nil, false
		}
	}
	for _, rel := range entry.releasing {
		if conflicts(req.readOnly, rel.readOnly) {
			return "", rel.done, matchedExisting
		}
	}
	return "", nil, matchedExisting
}

func (t *VolumeClaimTracker) commitReservationLocked(
	namespace, sandboxName string,
	sandboxUID types.UID,
	specHash string,
	reqs []claimRequest,
	reentrant bool,
) *VolumeClaimReservation {
	if reentrant && sandboxUID != "" {
		return &VolumeClaimReservation{tracker: t, done: true}
	}
	if sandboxUID != "" {
		if _, alreadyTracked := t.bySandbox[sandboxUID]; !alreadyTracked {
			t.upsertActiveLocked(namespace, sandboxName, sandboxUID, specHash, reqs)
			return &VolumeClaimReservation{tracker: t, directUID: sandboxUID}
		}
	}
	t.nextToken++
	token := t.nextToken
	t.pending[token] = pendingReservationRecord{
		namespace:   namespace,
		sandboxName: sandboxName,
		specHash:    specHash,
		volumes:     reqs,
	}
	for _, req := range reqs {
		entry := t.ensureEntryLocked(req.key)
		entry.pending[token] = pendingClaimHold{
			token:       token,
			namespace:   namespace,
			sandboxName: sandboxName,
			specHash:    specHash,
			readOnly:    req.readOnly,
		}
	}
	return &VolumeClaimReservation{tracker: t, token: token}
}

// Commit binds a pending reservation to the persisted Sandbox CR's UID.
// Calling Commit on a nil or already-finalized reservation is a safe no-op.
func (r *VolumeClaimReservation) Commit(sandbox *apiv1alpha2.Sandbox) {
	if r == nil || r.tracker == nil {
		return
	}
	t := r.tracker
	t.mu.Lock()
	defer t.mu.Unlock()
	if r.done {
		return
	}
	r.done = true

	if r.token == 0 {
		// Direct UID reservation is already durable; nothing to promote.
		return
	}
	rec, hadPending := t.pending[r.token]
	t.removePendingLocked(r.token)
	if sandbox == nil || sandbox.UID == "" {
		return
	}
	if _, released := t.releasedUIDs[sandbox.UID]; released {
		return
	}
	if t.isReleasingLocked(sandbox.UID) {
		return
	}
	specHash := sandbox.Annotations[assignment.AnnotationCreateSpecHash]
	if specHash == "" && hadPending {
		specHash = rec.specHash
	}
	var reqs []claimRequest
	if len(sandbox.Spec.Volumes) > 0 {
		reqs = buildClaimRequests(sandbox.Namespace, sandbox.Spec.Volumes)
	} else if hadPending {
		reqs = rec.volumes
	}
	t.upsertActiveLocked(sandbox.Namespace, sandbox.Name, sandbox.UID, specHash, reqs)
}

// Cancel rolls back an uncommitted reservation without affecting any
// pre-existing durable claim holder.
func (r *VolumeClaimReservation) Cancel() {
	if r == nil || r.tracker == nil {
		return
	}
	t := r.tracker
	t.mu.Lock()
	defer t.mu.Unlock()
	if r.done {
		return
	}
	r.done = true

	if r.token != 0 {
		t.removePendingLocked(r.token)
		return
	}
	if r.directUID != "" {
		t.releaseLocked(r.directUID, false)
	}
}

// RetainAmbiguous keeps a pending reservation active after an ambiguous
// Kubernetes Create failure (such as a lost response or expired caller
// context) until a detached read-back or Informer update confirms whether the
// Sandbox CR was persisted.
func (r *VolumeClaimReservation) RetainAmbiguous(reader client.Reader, sandbox *apiv1alpha2.Sandbox) {
	if r == nil || r.tracker == nil || sandbox == nil {
		return
	}
	t := r.tracker
	t.mu.Lock()
	t.initLocked()
	if r.done || r.token == 0 {
		t.mu.Unlock()
		return
	}
	token := r.token
	rec, active := t.pending[token]
	if !active {
		r.done = true
		t.mu.Unlock()
		return
	}
	// Detach from caller's defer Cancel() so the pending hold stays in place
	// until reconciliation proves non-persistence or promotes the durable UID.
	rec.ambiguous = true
	t.pending[token] = rec
	r.done = true
	lifeCtx := t.lifeCtx
	closedCh := t.closedCh
	t.mu.Unlock()

	if reader == nil {
		return
	}
	key := client.ObjectKeyFromObject(sandbox)
	requestID := sandbox.Annotations[assignment.AnnotationRequestID]
	specHash := sandbox.Annotations[assignment.AnnotationCreateSpecHash]
	if t.probeAmbiguousCreateOnce(reader, token, key, requestID, specHash) {
		return
	}
	go t.reconcileAmbiguousCreateLoop(lifeCtx, closedCh, reader, token, key, requestID, specHash)
}

func (t *VolumeClaimTracker) probeAmbiguousCreateOnce(
	reader client.Reader,
	token uint64,
	key client.ObjectKey,
	requestID, specHash string,
) bool {
	t.mu.Lock()
	_, stillPending := t.pending[token]
	t.mu.Unlock()
	if !stillPending {
		return true
	}

	probeTimeout := t.ambiguousProbeTimeout
	if probeTimeout <= 0 {
		probeTimeout = defaultAmbiguousProbeTimeout
	}
	probeCtx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()

	var existing apiv1alpha2.Sandbox
	err := reader.Get(probeCtx, key, &existing)
	if apierrors.IsNotFound(err) {
		t.mu.Lock()
		t.removePendingLocked(token)
		t.mu.Unlock()
		return true
	}
	if err != nil {
		return false
	}

	sameIntent := existing.Annotations[assignment.AnnotationRequestID] == requestID &&
		existing.Annotations[assignment.AnnotationCreateSpecHash] == specHash
	if sameIntent {
		t.SyncSandbox(&existing)
	}
	t.mu.Lock()
	t.removePendingLocked(token)
	t.mu.Unlock()
	return true
}

func (t *VolumeClaimTracker) reconcileAmbiguousCreateLoop(
	lifeCtx context.Context,
	closedCh <-chan struct{},
	reader client.Reader,
	token uint64,
	key client.ObjectKey,
	requestID, specHash string,
) {
	interval := t.ambiguousPollInterval
	if interval <= 0 {
		interval = defaultAmbiguousPollInterval
	}
	var lifeDone <-chan struct{}
	if lifeCtx != nil {
		lifeDone = lifeCtx.Done()
	}

	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-closedCh:
			return
		case <-lifeDone:
			return
		case <-timer.C:
			if t.probeAmbiguousCreateOnce(reader, token, key, requestID, specHash) {
				return
			}
			if interval < maxAmbiguousPollInterval {
				interval *= 2
				if interval > maxAmbiguousPollInterval {
					interval = maxAmbiguousPollInterval
				}
			}
			timer.Reset(interval)
		}
	}
}

func (t *VolumeClaimTracker) absorbMatchingAmbiguousPending(namespace, sandboxName, specHash string) {
	if specHash == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.removeMatchingAmbiguousPendingLocked(namespace, sandboxName, specHash)
}

func (t *VolumeClaimTracker) removeMatchingAmbiguousPendingLocked(namespace, sandboxName, specHash string) {
	if specHash == "" || len(t.pending) == 0 {
		return
	}
	for token, rec := range t.pending {
		if rec.ambiguous && rec.namespace == namespace && rec.sandboxName == sandboxName && rec.specHash == specHash {
			t.removePendingLocked(token)
		}
	}
}

// MarkReleasing transitions a Sandbox's tracked claims from Active to
// Releasing without blocking DeleteSandbox RPC latency. If the Sandbox does
// not carry assignment.CleanupFinalizer, its claims are released immediately.
func (t *VolumeClaimTracker) MarkReleasing(sandbox *apiv1alpha2.Sandbox) {
	if t == nil || sandbox == nil || sandbox.UID == "" {
		return
	}
	if !slices.Contains(sandbox.Finalizers, assignment.CleanupFinalizer) {
		t.Release(sandbox.Namespace, sandbox.Name, sandbox.UID)
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	t.initLocked()
	if _, released := t.releasedUIDs[sandbox.UID]; released {
		return
	}

	// Preserve the originally tracked claim set if this UID is already known
	// so an out-of-band spec.volumes mutation cannot orphan existing claim holds.
	var reqs []claimRequest
	if existing, tracked := t.bySandbox[sandbox.UID]; tracked {
		reqs = existing.claims
	} else {
		reqs = buildClaimRequests(sandbox.Namespace, sandbox.Spec.Volumes)
	}
	if len(reqs) == 0 {
		return
	}

	_, wasTracked := t.bySandbox[sandbox.UID]
	for _, req := range reqs {
		entry := t.ensureEntryLocked(req.key)
		delete(entry.active, sandbox.UID)
		if _, alreadyReleasing := entry.releasing[sandbox.UID]; !alreadyReleasing {
			entry.releasing[sandbox.UID] = &releasingClaimHolder{
				namespace:   sandbox.Namespace,
				sandboxName: sandbox.Name,
				uid:         sandbox.UID,
				readOnly:    req.readOnly,
				done:        make(chan struct{}),
			}
		}
	}
	t.bySandbox[sandbox.UID] = sandboxClaimRecord{
		namespace:   sandbox.Namespace,
		sandboxName: sandbox.Name,
		claims:      reqs,
	}
	if !wasTracked {
		t.trackedCount.Add(1)
	}
}

// Release removes all Active and Releasing claim ownership for sandboxUID and
// closes any associated Releasing notification channels.
func (t *VolumeClaimTracker) Release(namespace, sandboxName string, sandboxUID types.UID) {
	if t == nil || sandboxUID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.initLocked()
	t.releaseLocked(sandboxUID, true)
}

func (t *VolumeClaimTracker) releaseLocked(sandboxUID types.UID, recordTombstone bool) {
	if recordTombstone {
		t.recordReleasedUIDLocked(sandboxUID)
	}
	rec, found := t.bySandbox[sandboxUID]
	if !found {
		return
	}
	delete(t.bySandbox, sandboxUID)
	t.trackedCount.Add(-1)
	for _, req := range rec.claims {
		entry := t.claims[req.key]
		if entry == nil {
			continue
		}
		delete(entry.active, sandboxUID)
		if rel, ok := entry.releasing[sandboxUID]; ok {
			delete(entry.releasing, sandboxUID)
			close(rel.done)
		}
		if entry.empty() {
			delete(t.claims, req.key)
		}
	}
}

func (t *VolumeClaimTracker) removePendingLocked(token uint64) {
	rec, ok := t.pending[token]
	if !ok {
		return
	}
	delete(t.pending, token)
	for _, req := range rec.volumes {
		entry := t.claims[req.key]
		if entry == nil {
			continue
		}
		delete(entry.pending, token)
		if entry.empty() {
			delete(t.claims, req.key)
		}
	}
}

func (t *VolumeClaimTracker) upsertActiveLocked(
	namespace, sandboxName string,
	sandboxUID types.UID,
	specHash string,
	reqs []claimRequest,
) {
	// spec.volumes is immutable after Sandbox creation. If this UID is already
	// tracked, preserve its original claim set rather than replacing bySandbox
	// and orphaning previously held claims on out-of-band updates.
	if existingRec, tracked := t.bySandbox[sandboxUID]; tracked {
		for _, req := range existingRec.claims {
			entry := t.ensureEntryLocked(req.key)
			holder, ok := entry.active[sandboxUID]
			if !ok {
				holder = activeClaimHolder{
					namespace:   existingRec.namespace,
					sandboxName: existingRec.sandboxName,
					uid:         sandboxUID,
					readOnly:    req.readOnly,
				}
			}
			if holder.specHash == "" && specHash != "" {
				holder.specHash = specHash
			}
			entry.active[sandboxUID] = holder
		}
		return
	}
	if len(reqs) == 0 {
		return
	}
	stored := append([]claimRequest(nil), reqs...)
	for _, req := range stored {
		entry := t.ensureEntryLocked(req.key)
		entry.active[sandboxUID] = activeClaimHolder{
			namespace:   namespace,
			sandboxName: sandboxName,
			uid:         sandboxUID,
			specHash:    specHash,
			readOnly:    req.readOnly,
		}
	}
	t.bySandbox[sandboxUID] = sandboxClaimRecord{
		namespace:   namespace,
		sandboxName: sandboxName,
		claims:      stored,
	}
	t.trackedCount.Add(1)
}

func (t *VolumeClaimTracker) isReleasingLocked(sandboxUID types.UID) bool {
	rec, ok := t.bySandbox[sandboxUID]
	if !ok {
		return false
	}
	for _, req := range rec.claims {
		entry := t.claims[req.key]
		if entry != nil {
			if _, releasing := entry.releasing[sandboxUID]; releasing {
				return true
			}
		}
	}
	return false
}

func (t *VolumeClaimTracker) ensureEntryLocked(key claimKey) *claimEntry {
	entry := t.claims[key]
	if entry == nil {
		entry = newClaimEntry()
		t.claims[key] = entry
	}
	return entry
}

func (t *VolumeClaimTracker) recordReleasedUIDLocked(uid types.UID) {
	if _, exists := t.releasedUIDs[uid]; exists {
		return
	}
	if len(t.releasedOrder) >= maxReleasedUIDTombstones {
		oldest := t.releasedOrder[0]
		t.releasedOrder = t.releasedOrder[1:]
		delete(t.releasedUIDs, oldest)
	}
	t.releasedUIDs[uid] = struct{}{}
	t.releasedOrder = append(t.releasedOrder, uid)
}

func isSameActiveHolder(
	holder activeClaimHolder,
	namespace, sandboxName string,
	sandboxUID types.UID,
	specHash string,
	readOnly bool,
) bool {
	if holder.namespace != namespace || holder.sandboxName != sandboxName || holder.readOnly != readOnly {
		return false
	}
	if sandboxUID != "" {
		return holder.uid == sandboxUID
	}
	return specHash != "" && holder.specHash == specHash
}

func isSamePendingHolder(
	pending pendingClaimHold,
	namespace, sandboxName, specHash string,
	readOnly bool,
) bool {
	return pending.namespace == namespace &&
		pending.sandboxName == sandboxName &&
		pending.readOnly == readOnly &&
		specHash != "" &&
		pending.specHash == specHash
}

func conflicts(requestReadOnly, holderReadOnly bool) bool {
	return !requestReadOnly || !holderReadOnly
}

func formatConflictMessage(key claimKey, requestReadOnly bool, holderName string, holderReadOnly bool) string {
	reqMode := "RWO"
	if requestReadOnly {
		reqMode = "ROX"
	}
	holderMode := "RWO"
	if holderReadOnly {
		holderMode = "ROX"
	}
	return fmt.Sprintf("volume claim %s/%s requested as %s is already in use by Sandbox %q (%s)", key.namespace, key.claimName, reqMode, holderName, holderMode)
}

func buildClaimRequests(namespace string, volumes []apiv1alpha2.SandboxVolumeSpec) []claimRequest {
	seen := make(map[string]struct{}, len(volumes))
	reqs := make([]claimRequest, 0, len(volumes))
	for _, vol := range volumes {
		if _, dup := seen[vol.ClaimName]; dup {
			continue
		}
		seen[vol.ClaimName] = struct{}{}
		reqs = append(reqs, claimRequest{
			key:      claimKey{namespace: namespace, claimName: vol.ClaimName},
			readOnly: vol.ReadOnly,
		})
	}
	return reqs
}

func normalizeClaimRequests(namespace string, volumes []apiv1alpha2.SandboxVolumeSpec) ([]claimRequest, error) {
	seen := make(map[string]bool, len(volumes))
	reqs := make([]claimRequest, 0, len(volumes))
	for _, vol := range volumes {
		if vol.ClaimName == "" {
			return nil, status.Error(codes.InvalidArgument, "volume claim_name is required")
		}
		if prevReadOnly, dup := seen[vol.ClaimName]; dup {
			if prevReadOnly != vol.ReadOnly {
				return nil, VolumeInUseError(namespace, vol.ClaimName, fmt.Sprintf("duplicate volume claim %s/%s with conflicting access modes", namespace, vol.ClaimName))
			}
			continue
		}
		seen[vol.ClaimName] = vol.ReadOnly
		reqs = append(reqs, claimRequest{
			key:      claimKey{namespace: namespace, claimName: vol.ClaimName},
			readOnly: vol.ReadOnly,
		})
	}
	return reqs, nil
}

// VolumeStatusError builds a gRPC status error carrying errdetails.ErrorInfo
// with fastpathv2.ErrorDomainFastPath and the specified structured reason.
func VolumeStatusError(code codes.Code, reason, message string, metadata map[string]string) error {
	st := status.New(code, message)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason:   reason,
		Domain:   fastpathv2.ErrorDomainFastPath,
		Metadata: metadata,
	})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}

// VolumeInUseError returns codes.AlreadyExists with ReasonVolumeInUse.
func VolumeInUseError(namespace, claimName, message string) error {
	metadata := map[string]string{}
	if namespace != "" {
		metadata["namespace"] = namespace
	}
	if claimName != "" {
		metadata["claim_name"] = claimName
	}
	return VolumeStatusError(codes.AlreadyExists, fastpathv2.ReasonVolumeInUse, message, metadata)
}

func fastletVolumeStatusError(err error) (error, bool) {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) {
		return nil, false
	}
	switch failure.Code {
	case fastletapi.ErrorVolumeInUse:
		return VolumeStatusError(codes.AlreadyExists, fastpathv2.ReasonVolumeInUse, failure.Error(), nil), true
	case fastletapi.ErrorVolumeCapacityMismatch:
		return VolumeStatusError(codes.InvalidArgument, fastpathv2.ReasonVolumeCapacityMismatch, failure.Error(), nil), true
	case fastletapi.ErrorVolumeNotFound:
		return VolumeStatusError(codes.NotFound, fastpathv2.ReasonVolumeNotFound, failure.Error(), nil), true
	default:
		return nil, false
	}
}
