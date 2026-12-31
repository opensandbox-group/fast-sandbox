package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/pkg/util/idgen"
)

// snapshotWorkerTimeout bounds one dump+publish run. The pause window itself
// is short (rootfs reflink + vmstate/memory dump); the bulk is the artifact
// upload, which can legitimately take minutes for multi-GiB memory files.
var snapshotWorkerTimeout = 30 * time.Minute

// postPublishAckTTL bounds how long an unacknowledged terminal snapshot's local
// pins can keep ActivePublishingTasks > 0 when the runtime does not implement
// SnapshotPinObserver. Matches Firecracker's defaultPostPublishPinTTL.
var postPublishAckTTL = 10 * time.Minute

// snapshotShutdownGraceTimeout bounds how long SandboxManager.Close waits for
// canceled publishing workers to unwind and preserve staging/pins cleanly.
var snapshotShutdownGraceTimeout = 5 * time.Second

// snapshotTask is the in-memory state of one snapshot task keyed by the
// SandboxSnapshot UID (template snapshots) or the pause checkpoint task id
// (checkpoints). Pre-Publishing tasks are ephemeral and lost on restart;
// locally pinned Publishing tasks are persisted by the runtime and
// reconstructed on same-Pod restart so uploads resume without losing pins.
// Terminal tasks remain inspectable until DeleteSnapshot acknowledges cleanup.
type snapshotTask struct {
	mode            fastletapi.SnapshotMode
	identity        fastletapi.SnapshotIdentity
	kind            fastletapi.SnapshotKind
	templateName    string
	optimize        bool
	optimizeKnown   bool
	snapshotID      string
	phase           fastletapi.SnapshotPhase
	reason          string
	message         string
	result          *SnapshotResult
	localConsumable bool
	startedAt       time.Time
	completedAt     time.Time

	cancelUpload         context.CancelCauseFunc
	timeoutTimer         *time.Timer
	timedOut             bool
	recoveringLiveSource bool
	consumableCh         chan struct{}
	consumableOnce       sync.Once
	workerDone           chan struct{}
}

func (t *snapshotTask) markConsumable() {
	if t.consumableCh == nil {
		return
	}
	t.consumableOnce.Do(func() {
		close(t.consumableCh)
	})
}

func (t *snapshotTask) status() fastletapi.SnapshotStatus {
	status := fastletapi.SnapshotStatus{
		SnapshotID:      t.snapshotID,
		Phase:           t.phase,
		Reason:          t.reason,
		Message:         t.message,
		Mode:            fastletapi.NormalizeSnapshotMode(t.mode),
		LocalConsumable: t.localConsumable,
		StartedAt:       t.startedAt,
		CompletedAt:     t.completedAt,
	}
	if t.result != nil {
		status.ResourceLimits = t.result.ResourceLimits
		status.ManifestRef = t.result.ManifestRef
		status.ArtifactDigest = t.result.ArtifactDigest
		status.SizeBytes = t.result.SizeBytes
		if t.result.Mode != "" {
			// Terminal and locally consumable reports carry the produced
			// artifact's class (from the manifest), not the admitted request.
			status.Mode = fastletapi.NormalizeSnapshotMode(t.result.Mode)
		}
	}
	return status
}

// SnapshotCapabilities reports the node-scoped snapshot capabilities advertised
// by this Fastlet's backend.
func (m *SandboxManager) SnapshotCapabilities() []string {
	snapshotNode := m.caps.Node
	snapshotNode.RootfsBootCreate = false
	snapshotNode.Volumes = false
	return snapshotNode.HeartbeatTokens()
}

// Capabilities lists the optional operations this Fastlet can serve.
func (m *SandboxManager) Capabilities() []string {
	tokens := m.caps.Node.HeartbeatTokens()
	if m.caps.Cache != nil {
		tokens = appendUniqueCapability(tokens, fastletapi.CapabilityInPlaceWarmImages)
	}
	return tokens
}

// HeartbeatCapabilities returns advertised capabilities gated by live optional
// subsystem health (omitting CapabilityVolumes when the volume probe is degraded).
func (m *SandboxManager) HeartbeatCapabilities(volumeConfigured, volumeReady bool) []string {
	node := m.caps.Node
	if volumeConfigured && !volumeReady {
		node.Volumes = false
	}
	tokens := node.HeartbeatTokens()
	if m.caps.Cache != nil {
		tokens = appendUniqueCapability(tokens, fastletapi.CapabilityInPlaceWarmImages)
	}
	return tokens
}

func (m *SandboxManager) supportsRootfsBootCreate() bool {
	return m.caps.Node.RootfsBootCreate
}

func snapshotFailure(disposition fastletapi.CreateDisposition, failure *fastletapi.FastletError) (*fastletapi.CreateSnapshotResponse, error) {
	return &fastletapi.CreateSnapshotResponse{Disposition: disposition, Error: failure}, failure
}

// mapSnapshotCheckError maps runtime CheckSnapshot errors onto Fastlet's
// pre-side-effect rejection codes while preserving the underlying cause.
func mapSnapshotCheckError(err error) *fastletapi.FastletError {
	switch {
	case errors.Is(err, ErrSnapshotUnsupported):
		return fastletErrorWithCause(fastletapi.ErrorSnapshotUnsupported, err.Error(), false, err)
	case errors.Is(err, ErrInvalidConfig):
		return fastletErrorWithCause(fastletapi.ErrorConflict, err.Error(), false, err)
	case errors.Is(err, ErrSandboxNotFound):
		return fastletErrorWithCause(fastletapi.ErrorNotFound, err.Error(), false, err)
	case errors.Is(err, ErrInsufficientStorage):
		// Fastlet's wire protocol has no dedicated InsufficientStorage code;
		// ErrorRuntimeUnavailable keeps admission rejections retryable while
		// preserving ErrInsufficientStorage in Cause.
		return fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, err.Error(), true, err)
	default:
		return fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, err.Error(), true, err)
	}
}

func normalizedSnapshotKind(kind fastletapi.SnapshotKind) string {
	if kind == "" {
		return string(fastletapi.SnapshotKindTemplate)
	}
	return string(kind)
}

// keepPausedForSnapshotKind derives KeepPaused from the snapshot kind.
// SnapshotKindCheckpoint is currently exclusive to PauseSandbox; if a live
// non-pausing checkpoint use case is ever introduced, thread an explicit
// KeepPaused field through fastletapi.SnapshotSpec instead.
func keepPausedForSnapshotKind(kind fastletapi.SnapshotKind) bool {
	return kind == fastletapi.SnapshotKindCheckpoint
}

func (m *SandboxManager) lookupSnapshotLocked(req *fastletapi.CreateSnapshotRequest) (*snapshotTask, *fastletapi.FastletError) {
	existing, found := m.snapshots[req.Identity.SnapshotUID]
	if !found {
		return nil, nil
	}
	if !sameSnapshotRequest(existing, req) {
		return nil, fastletError(fastletapi.ErrorConflict, "snapshotUid is already bound to a different target Sandbox claim", false)
	}
	return existing, nil
}

func (m *SandboxManager) waitExistingSnapshot(ctx context.Context, existing *snapshotTask, snapshotID string) (*fastletapi.CreateSnapshotResponse, error) {
	oteltrace.SpanFromContext(ctx).SetAttributes(attribute.String("fast_sandbox.snapshot_id", snapshotID))
	status := m.waitSnapshotConsumable(ctx, existing)
	return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionExisting, Snapshot: &status}, nil
}

// admitSnapshotLocked evaluates all Fastlet-owned admission gates under m.mu.
// Returning a non-nil task indicates idempotent deduplication of an existing
// snapshotUID claim; returning a non-nil error rejects before side effects.
func (m *SandboxManager) admitSnapshotLocked(req *fastletapi.CreateSnapshotRequest) (*snapshotTask, *fastletapi.FastletError) {
	if !m.runtimeReady || m.recovering {
		return nil, fastletError(fastletapi.ErrorRuntimeUnavailable, "Fastlet runtime is recovering; retry later", true)
	}
	if m.closing {
		return nil, fastletError(fastletapi.ErrorRuntimeUnavailable, "Fastlet is shutting down", true)
	}
	if existing, conflict := m.lookupSnapshotLocked(req); conflict != nil || existing != nil {
		return existing, conflict
	}
	// Pause checkpoints evacuate existing running Sandboxes off a draining
	// Fastlet; rejecting them creates a Pause-Drain deadlock during rollouts.
	if m.draining && req.Snapshot.Kind != fastletapi.SnapshotKindCheckpoint {
		return nil, fastletError(fastletapi.ErrorDraining, "Fastlet is draining", true)
	}
	sandboxUID := req.Identity.Sandbox.SandboxUID
	metadata := m.sandboxes[sandboxUID]
	if metadata == nil {
		return nil, fastletError(fastletapi.ErrorNotFound, "target Sandbox is not managed by this Fastlet", false)
	}
	if failure := validateIdentityFence(m.fastletPodUID, metadata, req.Identity.Sandbox); failure != nil {
		return nil, failure
	}
	if metadata.Phase != sandboxStateRunning || metadata.RecoveryRequired {
		return nil, fastletError(fastletapi.ErrorRuntimeUnavailable,
			fmt.Sprintf("target Sandbox runtime is %q, not running", metadata.Phase), true)
	}
	// Only the pause window (Pending/Creating) and live-source rollback recovery
	// are exclusive per Sandbox: a task in Publishing no longer touches the VM
	// and may overlap the next capture.
	for _, task := range m.snapshots {
		if task.identity.Sandbox.SandboxUID == sandboxUID && (holdsPauseWindow(task.phase) || task.recoveringLiveSource) {
			return nil, fastletError(fastletapi.ErrorSnapshotInProgress,
				"another snapshot is still dumping or recovering this Sandbox; retry once it completes", false)
		}
	}
	if failure := m.snapshotTemplateConflictLocked(req); failure != nil {
		return nil, failure
	}
	return nil, nil
}

// CreateSnapshot admits one snapshot task and waits until the artifact reaches
// its consumable point (Publishing with LocalConsumable=true, or a terminal
// Succeeded/Failed phase) or the caller's context expires. The dump and upload
// always run in a detached worker so caller cancellation never aborts an
// admitted task. Re-delivery of the same snapshot UID deduplicates (EXISTING)
// and waits on the same task.
func (m *SandboxManager) CreateSnapshot(ctx context.Context, req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
	if req != nil {
		identity := runtimeIdentity(req.Identity.Sandbox)
		identity.RequestID = req.RequestID
		ctx = observability.WithIdentity(ctx, identity)
		oteltrace.SpanFromContext(ctx).SetAttributes(
			attribute.String("fast_sandbox.snapshot_uid", req.Identity.SnapshotUID),
			attribute.String("fast_sandbox.snapshot_kind", normalizedSnapshotKind(req.Snapshot.Kind)),
			attribute.String("fast_sandbox.snapshot_mode", string(fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode))),
		)
	}
	if failure := m.validateSnapshotRequest(req); failure != nil {
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, failure)
	}
	snapshotter := m.caps.Snapshots
	if snapshotter == nil {
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, fastletError(fastletapi.ErrorSnapshotUnsupported,
			fmt.Sprintf("runtime %q does not implement sandbox snapshots", m.runtimeName), false))
	}
	sandboxUID := req.Identity.Sandbox.SandboxUID

	m.mu.Lock()
	existing, failure := m.admitSnapshotLocked(req)
	if failure != nil {
		m.mu.Unlock()
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, failure)
	}
	if existing != nil {
		snapshotID := existing.snapshotID
		m.mu.Unlock()
		return m.waitExistingSnapshot(ctx, existing, snapshotID)
	}

	// Release m.mu before invoking CheckSnapshot: it may read disk or acquire
	// backend locks, so holding m.mu would stall other Fastlet operations and
	// risk lock-order inversion.
	identityCopy := req.Identity
	sandboxIdentity := req.Identity.Sandbox
	checkInput := &RuntimeSnapshotInput{
		Mode:             fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode),
		Identity:         &sandboxIdentity,
		SnapshotIdentity: &identityCopy,
		SandboxID:        sandboxUID,
		Kind:             req.Snapshot.Kind,
		TemplateName:     req.Snapshot.TemplateName,
		KeepPaused:       keepPausedForSnapshotKind(req.Snapshot.Kind),
	}
	m.mu.Unlock()

	checkErr := snapshotter.CheckSnapshot(ctx, checkInput)

	// Re-acquire m.mu before acting on checkErr or registering the task:
	// an overlapping same-UID request may have already registered the task
	// (and the source Sandbox may have been deleted after Publishing), so
	// idempotent replay takes precedence over a stale check failure.
	m.mu.Lock()
	if checkErr != nil {
		existing, conflict := m.lookupSnapshotLocked(req)
		if conflict != nil {
			m.mu.Unlock()
			return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, conflict)
		}
		if existing != nil {
			snapshotID := existing.snapshotID
			m.mu.Unlock()
			return m.waitExistingSnapshot(ctx, existing, snapshotID)
		}
		m.mu.Unlock()
		checkFailure := mapSnapshotCheckError(checkErr)
		klog.FromContext(ctx).Info("sandbox snapshot admission rejected",
			"snapshotUID", req.Identity.SnapshotUID,
			"kind", normalizedSnapshotKind(req.Snapshot.Kind),
			"mode", fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode),
			"disposition", fastletapi.CreateDispositionRejectedBeforeSideEffects,
			"code", checkFailure.Code,
			"retryable", checkFailure.Retryable,
			"err", checkErr,
		)
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, checkFailure)
	}

	existing, failure = m.admitSnapshotLocked(req)
	if failure != nil {
		m.mu.Unlock()
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, failure)
	}
	if existing != nil {
		snapshotID := existing.snapshotID
		m.mu.Unlock()
		return m.waitExistingSnapshot(ctx, existing, snapshotID)
	}

	snapshotID, err := idgen.GenerateRequestID()
	if err != nil {
		m.mu.Unlock()
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, fastletErrorWithCause(fastletapi.ErrorUnknownOutcome,
			"generate snapshot id: "+err.Error(), true, err))
	}
	task := &snapshotTask{
		mode: fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode), identity: req.Identity, kind: req.Snapshot.Kind, templateName: req.Snapshot.TemplateName,
		optimize: req.Snapshot.Optimize, optimizeKnown: true, snapshotID: snapshotID, phase: fastletapi.SnapshotPhasePending,
		consumableCh: make(chan struct{}),
	}
	workerCtx, cancel := m.prepareSnapshotWorkerLocked(ctx, task)
	m.snapshots[req.Identity.SnapshotUID] = task
	m.mu.Unlock()
	oteltrace.SpanFromContext(ctx).SetAttributes(attribute.String("fast_sandbox.snapshot_id", snapshotID))

	m.recordDiagnostic(sandboxUID, "info", "snapshot", "pending", "snapshot task admitted; worker starting")
	go m.runSnapshotWorker(workerCtx, cancel, snapshotter, task)
	status := m.waitSnapshotConsumable(ctx, task)
	return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionCreated, Snapshot: &status}, nil
}

func (m *SandboxManager) waitSnapshotConsumable(ctx context.Context, task *snapshotTask) fastletapi.SnapshotStatus {
	if task.consumableCh != nil {
		select {
		case <-task.consumableCh:
		case <-ctx.Done():
		}
	}
	m.mu.RLock()
	status := task.status()
	m.mu.RUnlock()
	return status
}

func (m *SandboxManager) validateSnapshotRequest(req *fastletapi.CreateSnapshotRequest) *fastletapi.FastletError {
	if req == nil || req.Identity.SnapshotUID == "" || req.Identity.Namespace == "" || req.Identity.Name == "" {
		return fastletError(fastletapi.ErrorConflict, "snapshotUid, namespace, and name are required", false)
	}
	mode := fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode)
	if mode != fastletapi.SnapshotModeFull && mode != fastletapi.SnapshotModeRootfsOnly {
		return fastletError(fastletapi.ErrorConflict, "unknown snapshot mode", false)
	}
	if mode == fastletapi.SnapshotModeRootfsOnly && req.Snapshot.Kind == fastletapi.SnapshotKindCheckpoint {
		return fastletError(fastletapi.ErrorConflict, "RootfsOnly supports templates only", false)
	}
	switch req.Snapshot.Kind {
	case "", fastletapi.SnapshotKindTemplate:
	case fastletapi.SnapshotKindCheckpoint:
		if req.Snapshot.TemplateName != "" {
			return fastletError(fastletapi.ErrorConflict, "checkpoint snapshots publish no template index; templateName must be empty", false)
		}
	default:
		return fastletError(fastletapi.ErrorConflict, "unknown snapshot kind "+string(req.Snapshot.Kind), false)
	}
	if failure := m.validateIdentityTarget(&req.Identity.Sandbox); failure != nil {
		return failure
	}
	return nil
}

// holdsPauseWindow reports whether a phase still occupies the sandbox's
// pause window (the exclusive resource). Publishing only uploads.
func holdsPauseWindow(phase fastletapi.SnapshotPhase) bool {
	return !fastletapi.SnapshotPhaseTerminal(phase) && phase != fastletapi.SnapshotPhasePublishing
}

func sameSnapshotSandboxClaim(existing, requested fastletapi.SandboxIdentity) bool {
	return existing.SandboxUID == requested.SandboxUID && existing.Namespace == requested.Namespace &&
		existing.Name == requested.Name && existing.InstanceGeneration == requested.InstanceGeneration &&
		existing.RuntimeInstanceID == requested.RuntimeInstanceID && existing.AssignmentAttempt == requested.AssignmentAttempt &&
		existing.FastletPodUID == requested.FastletPodUID
}

func (m *SandboxManager) newSnapshotWorkerTimer(task *snapshotTask, cancel context.CancelCauseFunc) *time.Timer {
	timeout := snapshotWorkerTimeout
	if timeout <= 0 {
		return nil
	}
	return time.AfterFunc(timeout, func() {
		m.mu.Lock()
		if task.kind == fastletapi.SnapshotKindCheckpoint && task.phase == fastletapi.SnapshotPhasePublishing && task.localConsumable {
			m.mu.Unlock()
			return
		}
		task.timedOut = true
		m.mu.Unlock()
		cancel(context.DeadlineExceeded)
	})
}

// prepareSnapshotWorkerLocked wires cancellation, timeout, and completion
// tracking under m.mu before the task becomes visible to Close or DeleteSnapshot.
func (m *SandboxManager) prepareSnapshotWorkerLocked(ctx context.Context, task *snapshotTask) (context.Context, context.CancelCauseFunc) {
	identity := runtimeIdentity(task.identity.Sandbox)
	identity.RequestID = observability.IdentityFromContext(ctx).RequestID
	workerCtx, cancel := context.WithCancelCause(observability.InheritTrace(observability.WithIdentity(context.Background(), identity), ctx))
	task.cancelUpload = cancel
	task.timeoutTimer = m.newSnapshotWorkerTimer(task, cancel)
	task.workerDone = make(chan struct{})
	return workerCtx, cancel
}

// runSnapshotWorker executes the one-shot dump+publish. The Sandbox must be
// running when the dump starts; if it vanished (deleted or reassigned) the
// task aborts without publishing. Early-released locally pinned checkpoints
// detach from snapshotWorkerTimeout once OnPublishing(LocalConsumable=true)
// fires so long background uploads are not killed by the capture deadline.
func (m *SandboxManager) runSnapshotWorker(workerCtx context.Context, cancel context.CancelCauseFunc, snapshotter RuntimeSnapshotter, task *snapshotTask) {
	sandboxUID := task.identity.Sandbox.SandboxUID
	defer func() {
		m.mu.Lock()
		timer := task.timeoutTimer
		task.cancelUpload = nil
		task.timeoutTimer = nil
		done := task.workerDone
		task.workerDone = nil
		m.mu.Unlock()
		if timer != nil {
			timer.Stop()
		}
		cancel(nil)
		task.markConsumable()
		if done != nil {
			close(done)
		}
	}()
	ctx, span := observability.Start(workerCtx, "fastlet.snapshot.worker",
		attribute.String("fast_sandbox.snapshot_uid", task.identity.SnapshotUID),
		attribute.String("fast_sandbox.snapshot_id", task.snapshotID),
		attribute.String("fast_sandbox.snapshot_kind", normalizedSnapshotKind(task.kind)),
		attribute.String("fast_sandbox.snapshot_mode", string(fastletapi.NormalizeSnapshotMode(task.mode))),
	)
	var workerErr error
	defer func() { observability.End(span, workerErr) }()
	if errors.Is(context.Cause(workerCtx), runtimecontract.ErrFastletShutdown) {
		workerErr = runtimecontract.ErrFastletShutdown
		return
	}

	m.mu.RLock()
	metadata, found := m.sandboxes[sandboxUID]
	runnable := found && metadata.Phase == sandboxStateRunning && sameSnapshotSandboxClaim(metadata.Config.Identity, task.identity.Sandbox)
	m.mu.RUnlock()
	if !runnable {
		workerErr = errors.New("target Sandbox is no longer running on this Fastlet")
		m.finishSnapshotTask(task, fastletapi.SnapshotPhaseFailed, workerErr.Error())
		return
	}

	m.setSnapshotPhase(task, fastletapi.SnapshotPhaseCreating, "capturing sandbox artifacts")
	identityCopy := task.identity
	releaseReclaimOnPublishing, releaseReclaimFence, fenceErr := m.beginSnapshotReclaimFence(ctx, task)
	if fenceErr != nil {
		workerErr = fenceErr
		m.finishSnapshotTaskWithReason(task, fastletapi.SnapshotPhaseFailed, "BalloonDeflateFailed", workerErr.Error())
		return
	}
	defer releaseReclaimFence()

	result, err := snapshotter.CreateSnapshot(ctx, &RuntimeSnapshotInput{
		Mode: task.mode, Identity: &task.identity.Sandbox,
		SnapshotIdentity: &identityCopy,
		SandboxID:        sandboxUID,
		SnapshotID:       task.snapshotID,
		Kind:             task.kind,
		TemplateName:     task.templateName,
		KeepPaused:       keepPausedForSnapshotKind(task.kind),
		Optimize:         task.optimize,
		// The driver reports Publishing once the pause window closed and the
		// staged set is complete: from that moment the task no longer
		// touches the VM and the sandbox fence releases.
		OnPublishing: func(info SnapshotPublishingInfo) {
			releaseReclaimOnPublishing()
			m.mu.Lock()
			m.setSnapshotPhaseLocked(task, fastletapi.SnapshotPhasePublishing, "artifact set staged; publishing to the artifact store")
			localConsumable := info.LocalConsumable &&
				fastletapi.NormalizeSnapshotMode(info.Mode) == fastletapi.NormalizeSnapshotMode(task.mode)
			task.localConsumable = localConsumable
			if localConsumable {
				if task.kind == fastletapi.SnapshotKindCheckpoint && task.timeoutTimer != nil {
					// Early-released checkpoint uploads must outlive the capture
					// deadline; only explicit control-plane cancel or shutdown stops them.
					task.timeoutTimer.Stop()
				}
				task.result = &SnapshotResult{
					SnapshotID:     task.snapshotID,
					ManifestRef:    info.ManifestRef,
					ArtifactDigest: info.ArtifactDigest,
					SizeBytes:      info.SizeBytes,
					Mode:           info.Mode,
					ResourceLimits: info.ResourceLimits,
				}
				task.markConsumable()
			}
			m.mu.Unlock()
		},
	})
	if err != nil && errors.Is(context.Cause(workerCtx), runtimecontract.ErrFastletShutdown) {
		// Fastlet is shutting down: preserve the task's Publishing phase and
		// on-disk staging/pins for same-Pod restart recovery.
		workerErr = err
		return
	}
	if err != nil && errors.Is(context.Cause(workerCtx), context.DeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	err = m.checkCanceledCheckpointPublish(ctx, workerCtx, task, err)
	if err != nil || result == nil {
		message := "snapshot dump failed"
		reason := ""
		if err != nil {
			message = err.Error()
			if errors.Is(err, ErrInsufficientStorage) {
				// Rejected before the VM was ever paused: zero interruption,
				// nothing staged. Clients free space and re-issue with a new
				// request_id (the object is one-shot).
				reason = "InsufficientStorage"
			}
			workerErr = err
		} else {
			workerErr = errors.New(message)
		}
		klog.FromContext(ctx).Error(workerErr, "sandbox snapshot task failed",
			"snapshotUID", task.identity.SnapshotUID,
			"snapshotID", task.snapshotID,
			"kind", normalizedSnapshotKind(task.kind),
			"mode", fastletapi.NormalizeSnapshotMode(task.mode),
			"reason", reason,
		)
		probeCtx, probeCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		m.refreshRuntimeRecovery(probeCtx, task.identity.Sandbox, false)
		probeCancel()
		m.finishSnapshotTaskWithReason(task, fastletapi.SnapshotPhaseFailed, reason, message)
		return
	}
	// The driver has already transitioned the task through Publishing (via
	// the OnPublishing callback above); CreateSnapshot returning nil means
	// the artifact upload finished. Before reporting success, verify the
	// produced artifact's class: a driver that ignored the admitted mode
	// (version skew) produced a Full set from a RootfsOnly task — fail
	// closed instead of publishing a success that lies about what the
	// artifact contains. The published reference is still retained on the
	// task: the object never reported success, but the registry did receive
	// the artifact set, and dropping the reference would orphan it (remote
	// cleanup resolves it when the object is deleted).
	if produced := fastletapi.NormalizeSnapshotMode(result.Mode); produced != fastletapi.NormalizeSnapshotMode(task.mode) {
		m.mu.Lock()
		task.result = result
		m.mu.Unlock()
		workerErr = fmt.Errorf("produced artifact mode %q does not match the admitted mode %q", produced, fastletapi.NormalizeSnapshotMode(task.mode))
		klog.FromContext(ctx).Error(workerErr, "sandbox snapshot produced mode-drifted artifact",
			"snapshotUID", task.identity.SnapshotUID,
			"snapshotID", task.snapshotID,
			"kind", normalizedSnapshotKind(task.kind),
			"admittedMode", fastletapi.NormalizeSnapshotMode(task.mode),
			"producedMode", produced,
			"manifestRef", result.ManifestRef,
		)
		m.finishSnapshotTaskWithReason(task, fastletapi.SnapshotPhaseFailed, "SnapshotModeDrift", workerErr.Error())
		return
	}
	span.SetAttributes(
		attribute.Int64("fast_sandbox.size_bytes", result.SizeBytes),
		attribute.String("fast_sandbox.artifact_digest", result.ArtifactDigest),
	)
	m.mu.Lock()
	task.result = result
	m.mu.Unlock()
	m.finishSnapshotTask(task, fastletapi.SnapshotPhaseSucceeded, "")
	klog.FromContext(ctx).Info("sandbox snapshot completed",
		"snapshotUID", task.identity.SnapshotUID,
		"snapshotID", task.snapshotID,
		"kind", normalizedSnapshotKind(task.kind),
		"mode", fastletapi.NormalizeSnapshotMode(result.Mode),
		"manifestRef", result.ManifestRef,
		"sizeBytes", result.SizeBytes,
	)
}

func (m *SandboxManager) setSnapshotPhase(task *snapshotTask, phase fastletapi.SnapshotPhase, message string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setSnapshotPhaseLocked(task, phase, message)
}

func (m *SandboxManager) setSnapshotPhaseLocked(task *snapshotTask, phase fastletapi.SnapshotPhase, message string) {
	if task.phase == phase && task.message == message {
		return
	}
	task.phase = phase
	if message != "" {
		task.message = message
	}
	switch phase {
	case fastletapi.SnapshotPhaseCreating:
		if task.startedAt.IsZero() {
			task.startedAt = m.clock.Now()
		}
	case fastletapi.SnapshotPhaseSucceeded, fastletapi.SnapshotPhaseFailed:
		if task.completedAt.IsZero() {
			task.completedAt = m.clock.Now()
		}
	}
}

func (m *SandboxManager) finishSnapshotTask(task *snapshotTask, phase fastletapi.SnapshotPhase, message string) {
	m.finishSnapshotTaskWithReason(task, phase, "", message)
}

// finishSnapshotTaskWithReason terminates a task with a stable machine-readable
// classification (clients branch on it; the message is human-oriented).
func (m *SandboxManager) finishSnapshotTaskWithReason(task *snapshotTask, phase fastletapi.SnapshotPhase, reason, message string) {
	m.mu.Lock()
	m.setSnapshotPhaseLocked(task, phase, message)
	if task.reason != reason {
		task.reason = reason
	}
	if phase == fastletapi.SnapshotPhaseFailed {
		task.localConsumable = false
	}
	task.markConsumable()
	m.mu.Unlock()
	level := "info"
	if phase == fastletapi.SnapshotPhaseFailed {
		level = diagnosticLevelError
	}
	m.recordDiagnostic(task.identity.Sandbox.SandboxUID, level, "snapshot", string(phase), message)
}

// InspectSnapshot reports the current task state. While startup recovery is
// still running, it returns retryable ErrorRuntimeUnavailable so the control
// plane never mistakes an unreconstructed Publishing task for SnapshotLost.
func (m *SandboxManager) InspectSnapshot(req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
	if failure := m.validateSnapshotInspectRequest(req); failure != nil {
		return &fastletapi.InspectSnapshotResponse{Error: failure}, failure
	}
	m.mu.RLock()
	if !m.runtimeReady || m.recovering {
		m.mu.RUnlock()
		failure := fastletError(fastletapi.ErrorRuntimeUnavailable, "Fastlet runtime is recovering; retry later", true)
		return &fastletapi.InspectSnapshotResponse{Error: failure}, failure
	}
	task, found := m.snapshots[req.Identity.SnapshotUID]
	var status fastletapi.SnapshotStatus
	if found {
		if !sameSnapshotSandboxClaim(task.identity.Sandbox, req.Identity.Sandbox) {
			found = false
		} else {
			status = task.status()
		}
	}
	m.mu.RUnlock()
	if !found {
		failure := fastletError(fastletapi.ErrorNotFound, "snapshot task is not known to this Fastlet", false)
		return &fastletapi.InspectSnapshotResponse{Error: failure}, failure
	}
	return &fastletapi.InspectSnapshotResponse{Snapshot: &status}, nil
}

func (m *SandboxManager) validateSnapshotInspectRequest(req *fastletapi.InspectSnapshotRequest) *fastletapi.FastletError {
	if req == nil || req.Identity.SnapshotUID == "" {
		return fastletError(fastletapi.ErrorConflict, "snapshotUid is required", false)
	}
	return m.validateIdentityTarget(&req.Identity.Sandbox)
}

// DeleteSnapshot discards the node-local artifacts of a terminal task. A
// non-terminal task is rejected: a running dump is never aborted. An unknown
// task is a no-op (idempotent cleanup).
func (m *SandboxManager) DeleteSnapshot(ctx context.Context, req *fastletapi.DeleteSnapshotRequest) (*fastletapi.DeleteSnapshotResponse, error) {
	if req == nil || req.Identity.SnapshotUID == "" {
		failure := fastletError(fastletapi.ErrorConflict, "snapshotUid is required", false)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	if failure := m.validateIdentityTarget(&req.Identity.Sandbox); failure != nil {
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	m.mu.Lock()
	if !m.runtimeReady || m.recovering {
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorRuntimeUnavailable, "Fastlet runtime is recovering; retry later", true)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	task, found := m.snapshots[req.Identity.SnapshotUID]
	if found && !sameSnapshotSandboxClaim(task.identity.Sandbox, req.Identity.Sandbox) {
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorConflict, "snapshotUid is bound to a different target Sandbox claim", false)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	if found && !fastletapi.SnapshotPhaseTerminal(task.phase) {
		if req.CancelPublishing && task.phase == fastletapi.SnapshotPhasePublishing {
			cancel := task.cancelUpload
			m.mu.Unlock()
			if cancel != nil {
				cancel(runtimecontract.ErrPublishingCanceled)
			}
			return &fastletapi.DeleteSnapshotResponse{}, nil
		}
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorInProgress, "snapshot task is still running; deletion waits for a terminal phase", true)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	if found && task.recoveringLiveSource {
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorInProgress, "snapshot source recovery is already in progress; retry deletion", true)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	recoverLiveSource := found && m.shouldRecoverLiveSourceLocked(task, req.CancelPublishing)
	if recoverLiveSource {
		// Claim source recovery exclusively under m.mu so concurrent deletes
		// and new snapshot admissions cannot interleave with ReconcileSandbox.
		task.recoveringLiveSource = true
	} else if found {
		delete(m.snapshots, req.Identity.SnapshotUID)
	}
	m.mu.Unlock()
	if !found {
		return &fastletapi.DeleteSnapshotResponse{}, nil
	}
	if recoverLiveSource {
		stillOwned, failure := m.recoverLiveSourceOnCheckpointDelete(ctx, req.Identity.SnapshotUID, task)
		if failure != nil {
			return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
		}
		if !stillOwned {
			return &fastletapi.DeleteSnapshotResponse{}, nil
		}
	}
	if snapshotter := m.caps.Snapshots; snapshotter != nil {
		cleanupCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		cleanupCtx, span := observability.Start(cleanupCtx, "fastlet.snapshot.delete",
			attribute.String("fast_sandbox.snapshot_uid", req.Identity.SnapshotUID),
			attribute.String("fast_sandbox.snapshot_id", task.snapshotID),
		)
		deleteErr := snapshotter.DeleteSnapshot(cleanupCtx, task.snapshotID)
		if deleteErr != nil && !errors.Is(deleteErr, ErrSandboxNotFound) {
			observability.End(span, deleteErr)
			m.mu.Lock()
			m.snapshots[req.Identity.SnapshotUID] = task
			m.mu.Unlock()
			failure := fastletErrorWithCause(fastletapi.ErrorUnknownOutcome, "snapshot artifact cleanup failed: "+deleteErr.Error(), true, deleteErr)
			return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
		}
		observability.End(span, nil)
	}
	return &fastletapi.DeleteSnapshotResponse{}, nil
}

func (m *SandboxManager) checkCanceledCheckpointPublish(ctx, workerCtx context.Context, task *snapshotTask, err error) error {
	if err != nil || task.kind != fastletapi.SnapshotKindCheckpoint || !errors.Is(context.Cause(workerCtx), runtimecontract.ErrPublishingCanceled) {
		return err
	}
	m.recoverLiveSandboxAfterCanceledCheckpoint(ctx, task)
	return runtimecontract.ErrPublishingCanceled
}

func (m *SandboxManager) reconcileCheckpointLiveSource(ctx context.Context, identity fastletapi.SandboxIdentity, snapshotUID string) error {
	if scoped, ok := m.caps.LiveRecovery.(runtimecontract.CheckpointPauseReconciler); ok {
		return scoped.ReconcileCheckpointPause(ctx, identity, snapshotUID)
	}
	return m.caps.LiveRecovery.ReconcileSandbox(ctx, identity)
}

func (m *SandboxManager) recoverLiveSandboxAfterCanceledCheckpoint(ctx context.Context, task *snapshotTask) {
	if m.caps.LiveRecovery == nil {
		return
	}
	m.mu.Lock()
	if task.recoveringLiveSource {
		m.mu.Unlock()
		return
	}
	meta := m.sandboxes[task.identity.Sandbox.SandboxUID]
	stillLive := meta != nil && meta.Config.Identity == task.identity.Sandbox && runtimeLiveRecoveryPhase(meta.Phase)
	if !stillLive {
		m.mu.Unlock()
		return
	}
	task.recoveringLiveSource = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		task.recoveringLiveSource = false
		m.mu.Unlock()
	}()
	reconcileCtx, cancelReconcile := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancelReconcile()
	if recErr := m.reconcileCheckpointLiveSource(reconcileCtx, task.identity.Sandbox, task.identity.SnapshotUID); recErr != nil && !errors.Is(recErr, ErrSandboxNotFound) {
		klog.FromContext(ctx).Error(recErr, "failed to recover live sandbox after canceled checkpoint publish",
			"sandboxUID", task.identity.Sandbox.SandboxUID, "snapshotUID", task.identity.SnapshotUID)
	}
}

func (m *SandboxManager) shouldRecoverLiveSourceLocked(task *snapshotTask, cancelPublishing bool) bool {
	if m.caps.LiveRecovery == nil || task.kind != fastletapi.SnapshotKindCheckpoint || !cancelPublishing {
		return false
	}
	metadata := m.sandboxes[task.identity.Sandbox.SandboxUID]
	return metadata != nil &&
		metadata.Config.Identity == task.identity.Sandbox &&
		runtimeLiveRecoveryPhase(metadata.Phase)
}

func (m *SandboxManager) recoverLiveSourceOnCheckpointDelete(ctx context.Context, snapshotUID string, task *snapshotTask) (bool, *fastletapi.FastletError) {
	// Retain the task while recovering a still-live paused source VM so a
	// transient recovery failure stays retryable instead of dropping the
	// task and stranding the paused VM.
	reconcileCtx, cancelReconcile := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	recErr := m.reconcileCheckpointLiveSource(reconcileCtx, task.identity.Sandbox, snapshotUID)
	cancelReconcile()
	if recErr != nil && !errors.Is(recErr, ErrSandboxNotFound) {
		m.mu.Lock()
		task.recoveringLiveSource = false
		m.mu.Unlock()
		klog.FromContext(ctx).Error(recErr, "failed to recover paused source sandbox while acknowledging checkpoint",
			"sandboxUID", task.identity.Sandbox.SandboxUID, "snapshotUID", snapshotUID, "phase", task.phase)
		return false, fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, "recover paused source sandbox: "+recErr.Error(), true, recErr)
	}
	probeCtx, cancelProbe := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	m.refreshRuntimeRecovery(probeCtx, task.identity.Sandbox, false)
	cancelProbe()
	m.mu.Lock()
	defer m.mu.Unlock()
	task.recoveringLiveSource = false
	if m.snapshots[snapshotUID] != task {
		return false, nil
	}
	delete(m.snapshots, snapshotUID)
	return true, nil
}

func sameSnapshotRequest(existing *snapshotTask, req *fastletapi.CreateSnapshotRequest) bool {
	return sameSnapshotSandboxClaim(existing.identity.Sandbox, req.Identity.Sandbox) &&
		fastletapi.NormalizeSnapshotMode(existing.mode) == fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode) &&
		existing.kind == req.Snapshot.Kind &&
		existing.templateName == req.Snapshot.TemplateName &&
		(!existing.optimizeKnown || existing.optimize == req.Snapshot.Optimize)
}

func (m *SandboxManager) snapshotTemplateConflictLocked(req *fastletapi.CreateSnapshotRequest) *fastletapi.FastletError {
	// Protect the template name until the task reaches a terminal state so concurrent publications cannot overwrite the same index; checkpoints have no index key and are exempt.
	if req.Snapshot.Kind != fastletapi.SnapshotKindCheckpoint && req.Snapshot.TemplateName != "" {
		for _, task := range m.snapshots {
			if !fastletapi.SnapshotPhaseTerminal(task.phase) && task.templateName == req.Snapshot.TemplateName {
				failure := fastletError(fastletapi.ErrorSnapshotInProgress,
					"template name is held by a snapshot that has not terminated; retry after it terminates or use another name", false)
				return failure
			}
		}
	}
	return nil
}

// activePublishingTasksLocked counts snapshot/checkpoint tasks that are still
// uploading or holding unacknowledged local cache pins until control-plane
// DeleteSnapshot/DeleteCheckpoint completes or the post-publish safety TTL
// releases those pins.
func (m *SandboxManager) activePublishingTasksLocked() int {
	now := m.clock.Now()
	observer := m.caps.SnapshotPins
	hasObserver := observer != nil
	count := 0
	for _, task := range m.snapshots {
		if !fastletapi.SnapshotPhaseTerminal(task.phase) {
			count++
			continue
		}
		if task.phase == fastletapi.SnapshotPhaseSucceeded && task.localConsumable {
			if hasObserver {
				if !observer.HasRetainedPublishingPin(task.snapshotID) {
					task.localConsumable = false
					continue
				}
			} else if postPublishAckTTL > 0 && !task.completedAt.IsZero() && now.Sub(task.completedAt) >= postPublishAckTTL {
				task.localConsumable = false
				continue
			}
			count++
		}
	}
	return count
}

// cancelPublishingTasksForShutdown marks the manager closing and stops
// in-flight upload goroutines with ErrFastletShutdown so drivers preserve
// staging and .cache-pins for recovery, returning completion channels for
// active workers so Close can await them.
func (m *SandboxManager) cancelPublishingTasksForShutdown() []chan struct{} {
	m.mu.Lock()
	m.closing = true
	cancels := make([]context.CancelCauseFunc, 0, len(m.snapshots))
	active := make([]chan struct{}, 0, len(m.snapshots))
	for _, task := range m.snapshots {
		if task.cancelUpload != nil {
			cancels = append(cancels, task.cancelUpload)
		}
		if task.workerDone != nil {
			select {
			case <-task.workerDone:
			default:
				active = append(active, task.workerDone)
			}
		}
	}
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel(runtimecontract.ErrFastletShutdown)
	}
	return active
}

// runRecoveredPublishWorker resumes a reconstructed Publishing task's remote
// upload after an unexpected same-Pod Fastlet restart.
func (m *SandboxManager) runRecoveredPublishWorker(recoverer SnapshotPublishRecoverer, resume recoveredPublishResume) {
	task := resume.task
	workerCtx := resume.workerCtx
	cancel := resume.cancel
	timer := resume.timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		cancel(nil)
		m.mu.Lock()
		task.cancelUpload = nil
		task.timeoutTimer = nil
		done := task.workerDone
		task.workerDone = nil
		m.mu.Unlock()
		if done != nil {
			close(done)
		}
	}()
	if errors.Is(context.Cause(workerCtx), runtimecontract.ErrFastletShutdown) {
		return
	}
	ctx := observability.WithIdentity(workerCtx, runtimeIdentity(task.identity.Sandbox))
	result, err := recoverer.ResumePublishingTask(ctx, task.snapshotID)
	if err != nil && errors.Is(context.Cause(workerCtx), runtimecontract.ErrFastletShutdown) {
		return
	}
	if task.kind == fastletapi.SnapshotKindCheckpoint && errors.Is(context.Cause(workerCtx), runtimecontract.ErrPublishingCanceled) {
		// ResumePublishingTask runs on the artifact store without DirectVM's
		// rollbackPausedCapture, so any ErrPublishingCanceled outcome (whether
		// ResumePublishingTask returned an error or raced with completion) must
		// explicitly recover the checkpoint-owned paused source VM.
		m.recoverLiveSandboxAfterCanceledCheckpoint(ctx, task)
		if err == nil {
			err = runtimecontract.ErrPublishingCanceled
		}
	}
	if err != nil || result == nil {
		message := "resumed snapshot publication failed"
		logErr := err
		if err != nil {
			message = err.Error()
		} else {
			logErr = errors.New(message)
		}
		klog.FromContext(ctx).Error(logErr, "recovered sandbox snapshot publication failed",
			"snapshotUID", task.identity.SnapshotUID,
			"snapshotID", task.snapshotID,
			"kind", normalizedSnapshotKind(task.kind),
			"mode", fastletapi.NormalizeSnapshotMode(task.mode),
		)
		probeCtx, probeCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		m.refreshRuntimeRecovery(probeCtx, task.identity.Sandbox, false)
		probeCancel()
		m.finishSnapshotTask(task, fastletapi.SnapshotPhaseFailed, message)
		return
	}
	m.mu.Lock()
	task.result = result
	m.mu.Unlock()
	m.finishSnapshotTask(task, fastletapi.SnapshotPhaseSucceeded, "")
	klog.FromContext(ctx).Info("recovered sandbox snapshot upload completed",
		"snapshotUID", task.identity.SnapshotUID,
		"snapshotID", task.snapshotID,
		"kind", normalizedSnapshotKind(task.kind),
		"mode", fastletapi.NormalizeSnapshotMode(result.Mode),
		"manifestRef", result.ManifestRef,
		"sizeBytes", result.SizeBytes,
	)
}
