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

// snapshotTask is the in-memory state of one snapshot task keyed by the
// SandboxSnapshot UID (template snapshots) or the pause checkpoint task id
// (checkpoints). Tasks are deliberately ephemeral: a Fastlet restart loses
// them and the control plane terminates or retries the intent instead of
// resuming a half-published artifact set (snapshots are non-reentrant).
// Terminal tasks are retained until the object is deleted (the finalizer
// cleanup path removes them): the map is bounded by the number of snapshots
// ever taken toward this Fastlet since start, which is accepted as a small,
// inspectable leak.
type snapshotTask struct {
	mode            fastletapi.SnapshotMode
	identity        fastletapi.SnapshotIdentity
	kind            fastletapi.SnapshotKind
	templateName    string
	snapshotID      string
	sourceHeld      bool
	phase           fastletapi.SnapshotPhase
	reason          string
	message         string
	result          *SnapshotResult
	localConsumable bool
	startedAt       time.Time
	completedAt     time.Time

	cancelUpload   context.CancelFunc
	consumableCh   chan struct{}
	consumableOnce sync.Once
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

// SnapshotCapabilities reports the snapshot capabilities this Fastlet's
// runtime driver advertises. The heartbeat surfaces them to the control
// plane, which gates RootfsOnly and Publishing local-consumption dispatch on
// them.
func (m *SandboxManager) SnapshotCapabilities() []string {
	var capabilities []string
	if m.capabilities.Node.RootfsOnlySnapshots {
		capabilities = append(capabilities, fastletapi.CapabilityRootfsOnlySnapshots)
		if m.capabilities.Node.NativeRootfsOnlySnapshots {
			capabilities = append(capabilities, fastletapi.CapabilityNativeRootfsOnlySnapshots)
		}
	}
	if m.capabilities.Node.PublishingLocalConsume {
		capabilities = append(capabilities, fastletapi.CapabilityPublishingLocalConsume)
	}
	return capabilities
}

// Capabilities lists the optional operations this Fastlet can serve.
func (m *SandboxManager) Capabilities() []string {
	caps := m.SnapshotCapabilities()
	if m.supportsRootfsBootCreate() {
		caps = append(caps, fastletapi.CapabilityRootfsBootCreate)
	}
	return caps
}

func (m *SandboxManager) supportsRootfsBootCreate() bool {
	return m.capabilities.Node.RootfsBootCreate
}

func snapshotFailure(disposition fastletapi.CreateDisposition, failure *fastletapi.FastletError) (*fastletapi.CreateSnapshotResponse, error) {
	return &fastletapi.CreateSnapshotResponse{Disposition: disposition, Error: failure}, failure
}

func normalizedSnapshotKind(kind fastletapi.SnapshotKind) string {
	if kind == "" {
		return string(fastletapi.SnapshotKindTemplate)
	}
	return string(kind)
}

// CreateSnapshot admits a detached worker and waits for a consumable result,
// a terminal phase, or cancellation of this caller. Replays join the same task.
func (m *SandboxManager) CreateSnapshot(ctx context.Context, req *fastletapi.CreateSnapshotRequest) (result *fastletapi.CreateSnapshotResponse, err error) {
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
	snapshotter := m.capabilities.Snapshots
	if snapshotter == nil {
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, fastletError(fastletapi.ErrorSnapshotUnsupported,
			fmt.Sprintf("runtime %q does not implement sandbox snapshots", m.runtimeName), false))
	}
	defer func() {
		if result != nil && result.Snapshot != nil {
			oteltrace.SpanFromContext(ctx).SetAttributes(attribute.String("fast_sandbox.snapshot_id", result.Snapshot.SnapshotID))
		}
	}()

	m.mu.RLock()
	decision := m.checkSnapshotAdmissionLocked(req)
	m.mu.RUnlock()
	if decision.existing != nil {
		return m.existingSnapshotResponse(ctx, decision.existing), nil
	}
	if decision.response != nil {
		return decision.response, decision.err
	}
	snapshotID, err := idgen.GenerateRequestID()
	if err != nil {
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, fastletErrorWithCause(fastletapi.ErrorUnknownOutcome,
			"generate snapshot id: "+err.Error(), true, err))
	}
	sandboxUID := req.Identity.Sandbox.SandboxUID
	checkErr := snapshotter.CheckSnapshot(ctx, &RuntimeSnapshotInput{
		Mode: req.Snapshot.Mode, Identity: &req.Identity.Sandbox, SandboxID: sandboxUID,
		SnapshotID: snapshotID, Kind: req.Snapshot.Kind, TemplateName: req.Snapshot.TemplateName,
	})

	// The VMM probe can block. Recheck ownership and competing claims under
	// the write lock before registering the task.
	m.mu.Lock()
	decision = m.checkSnapshotAdmissionLocked(req)
	if decision.existing != nil {
		m.mu.Unlock()
		return m.existingSnapshotResponse(ctx, decision.existing), nil
	}
	if decision.response != nil {
		m.mu.Unlock()
		return decision.response, decision.err
	}
	if checkErr != nil {
		m.mu.Unlock()
		code := fastletapi.ErrorRuntimeUnavailable
		if errors.Is(checkErr, runtimecontract.ErrInvalidConfig) {
			code = fastletapi.ErrorConflict
		} else if errors.Is(checkErr, runtimecontract.ErrSnapshotUnsupported) {
			code = fastletapi.ErrorSnapshotUnsupported
		}
		return snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, fastletErrorWithCause(code, checkErr.Error(), code == fastletapi.ErrorRuntimeUnavailable, checkErr))
	}
	task := &snapshotTask{
		mode: fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode), identity: req.Identity, kind: req.Snapshot.Kind, templateName: req.Snapshot.TemplateName,
		snapshotID: snapshotID, phase: fastletapi.SnapshotPhasePending,
		consumableCh: make(chan struct{}),
	}
	m.snapshots[req.Identity.SnapshotUID] = task
	m.mu.Unlock()

	m.recordDiagnostic(sandboxUID, "info", "snapshot", "pending", "snapshot task admitted; worker starting")
	m.StartWorker(func() { m.runSnapshotWorker(ctx, snapshotter, task) })
	status := m.waitSnapshotConsumable(ctx, task)
	return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionCreated, Snapshot: &status}, nil
}

func (m *SandboxManager) existingSnapshotResponse(ctx context.Context, task *snapshotTask) *fastletapi.CreateSnapshotResponse {
	status := m.waitSnapshotConsumable(ctx, task)
	return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionExisting, Snapshot: &status}
}

type snapshotAdmissionDecision struct {
	existing *snapshotTask
	response *fastletapi.CreateSnapshotResponse
	err      error
}

func rejectSnapshotAdmission(failure *fastletapi.FastletError) snapshotAdmissionDecision {
	response, err := snapshotFailure(fastletapi.CreateDispositionRejectedBeforeSideEffects, failure)
	return snapshotAdmissionDecision{response: response, err: err}
}

// checkSnapshotAdmissionLocked identifies a replay or returns a rejection.
// The caller holds m.mu for reading or writing.
func (m *SandboxManager) checkSnapshotAdmissionLocked(req *fastletapi.CreateSnapshotRequest) snapshotAdmissionDecision {
	if !m.runtimeReady || m.recovering {
		return rejectSnapshotAdmission(fastletError(fastletapi.ErrorRuntimeUnavailable,
			"Fastlet runtime is recovering; retry later", true))
	}
	if m.draining {
		return rejectSnapshotAdmission(fastletError(fastletapi.ErrorDraining,
			"Fastlet is draining", true))
	}
	if existing, found := m.snapshots[req.Identity.SnapshotUID]; found {
		if sameSnapshotRequest(existing, req) {
			return snapshotAdmissionDecision{existing: existing}
		}
		return rejectSnapshotAdmission(fastletError(fastletapi.ErrorConflict,
			"snapshotUid is already bound to a different target Sandbox claim", false))
	}
	sandboxUID := req.Identity.Sandbox.SandboxUID
	metadata := m.sandboxes[sandboxUID]
	if metadata == nil {
		return rejectSnapshotAdmission(fastletError(fastletapi.ErrorNotFound,
			"target Sandbox is not managed by this Fastlet", false))
	}
	if failure := validateIdentityFence(m.fastletPodUID, metadata, req.Identity.Sandbox); failure != nil {
		return rejectSnapshotAdmission(failure)
	}
	if m.requiresStrictActionHandling(metadata.Config.ActionsAPIVersion) {
		return rejectSnapshotAdmission(fastletError(fastletapi.ErrorSnapshotUnsupported,
			"Actions v2 management does not support snapshots in this release", false))
	}
	if metadata.Phase != sandboxStateRunning || metadata.RecoveryRequired {
		return rejectSnapshotAdmission(fastletError(fastletapi.ErrorRuntimeUnavailable,
			fmt.Sprintf("target Sandbox runtime is %q, not running", metadata.Phase), true))
	}
	// Sandbox fence — only the pause window (Pending/Creating) is
	// exclusive: a task in Publishing no longer touches the VM, and its
	// upload may overlap the next snapshot's dump.
	for _, task := range m.snapshots {
		if task.identity.Sandbox.SandboxUID != sandboxUID {
			continue
		}
		if holdsPauseWindow(task.phase) {
			failure := fastletError(fastletapi.ErrorSnapshotInProgress,
				"another snapshot is still dumping this Sandbox; retry once it reaches Publishing", false)
			return rejectSnapshotAdmission(failure)
		}
	}
	if failure := m.snapshotTemplateConflictLocked(req); failure != nil {
		return rejectSnapshotAdmission(failure)
	}
	return snapshotAdmissionDecision{}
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
	return existing.InstanceRef() == requested.InstanceRef()
}

// runSnapshotWorker executes the one-shot dump+publish. The Sandbox must be
// running when the dump starts; if it vanished (deleted or reassigned) the
// task aborts without publishing.
func (m *SandboxManager) runSnapshotWorker(ctx context.Context, snapshotter RuntimeSnapshotter, task *snapshotTask) {
	sandboxUID := task.identity.Sandbox.SandboxUID
	ctx, cancel := context.WithTimeout(observability.InheritTrace(observability.DetachRequest(ctx), ctx), snapshotWorkerTimeout)
	if m.workerContext != nil {
		defer context.AfterFunc(m.workerContext, cancel)()
	}
	m.mu.Lock()
	task.cancelUpload = cancel
	m.mu.Unlock()
	defer func() {
		cancel()
		m.mu.Lock()
		task.cancelUpload = nil
		m.mu.Unlock()
		task.markConsumable()
	}()
	ctx = observability.WithIdentity(ctx, runtimeIdentity(task.identity.Sandbox))
	ctx, span := observability.Start(ctx, "fastlet.snapshot.worker",
		attribute.String("fast_sandbox.snapshot_uid", task.identity.SnapshotUID),
		attribute.String("fast_sandbox.snapshot_id", task.snapshotID),
		attribute.String("fast_sandbox.snapshot_kind", normalizedSnapshotKind(task.kind)),
		attribute.String("fast_sandbox.snapshot_mode", string(fastletapi.NormalizeSnapshotMode(task.mode))),
	)
	var workerErr error
	defer func() { observability.End(span, workerErr) }()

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
	restoreRoute := func() {
		if m.routePublisher == nil {
			return
		}
		routeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if err := m.publishRoute(routeCtx, metadata); err != nil {
			klog.V(2).InfoS("route remains suspended after capture", "sandboxID", sandboxUID, "err", err)
		}
	}
	result, err := snapshotter.CreateSnapshot(ctx, &RuntimeSnapshotInput{
		Mode: task.mode, Identity: &task.identity.Sandbox,
		SandboxID:    sandboxUID,
		SnapshotID:   task.snapshotID,
		Kind:         task.kind,
		TemplateName: task.templateName,
		SuspendSource: func(ctx context.Context) error {
			m.mu.Lock()
			if m.sandboxes[sandboxUID] != metadata || metadata.Phase != sandboxStateRunning {
				m.mu.Unlock()
				return ErrSandboxNotFound
			}
			task.sourceHeld = true
			m.mu.Unlock()
			return m.suspendRecoveryRoute(ctx, metadata)
		},
		SourceReleased: func() {
			m.mu.Lock()
			task.sourceHeld = false
			m.mu.Unlock()
			restoreRoute()
		},
		OnPublishing: func(info SnapshotPublishingInfo) {
			m.mu.Lock()
			m.setSnapshotPhaseLocked(task, fastletapi.SnapshotPhasePublishing, "artifact set staged; publishing to the artifact store")
			localConsumable := info.LocalConsumable &&
				fastletapi.NormalizeSnapshotMode(info.Mode) == fastletapi.NormalizeSnapshotMode(task.mode)
			task.localConsumable = localConsumable
			if localConsumable {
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
		klog.ErrorS(err, "Sandbox snapshot task failed",
			"sandboxID", sandboxUID, "snapshotID", task.snapshotID, "kind", task.kind, "reason", reason, "message", message)
		m.mu.Lock()
		task.sourceHeld = false
		m.mu.Unlock()
		probeCtx, probeCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		m.refreshRuntimeRecovery(probeCtx, task.identity.Sandbox, false)
		probeCancel()
		m.finishSnapshotTaskWithReason(task, fastletapi.SnapshotPhaseFailed, reason, message)
		restoreRoute()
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
		klog.ErrorS(nil, "Sandbox snapshot produced a mode-drifted artifact",
			"sandboxID", sandboxUID, "snapshotID", task.snapshotID, "admittedMode", task.mode, "producedMode", produced,
			"manifestRef", result.ManifestRef)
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
	klog.FromContext(ctx).Info("sandbox snapshot completed", "snapshotID", task.snapshotID,
		"manifestRef", result.ManifestRef, "sizeBytes", result.SizeBytes)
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

// InspectSnapshot reports the current task state. An unknown SnapshotUID is
// NotFound: tasks are in-memory only, so this is also the restart signal the
// Controller turns into a terminal SnapshotLost.
func (m *SandboxManager) InspectSnapshot(req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
	if failure := m.validateSnapshotInspectRequest(req); failure != nil {
		return &fastletapi.InspectSnapshotResponse{Error: failure}, failure
	}
	m.mu.RLock()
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
	task, found := m.snapshots[req.Identity.SnapshotUID]
	if found && !sameSnapshotSandboxClaim(task.identity.Sandbox, req.Identity.Sandbox) {
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorConflict, "snapshotUid is bound to a different target Sandbox claim", false)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	if found && !fastletapi.SnapshotPhaseTerminal(task.phase) {
		if req.CancelPublishing && task.kind == fastletapi.SnapshotKindCheckpoint && task.phase == fastletapi.SnapshotPhasePublishing {
			cancel := task.cancelUpload
			m.mu.Unlock()
			if cancel != nil {
				cancel()
			}
			return &fastletapi.DeleteSnapshotResponse{}, nil
		}
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorInProgress, "snapshot task is still running; deletion waits for a terminal phase", true)
		return &fastletapi.DeleteSnapshotResponse{Error: failure}, failure
	}
	if found {
		delete(m.snapshots, req.Identity.SnapshotUID)
	}
	m.mu.Unlock()
	if !found {
		return &fastletapi.DeleteSnapshotResponse{}, nil
	}
	if snapshotter := m.capabilities.Snapshots; snapshotter != nil {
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

func sameSnapshotRequest(existing *snapshotTask, req *fastletapi.CreateSnapshotRequest) bool {
	return sameSnapshotSandboxClaim(existing.identity.Sandbox, req.Identity.Sandbox) && fastletapi.NormalizeSnapshotMode(existing.mode) == fastletapi.NormalizeSnapshotMode(req.Snapshot.Mode) && existing.kind == req.Snapshot.Kind && existing.templateName == req.Snapshot.TemplateName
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
