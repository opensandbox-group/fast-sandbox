package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletaction "fast-sandbox/internal/fastlet/action"
	fastletcache "fast-sandbox/internal/fastlet/cache"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastletsettings"
	"fast-sandbox/internal/observability"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

type createReservation struct {
	placeholder     *SandboxMetadata
	cleanupExisting *SandboxMetadata
	existing        *fastletapi.CreateSandboxResponse
	admission       fastletapi.AdmissionStatus
	disposition     fastletapi.CreateDisposition
}

func (m *SandboxManager) CreateSandbox(ctx context.Context, req *fastletapi.CreateSandboxRequest) (_ *fastletapi.CreateSandboxResponse, resultErr error) {
	ctx = withCreateIdentity(ctx, req)
	started := time.Now()
	var admitted, ensured, waitingReady time.Time
	defer func() {
		recordAdmission("create", resultErr)
		if req == nil {
			return
		}
		var readyWait time.Duration
		if req.Completion == fastletapi.CreateCompletionReady {
			readyWait = stageElapsed(waitingReady, time.Now())
		}
		klog.FromContext(ctx).Info("fastlet sandbox create finished",
			"ok", resultErr == nil, "total", time.Since(started).String(),
			"admission", stageElapsed(started, admitted).String(), "runtime", stageElapsed(admitted, ensured).String(),
			"readyWait", readyWait.String())
	}()
	finishValidation := observeFastletCreateStage(m.runtimeName, "validation")
	input, requests, validationFailure := m.prepareCreateInput(req)
	if validationFailure != nil {
		finishValidation(validationFailure)
		return createFailure(validationFailure, fastletapi.AdmissionStatus{})
	}
	finishValidation(nil)

	finishAdmission := observeFastletCreateStage(m.runtimeName, "admission")
	if reapFailure := m.awaitReapingForCreate(ctx, input.Sandbox.Identity.SandboxUID); reapFailure != nil {
		finishAdmission(reapFailure)
		admission, _, _ := m.State()
		return createFailureWithDisposition(reapFailure, admission, fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	reservation, admissionErr := m.reserveSandboxForCreate(req, input, requests)
	finishAdmission(admissionErr)
	if admissionErr != nil {
		if reservation.existing != nil {
			return reservation.existing, admissionErr
		}
		failure := &fastletapi.FastletError{}
		ok := errors.As(admissionErr, &failure)
		if !ok {
			failure = fastletErrorWithCause(fastletapi.ErrorUnknownOutcome, admissionErr.Error(), true, admissionErr)
		}
		return createFailureWithDisposition(failure, reservation.admission, reservation.disposition)
	}
	if reservation.cleanupExisting != nil {
		return m.retryFailedCreateCleanup(ctx, req, &input, reservation.cleanupExisting)
	}
	if reservation.existing != nil {
		waitingReady = time.Now()
		return m.finishCreate(ctx, req, reservation.existing)
	}
	admitted = time.Now()
	placeholder := reservation.placeholder
	sandboxUID := input.Sandbox.Identity.SandboxUID
	m.recordDiagnostic(sandboxUID, "info", "admission", sandboxStateCreating, "Fastlet admission accepted; atomic runtime creation started")
	finishBindings := observeFastletCreateStage(m.runtimeName, "binding_registration")
	bindingFailure, currentAdmission := m.registerDesiredBindings(ctx, placeholder, req)
	if bindingFailure != nil {
		finishBindings(bindingFailure)
		return createFailureWithDisposition(bindingFailure, currentAdmission, fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	finishBindings(nil)
	// Async artifact delivery: when the runtime supports it (Firecracker),
	// a missing image — or, for a resume, a missing checkpoint set — is
	// delivered in the background instead of blocking this create on the
	// network. The Sandbox parks in image-pending and a boot worker boots it
	// once the artifacts are committed.
	if deliver, ok := m.deliveryForCreate(&input); ok {
		deliverStatus, deliverErr := deliver(ctx)
		if deliverErr != nil {
			return m.handleRuntimeCreateFailure(ctx, &input, placeholder, deliverErr)
		}
		if deliverStatus == ImageDelivering {
			return m.parkForImageDelivery(ctx, req, &input, placeholder, started)
		}
	}
	ensureCtx := m.withEarlyActionHooks(ctx, placeholder, req)
	metadata, err := m.ensureRuntimeForCreate(ensureCtx, started, &input)
	if err != nil {
		return m.handleRuntimeCreateFailure(ctx, &input, placeholder, err)
	}
	ensured = time.Now()
	status, admission, dataPlaneReady, commitFailure := m.commitRuntimeCreate(req, input, placeholder, metadata)
	if commitFailure != nil {
		return createFailure(commitFailure, admission)
	}
	m.recordRuntimeReadyAndDispatchHooks(ctx, metadata, req, dataPlaneReady)
	if dataPlaneReady && len(req.ActionBindings) > 0 {
		m.mu.RLock()
		if m.sandboxes[sandboxUID] == metadata {
			status = m.sandboxStatusLocked(metadata)
		}
		m.mu.RUnlock()
	}
	m.continueDataPlaneCreation(ctx, metadata, started, dataPlaneReady)
	waitingReady = time.Now()
	return m.finishCreate(ctx, req, &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionCreated, Sandbox: &status, Admission: admission})
}

func stageElapsed(from, to time.Time) time.Duration {
	if from.IsZero() || to.IsZero() || to.Before(from) {
		return 0
	}
	return to.Sub(from)
}

// runtimeIdentity projects the runtime identity onto the trace/log identity.
func runtimeIdentity(identity fastletapi.SandboxIdentity) observability.Identity {
	return observability.Identity{
		Namespace: identity.Namespace, SandboxName: identity.Name, SandboxUID: identity.SandboxUID, FastletPodUID: identity.FastletPodUID,
		InstanceGeneration: identity.InstanceGeneration, AssignmentAttempt: identity.AssignmentAttempt, RouteGeneration: identity.RouteGeneration,
	}
}

func withCreateIdentity(ctx context.Context, req *fastletapi.CreateSandboxRequest) context.Context {
	if req == nil {
		return ctx
	}
	identity := runtimeIdentity(req.Identity)
	identity.RequestID = req.RequestID
	return observability.WithIdentity(ctx, identity)
}

func (m *SandboxManager) prepareCreateInput(req *fastletapi.CreateSandboxRequest) (fastletapi.EnsureSandboxInput, apiv1alpha2.SandboxComputeResources, *fastletapi.FastletError) {
	if failure := m.validateCreateRequest(req); failure != nil {
		return fastletapi.EnsureSandboxInput{}, apiv1alpha2.SandboxComputeResources{}, failure
	}
	if req.Sandbox.RootfsBootDigest != "" && (!m.supportsRootfsBootCreate() || req.Resources == nil || req.Sandbox.Restore != nil) {
		return fastletapi.EnsureSandboxInput{}, apiv1alpha2.SandboxComputeResources{}, fastletError(fastletapi.ErrorProfileMismatch, "RootfsOnly boot requires an admitted Firecracker create", false)
	}
	identity := req.Identity
	if identity.RouteGeneration <= 0 {
		identity.RouteGeneration = 1
	}
	if err := m.validateProfiles(&req.Sandbox); err != nil {
		return fastletapi.EnsureSandboxInput{}, apiv1alpha2.SandboxComputeResources{}, fastletError(fastletapi.ErrorProfileMismatch, err.Error(), false)
	}
	actionsAPIVersion := actionapi.APIVersion
	if m.actionManager != nil {
		actionsAPIVersion = m.actionManager.APIVersion()
	}
	if actionsAPIVersion == actionapi.APIVersionV2 && req.Sandbox.Restore != nil {
		return fastletapi.EnsureSandboxInput{}, apiv1alpha2.SandboxComputeResources{}, fastletError(fastletapi.ErrorSnapshotUnsupported,
			"Actions v2 management does not support snapshot restore in this release", false)
	}
	limits, requests, err := m.resolveCreateResources(req.Resources)
	if err != nil {
		return fastletapi.EnsureSandboxInput{}, apiv1alpha2.SandboxComputeResources{}, fastletError(fastletapi.ErrorProfileMismatch, err.Error(), false)
	}
	input := fastletapi.EnsureSandboxInput{
		RequestID: req.RequestID,
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: identity, ActionsAPIVersion: actionsAPIVersion,
			Desired: req.Sandbox.DeepCopy(), Limits: limits,
		},
	}
	if req.Resources != nil && m.resourceAdmission != nil && m.resourceAdmission.Version == fastletsettings.BoundedFirecrackerVersion {
		input.Sandbox.CPURequest = req.Resources.Requests.CPU
	}
	return input, requests, nil
}

func (m *SandboxManager) reserveSandboxForCreate(req *fastletapi.CreateSandboxRequest, input fastletapi.EnsureSandboxInput, requests apiv1alpha2.SandboxComputeResources) (createReservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := createReservation{admission: m.admissionStatusLocked()}
	reject := func(failure *fastletapi.FastletError, disposition fastletapi.CreateDisposition) (createReservation, error) {
		result.admission = m.admissionStatusLocked()
		result.disposition = disposition
		return result, failure
	}
	if m.recovering || !m.runtimeReady {
		return reject(fastletError(fastletapi.ErrorRuntimeUnavailable, "Fastlet runtime recovery/capability probe is incomplete", true), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if !m.infraReady {
		message := m.infraMessage
		if message == "" {
			message = "required Infra Component artifacts are still preparing"
		}
		return reject(fastletError(fastletapi.ErrorInfraUnavailable, message, true), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if len(req.ActionBindings) > 0 && m.actionManager == nil {
		return reject(fastletError(fastletapi.ErrorActionUnavailable, "Fastlet has no Action Handler configuration", false), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if m.actionManager != nil && m.actionManager.APIVersion() != actionapi.APIVersion && m.actionManager.Required() && !m.actionManager.Ready() {
		return reject(fastletError(fastletapi.ErrorActionUnavailable, "configured Action Handler protocol is not ready", true), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	identity := input.Sandbox.Identity
	if existing := m.sandboxes[identity.SandboxUID]; existing != nil {
		if existing.Phase == sandboxStateCreateCleanupFailed {
			result.cleanupExisting = existing
			return result, nil
		}
		response, err := m.createExistingLocked(existing, &input.Sandbox)
		result.existing = response
		return result, err
	}
	if tombstone, found := m.tombstones[identity.SandboxUID]; found && identityAtOrBefore(identity.InstanceGeneration, identity.AssignmentAttempt, tombstone) {
		return reject(fastletError(fastletapi.ErrorGenerationFenced, "Sandbox generation was already deleted", false), fastletapi.CreateDispositionGenerationFenced)
	}
	if m.draining && !req.Sandbox.LocalOnly {
		return reject(fastletError(fastletapi.ErrorDraining, m.drainReason, true), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if m.nodeRuntimeUnavailable && !req.Sandbox.LocalOnly {
		message := "node runtime dependencies are temporarily unavailable"
		if m.nodeRuntimeReason != "" {
			message = m.nodeRuntimeReason
		}
		return reject(&fastletapi.FastletError{
			Code:      fastletapi.ErrorRuntimeUnavailable,
			Reason:    fastletapi.AdmissionReasonNodeRuntimeUnavailable,
			Message:   message,
			Retryable: true,
		}, fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if result.admission.Used >= m.capacity {
		return reject(admissionError(fastletapi.AdmissionReasonSlotFull, "Fastlet admission capacity is exhausted"), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if failure := m.resourceCapacityFailureLocked(requests); failure != nil {
		return reject(failure, fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	if !m.runtimeResourceAvailable() {
		return reject(fastletError(fastletapi.ErrorNetworkUnavailable, "Fastlet has no clean runtime/network resource available", true), fastletapi.CreateDispositionRejectedBeforeSideEffects)
	}
	result.placeholder = &SandboxMetadata{
		Config: input.Sandbox, Phase: sandboxStateCreating, CreatedAt: m.clock.Now().Unix(), AcceptedGeneration: req.SpecGeneration,
		ActionBindingStatuses: pendingActionBindingStatuses(req.ActionBindings),
	}
	m.sandboxes[identity.SandboxUID] = result.placeholder
	if m.resourceAdmission != nil {
		m.resourceCommitments.register(identity.SandboxUID, result.placeholder.Phase, resourceCommitment{requests: requests, valid: true})
	}
	result.admission = m.admissionStatusLocked()
	return result, nil
}

func (m *SandboxManager) registerDesiredBindings(ctx context.Context, placeholder *SandboxMetadata, req *fastletapi.CreateSandboxRequest) (*fastletapi.FastletError, fastletapi.AdmissionStatus) {
	var err error
	strict := m.requiresStrictActionHandling(placeholder.Config.ActionsAPIVersion)
	if strict && m.actionManager != nil {
		checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = m.actionManager.CheckCreateOwner(checkCtx, actionAttachment(placeholder))
		cancel()
	}
	if err == nil {
		err = m.registerDesiredActions(ctx, placeholder, req.SpecGeneration, req.ActionBindings)
	}
	if err != nil {
		m.mu.Lock()
		sandboxUID := placeholder.Config.Identity.SandboxUID
		if m.sandboxes[sandboxUID] == placeholder {
			m.removeSandboxLocked(sandboxUID)
			delete(m.createDeletePending, sandboxUID)
		}
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		if errors.Is(err, fastletaction.ErrOwnerRetired) {
			return fastletErrorWithCause(fastletapi.ErrorGenerationFenced, err.Error(), false, err), admission
		}
		return fastletErrorWithCause(fastletapi.ErrorActionUnavailable, err.Error(), strict, err), admission
	}
	return nil, fastletapi.AdmissionStatus{}
}

func (m *SandboxManager) ensureRuntimeForCreate(ctx context.Context, createStarted time.Time, input *fastletapi.EnsureSandboxInput) (*SandboxMetadata, error) {
	runtimeStarted := time.Now()
	finishRuntime := observeFastletCreateStage(m.runtimeName, "runtime_ensure")
	sandbox, err := m.runtime.EnsureSandbox(ctx, input)
	finishRuntime(err)
	observeRuntimeCreate(m.runtimeName, runtimeStarted, err)
	if err != nil {
		return nil, err
	}
	metadata := recordFromRuntimeSandbox(sandbox)
	if metadata == nil {
		return nil, fmt.Errorf("%w: runtime returned nil sandbox", ErrRuntimeNotInitialized)
	}
	observeUserProcessStart(m.runtimeName, m.infraRevision, createStarted, metadata)
	return metadata, nil
}

func (m *SandboxManager) cleanupFailedCreate(ctx context.Context, metadata *SandboxMetadata) error {
	// A canceled create RPC can leave runtime resources that still need cleanup.
	cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelCleanup()
	// Retire any early-dispatched Action bindings before DeleteSandbox can release the slot IP.
	var cleanupErr error
	if m.requiresStrictActionHandling(metadata.Config.ActionsAPIVersion) {
		if m.actionManager == nil {
			cleanupErr = errors.New("strict Action Handler is unavailable; runtime cleanup is blocked")
		} else {
			actionCtx, cancel := context.WithTimeout(cleanupCtx, 5*time.Second)
			cleanupErr = m.actionManager.DeleteOwned(actionCtx, actionAttachment(metadata))
			cancel()
		}
	} else if m.actionManager != nil {
		actionCtx, cancel := context.WithTimeout(cleanupCtx, 5*time.Second)
		cleanupErr = m.actionManager.Delete(actionCtx, metadata.Config.Identity.SandboxUID)
		cancel()
	}
	if cleanupErr != nil {
		return cleanupErr
	}
	return m.runtime.DeleteSandbox(cleanupCtx, metadata.Config.Identity)
}

func (m *SandboxManager) handleRuntimeCreateFailure(ctx context.Context, input *fastletapi.EnsureSandboxInput, placeholder *SandboxMetadata, runtimeErr error) (*fastletapi.CreateSandboxResponse, error) {
	sandboxUID := input.Sandbox.Identity.SandboxUID
	m.cacheProtection.ProtectHotUntil(input.Sandbox.Desired.Image, m.clock.Now().Add(time.Hour))
	cleanupErr := m.cleanupFailedCreate(ctx, placeholder)
	m.mu.Lock()
	disposition := fastletapi.CreateDispositionRejectedBeforeSideEffects
	if cleanupErr == nil && m.sandboxes[sandboxUID] == placeholder {
		m.removeSandboxLocked(sandboxUID)
		delete(m.runtimeMessages, sandboxUID)
		delete(m.createDeletePending, sandboxUID)
	} else if m.sandboxes[sandboxUID] == placeholder {
		placeholder.Phase = sandboxStateCreateCleanupFailed
		disposition = fastletapi.CreateDispositionFailedNeedsCleanup
	}
	admission := m.admissionStatusLocked()
	m.mu.Unlock()
	// Deterministic node-vs-artifact mismatch, not a runtime fault: the
	// orchestrator moves to the next candidate and never re-queues this
	// node for the same image.
	code := fastletapi.ErrorRuntimeUnavailable
	retryable := true
	if errors.Is(runtimeErr, ErrNetworkUnavailable) {
		code = fastletapi.ErrorNetworkUnavailable
	} else if errors.Is(runtimeErr, ErrInfraUnavailable) {
		code = fastletapi.ErrorInfraUnavailable
	} else if errors.Is(runtimeErr, ErrIncompatibleArtifact) {
		code = fastletapi.ErrorProfileMismatch
		retryable = false
	} else if errors.Is(runtimeErr, ErrLocalArtifactUnavailable) {
		code = fastletapi.ErrorLocalArtifactUnavailable
		retryable = false
	}
	message := runtimeErr.Error()
	if cleanupErr != nil {
		message = fmt.Sprintf("%s; cleanup failed: %v", message, cleanupErr)
	}
	m.recordDiagnostic(sandboxUID, "error", "runtime", string(disposition), message)
	return createFailureWithDisposition(fastletErrorWithCause(code, message, retryable, errors.Join(runtimeErr, cleanupErr)), admission, disposition)
}

func (m *SandboxManager) commitRuntimeCreate(req *fastletapi.CreateSandboxRequest, input fastletapi.EnsureSandboxInput, placeholder, metadata *SandboxMetadata) (fastletapi.SandboxStatus, fastletapi.AdmissionStatus, bool, *fastletapi.FastletError) {
	metadata.Phase, metadata.Config = sandboxStateInfraPending, input.Sandbox
	metadata.ActionBindingStatuses = pendingActionBindingStatuses(req.ActionBindings)
	metadata.AcceptedGeneration = req.SpecGeneration
	if len(req.ActionBindings) == 0 {
		metadata.AppliedGeneration = req.SpecGeneration
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	sandboxUID := input.Sandbox.Identity.SandboxUID
	if m.sandboxes[sandboxUID] != placeholder {
		return fastletapi.SandboxStatus{}, m.admissionStatusLocked(), false, fastletError(fastletapi.ErrorConflict, "Sandbox changed while creation was in progress", true)
	}
	m.cacheProtection.Protect(input.Sandbox.Desired.Image, fastletcache.ProtectActive)
	// The runtime record inherits the reservation already charged for this UID.
	if placeholder.Phase == sandboxStateTerminating {
		metadata.Phase = sandboxStateTerminating
		m.sandboxes[sandboxUID] = metadata
		strictActions := m.requiresStrictActionHandling(metadata.Config.ActionsAPIVersion)
		delete(m.createDeletePending, sandboxUID)
		admission := m.admissionStatusLocked()
		if strictActions {
			go m.finishStrictCreateDelete(metadata)
		} else {
			go m.asyncDelete(context.Background(), sandboxUID, metadata)
		}
		return fastletapi.SandboxStatus{}, admission, false, fastletError(fastletapi.ErrorConflict, "Sandbox was deleted while creation was in progress", false)
	}
	m.sandboxes[sandboxUID] = metadata
	noAsyncDataPlane := !metadata.RecoveryRequired && m.infraManager == nil && m.routePublisher == nil
	if noAsyncDataPlane && len(req.ActionBindings) == 0 {
		metadata.Phase = sandboxStateRunning
		m.recordDiagnosticLocked(sandboxUID, "info", "fastlet", sandboxStateRunning, "runtime is ready; no asynchronous data-plane initialization is required")
	}
	status := m.sandboxStatusLocked(metadata)
	return status, m.admissionStatusLocked(), noAsyncDataPlane, nil
}

func (m *SandboxManager) finishStrictCreateDelete(metadata *SandboxMetadata) {
	if m.actionManager == nil {
		m.mu.Lock()
		if m.sandboxes[metadata.Config.Identity.SandboxUID] == metadata {
			metadata.Phase = sandboxStateTerminating
			m.recordDiagnosticLocked(metadata.Config.Identity.SandboxUID, "error", "action", "delete-pending", "strict Action Handler is unavailable; runtime cleanup remains blocked")
		}
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := m.actionManager.DeleteOwned(ctx, actionAttachment(metadata))
	cancel()
	if err != nil {
		m.mu.Lock()
		if m.sandboxes[metadata.Config.Identity.SandboxUID] == metadata {
			metadata.Phase = sandboxStateTerminating
			m.recordDiagnosticLocked(metadata.Config.Identity.SandboxUID, "error", "action", "delete-pending", err.Error())
		}
		m.mu.Unlock()
		return
	}
	m.mu.Lock()
	if m.sandboxes[metadata.Config.Identity.SandboxUID] != metadata {
		m.mu.Unlock()
		return
	}
	metadata.Phase = sandboxStateDeleting
	m.mu.Unlock()
	m.asyncDelete(context.Background(), metadata.Config.Identity.SandboxUID, metadata)
}

func (m *SandboxManager) recordRuntimeReadyAndDispatchHooks(ctx context.Context, metadata *SandboxMetadata, req *fastletapi.CreateSandboxRequest, dataPlaneReady bool) {
	if err := m.registerDesiredActions(ctx, metadata, req.SpecGeneration, req.ActionBindings); err != nil {
		m.recordDiagnostic(metadata.Config.Identity.SandboxUID, "error", "action", "binding-pending", err.Error())
	}
	m.recordActionHook(ctx, metadata, actionapi.LifecycleHookRuntimeReady, 1)
	if dataPlaneReady {
		m.recordActionHook(ctx, metadata, actionapi.LifecycleHookDataPlaneReady, 2)
		if len(req.ActionBindings) > 0 {
			m.promoteDataPlaneReadyActions(metadata)
		}
	}
}

func (m *SandboxManager) continueDataPlaneCreation(ctx context.Context, metadata *SandboxMetadata, started time.Time, dataPlaneReady bool) {
	m.mu.RLock()
	phase := metadata.Phase
	sandboxUID := metadata.Config.Identity.SandboxUID
	recoveryRequired := metadata.RecoveryRequired
	m.mu.RUnlock()
	if recoveryRequired {
		m.recordDiagnostic(sandboxUID, "info", "runtime", phase, "runtime verification is pending")
	} else if dataPlaneReady {
		observeDataPlaneReady(m.runtimeName, m.infraRevision, started, nil)
	} else if dataPlaneWorkPending(phase) {
		m.recordDiagnostic(sandboxUID, "info", "runtime", sandboxStateInfraPending, "runtime and private network are ready; Infra Component initialization continues asynchronously")
		m.startDataPlaneReconcile(ctx, metadata, started)
	} else {
		m.recordDiagnostic(sandboxUID, "info", "action", sandboxStateActionPending, "runtime and private network are ready; Sandbox Actions are pending")
	}
}

func pendingActionBindingStatuses(bindings []fastletapi.ActionBindingInput) []fastletapi.ActionBindingStatus {
	statuses := make([]fastletapi.ActionBindingStatus, 0, len(bindings))
	for _, binding := range bindings {
		statuses = append(statuses, fastletapi.ActionBindingStatus{Handler: binding.Handler, State: "Pending"})
	}
	return statuses
}

// finishCreate implements the caller-selected completion boundary entirely on
// Fastlet-local state. The public FastPath normalizes its unspecified enum to
// READY. The internal zero value keeps Controller recovery calls non-blocking.
func (m *SandboxManager) finishCreate(ctx context.Context, req *fastletapi.CreateSandboxRequest, response *fastletapi.CreateSandboxResponse) (*fastletapi.CreateSandboxResponse, error) {
	if len(req.ActionBindings) == 0 {
		m.mu.Lock()
		if metadata := m.sandboxes[req.Identity.SandboxUID]; metadata != nil {
			metadata.AppliedGeneration = req.SpecGeneration
			status := m.sandboxStatusLocked(metadata)
			response.Sandbox = &status
		}
		m.mu.Unlock()
	}
	if req.Completion != fastletapi.CreateCompletionReady {
		return response, nil
	}
	readyContext, finishWait := m.startReadyWait(ctx)
	ready, err := m.waitUntilSandboxReady(readyContext, req.Identity, req.SpecGeneration)
	finishWait(err)
	if ready != nil {
		response.Sandbox = ready
	}
	if err != nil {
		failure := &fastletapi.FastletError{}
		if errors.As(err, &failure) {
			response.Error = failure
		}
		return response, err
	}
	return response, nil
}

// retryFailedCreateCleanup resumes only cleanup that belongs to a failed
// Create attempt. A user-requested delete uses the distinct delete-failed
// phase and can never be resurrected by a delayed Create retry.
func (m *SandboxManager) retryFailedCreateCleanup(ctx context.Context, req *fastletapi.CreateSandboxRequest, input *fastletapi.EnsureSandboxInput, existing *SandboxMetadata) (*fastletapi.CreateSandboxResponse, error) {
	requested := &input.Sandbox
	sandboxUID := requested.Identity.SandboxUID
	m.mu.Lock()
	if m.sandboxes[sandboxUID] != existing || existing.Phase != sandboxStateCreateCleanupFailed {
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		return createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox changed before failed Create cleanup retry", true), admission)
	}
	if failure := validateIdentityFence(m.fastletPodUID, existing, requested.Identity); failure != nil {
		response, err := createFailure(failure, m.admissionStatusLocked())
		m.mu.Unlock()
		return response, err
	}
	if !sameSandboxClaim(existing, requested) {
		response, err := createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox UID is already bound to a different claim/profile", false), m.admissionStatusLocked())
		m.mu.Unlock()
		return response, err
	}
	existing.Phase = sandboxStateCreateCleanup
	m.mu.Unlock()

	cleanupErr := m.cleanupFailedCreate(ctx, existing)
	m.mu.Lock()
	if m.sandboxes[sandboxUID] != existing || existing.Phase != sandboxStateCreateCleanup {
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		return createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox changed while failed Create cleanup was retried", true), admission)
	}
	if cleanupErr != nil {
		existing.Phase = sandboxStateCreateCleanupFailed
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		message := fmt.Sprintf("retry failed Create cleanup: %v", cleanupErr)
		m.recordDiagnostic(sandboxUID, "error", "runtime", string(fastletapi.CreateDispositionFailedNeedsCleanup), message)
		return createFailureWithDisposition(fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, message, true, cleanupErr), admission, fastletapi.CreateDispositionFailedNeedsCleanup)
	}
	m.removeSandboxLocked(sandboxUID)
	delete(m.runtimeMessages, sandboxUID)
	delete(m.createDeletePending, sandboxUID)
	admission := m.admissionStatusLocked()
	m.mu.Unlock()
	// cleanupFailedCreate ignores RPC cancellation, so stop before starting a new Create on a canceled request.
	if err := ctx.Err(); err != nil {
		return createFailureWithDisposition(
			fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, err.Error(), true, err),
			admission,
			fastletapi.CreateDispositionRejectedBeforeSideEffects,
		)
	}
	m.recordDiagnostic(sandboxUID, "info", "runtime", "cleanup-recovered", "failed Create cleanup converged; retrying the same runtime identity")
	return m.CreateSandbox(ctx, req)
}

func (m *SandboxManager) InspectSandbox(req *fastletapi.InspectSandboxRequest) (*fastletapi.InspectSandboxResponse, error) {
	return m.InspectSandboxContext(context.Background(), req)
}

// InspectSandboxContext is InspectSandbox on a request context; the runtime
// probe keeps its trace but not its cancellation.
func (m *SandboxManager) InspectSandboxContext(ctx context.Context, req *fastletapi.InspectSandboxRequest) (*fastletapi.InspectSandboxResponse, error) {
	if failure := m.validateIdentityTarget(reqIdentity(req)); failure != nil {
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	m.mu.RLock()
	if m.recovering || !m.runtimeReady {
		m.mu.RUnlock()
		failure := fastletError(fastletapi.ErrorRuntimeUnavailable, "runtime inventory recovery is incomplete", true)
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	metadata := m.sandboxes[req.Identity.SandboxUID]
	if metadata == nil {
		m.mu.RUnlock()
		failure := fastletError(fastletapi.ErrorNotFound, "Sandbox is not managed by this Fastlet", false)
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	if failure := validateIdentityFence(m.fastletPodUID, metadata, req.Identity); failure != nil {
		m.mu.RUnlock()
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	actionManager := m.actionManager
	m.mu.RUnlock()
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	m.refreshRuntimeRecovery(probeCtx, req.Identity, false)
	cancel()
	m.mu.RLock()
	if m.sandboxes[req.Identity.SandboxUID] != metadata {
		m.mu.RUnlock()
		failure := fastletError(fastletapi.ErrorConflict, "Sandbox changed while inspecting runtime", true)
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	status := m.sandboxStatusLocked(metadata)
	m.mu.RUnlock()

	// The Action Manager owns the freshest Handler observation. In particular,
	// its local probe can invalidate a Binding immediately when a Handler is
	// unavailable or its instance ID changes, before the Controller has had time
	// to project that transition back into SandboxMetadata and CRD status.
	if actionManager != nil {
		if bindings, generation := actionManager.Statuses(req.Identity.SandboxUID); bindings != nil {
			status.ActionBindings = bindings
			status.AppliedGeneration = generation
		}
	}
	return &fastletapi.InspectSandboxResponse{Sandbox: &status}, nil
}

func (m *SandboxManager) DeleteSandbox(req *fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
	return m.DeleteSandboxContext(context.Background(), req)
}

// DeleteSandboxContext retires strict Action owners before runtime teardown.
// Legacy Handler cleanup remains bounded and best-effort.
func (m *SandboxManager) DeleteSandboxContext(ctx context.Context, req *fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
	if req != nil {
		ctx = observability.WithIdentity(ctx, runtimeIdentity(req.Identity))
	}
	if failure := m.validateIdentityTarget(deleteIdentity(req)); failure != nil {
		admission, _, _ := m.State()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, failure
	}
	m.mu.Lock()
	if m.recovering || !m.runtimeReady {
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorRuntimeUnavailable, "runtime inventory recovery is incomplete", true)
		return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, failure
	}
	metadata := m.sandboxes[req.Identity.SandboxUID]
	wasCreating := false
	strictActions := m.requiresStrictActionHandling("")
	if metadata != nil {
		strictActions = m.requiresStrictActionHandling(metadata.Config.ActionsAPIVersion)
	}
	ownerMetadata := metadata
	if metadata == nil && strictActions {
		ownerMetadata = absentDeleteOwner(req.Identity, m.actionManager.APIVersion())
	}
	if metadata != nil {
		if failure := validateIdentityFence(m.fastletPodUID, metadata, req.Identity); failure != nil {
			admission := m.admissionStatusLocked()
			m.mu.Unlock()
			return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, failure
		}
		if strictActions && m.actionManager == nil {
			admission := m.admissionStatusLocked()
			m.mu.Unlock()
			failure := fastletError(fastletapi.ErrorActionUnavailable, "strict Action Handler is unavailable; runtime cleanup is blocked", true)
			return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, failure
		}
		if metadata.Phase == sandboxStateDeleting || metadata.Phase == sandboxStateTerminating && !strictActions {
			admission := m.admissionStatusLocked()
			m.mu.Unlock()
			return &fastletapi.DeleteSandboxResponse{Admission: admission}, nil
		}
		if metadata.Phase == sandboxStateTerminating {
			wasCreating = m.createDeletePending[req.Identity.SandboxUID]
		} else {
			wasCreating = metadata.Phase == sandboxStateCreating || metadata.Phase == sandboxStateImagePending
			m.cancelImageBootWorkerLocked(metadata)
			m.cancelDataPlaneReconcileLocked(metadata)
			m.setCommitmentPhaseLocked(metadata, sandboxStateTerminating)
			if strictActions && wasCreating {
				m.createDeletePending[req.Identity.SandboxUID] = true
			}
		}
	}
	m.recordTombstoneLocked(req.Identity)
	m.recordDiagnosticLocked(req.Identity.SandboxUID, "info", "admission", sandboxStateTerminating, "declarative deletion accepted; new Binding and Hook work is fenced")
	m.signalReadinessChangedLocked()
	m.mu.Unlock()
	if failure := m.retireActionsForDelete(ctx, req.Identity.SandboxUID, metadata, ownerMetadata, strictActions); failure != nil {
		admission, _, _ := m.State()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, failure
	}
	if req.ReleasePaused {
		if resp, handled, err := m.tryReleasePausedSync(ctx, req.Identity.SandboxUID, metadata, strictActions, wasCreating); handled {
			return resp, err
		}
	}
	m.dispatchDeleteAfterRetirement(ctx, req.Identity.SandboxUID, metadata, strictActions, wasCreating)
	admission, _, _ := m.State()
	return &fastletapi.DeleteSandboxResponse{Admission: admission}, nil
}

// retireActionsForDelete retires strict Action owners before runtime teardown;
// the legacy path reports failures without blocking cleanup.
func (m *SandboxManager) retireActionsForDelete(ctx context.Context, sandboxUID string, metadata, ownerMetadata *SandboxMetadata, strictActions bool) *fastletapi.FastletError {
	if strictActions {
		actionCtx, actionSpan := observability.Start(ctx, "fastlet.delete.action_retire", attribute.Bool("fast_sandbox.strict_actions", true))
		deleteCtx, cancel := context.WithTimeout(actionCtx, 5*time.Second)
		err := m.actionManager.DeleteOwned(deleteCtx, actionAttachment(ownerMetadata))
		cancel()
		observability.End(actionSpan, err)
		if err != nil {
			m.recordDiagnostic(sandboxUID, "error", "action", "delete-pending", err.Error())
			return fastletErrorWithCause(fastletapi.ErrorActionUnavailable, fmt.Sprintf("strict REMOVE_BINDING remains pending: %v", err), true, err)
		}
		return nil
	}
	if metadata == nil || m.actionManager == nil {
		return nil
	}
	actionCtx, actionSpan := observability.Start(ctx, "fastlet.delete.action_retire", attribute.Bool("fast_sandbox.strict_actions", false))
	deleteCtx, cancel := context.WithTimeout(actionCtx, 5*time.Second)
	err := m.actionManager.Delete(deleteCtx, sandboxUID)
	cancel()
	observability.End(actionSpan, err)
	if err != nil {
		klog.ErrorS(err, "best-effort REMOVE_BINDING before teardown failed", "sandboxUID", sandboxUID)
		m.recordDiagnostic(sandboxUID, "error", "action", "delete-best-effort-failed", fmt.Sprintf("best-effort delete of Sandbox Action Bindings failed: %v", err))
	}
	return nil
}

// absentDeleteOwner uses the same initial route generation as fresh Create.
func absentDeleteOwner(identity fastletapi.SandboxIdentity, apiVersion string) *SandboxMetadata {
	if identity.RouteGeneration <= 0 {
		identity.RouteGeneration = 1
	}
	return &SandboxMetadata{Config: fastletapi.RuntimeSandboxConfig{
		Identity: identity, ActionsAPIVersion: apiVersion,
	}}
}

// dispatchDeleteAfterRetirement transfers cleanup from Create to the deletion
// worker only after the caller has established the required owner fence.
func (m *SandboxManager) dispatchDeleteAfterRetirement(ctx context.Context, sandboxUID string, metadata *SandboxMetadata, strictActions, wasCreating bool) {
	if metadata != nil && !wasCreating {
		m.mu.Lock()
		terminalCleanupInFlight := m.terminalFailureWorkers[sandboxUID] == metadata
		if m.sandboxes[sandboxUID] == metadata {
			delete(m.createDeletePending, sandboxUID)
			if strictActions {
				metadata.Phase = sandboxStateDeleting
			}
		}
		m.mu.Unlock()
		if !terminalCleanupInFlight {
			go m.asyncDelete(ctx, sandboxUID, metadata)
		}
	} else if metadata != nil && strictActions && wasCreating {
		// A canceled image worker can finish its one cleanup attempt while
		// REMOVE_BINDING is still in flight. If it observed the owner as current,
		// queue cleanup again after this caller has received the retirement ACK.
		m.mu.Lock()
		startCleanup := m.sandboxes[sandboxUID] == metadata && !m.createDeletePending[sandboxUID]
		if startCleanup {
			metadata.Phase = sandboxStateDeleting
		}
		m.mu.Unlock()
		if startCleanup {
			go m.asyncDelete(ctx, sandboxUID, metadata)
		}
	}
}

// Recover imports the runtime inventory before admission opens. Rebuilding the
// inventory after admission opens could discard reservations with runtime work in flight.
func (m *SandboxManager) Recover(ctx context.Context) error { //nolint:gocognit,gocyclo // ordered startup recovery sequence; refactor tracked separately
	m.startupRecoveryMu.Lock()
	defer m.startupRecoveryMu.Unlock()
	if m.RuntimeReady() {
		return errors.New("startup recovery cannot run after the runtime is ready")
	}

	logger := klog.FromContext(ctx)
	report := m.probeRuntime(ctx)
	if !report.Ready() {
		err := fmt.Errorf("runtime capability is not ready: %s: %s", report.Reason, report.Message)
		logger.Error(err, "sandbox recovery blocked: runtime probe not ready",
			"runtime", m.runtimeName, "profileHash", m.runtimeProfileHash,
			"state", report.State, "reason", report.Reason)
		return err
	}

	var recoveredPublishes []RecoveredPublishingTask
	publishRecoverer := m.caps.SnapshotPublishRecovery
	if publishRecoverer != nil {
		// Reconcile durable .publish-task.json records before runtime.Recover
		// runs orphan staging cleanup or cache trimming so live Publishing pins
		// survive same-Pod restarts (FSEP-0007) and every intentionally paused
		// checkpoint VM has its owner task reconstructed before admission opens.
		tasks, recErr := publishRecoverer.RecoverPublishingTasks(ctx)
		if recErr != nil {
			logger.Error(recErr, "sandbox recovery blocked: publishing task recovery failed",
				"runtime", m.runtimeName, "profileHash", m.runtimeProfileHash)
			return recErr
		}
		recoveredPublishes = tasks
	}

	retireOwner := func(retireCtx context.Context, sb *runtimecontract.Sandbox) error {
		if sb == nil {
			return errors.New("runtime recovery cannot retire an owner without sandbox state")
		}
		if !m.requiresStrictActionHandling(sb.Config.ActionsAPIVersion) {
			return nil
		}
		if m.actionManager == nil {
			return errors.New("strict Action Handler is unavailable; runtime recovery is blocked")
		}
		record := recordFromRuntimeSandbox(sb)
		runtimecontract.NormalizeLegacyIdentity(&record.Config.Identity)
		// Identity-only recovery anchors (such as containerd owner anchors) do
		// not persist Desired/ActionsAPIVersion; fall back to the Fastlet's
		// configured Actions API version so strict DeleteOwned validates it.
		if record.Config.ActionsAPIVersion == "" {
			record.Config.ActionsAPIVersion = m.actionManager.APIVersion()
		}
		return m.actionManager.DeleteOwned(retireCtx, actionAttachment(record))
	}
	managed, err := m.runtime.Recover(ctx, retireOwner)
	if err != nil {
		logger.Error(err, "sandbox recovery blocked: runtime recovery failed",
			"runtime", m.runtimeName, "profileHash", m.runtimeProfileHash)
		return err
	}

	recovered, recoveredMessages, err := m.projectRecoveredSandboxes(managed)
	if err != nil {
		return err
	}
	m.reconcileRecoveredMemoryReclaim(ctx, recovered)
	pendingInfra, err := m.recoverProxyRoutes(ctx, recovered)
	if err != nil {
		return err
	}
	activeImages := make([]string, 0, len(recovered))
	for _, metadata := range recovered {
		if metadata.Phase != sandboxStateRuntimeFailed {
			activeImages = append(activeImages, metadata.Config.Desired.Image)
		}
	}
	m.cacheProtection.Replace(fastletcache.ProtectActive, activeImages)
	commitments := m.rebuildResourceCommitments(recovered)
	m.mu.Lock()
	m.sandboxes = recovered
	m.resourceCommitments = commitments
	for sandboxUID, message := range recoveredMessages {
		m.runtimeMessages[sandboxUID] = message
	}
	resumeTasks := m.installRecoveredPublishingTasksLocked(recoveredPublishes, publishRecoverer != nil)
	m.recovering = false
	m.runtimeReady = true
	m.routeReady = m.routePublisher == nil || !pendingInfra
	m.mu.Unlock()
	if publishRecoverer != nil {
		for _, resume := range resumeTasks {
			go m.runRecoveredPublishWorker(publishRecoverer, resume)
		}
	}
	for _, metadata := range recovered {
		if metadata.Phase == sandboxStateRuntimeExited && m.caps.TerminalFailure != nil {
			m.preserveExitedRuntime(ctx, metadata.Config.Identity.SandboxUID, metadata.Config.Identity, confirmedExitMessage(metadata.RuntimeMessage))
			continue
		}
		if metadata.Phase == sandboxStateRuntimeFailed || metadata.Phase == sandboxStateRuntimeExited || metadata.Phase == sandboxStateRuntimeUnavailable || metadata.RecoveryRequired {
			continue
		}
		m.recordActionHook(ctx, metadata, actionapi.LifecycleHookRuntimeReady, 1)
		if m.infraManager == nil {
			m.recordActionHook(ctx, metadata, actionapi.LifecycleHookDataPlaneReady, 2)
		}
	}
	logger.Info("sandbox startup recovery completed",
		"runtime", m.runtimeName, "profileHash", m.runtimeProfileHash,
		"capabilities", m.Capabilities(), "sandboxes", len(recovered),
		"recoveredPublishes", len(recoveredPublishes))
	return nil
}

func (m *SandboxManager) projectRecoveredSandboxes(managed []*runtimecontract.Sandbox) (map[string]*SandboxMetadata, map[string]string, error) {
	recovered := make(map[string]*SandboxMetadata, len(managed))
	recoveredMessages := make(map[string]string)
	activeRecovered := 0
	for _, sb := range managed {
		metadata := recordFromRuntimeSandbox(sb)
		if metadata == nil || metadata.Config.Identity.SandboxUID == "" {
			continue
		}
		identity := &metadata.Config.Identity
		if m.fastletPodUID != "" && identity.FastletPodUID != "" && identity.FastletPodUID != m.fastletPodUID {
			continue
		}
		runtimecontract.NormalizeLegacyIdentity(identity)
		terminalFailure := sb.Observation.State == runtimecontract.ObservationTerminalFailed
		exitedConfirmed := sb.Observation.State == runtimecontract.ObservationExitedConfirmed
		if m.infraManager != nil && !terminalFailure && !exitedConfirmed {
			if metadata.Config.Desired.InfraRevision != m.infraRevision {
				return nil, nil, fmt.Errorf("recovered Sandbox %s Infra revision does not match Fastlet", identity.SandboxUID)
			}
		}
		metadata.Phase = m.recoveredPhase(sb, metadata.RecoveryRequired)
		if metadata.RuntimeMessage != "" {
			recoveredMessages[identity.SandboxUID] = metadata.RuntimeMessage
		}
		metadata.Recovered = true
		recovered[identity.SandboxUID] = metadata
		if metadata.Phase != sandboxStateRuntimeFailed {
			activeRecovered++
		}
	}
	if activeRecovered > m.capacity {
		return nil, nil, fmt.Errorf("recovered %d active Sandboxes exceeds Fastlet capacity %d", activeRecovered, m.capacity)
	}
	return recovered, recoveredMessages, nil
}

func (m *SandboxManager) recoveredPhase(sb *runtimecontract.Sandbox, recoveryRequired bool) string {
	switch {
	case sb.Observation.State == runtimecontract.ObservationTerminalFailed:
		return sandboxStateRuntimeFailed
	case sb.Observation.State == runtimecontract.ObservationExitedConfirmed:
		return sandboxStateRuntimeExited
	case recoveryRequired:
		return sandboxStateInfraPending
	case !sb.Observation.VerifiedRunning():
		return sandboxStateRuntimeUnavailable
	case m.infraManager != nil:
		return sandboxStateInfraPending
	case m.actionManager != nil && m.actionManager.Required():
		return sandboxStateActionPending
	default:
		return sandboxStateRunning
	}
}

type recoveredPublishResume struct {
	task      *snapshotTask
	workerCtx context.Context
	cancel    context.CancelCauseFunc
	timer     *time.Timer
}

func (m *SandboxManager) installRecoveredPublishingTasksLocked(recovered []RecoveredPublishingTask, launchWorkers bool) []recoveredPublishResume {
	var resumeTasks []recoveredPublishResume
	for _, rec := range recovered {
		if rec.Identity.SnapshotUID == "" || rec.SnapshotID == "" {
			continue
		}
		if _, exists := m.snapshots[rec.Identity.SnapshotUID]; exists {
			continue
		}
		resCopy := rec.Result
		task := &snapshotTask{
			mode:            fastletapi.NormalizeSnapshotMode(rec.Mode),
			identity:        rec.Identity,
			kind:            rec.Kind,
			templateName:    rec.TemplateName,
			snapshotID:      rec.SnapshotID,
			result:          &resCopy,
			localConsumable: rec.LocalConsumable,
			startedAt:       m.clock.Now(),
			consumableCh:    make(chan struct{}),
		}
		switch {
		case rec.FailedMessage != "":
			task.phase = fastletapi.SnapshotPhaseFailed
			task.reason = rec.FailedReason
			task.message = rec.FailedMessage
			task.localConsumable = false
			task.completedAt = m.clock.Now()
		case rec.AlreadyPublished:
			task.phase = fastletapi.SnapshotPhaseSucceeded
			task.message = "artifact published before Fastlet restart; retaining local pins until acknowledged"
			task.completedAt = m.clock.Now()
		default:
			// Wire cancelUpload under m.mu before runtimeReady=true so a
			// DeleteSnapshot(CancelPublishing=true) arriving right after startup
			// can never observe a nil cancel hook.
			workerCtx, cancel := context.WithCancelCause(context.Background())
			var timer *time.Timer
			if task.kind != fastletapi.SnapshotKindCheckpoint && snapshotWorkerTimeout > 0 {
				timer = time.AfterFunc(snapshotWorkerTimeout, func() {
					m.mu.Lock()
					task.timedOut = true
					m.mu.Unlock()
					cancel(context.DeadlineExceeded)
				})
			}
			task.phase = fastletapi.SnapshotPhasePublishing
			task.message = "reconstructed after Fastlet restart; resuming upload to artifact store"
			task.cancelUpload = cancel
			task.timeoutTimer = timer
			if launchWorkers {
				task.workerDone = make(chan struct{})
			}
			resumeTasks = append(resumeTasks, recoveredPublishResume{
				task:      task,
				workerCtx: workerCtx,
				cancel:    cancel,
				timer:     timer,
			})
		}
		task.markConsumable()
		m.snapshots[rec.Identity.SnapshotUID] = task
	}
	return resumeTasks
}

func (m *SandboxManager) runtimeResourceAvailable() bool {
	return m.caps.ResourceAdmission == nil || m.caps.ResourceAdmission.RuntimeResourceAvailable()
}

func (m *SandboxManager) SetDraining(req *fastletapi.SetDrainingRequest) (*fastletapi.SetDrainingResponse, error) {
	var retryLaunches []pendingReaperLaunch
	resp, err := func() (*fastletapi.SetDrainingResponse, error) {
		m.drainNotifyMu.Lock()
		defer m.drainNotifyMu.Unlock()
		resp, err := func() (*fastletapi.SetDrainingResponse, error) {
			m.mu.Lock()
			defer m.mu.Unlock()
			if req == nil {
				failure := fastletError(fastletapi.ErrorConflict, "drain request is required", false)
				return &fastletapi.SetDrainingResponse{Error: failure}, failure
			}
			if req.FastletPodUID != "" && m.fastletPodUID != "" && req.FastletPodUID != m.fastletPodUID {
				failure := fastletError(fastletapi.ErrorStaleAssignment, "drain request targets a different Fastlet Pod UID", false)
				return &fastletapi.SetDrainingResponse{Error: failure}, failure
			}
			if m.draining && m.drainID != "" && req.DrainID != "" && m.drainID != req.DrainID {
				failure := fastletError(fastletapi.ErrorConflict, "another drain attempt is already active", true)
				return &fastletapi.SetDrainingResponse{Error: failure}, failure
			}
			if !req.Draining && m.draining && m.drainID != "" && req.DrainID != m.drainID {
				failure := fastletError(fastletapi.ErrorConflict, "drain cancellation does not match the active attempt", true)
				return &fastletapi.SetDrainingResponse{Error: failure}, failure
			}
			m.draining = req.Draining
			m.drainReason = req.Reason
			if req.Draining {
				if req.DrainID != "" {
					m.drainID = req.DrainID
				}
				retryLaunches = m.retryFailedReapersLocked()
			} else {
				m.drainID = ""
			}
			admission := m.admissionStatusLocked()
			return &fastletapi.SetDrainingResponse{
				Draining: req.Draining, DrainID: req.DrainID, FastletPodUID: m.fastletPodUID,
				Admission: &admission, ActivePublishingTasks: m.activePublishingTasksLocked(),
				ActiveReapingTasks: len(m.reaping),
				Recovering:         m.recovering, RuntimeReady: m.runtimeReady,
			}, nil
		}()
		if err == nil && req != nil {
			m.notifySnapshotPublishDraining(req.Draining)
		}
		return resp, err
	}()
	if len(retryLaunches) > 0 {
		m.launchBackgroundReapers(retryLaunches)
	}
	return resp, err
}

func (m *SandboxManager) notifySnapshotPublishDraining(draining bool) {
	if ctrl, ok := m.caps.SnapshotPublishRecovery.(runtimecontract.SnapshotPublishDrainController); ok {
		ctrl.SetPublishingDraining(draining)
		return
	}
	if ctrl, ok := m.caps.SnapshotPins.(runtimecontract.SnapshotPublishDrainController); ok {
		ctrl.SetPublishingDraining(draining)
	}
}

func (m *SandboxManager) Ready() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return !m.recovering && m.runtimeReady && m.routeReady && !m.draining && (m.actionManager == nil || m.actionManager.Ready())
}

func (m *SandboxManager) RuntimeReady() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return !m.recovering && m.runtimeReady
}

func (m *SandboxManager) State() (fastletapi.AdmissionStatus, bool, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.admissionStatusLocked(), m.recovering, m.draining
}

func (m *SandboxManager) createExistingLocked(existing *SandboxMetadata, requested *fastletapi.RuntimeSandboxConfig) (*fastletapi.CreateSandboxResponse, error) {
	if failure := validateIdentityFence(m.fastletPodUID, existing, requested.Identity); failure != nil {
		return createFailure(failure, m.admissionStatusLocked())
	}
	if !sameSandboxClaim(existing, requested) {
		return createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox UID is already bound to a different claim/profile", false), m.admissionStatusLocked())
	}
	status := m.sandboxStatusLocked(existing)
	if existing.Phase == sandboxStateCreating || existing.Phase == sandboxStateImagePending {
		failure := fastletError(fastletapi.ErrorInProgress, "Sandbox creation is already in progress", true)
		return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionInProgress, Sandbox: &status, Admission: m.admissionStatusLocked(), Error: failure}, failure
	}
	if existing.Phase == sandboxStateTerminating || existing.Phase == sandboxStateDeleting {
		return createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox deletion is already in progress", true), m.admissionStatusLocked())
	}
	switch existing.Phase {
	case sandboxStateInfraPending, sandboxStateInitializingInfra, sandboxStateInfraUnavailable, sandboxStateRoutePending, sandboxStatePublishingRoute, sandboxStateRouteUnavailable, sandboxStateActionPending, sandboxStateActionUnavailable:
		return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionExisting, Sandbox: &status, Admission: m.admissionStatusLocked()}, nil
	case sandboxStateRuntimeFailureCleanup, sandboxStateRuntimeFailed, sandboxStateRuntimeExited:
		return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionExisting, Sandbox: &status, Admission: m.admissionStatusLocked()}, nil
	}
	if existing.Phase != sandboxStateRunning {
		return createFailure(fastletError(fastletapi.ErrorRuntimeUnavailable, fmt.Sprintf("managed Sandbox runtime is %s, not running", existing.Phase), true), m.admissionStatusLocked())
	}
	return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionExisting, Sandbox: &status, Admission: m.admissionStatusLocked()}, nil
}

func (m *SandboxManager) validateIdentityTarget(identity *fastletapi.SandboxIdentity) *fastletapi.FastletError {
	if identity == nil || identity.SandboxUID == "" || identity.InstanceGeneration <= 0 || identity.RuntimeInstanceID == "" || identity.AssignmentAttempt <= 0 {
		return fastletError(fastletapi.ErrorConflict, "sandboxUid, runtimeInstanceId, positive instanceGeneration, and positive assignmentAttempt are required", false)
	}
	if m.fastletPodUID != "" && identity.FastletPodUID != m.fastletPodUID {
		return fastletError(fastletapi.ErrorStaleAssignment, "request targets a different Fastlet Pod UID", false)
	}
	return nil
}

func reqIdentity(req *fastletapi.InspectSandboxRequest) *fastletapi.SandboxIdentity {
	if req == nil {
		return nil
	}
	return &req.Identity
}

func deleteIdentity(req *fastletapi.DeleteSandboxRequest) *fastletapi.SandboxIdentity {
	if req == nil {
		return nil
	}
	return &req.Identity
}

func validateIdentityFence(expectedPodUID string, existing *SandboxMetadata, requested fastletapi.SandboxIdentity) *fastletapi.FastletError {
	if expectedPodUID != "" && requested.FastletPodUID != expectedPodUID {
		return fastletError(fastletapi.ErrorStaleAssignment, "request targets a different Fastlet Pod UID", false)
	}
	existingIdentity := existing.Config.Identity
	if requested.InstanceGeneration < existingIdentity.InstanceGeneration ||
		(requested.InstanceGeneration == existingIdentity.InstanceGeneration && requested.AssignmentAttempt < existingIdentity.AssignmentAttempt) {
		return fastletError(fastletapi.ErrorStaleGeneration, "request generation/assignment attempt is older than the managed Sandbox", false)
	}
	if requested.InstanceGeneration > existingIdentity.InstanceGeneration || requested.AssignmentAttempt > existingIdentity.AssignmentAttempt {
		return fastletError(fastletapi.ErrorConflict, "newer generation/assignment requires the old runtime to be deleted first", true)
	}
	if requested.RuntimeInstanceID != existingIdentity.RuntimeInstanceID {
		return fastletError(fastletapi.ErrorConflict, "runtimeInstanceId conflicts with the managed Sandbox", false)
	}
	requestedRouteGeneration := requested.RouteGeneration
	if requestedRouteGeneration <= 0 {
		requestedRouteGeneration = existingIdentity.RouteGeneration
	}
	if requestedRouteGeneration < existingIdentity.RouteGeneration {
		return fastletError(fastletapi.ErrorStaleGeneration, "request route generation is older than the managed Sandbox", false)
	}
	if requestedRouteGeneration > existingIdentity.RouteGeneration {
		return fastletError(fastletapi.ErrorConflict, "newer route generation requires the old runtime to be deleted first", true)
	}
	return nil
}

func sameSandboxClaim(existing *SandboxMetadata, requested *fastletapi.RuntimeSandboxConfig) bool {
	return existing.Config.Identity.Namespace == requested.Identity.Namespace && existing.Config.Identity.Name == requested.Identity.Name &&
		effectiveSandboxActionAPIVersion(existing.Config.ActionsAPIVersion) == effectiveSandboxActionAPIVersion(requested.ActionsAPIVersion) &&
		existing.Config.Desired.RuntimeProfileHash == requested.Desired.RuntimeProfileHash && existing.Config.Desired.ResourceProfileHash == requested.Desired.ResourceProfileHash &&
		existing.Config.Desired.InfraRevision == requested.Desired.InfraRevision && existing.Config.Limits == requested.Limits
}

func identityAtOrBefore(generation, attempt int64, highWater fastletapi.SandboxIdentity) bool {
	return generation < highWater.InstanceGeneration ||
		(generation == highWater.InstanceGeneration && attempt <= highWater.AssignmentAttempt)
}

func (m *SandboxManager) recordTombstoneLocked(identity fastletapi.SandboxIdentity) {
	current, found := m.tombstones[identity.SandboxUID]
	if !found || current.InstanceGeneration < identity.InstanceGeneration ||
		(current.InstanceGeneration == identity.InstanceGeneration && current.AssignmentAttempt < identity.AssignmentAttempt) {
		m.tombstones[identity.SandboxUID] = identity
	}
}

func (m *SandboxManager) validateCreateRequest(req *fastletapi.CreateSandboxRequest) *fastletapi.FastletError {
	if req == nil || req.SpecGeneration <= 0 || req.Identity.SandboxUID == "" || req.Identity.Namespace == "" || req.Identity.Name == "" || req.Identity.InstanceGeneration <= 0 || req.Identity.RuntimeInstanceID == "" || req.Identity.AssignmentAttempt <= 0 {
		return fastletError(fastletapi.ErrorConflict, "sandboxUid, namespace, name, runtimeInstanceId, positive specGeneration, instanceGeneration, and assignmentAttempt are required", false)
	}
	if m.fastletPodUID != "" && req.Identity.FastletPodUID != m.fastletPodUID {
		return fastletError(fastletapi.ErrorStaleAssignment, "request targets a different Fastlet Pod UID", false)
	}
	return nil
}

func (m *SandboxManager) admissionStatusLocked() fastletapi.AdmissionStatus {
	status := fastletapi.AdmissionStatus{Capacity: m.capacity}
	for _, metadata := range m.sandboxes {
		switch metadata.Phase {
		case sandboxStateCreating, sandboxStateImagePending, sandboxStateInfraPending, sandboxStateInitializingInfra, sandboxStateInfraUnavailable, sandboxStateRoutePending, sandboxStatePublishingRoute, sandboxStateRouteUnavailable, sandboxStateActionPending, sandboxStateActionUnavailable:
			status.Creating++
		case sandboxStateTerminating, sandboxStateDeleting, sandboxStateDeleteFailed, sandboxStateCreateCleanup, sandboxStateCreateCleanupFailed, sandboxStateRuntimeFailureCleanup:
			status.Deleting++
		case sandboxStateCreateFailed, sandboxStateRuntimeFailed:
			// Terminal create failure: projected for the Controller but it
			// occupies no admission capacity.
		default:
			status.Running++
		}
	}
	status.Used = status.Creating + status.Running + status.Deleting
	if m.resourceAdmission != nil {
		state, reason := m.resourceAdmissionStateLocked()
		committed, valid := m.resourceCommitments.read()
		if !valid {
			state, reason = fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonUnsupportedProtocol
		}
		committedCPU, committedMemory := committed.CPU.String(), committed.Memory.String()
		if status.Used != m.resourceLastUsed || committedCPU != m.resourceLastCommittedCPU || committedMemory != m.resourceLastCommittedMemory || state != m.resourceLastState || reason != m.resourceLastReason {
			m.resourceRevision++
			m.resourceLastUsed = status.Used
			m.resourceLastCommittedCPU = committedCPU
			m.resourceLastCommittedMemory = committedMemory
			m.resourceLastState = state
			m.resourceLastReason = reason
		}
		status.Resources = &fastletapi.ResourceAdmissionStatus{
			Version: "v2", Epoch: m.resourceEpoch, Revision: m.resourceRevision,
			Capacity: fastletapi.SandboxResourceVector{
				CPU: m.resourceAdmission.Capacity.CPU.String(), Memory: m.resourceAdmission.Capacity.Memory.String(),
			},
			Committed: fastletapi.SandboxResourceVector{CPU: committedCPU, Memory: committedMemory},
			State:     state, Reason: reason,
		}
	}
	recordAdmissionStatus(status)
	return status
}

func (m *SandboxManager) resourceAdmissionStateLocked() (fastletapi.AdmissionState, fastletapi.AdmissionReason) {
	if m.recovering {
		return fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonRecoveryIncomplete
	}
	return m.resourceState, m.resourceReason
}

func (m *SandboxManager) resourceCapacityFailureLocked(requests apiv1alpha2.SandboxComputeResources) *fastletapi.FastletError {
	if m.resourceAdmission == nil {
		return nil
	}
	if m.staticResourceAdmission {
		committed, valid := m.resourceCommitments.read()
		if !valid {
			return admissionError(fastletapi.AdmissionReasonUnsupportedProtocol, "Fastlet committed resource ledger is invalid")
		}
		committed.CPU.Add(requests.CPU)
		if committed.CPU.Cmp(m.resourceAdmission.Capacity.CPU) > 0 {
			return admissionError(fastletapi.AdmissionReasonStaticCPUExhausted, "Fastlet CPU commitment capacity is exhausted")
		}
		committed.Memory.Add(requests.Memory)
		if committed.Memory.Cmp(m.resourceAdmission.Capacity.Memory) > 0 {
			return admissionError(fastletapi.AdmissionReasonStaticMemoryExhausted, "Fastlet memory commitment capacity is exhausted")
		}
	}
	if !m.resourceAdmission.MemoryAdmission {
		return nil
	}
	state, reason := m.resourceAdmissionStateLocked()
	if state == fastletapi.AdmissionStateBlocked || state == fastletapi.AdmissionStateUnknown {
		if reason == "" {
			reason = fastletapi.AdmissionReasonTelemetryMissing
		}
		return admissionError(reason, "Fastlet resource admission is "+string(state))
	}
	return nil
}

func (m *SandboxManager) resolveCreateResources(resolved *fastletapi.ResolvedSandboxResources) (fastletapi.SandboxRuntimeLimits, apiv1alpha2.SandboxComputeResources, error) {
	if m.resourceProfile == nil {
		if resolved != nil {
			return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: Fastlet has no resource profile", ErrSandboxProfileMismatch)
		}
		return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, nil
	}
	if m.resourceProfile.ResourceMode() != apiv1alpha2.SandboxResourceModeResourceAware {
		if resolved != nil {
			return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: per-Sandbox resources require ResourceAware mode", ErrSandboxProfileMismatch)
		}
		limits, err := m.resolvedRuntimeLimits()
		return limits, apiv1alpha2.SandboxComputeResources{}, err
	}
	if resolved == nil {
		return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: resolved per-Sandbox resources are required", ErrSandboxProfileMismatch)
	}
	limits, err := computeResourcesFromRuntimeLimits(resolved.Limits)
	if err != nil || resolved.Limits.PIDs != m.resourceProfile.PIDs {
		return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: invalid resolved runtime limits", ErrSandboxProfileMismatch)
	}
	requests, err := m.resourceProfile.DeriveRequests(limits)
	if err != nil {
		return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: %w", ErrSandboxProfileMismatch, err)
	}
	requestCPU, errCPU := resource.ParseQuantity(resolved.Requests.CPU)
	requestMemory, errMemory := resource.ParseQuantity(resolved.Requests.Memory)
	if errCPU != nil || errMemory != nil || requestCPU.Cmp(requests.CPU) != 0 || requestMemory.Cmp(requests.Memory) != 0 {
		return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: resolved requests do not match the Pool overcommit policy", ErrSandboxProfileMismatch)
	}
	if m.resourceAdmission == nil || limits.CPU.Cmp(m.resourceAdmission.SandboxRuntimeBudget.CPU) > 0 || limits.Memory.Cmp(m.resourceAdmission.SandboxRuntimeBudget.Memory) > 0 {
		return fastletapi.SandboxRuntimeLimits{}, apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("%w: Sandbox limits exceed the Fastlet Sandbox runtime budget", ErrSandboxProfileMismatch)
	}
	return resolved.Limits, requests, nil
}

func (m *SandboxManager) requestsForRuntimeConfig(config *fastletapi.RuntimeSandboxConfig) (apiv1alpha2.SandboxComputeResources, error) {
	if config == nil || m.resourceProfile == nil {
		return apiv1alpha2.SandboxComputeResources{}, errors.New("runtime config and resource profile are required")
	}
	limits, err := computeResourcesFromRuntimeLimits(config.Limits)
	if err != nil {
		return apiv1alpha2.SandboxComputeResources{}, err
	}
	return m.resourceProfile.DeriveRequests(limits)
}

func computeResourcesFromRuntimeLimits(limits fastletapi.SandboxRuntimeLimits) (apiv1alpha2.SandboxComputeResources, error) {
	cpu, err := resource.ParseQuantity(limits.CPU)
	if err != nil || cpu.Sign() <= 0 {
		return apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("invalid cpu limit %q", limits.CPU)
	}
	memory, err := resource.ParseQuantity(limits.Memory)
	if err != nil || memory.Sign() <= 0 {
		return apiv1alpha2.SandboxComputeResources{}, fmt.Errorf("invalid memory limit %q", limits.Memory)
	}
	return apiv1alpha2.SandboxComputeResources{CPU: cpu, Memory: memory}, nil
}

// sandboxStatusLocked returns the point-in-time Fastlet observation. Callers
// hold m.mu so the global proxy connection state and Sandbox phase form one
// coherent data-plane result.
func (m *SandboxManager) sandboxStatusLocked(metadata *SandboxMetadata) fastletapi.SandboxStatus {
	dataPlaneReady := (m.routePublisher == nil || m.routeReady) && routeReadyForPhase(metadata.Phase)
	runtime, dataPlane := observationsForPhase(metadata.Phase, dataPlaneReady)
	dataPlaneReady = dataPlaneReady && !metadata.RecoveryRequired
	runtime, dataPlane = applyRecoveryObservation(metadata, runtime, dataPlane)
	if message := m.runtimeMessages[metadata.Config.Identity.SandboxUID]; message != "" && metadata.Phase != sandboxStateRunning {
		runtime.Message = message
	}
	return fastletapi.SandboxStatus{
		SandboxID:          metadata.Config.Identity.SandboxUID,
		InstanceGeneration: metadata.Config.Identity.InstanceGeneration, RuntimeInstanceID: metadata.Config.Identity.RuntimeInstanceID, AssignmentAttempt: metadata.Config.Identity.AssignmentAttempt,
		RouteGeneration: metadata.Config.Identity.RouteGeneration, AcceptedGeneration: metadata.AcceptedGeneration, AppliedGeneration: metadata.AppliedGeneration,
		Runtime: runtime, DataPlane: dataPlane, CreatedAt: metadata.CreatedAt,
		InfraComponents:     apiInfraDiagnostics(metadata.InfraDiagnostics, metadata.InfraServices, metadata.Config.Identity.RouteGeneration, dataPlaneReady),
		ActionBindings:      append([]fastletapi.ActionBindingStatus(nil), metadata.ActionBindingStatuses...),
		ActiveCheckpointUID: m.activeCheckpointUIDLocked(metadata.Config.Identity),
	}
}

func checkpointTaskPriority(phase fastletapi.SnapshotPhase) int {
	switch {
	case !fastletapi.SnapshotPhaseTerminal(phase):
		return 3
	case phase == fastletapi.SnapshotPhaseSucceeded:
		return 2
	default:
		return 1
	}
}

func (m *SandboxManager) activeCheckpointUIDLocked(identity fastletapi.SandboxIdentity) string {
	var (
		bestUID  string
		bestTask *snapshotTask
	)
	for uid, task := range m.snapshots {
		if task.kind != fastletapi.SnapshotKindCheckpoint || !sameSnapshotSandboxClaim(task.identity.Sandbox, identity) {
			continue
		}
		if bestTask == nil {
			bestUID, bestTask = uid, task
			continue
		}
		candPrio, bestPrio := checkpointTaskPriority(task.phase), checkpointTaskPriority(bestTask.phase)
		if candPrio != bestPrio {
			if candPrio > bestPrio {
				bestUID, bestTask = uid, task
			}
			continue
		}
		if !task.startedAt.Equal(bestTask.startedAt) {
			if task.startedAt.After(bestTask.startedAt) {
				bestUID, bestTask = uid, task
			}
			continue
		}
		if uid < bestUID {
			bestUID, bestTask = uid, task
		}
	}
	return bestUID
}

func observationsForPhase(phase string, routeReady bool) (fastletapi.RuntimeObservation, fastletapi.DataPlaneObservation) {
	runtime := fastletapi.RuntimeObservation{State: fastletapi.RuntimeStateUnknown}
	dataPlane := fastletapi.DataPlaneObservation{State: fastletapi.DataPlaneStateUnknown}
	switch phase {
	case sandboxStateCreating, sandboxStateImagePending:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateCreating, fastletapi.DataPlaneStatePending
	case sandboxStateCreateFailed, sandboxStateRuntimeFailureCleanup, sandboxStateRuntimeFailed, sandboxStateRuntimeExited:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateFailed, fastletapi.DataPlaneStateFailed
	case sandboxStateRuntimeUnavailable:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateUnavailable, fastletapi.DataPlaneStateUnavailable
	case sandboxStateInfraPending, sandboxStateInitializingInfra, sandboxStateRoutePending, sandboxStatePublishingRoute:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateReady, fastletapi.DataPlaneStatePublishing
	case sandboxStateInfraUnavailable, sandboxStateRouteUnavailable:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateReady, fastletapi.DataPlaneStateUnavailable
	case sandboxStateActionPending, sandboxStateActionUnavailable, sandboxStateRunning:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateReady, fastletapi.DataPlaneStateReady
	case sandboxStateTerminating, sandboxStateDeleting, sandboxStateCreateCleanup:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateStopping, fastletapi.DataPlaneStateDraining
	case sandboxStateDeleteFailed, sandboxStateCreateCleanupFailed:
		runtime.State, dataPlane.State = fastletapi.RuntimeStateFailed, fastletapi.DataPlaneStateFailed
	default:
		// An unrecognized internal phase is a Fastlet state-machine defect, not
		// a normal observation gap. Surface it explicitly instead of silently
		// projecting Unknown and retrying forever without a useful diagnosis.
		runtime.State, dataPlane.State = fastletapi.RuntimeStateFailed, fastletapi.DataPlaneStateFailed
		runtime.Message = "unrecognized internal Fastlet phase: " + phase
		dataPlane.Message = runtime.Message
	}
	if dataPlane.State == fastletapi.DataPlaneStateReady && !routeReady {
		dataPlane.State = fastletapi.DataPlaneStateUnavailable
		dataPlane.Message = "Fastlet proxy route is unavailable"
	}
	return runtime, dataPlane
}

func routeReadyForPhase(phase string) bool {
	return phase == sandboxStateRunning || phase == sandboxStateActionPending || phase == sandboxStateActionUnavailable
}

func apiInfraDiagnostics(
	diagnostics []fastletinfra.ComponentDiagnostic,
	services []fastletinfra.ServiceEndpoint,
	routeGeneration int64,
	routeReady bool,
) []fastletapi.InfraComponentDiagnostic {
	serviceByComponent := make(map[string]fastletinfra.ServiceEndpoint, len(services))
	for _, service := range services {
		serviceByComponent[service.Component] = service
	}
	result := make([]fastletapi.InfraComponentDiagnostic, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		service := serviceByComponent[diagnostic.Component]
		observedRouteGeneration := int64(0)
		if routeReady && diagnostic.State == string(apiv1alpha2.InfraComponentReady) {
			observedRouteGeneration = routeGeneration
		}
		result = append(result, fastletapi.InfraComponentDiagnostic{
			Component: diagnostic.Component, Protocol: service.Protocol, Port: service.Port,
			State: diagnostic.State, ObservedRouteGeneration: observedRouteGeneration, Message: diagnostic.Message,
		})
	}
	return result
}

func fastletError(code fastletapi.FastletErrorCode, message string, retryable bool) *fastletapi.FastletError {
	return &fastletapi.FastletError{Code: code, Message: message, Retryable: retryable}
}

func admissionError(reason fastletapi.AdmissionReason, message string) *fastletapi.FastletError {
	return &fastletapi.FastletError{
		Code: fastletapi.ErrorCapacityRejected, Reason: reason, Message: message, Retryable: true,
	}
}

func fastletErrorWithCause(code fastletapi.FastletErrorCode, message string, retryable bool, cause error) *fastletapi.FastletError {
	return &fastletapi.FastletError{Code: code, Message: message, Retryable: retryable, Cause: cause}
}

func defaultCreateDisposition(code fastletapi.FastletErrorCode) fastletapi.CreateDisposition {
	switch code {
	case fastletapi.ErrorCapacityRejected, fastletapi.ErrorDraining, fastletapi.ErrorProfileMismatch, fastletapi.ErrorLocalArtifactUnavailable:
		return fastletapi.CreateDispositionRejectedBeforeSideEffects
	case fastletapi.ErrorInProgress:
		return fastletapi.CreateDispositionInProgress
	case fastletapi.ErrorGenerationFenced, fastletapi.ErrorStaleGeneration:
		return fastletapi.CreateDispositionGenerationFenced
	default:
		return fastletapi.CreateDispositionUnknown
	}
}

func createFailure(failure *fastletapi.FastletError, admission fastletapi.AdmissionStatus) (*fastletapi.CreateSandboxResponse, error) {
	return createFailureWithDisposition(failure, admission, defaultCreateDisposition(failure.Code))
}

func createFailureWithDisposition(failure *fastletapi.FastletError, admission fastletapi.AdmissionStatus, disposition fastletapi.CreateDisposition) (*fastletapi.CreateSandboxResponse, error) {
	if disposition == "" {
		disposition = fastletapi.CreateDispositionUnknown
	}
	return &fastletapi.CreateSandboxResponse{Disposition: disposition, Admission: admission, Error: failure}, failure
}

func (m *SandboxManager) recoverProxyRoutes(ctx context.Context, recovered map[string]*SandboxMetadata) (bool, error) {
	publications := make([]RoutePublication, 0, len(recovered))
	pendingInfra := false
	for _, metadata := range recovered {
		if metadata.Phase == sandboxStateRuntimeFailed || metadata.Phase == sandboxStateRuntimeExited {
			continue
		}
		if metadata.Phase == sandboxStateRuntimeUnavailable {
			publications = append(publications, suspendedRoutePublication(metadata.Config.Identity))
			continue
		}
		if metadata.RecoveryRequired {
			if metadata.BootRecoveryPending {
				publications = append(publications, suspendedRoutePublication(metadata.Config.Identity))
			} else {
				pendingInfra = true
			}
			continue
		}
		if m.infraManager != nil {
			pendingInfra = true
			continue
		}
		publication, err := m.routePublication(ctx, metadata)
		if err != nil {
			return false, fmt.Errorf("recover route for Sandbox %s: %w", metadata.Config.Identity.SandboxUID, err)
		}
		if m.routePublisher != nil {
			publications = append(publications, publication)
		}
	}
	if m.routePublisher != nil {
		if err := m.reconcileRecoveredRoutes(ctx, pendingInfra, publications); err != nil {
			return false, fmt.Errorf("reconcile Fastlet Proxy routes: %w", err)
		}
	}
	return pendingInfra, nil
}

func (m *SandboxManager) reconcileRecoveredRoutes(ctx context.Context, pendingInfra bool, publications []RoutePublication) error {
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	if !pendingInfra {
		return m.routePublisher.ReconcileRoutes(ctx, publications)
	}
	// Healthy recovered routes are reconciled after their Infra is ready.
	for _, publication := range publications {
		if publication.Suspended {
			if err := m.suspendRoute(ctx, publication); err != nil {
				return err
			}
		}
	}
	return nil
}
