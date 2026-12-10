package sandbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletaction "fast-sandbox/internal/fastlet/action"
	fastletcache "fast-sandbox/internal/fastlet/cache"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// ReconcileBindings applies Controller-owned desired state after the
// runtime is ready. Identity validation and the metadata pointer fence prevent
// a delayed request from mutating a replacement runtime.
func (m *SandboxManager) ReconcileBindings(ctx context.Context, req *fastletapi.ReconcileBindingsRequest) (*fastletapi.ReconcileBindingsResponse, error) {
	if req == nil || req.SpecGeneration <= 0 {
		failure := fastletError(fastletapi.ErrorConflict, "positive specGeneration is required", false)
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	if failure := m.validateIdentityTarget(&req.Identity); failure != nil {
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	m.mu.Lock()
	metadata := m.sandboxes[req.Identity.SandboxUID]
	if metadata == nil {
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorNotFound, "Sandbox is not managed by this Fastlet", false)
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	if failure := validateIdentityFence(m.fastletPodUID, metadata, req.Identity); failure != nil {
		m.mu.Unlock()
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	if !m.runtimeWorkAllowedLocked(metadata) {
		m.mu.Unlock()
		failure := fastletError(fastletapi.ErrorInProgress, "runtime is not ready for Sandbox Actions", true)
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	actionManager := m.actionManager
	attachment := actionAttachment(metadata)
	m.mu.Unlock()
	if actionManager == nil {
		if effectiveSandboxActionAPIVersion(metadata.Config.ActionsAPIVersion) != actionapi.APIVersion {
			failure := fastletError(fastletapi.ErrorActionUnavailable, "Fastlet has no Action Handler for the Sandbox apiVersion", false)
			return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
		}
		if len(req.ActionBindings) == 0 {
			m.mu.Lock()
			if !m.runtimeWorkAllowedLocked(metadata) {
				m.mu.Unlock()
				failure := fastletError(fastletapi.ErrorStaleGeneration, "Sandbox changed while Actions were reconciling", true)
				return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
			}
			metadata.AcceptedGeneration = req.SpecGeneration
			metadata.AppliedGeneration = req.SpecGeneration
			status := m.sandboxStatusLocked(metadata)
			m.mu.Unlock()
			return &fastletapi.ReconcileBindingsResponse{Sandbox: &status}, nil
		}
		failure := fastletError(fastletapi.ErrorActionUnavailable, "Fastlet has no Sandbox Action configuration", false)
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	desired := make([]fastletaction.DesiredInput, 0, len(req.ActionBindings))
	for _, input := range req.ActionBindings {
		desired = append(desired, fastletaction.DesiredInput{Handler: input.Handler, Input: input.Input})
	}
	statuses, appliedGeneration, reconcileErr := actionManager.Reconcile(ctx, attachment, req.SpecGeneration, desired)

	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.runtimeWorkAllowedLocked(metadata) {
		failure := fastletError(fastletapi.ErrorStaleGeneration, "Sandbox changed while Actions were reconciling", true)
		return &fastletapi.ReconcileBindingsResponse{Error: failure}, failure
	}
	metadata.ActionBindingStatuses = append(metadata.ActionBindingStatuses[:0], statuses...)
	metadata.AcceptedGeneration = req.SpecGeneration
	metadata.AppliedGeneration = appliedGeneration
	if reconcileErr != nil {
		if metadata.Phase == sandboxStateRunning || metadata.Phase == sandboxStateActionPending || metadata.Phase == sandboxStateActionUnavailable {
			metadata.Phase = sandboxStateActionUnavailable
		}
		m.recordDiagnosticLocked(metadata.Config.Identity.SandboxUID, "error", "action", sandboxStateActionUnavailable, reconcileErr.Error())
	} else if (len(statuses) == 0 || actionStatusesReady(statuses)) && (metadata.Phase == sandboxStateActionPending || metadata.Phase == sandboxStateActionUnavailable) {
		metadata.Phase = sandboxStateRunning
		m.recordDiagnosticLocked(metadata.Config.Identity.SandboxUID, "info", "action", sandboxStateRunning, "all Sandbox Actions are ready")
	}
	status := m.sandboxStatusLocked(metadata)
	m.signalReadinessChangedLocked()
	if reconcileErr != nil {
		failure := fastletErrorWithCause(fastletapi.ErrorActionUnavailable, fmt.Sprintf("reconcile Sandbox Actions: %v", reconcileErr), true, reconcileErr)
		return &fastletapi.ReconcileBindingsResponse{Sandbox: &status, Error: failure}, failure
	}
	return &fastletapi.ReconcileBindingsResponse{Sandbox: &status}, nil
}

func desiredActionInputs(bindings []fastletapi.ActionBindingInput) []fastletaction.DesiredInput {
	desired := make([]fastletaction.DesiredInput, 0, len(bindings))
	for _, input := range bindings {
		desired = append(desired, fastletaction.DesiredInput{
			Handler:        input.Handler,
			Input:          input.Input,
			SensitiveInput: input.SensitiveInput,
		})
	}
	return desired
}

func actionAttachment(metadata *SandboxMetadata) fastletaction.Attachment {
	identity := metadata.Config.Identity
	network := metadata.Allocation.Network
	return fastletaction.Attachment{
		ID: actionAttachmentID(metadata), APIVersion: effectiveSandboxActionAPIVersion(metadata.Config.ActionsAPIVersion),
		FastletPodUID: identity.FastletPodUID, InstanceGeneration: identity.InstanceGeneration,
		AssignmentAttempt: identity.AssignmentAttempt, RuntimeInstanceID: identity.RuntimeInstanceID, RouteGeneration: identity.RouteGeneration,
		SandboxUID: identity.SandboxUID, SandboxName: identity.Name, Namespace: identity.Namespace,
		Restored:  metadata.Config.Desired.Restore != nil,
		Recovered: metadata.Recovered,
		IP:        network.IP, Gateway: network.Gateway, NetNSPath: network.NamespacePath,
		PrivateCIDR: network.PrivateCIDR, HostVeth: network.HostVeth,
	}
}

func effectiveSandboxActionAPIVersion(version string) string {
	if version == "" {
		return actionapi.APIVersion
	}
	return version
}

func isLegacyActionAPIVersion(version string) bool {
	return version == "" || version == actionapi.APIVersion
}

func (m *SandboxManager) requiresStrictActionHandling(version string) bool {
	if !isLegacyActionAPIVersion(version) {
		return true
	}
	return m.actionManager != nil && m.actionManager.APIVersion() != actionapi.APIVersion
}

func (m *SandboxManager) registerDesiredActions(ctx context.Context, metadata *SandboxMetadata, generation int64, bindings []fastletapi.ActionBindingInput) error {
	m.mu.RLock()
	uid := metadata.Config.Identity.SandboxUID
	// Admission registers desired Bindings before creating the runtime.
	creating := metadata.Phase == sandboxStateCreating || metadata.Phase == sandboxStateImagePending
	allowed := m.sandboxes[uid] == metadata && m.terminalFailureWorkers[uid] != metadata &&
		(creating || runtimeCreatedPhase(metadata.Phase))
	var attachment fastletaction.Attachment
	if allowed {
		attachment = actionAttachment(metadata)
	}
	m.mu.RUnlock()
	if !allowed {
		return errors.New("Sandbox is no longer accepting Action work")
	}
	if m.actionManager == nil {
		if len(bindings) != 0 {
			return errors.New("Fastlet has no Action Handler configuration")
		}
		return nil
	}
	return m.actionManager.RegisterDesiredContext(ctx, attachment, generation, desiredActionInputs(bindings))
}

func (m *SandboxManager) recordActionHook(ctx context.Context, metadata *SandboxMetadata, hook actionapi.LifecycleHook, sequence int64) {
	if m.actionManager == nil {
		return
	}
	m.mu.RLock()
	allowed := m.runtimeWorkAllowedLocked(metadata)
	var attachment fastletaction.Attachment
	if allowed {
		attachment = actionAttachment(metadata)
	}
	m.mu.RUnlock()
	if !allowed {
		return
	}
	sandboxUID := attachment.SandboxUID
	if err := m.actionManager.RecordHookContext(ctx, sandboxUID, attachment, hook, sequence); err != nil {
		m.recordDiagnostic(sandboxUID, "error", "action", "hook-pending", fmt.Sprintf("record lifecycle Hook %s: %v", hook, err))
	}
}

func (m *SandboxManager) withEarlyActionHooks(ctx context.Context, placeholder *SandboxMetadata, req *fastletapi.CreateSandboxRequest) context.Context {
	if !m.canOverlapActionBinding(placeholder, req) {
		return ctx
	}
	var earlyDispatched atomic.Bool
	return runtimecontract.WithCreateHooks(ctx, runtimecontract.CreateHooks{
		OnNetworkAllocated: func(network fastletapi.NetworkAllocation) {
			if m.dispatchEarlyActionBindings(ctx, placeholder, req, network) {
				earlyDispatched.Store(true)
			}
		},
		BeforeNetworkRelease: func(cleanupCtx context.Context) error {
			if !earlyDispatched.Load() {
				return nil
			}
			return m.retireEarlyActionBindings(cleanupCtx, placeholder)
		},
	})
}

func (m *SandboxManager) canOverlapActionBinding(placeholder *SandboxMetadata, req *fastletapi.CreateSandboxRequest) bool {
	if m.actionManager == nil || placeholder == nil || req == nil || len(req.ActionBindings) == 0 {
		return false
	}
	// Strict Actions v2 requires owner retirement before any network slot is
	// released; runtime rollback on EnsureSandbox failure releases the slot
	// internally before returning to handleRuntimeCreateFailure.
	if m.requiresStrictActionHandling(placeholder.Config.ActionsAPIVersion) {
		return false
	}
	names := make([]string, 0, len(req.ActionBindings))
	for _, binding := range req.ActionBindings {
		names = append(names, binding.Handler)
	}
	return !m.actionManager.HasHooklessExecHandler(names)
}

func (m *SandboxManager) dispatchEarlyActionBindings(
	ctx context.Context,
	placeholder *SandboxMetadata,
	req *fastletapi.CreateSandboxRequest,
	network fastletapi.NetworkAllocation,
) bool {
	if network.IP == "" {
		return false
	}
	m.mu.Lock()
	uid := placeholder.Config.Identity.SandboxUID
	allowed := m.sandboxes[uid] == placeholder &&
		m.terminalFailureWorkers[uid] != placeholder &&
		placeholder.Phase == sandboxStateCreating
	if allowed {
		placeholder.Allocation.Network = network
	}
	m.mu.Unlock()
	if !allowed {
		return false
	}
	if err := m.registerDesiredActions(ctx, placeholder, req.SpecGeneration, req.ActionBindings); err != nil {
		m.recordDiagnostic(uid, "error", "action", "binding-pending", err.Error())
		return false
	}
	return true
}

func (m *SandboxManager) retireEarlyActionBindings(ctx context.Context, placeholder *SandboxMetadata) error {
	if m.actionManager == nil || placeholder == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return m.actionManager.Delete(cleanupCtx, placeholder.Config.Identity.SandboxUID)
}

// promoteDataPlaneReadyActions transitions a data-plane-ready Sandbox with
// Action Bindings out of its pre-route phase AFTER LifecycleHookDataPlaneReady
// has been recorded. Reading the Action Manager snapshot under m.mu closes
// both races: subscribed handlers cannot prematurely mark the Sandbox Running
// before the hook is recorded, and hookless handlers that completed SetBinding
// early during runtime startup promote straight to Running without waiting for
// another change notification.
func (m *SandboxManager) promoteDataPlaneReadyActions(metadata *SandboxMetadata) {
	m.mu.Lock()
	defer m.mu.Unlock()
	uid := metadata.Config.Identity.SandboxUID
	if m.sandboxes[uid] != metadata || !m.runtimeWorkAllowedLocked(metadata) {
		return
	}
	if metadata.Phase != sandboxStateInfraPending && metadata.Phase != sandboxStatePublishingRoute {
		return
	}
	var statuses []fastletapi.ActionBindingStatus
	var applied int64
	if m.actionManager != nil {
		statuses, applied = m.actionManager.Statuses(uid)
		metadata.ActionBindingStatuses = append(metadata.ActionBindingStatuses[:0], statuses...)
		metadata.AppliedGeneration = applied
	}
	ready := applied > 0 && applied >= metadata.AcceptedGeneration && actionStatusesReady(statuses)
	if ready {
		metadata.Phase = sandboxStateRunning
		m.recordDiagnosticLocked(uid, "info", "fastlet", sandboxStateRunning, "runtime, private network, and Sandbox Actions are ready")
	} else {
		metadata.Phase = sandboxStateActionPending
		for _, status := range statuses {
			if status.State == string(apiv1alpha2.ActionFailed) {
				metadata.Phase = sandboxStateActionUnavailable
				break
			}
		}
		m.recordDiagnosticLocked(uid, "info", "action", metadata.Phase, "runtime data plane is ready; Sandbox Actions are pending")
	}
	m.signalReadinessChangedLocked()
}

// actionAttachmentID is deliberately opaque outside Fastlet. It changes when
// the concrete runtime, assignment, or published route is replaced.
func actionAttachmentID(metadata *SandboxMetadata) string {
	identity := metadata.Config.Identity
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%d\x00%d\x00%s",
		identity.FastletPodUID, identity.AssignmentAttempt, identity.InstanceGeneration,
		identity.RouteGeneration, identity.RuntimeInstanceID)))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// actionStateChanged projects the Action Manager's lock-free snapshot into the
// Sandbox observation and wakes local READY waiters. It is called after
// background retries and Handler-incarnation changes, so Create completion
// never depends on a Controller/CRD status round trip.
func (m *SandboxManager) actionStateChanged(sandboxUID string) {
	if m.actionManager == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	metadata := m.sandboxes[sandboxUID]
	if metadata == nil || m.terminalFailureWorkers[sandboxUID] == metadata || metadata.Phase == sandboxStateTerminating || metadata.Phase == sandboxStateDeleting || metadata.Phase == sandboxStateDeleteFailed ||
		metadata.Phase == sandboxStateRuntimeFailureCleanup || metadata.Phase == sandboxStateRuntimeFailed || metadata.Phase == sandboxStateRuntimeExited {
		return
	}
	statuses, generation := m.actionManager.Statuses(sandboxUID)
	metadata.ActionBindingStatuses = append(metadata.ActionBindingStatuses[:0], statuses...)
	metadata.AppliedGeneration = generation
	ready := generation > 0 && actionStatusesReady(statuses)
	dataPlaneReady := routeReadyForPhase(metadata.Phase)
	if dataPlaneReady && ready {
		metadata.Phase = sandboxStateRunning
	} else if dataPlaneReady {
		metadata.Phase = sandboxStateActionPending
		for _, status := range statuses {
			if status.State == string(apiv1alpha2.ActionFailed) {
				metadata.Phase = sandboxStateActionUnavailable
				break
			}
		}
	}
	m.signalReadinessChangedLocked()
}

// handleActionTerminalFailure tears down a Sandbox when an exec Action Handler
// with failurePolicy=FailSandbox fails terminally, waking any synchronous
// CreateSandbox waiter immediately with the failure reason.
func (m *SandboxManager) handleActionTerminalFailure(sandboxUID string, attachment fastletaction.Attachment, handlerName, message string) {
	m.mu.Lock()
	metadata := m.sandboxes[sandboxUID]
	if metadata == nil || actionAttachmentID(metadata) != attachment.ID || !runtimeLiveRecoveryPhase(metadata.Phase) {
		m.mu.Unlock()
		return
	}
	identity := metadata.Config.Identity
	if m.actionManager != nil {
		statuses, generation := m.actionManager.Statuses(sandboxUID)
		metadata.ActionBindingStatuses = append(metadata.ActionBindingStatuses[:0], statuses...)
		metadata.AppliedGeneration = generation
	}
	m.runtimeMessages[sandboxUID] = message
	metadata.ActionTerminalFailed = true
	m.recordDiagnosticLocked(sandboxUID, "error", "action", "fail-sandbox", fmt.Sprintf("handler %s triggered FailSandbox: %s", handlerName, message))
	supportsDurableFailure := m.caps.TerminalFailure != nil
	if !supportsDurableFailure {
		if m.terminalFailureWorkers[sandboxUID] == metadata {
			m.mu.Unlock()
			return
		}
		m.terminalFailureWorkers[sandboxUID] = metadata
		m.cancelDataPlaneReconcileLocked(metadata)
		// Retain slot and resource commitment until action retirement,
		// removeRoute, and DeleteSandbox all succeed.
		metadata.Phase = sandboxStateRuntimeFailureCleanup
		m.signalReadinessChangedLocked()
		m.mu.Unlock()
		go m.reclaimFailedActionSandbox(sandboxUID, metadata)
		return
	}
	m.mu.Unlock()
	m.preserveExitedRuntimeWithObservation(context.Background(), sandboxUID, identity, message, runtimecontract.ObservationTerminalFailed)
}

func (m *SandboxManager) reclaimFailedActionSandbox(sandboxUID string, expected *SandboxMetadata) {
	defer m.finishTerminalFailureWorker(sandboxUID, expected)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if m.requiresStrictActionHandling(expected.Config.ActionsAPIVersion) {
		if m.actionManager == nil {
			m.recordTerminalCleanupError(sandboxUID, expected, "strict Action Handler is unavailable")
			return
		}
		if err := m.actionManager.DeleteOwned(ctx, actionAttachment(expected)); err != nil {
			m.recordTerminalCleanupError(sandboxUID, expected, err.Error())
			return
		}
		if err := m.actionManager.ConfirmOwnerRetired(ctx, actionAttachment(expected)); err != nil {
			m.recordTerminalCleanupError(sandboxUID, expected, err.Error())
			return
		}
	} else if m.actionManager != nil {
		if err := m.actionManager.Delete(ctx, sandboxUID); err != nil {
			m.recordDiagnostic(sandboxUID, "error", "action", sandboxStateRuntimeFailureCleanup, fmt.Sprintf("cleanup actions after FailSandbox: %v", err))
		}
	}
	// Never release the runtime or network slot until route withdrawal
	// succeeds; otherwise the proxy can retain a stale route to a reused IP.
	if err := m.removeRoute(ctx, expected); err != nil {
		m.recordTerminalCleanupError(sandboxUID, expected, fmt.Sprintf("remove route after FailSandbox: %v", err))
		return
	}
	if err := m.runtime.DeleteSandbox(ctx, expected.Config.Identity); err != nil {
		m.recordTerminalCleanupError(sandboxUID, expected, fmt.Sprintf("delete runtime after FailSandbox: %v", err))
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sandboxes[sandboxUID] == expected && expected.Phase == sandboxStateRuntimeFailureCleanup {
		m.setCommitmentPhaseLocked(expected, sandboxStateRuntimeFailed)
		m.cacheProtection.Unprotect(expected.Config.Desired.Image, fastletcache.ProtectActive)
		m.cacheProtection.ProtectHotUntil(expected.Config.Desired.Image, m.clock.Now().Add(time.Hour))
		m.signalReadinessChangedLocked()
	}
}
