package sandbox

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"k8s.io/klog/v2"

	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/observability"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// routeSuspendTimeout bounds one Fastlet Proxy route suspension, a local
// snapshot read plus one write; a timed-out attempt is retried.
const routeSuspendTimeout = time.Second

// ReconcileProxyRoutes is invoked after Fastlet Proxy reconnects. It rebuilds
// the volatile RouteStore from runtime-backed manager state and is the only
// operation that restores route readiness after a proxy control disconnect.
func (m *SandboxManager) ReconcileProxyRoutes(ctx context.Context) error {
	if m.routePublisher == nil {
		return nil
	}
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	metadata, owners, suspended, pendingInfra := m.snapshotReconcileRouteInputs()
	if pendingInfra {
		m.MarkProxyRouteUnavailable()
		return fmt.Errorf("reconcile proxy routes: %w", ErrInfraUnavailable)
	}
	publications, publishedOwners, err := m.collectReconcilePublications(ctx, metadata, owners, suspended)
	if err != nil {
		m.MarkProxyRouteUnavailable()
		return err
	}
	for _, publication := range publications {
		if publication.Suspended {
			m.noteSuspendedRouteLocked(publication.SandboxUID, publication.RouteGeneration)
		}
	}
	if err := m.routePublisher.ReconcileRoutes(ctx, publications); err != nil {
		m.MarkProxyRouteUnavailable()
		return err
	}
	for _, publication := range publications {
		if !publication.Suspended {
			delete(m.suspendedRoutes, publication.SandboxUID)
		}
	}
	m.promoteReconciledRouteOwners(ctx, publishedOwners)
	return nil
}

func (m *SandboxManager) snapshotReconcileRouteInputs() ([]SandboxMetadata, []*SandboxMetadata, []RoutePublication, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	metadata := make([]SandboxMetadata, 0, len(m.sandboxes))
	owners := make([]*SandboxMetadata, 0, len(m.sandboxes))
	pendingInfra := false
	var suspended []RoutePublication
	for _, sandbox := range m.sandboxes {
		if sandbox.RecoveryRequired {
			if sandbox.BootRecoveryPending && runtimeLiveRecoveryPhase(sandbox.Phase) {
				suspended = append(suspended, suspendedRoutePublication(sandbox.Config.Identity))
			} else if !sandbox.BootRecoveryPending {
				pendingInfra = true
			}
		} else if sandbox.Phase == sandboxStateRuntimeUnavailable {
			// Keep an unverified live attempt reversibly suspended so
			// ReconcileRoutes never tombstones its RouteGeneration.
			suspended = append(suspended, suspendedRoutePublication(sandbox.Config.Identity))
		}
		if !m.runtimeWorkAllowedLocked(sandbox) {
			continue
		}
		switch sandbox.Phase {
		case sandboxStateInfraPending, sandboxStateInitializingInfra, sandboxStateInfraUnavailable:
			pendingInfra = true
			continue
		}
		snapshot := *sandbox
		snapshot.InfraServices = slices.Clone(sandbox.InfraServices)
		metadata = append(metadata, snapshot)
		owners = append(owners, sandbox)
	}
	return metadata, owners, suspended, pendingInfra
}

func (m *SandboxManager) collectReconcilePublications(
	ctx context.Context,
	metadata []SandboxMetadata,
	owners []*SandboxMetadata,
	suspended []RoutePublication,
) ([]RoutePublication, []*SandboxMetadata, error) {
	publications := suspended
	publishedOwners := make([]*SandboxMetadata, 0, len(metadata))
	for index := range metadata {
		m.mu.RLock()
		allowed := m.runtimeWorkAllowedLocked(owners[index])
		m.mu.RUnlock()
		if !allowed {
			continue
		}
		publication, include, err := m.resolveReconcileRoute(ctx, &metadata[index])
		if err != nil {
			return nil, nil, err
		}
		if !include {
			continue
		}
		publications = append(publications, publication)
		if !publication.Suspended {
			publishedOwners = append(publishedOwners, owners[index])
		}
	}
	return publications, publishedOwners, nil
}

func (m *SandboxManager) promoteReconciledRouteOwners(ctx context.Context, publishedOwners []*SandboxMetadata) {
	var promotedNoActions []*SandboxMetadata
	var promotedWithActions []*SandboxMetadata
	m.mu.Lock()
	for _, sandbox := range publishedOwners {
		if !m.runtimeWorkAllowedLocked(sandbox) || (sandbox.Phase != sandboxStateRoutePending && sandbox.Phase != sandboxStateRouteUnavailable) {
			continue
		}
		uid := sandbox.Config.Identity.SandboxUID
		if len(sandbox.ActionBindingStatuses) > 0 {
			sandbox.Phase = sandboxStatePublishingRoute
			promotedWithActions = append(promotedWithActions, sandbox)
			continue
		}
		sandbox.Phase = sandboxStateRunning
		m.recordDiagnosticLocked(uid, "info", "fastlet", sandboxStateRunning, "runtime, private network, Infra Components, proxy route, and Sandbox Actions are ready")
		promotedNoActions = append(promotedNoActions, sandbox)
	}
	m.routeReady = true
	m.signalReadinessChangedLocked()
	m.mu.Unlock()
	for _, sandbox := range promotedNoActions {
		m.recordActionHook(ctx, sandbox, actionapi.LifecycleHookDataPlaneReady, 2)
	}
	for _, sandbox := range promotedWithActions {
		m.recordActionHook(ctx, sandbox, actionapi.LifecycleHookDataPlaneReady, 2)
		m.promoteDataPlaneReadyActions(sandbox)
	}
}

func (m *SandboxManager) MarkProxyRouteUnavailable() {
	if m.routePublisher == nil {
		return
	}
	m.mu.Lock()
	if m.routeReady {
		m.routeReady = false
		m.signalReadinessChangedLocked()
	}
	m.mu.Unlock()
}

func (m *SandboxManager) noteSuspendedRouteLocked(sandboxUID string, routeGeneration int64) {
	if sandboxUID == "" {
		return
	}
	if m.suspendedRoutes == nil {
		m.suspendedRoutes = make(map[string]int64)
	}
	if routeGeneration <= 0 {
		routeGeneration = 1
	}
	if routeGeneration > m.suspendedRoutes[sandboxUID] {
		m.suspendedRoutes[sandboxUID] = routeGeneration
	}
}

// resolveReconcileRoute builds the route publication for one Sandbox during
// bulk proxy reconciliation. An instance-scoped runtime ineligibility (exited
// or unverified attempt) omits only that Sandbox so healthy siblings keep
// their routes, while systemic network/runtime failures still fail closed.
func (m *SandboxManager) resolveReconcileRoute(ctx context.Context, snapshot *SandboxMetadata) (RoutePublication, bool, error) {
	publication, err := m.routePublication(ctx, snapshot)
	if err == nil {
		return publication, true, nil
	}
	if !errors.Is(err, runtimecontract.ErrRuntimeCapabilityUnavailable) && !errors.Is(err, ErrSandboxNotFound) {
		return RoutePublication{}, false, err
	}
	identity := snapshot.Config.Identity
	inspected, inspectErr := m.runtime.InspectSandbox(ctx, identity)
	if errors.Is(inspectErr, ErrSandboxNotFound) || (inspectErr != nil && errors.Is(err, ErrSandboxNotFound)) {
		klog.FromContext(ctx).Info("skipping proxy route reconciliation for absent Sandbox",
			"sandboxUID", identity.SandboxUID, "err", err)
		return RoutePublication{}, false, nil
	}
	if inspectErr != nil || inspected == nil {
		return RoutePublication{}, false, err
	}
	if inspected.RecoveryRequired {
		if inspected.BootRecoveryPending {
			return suspendedRoutePublication(identity), true, nil
		}
		return RoutePublication{}, false, fmt.Errorf("reconcile proxy routes: %w", ErrInfraUnavailable)
	}
	if inspected.Observation.Terminal() {
		exitMsg := confirmedExitMessage(inspected.Observation.Message)
		if m.caps.TerminalFailure != nil {
			m.preserveExitedRuntimeWithObservation(ctx, identity.SandboxUID, identity, exitMsg, inspected.Observation.State)
		} else {
			m.markRuntimeExited(ctx, identity.SandboxUID, identity, exitMsg, false)
		}
		klog.FromContext(ctx).Info("skipping proxy route reconciliation for exited Sandbox",
			"sandboxUID", identity.SandboxUID, "observation", inspected.Observation.State)
		return RoutePublication{}, false, nil
	}
	if !inspected.Observation.VerifiedRunning() {
		msg := inspected.Observation.Message
		if msg == "" {
			msg = string(inspected.Observation.State)
		}
		m.markRuntimeUnavailable(ctx, identity.SandboxUID, identity, msg, false)
		klog.FromContext(ctx).Info("suspending proxy route during reconciliation for unverified Sandbox",
			"sandboxUID", identity.SandboxUID, "observation", inspected.Observation.State)
		return suspendedRoutePublication(identity), true, nil
	}
	return RoutePublication{}, false, err
}

func (m *SandboxManager) routePublication(ctx context.Context, metadata *SandboxMetadata) (RoutePublication, error) {
	if m.routePublisher == nil {
		return RoutePublication{}, nil
	}
	if m.caps.Access == nil {
		return RoutePublication{}, fmt.Errorf("runtime does not provide an AccessDescriptor")
	}
	identity := metadata.Config.Identity
	access, err := m.caps.Access.GetAccessDescriptor(ctx, identity)
	if err != nil {
		return RoutePublication{}, fmt.Errorf("resolve runtime AccessDescriptor: %w", err)
	}
	routeGeneration := identity.RouteGeneration
	if routeGeneration <= 0 {
		routeGeneration = 1
	}
	if identity.Namespace == "" || identity.SandboxUID == "" || identity.FastletPodUID == "" || identity.AssignmentAttempt <= 0 {
		return RoutePublication{}, fmt.Errorf("incomplete Sandbox route identity")
	}
	components := make(map[string]dataplane.ComponentRoute, len(metadata.InfraServices))
	for _, endpoint := range metadata.InfraServices {
		if endpoint.HostProcess {
			// Host-process components are reached through the Pod-local
			// egress route, never through a per-Sandbox component route.
			klog.InfoS("host-process component excluded from per-Sandbox component routes",
				"component", endpoint.Component, "port", endpoint.Port, "sandboxID", metadata.Config.Identity.SandboxUID)
			continue
		}
		components[endpoint.Component] = dataplane.ComponentRoute{
			Protocol: endpoint.Protocol, Port: endpoint.Port,
		}
	}
	return RoutePublication{
		Namespace: identity.Namespace, SandboxUID: identity.SandboxUID,
		FastletPodUID: identity.FastletPodUID, AssignmentAttempt: identity.AssignmentAttempt,
		RouteGeneration: routeGeneration, Access: access, Components: components,
	}, nil
}

func (m *SandboxManager) publishRoute(ctx context.Context, metadata *SandboxMetadata) error {
	if m.routePublisher == nil {
		return nil
	}
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	m.mu.RLock()
	if !m.runtimeWorkAllowedLocked(metadata) {
		m.mu.RUnlock()
		return fmt.Errorf("Sandbox is no longer accepting route publication")
	}
	snapshot := *metadata
	snapshot.InfraServices = slices.Clone(metadata.InfraServices)
	routeWasReady := m.routeReady
	m.mu.RUnlock()
	publication, err := m.routePublication(ctx, &snapshot)
	if err != nil {
		m.MarkProxyRouteUnavailable()
		return err
	}
	needResume := !routeWasReady || snapshot.Recovered || m.suspendedRoutes[publication.SandboxUID] > 0
	if needResume {
		if publisher, ok := m.routePublisher.(dataplane.RecoveryRoutePublisher); ok {
			if err := publisher.ResumeRoute(ctx, publication); err != nil {
				m.MarkProxyRouteUnavailable()
				return err
			}
		}
	}
	if err := m.routePublisher.ApplyRoute(ctx, publication); err != nil {
		m.MarkProxyRouteUnavailable()
		return err
	}
	delete(m.suspendedRoutes, publication.SandboxUID)
	return nil
}

func (m *SandboxManager) removeRoute(ctx context.Context, metadata *SandboxMetadata) error {
	if m.routePublisher == nil {
		return nil
	}
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	// Removing a route only needs its fenced identity. Runtime deletion may
	// already have removed the AccessDescriptor when a previous cleanup attempt
	// failed later (for example while releasing a network slot). Re-resolving
	// runtime access here would turn an otherwise idempotent retry into a
	// permanent delete-failed loop.
	identity := metadata.Config.Identity
	publication := RoutePublication{
		Namespace: identity.Namespace, SandboxUID: identity.SandboxUID,
		FastletPodUID: identity.FastletPodUID, AssignmentAttempt: identity.AssignmentAttempt,
		RouteGeneration: identity.RouteGeneration,
	}
	if publication.RouteGeneration <= 0 {
		publication.RouteGeneration = 1
	}
	if err := m.routePublisher.RemoveRoute(ctx, publication); err != nil {
		return err
	}
	delete(m.suspendedRoutes, publication.SandboxUID)
	return nil
}

// refreshRuntimeRecovery withdraws access to a fenced live runtime without
// declaring it dead. Heartbeats retry recovery only after the snapshot worker
// has finished; status-only callers never initiate VM operations.
func (m *SandboxManager) refreshRuntimeRecovery(ctx context.Context, identity fastletapi.SandboxIdentity, retry bool) {
	if _, err := m.observeRuntimeRecovery(ctx, identity, retry); err != nil {
		klog.V(2).InfoS("runtime recovery observation unavailable", "sandboxID", identity.SandboxUID, "err", err)
	}
}

func (m *SandboxManager) observeRuntimeRecovery(ctx context.Context, identity fastletapi.SandboxIdentity, retry bool) (observed *runtimecontract.Sandbox, inspectErr error) {
	reconciler := m.caps.LiveRecovery
	if reconciler == nil {
		return nil, nil //nolint:nilnil // nil observation signals caller to perform a plain InspectSandbox probe
	}
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	m.mu.RLock()
	metadata := m.sandboxes[identity.SandboxUID]
	if metadata == nil || metadata.Config.Identity != identity || !runtimeLiveRecoveryPhase(metadata.Phase) {
		m.mu.RUnlock()
		return nil, nil //nolint:nilnil // no live recovery fence applies to this phase or identity
	}
	required := metadata.RecoveryRequired
	for _, task := range m.snapshots {
		if task.identity.Sandbox.SandboxUID == identity.SandboxUID && (holdsPauseWindow(task.phase) || task.recoveringLiveSource) {
			retry = false
		}
	}
	m.mu.RUnlock()
	observed, inspectErr = m.runtime.InspectSandbox(ctx, identity)
	if inspectErr != nil {
		return nil, inspectErr
	}
	if observed == nil || !runtimecontract.SameRuntimeIdentity(observed.Config.Identity, identity) {
		return nil, errors.New("runtime inspection returned no matching owner")
	}
	if !observed.RecoveryRequired && observed.Observation.Terminal() {
		// The runtime durably confirmed exit or terminal failure. Route into
		// owner retirement and terminal reclamation, never republish access.
		exitMsg := confirmedExitMessage(observed.Observation.Message)
		m.preserveExitedRuntimeWithObservation(ctx, identity.SandboxUID, identity, exitMsg, observed.Observation.State)
		return observed, nil
	}
	if required && !observed.RecoveryRequired && !observed.Observation.VerifiedRunning() {
		m.clearPausedRecoveryFence(identity, metadata)
		return observed, nil
	}
	m.mu.Lock()
	if m.sandboxes[identity.SandboxUID] != metadata || metadata.Config.Identity != identity || !runtimeLiveRecoveryPhase(metadata.Phase) {
		m.mu.Unlock()
		return observed, nil
	}
	wasRequired := metadata.RecoveryRequired
	wasUnavailable := metadata.Phase == sandboxStateRuntimeUnavailable
	metadata.RecoveryRequired = observed.RecoveryRequired
	metadata.BootRecoveryPending = observed.BootRecoveryPending
	if observed.RecoveryRequired {
		metadata.RuntimeMessage = observed.Observation.Message
	} else if wasRequired {
		metadata.RuntimeMessage = ""
		delete(m.runtimeMessages, identity.SandboxUID)
		// Re-run Infra checks and route publication after thaw before readiness.
		metadata.Phase = sandboxStateInfraPending
	}
	restartDataPlane := !observed.RecoveryRequired && dataPlaneWorkPending(metadata.Phase)
	m.mu.Unlock()
	if observed.RecoveryRequired {
		if err := m.suspendRecoveryRoute(ctx, metadata); err != nil {
			m.MarkProxyRouteUnavailable()
			klog.FromContext(ctx).Error(err, "cannot withdraw route during runtime recovery", "sandboxUID", identity.SandboxUID)
		}
		if retry {
			m.startRuntimeRecovery(metadata, reconciler)
		}
	} else if !wasRequired && wasUnavailable && observed.Observation.VerifiedRunning() {
		_, _ = m.promoteUnavailableToReady(ctx, identity.SandboxUID, identity)
	} else if restartDataPlane {
		if wasRequired {
			m.recordActionHook(ctx, metadata, actionapi.LifecycleHookRuntimeReady, 1)
			m.scheduleRecoveredMemoryReclaim(identity.SandboxUID)
		}
		m.startDataPlaneReconcile(ctx, metadata, m.clock.Now())
	}
	return observed, nil
}

func (m *SandboxManager) clearPausedRecoveryFence(identity fastletapi.SandboxIdentity, metadata *SandboxMetadata) {
	// When heartbeat ReconcileSandbox clears RecoveryRequired for an
	// intentionally checkpoint-paused VM (leaving the VM paused instead of
	// thawing it), mirror that cleared fence in SandboxManager metadata so
	// heartbeats stop retrying startRuntimeRecovery and do not kick off
	// data-plane reconciliation for a paused guest.
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sandboxes[identity.SandboxUID] != metadata ||
		metadata.Config.Identity != identity ||
		!runtimeLiveRecoveryPhase(metadata.Phase) ||
		m.activeCheckpointUIDLocked(identity) == "" {
		return
	}
	metadata.RecoveryRequired = false
	metadata.BootRecoveryPending = false
	metadata.RuntimeMessage = ""
	delete(m.runtimeMessages, identity.SandboxUID)
	metadata.Phase = sandboxStateRuntimeUnavailable
}

func (m *SandboxManager) refreshRecoveryMetadata(ctx context.Context, metadata SandboxMetadata) (SandboxMetadata, *runtimecontract.Sandbox, string) {
	observed, err := m.observeRuntimeRecovery(ctx, metadata.Config.Identity, true)
	if observed == nil && err == nil {
		// Runtimes without recovery support and terminal phases still need one probe.
		observed, err = m.runtime.InspectSandbox(ctx, metadata.Config.Identity)
	}
	if err != nil {
		observed = nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	uid := metadata.Config.Identity.SandboxUID
	if current := m.sandboxes[uid]; current != nil && current.Config.Identity == metadata.Config.Identity {
		var message string
		if current.Phase != sandboxStateRunning {
			message = m.runtimeMessages[uid]
		}
		return *current, observed, message
	}
	return metadata, observed, ""
}

func applyRecoveryObservation(metadata *SandboxMetadata, runtime fastletapi.RuntimeObservation, dataPlane fastletapi.DataPlaneObservation) (fastletapi.RuntimeObservation, fastletapi.DataPlaneObservation) {
	if metadata.RecoveryRequired {
		return fastletapi.RuntimeObservation{State: fastletapi.RuntimeStateUnavailable, Message: metadata.RuntimeMessage},
			fastletapi.DataPlaneObservation{State: fastletapi.DataPlaneStateUnavailable, Message: "runtime recovery required"}
	}
	return runtime, dataPlane
}

// A slow Guest must not stall heartbeats for the entire Fastlet. One bounded
// worker per runtime identity retries under the driver's durable lifecycle lock.
func (m *SandboxManager) startRuntimeRecovery(metadata *SandboxMetadata, reconciler runtimecontract.RecoveryReconciler) {
	m.mu.Lock()
	identity := metadata.Config.Identity
	id := identity.SandboxUID
	if m.sandboxes[id] != metadata || !metadata.RecoveryRequired || !runtimeLiveRecoveryPhase(metadata.Phase) || m.recoveryWorkers[id] != nil {
		m.mu.Unlock()
		return
	}
	if m.recoveryWorkers == nil {
		m.recoveryWorkers = make(map[string]*SandboxMetadata)
	}
	m.recoveryWorkers[id] = metadata
	m.mu.Unlock()
	go func() {
		defer func() {
			m.mu.Lock()
			delete(m.recoveryWorkers, id)
			m.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := reconciler.ReconcileSandbox(ctx, identity)
		cancel()
		if err != nil {
			klog.V(2).InfoS("runtime recovery remains pending", "sandboxID", id, "err", err)
		}
		probe, cancelProbe := context.WithTimeout(context.Background(), time.Second)
		defer cancelProbe()
		m.refreshRuntimeRecovery(probe, identity, false)
	}()
}

func (m *SandboxManager) suspendRecoveryRoute(ctx context.Context, metadata *SandboxMetadata) error {
	if m.routePublisher == nil {
		return nil
	}
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	return m.suspendRecoveryRouteLocked(ctx, metadata)
}

// suspendRecoveryRouteLocked is suspendRecoveryRoute for callers holding routeMu.
func (m *SandboxManager) suspendRecoveryRouteLocked(ctx context.Context, metadata *SandboxMetadata) error {
	m.mu.RLock()
	current := m.sandboxes[metadata.Config.Identity.SandboxUID] == metadata &&
		runtimeLiveRecoveryPhase(metadata.Phase) &&
		(metadata.RecoveryRequired || metadata.Phase == sandboxStateRuntimeUnavailable)
	identity := metadata.Config.Identity
	m.mu.RUnlock()
	// Skip suspension if deletion owns irreversible withdrawal or if a newer
	// observation already cleared the unavailable/recovery fence.
	if !current {
		return nil
	}
	publication := suspendedRoutePublication(identity)
	m.noteSuspendedRouteLocked(publication.SandboxUID, publication.RouteGeneration)
	return m.suspendRoute(ctx, publication)
}

// suspendUnavailableRoute suspends an unverified Sandbox's route on a detached context. A failure queues a
// retry for this owner only; the queue changes under routeMu so a stale attempt cannot drop a newer retry.
func (m *SandboxManager) suspendUnavailableRoute(ctx context.Context, sandboxID string, metadata *SandboxMetadata) {
	if m.routePublisher == nil {
		return
	}
	suspendCtx, cancel := context.WithTimeout(
		observability.InheritTrace(observability.DetachRequest(ctx), ctx), routeSuspendTimeout)
	defer cancel()
	m.routeMu.Lock()
	err := m.suspendRecoveryRouteLocked(suspendCtx, metadata)
	m.mu.Lock()
	repeated := m.routeSuspendRetry[sandboxID] == metadata
	if err != nil && m.sandboxes[sandboxID] == metadata {
		m.routeSuspendRetry[sandboxID] = metadata
	} else if err == nil && repeated {
		delete(m.routeSuspendRetry, sandboxID)
	}
	m.mu.Unlock()
	m.routeMu.Unlock()
	if err == nil {
		return
	}
	logger := klog.FromContext(ctx)
	if repeated {
		logger.V(2).Info("route suspension for unverified Sandbox still failing", "sandboxUID", sandboxID, "err", err)
		return
	}
	logger.Error(err, "cannot suspend route for unverified Sandbox; retrying from heartbeats", "sandboxUID", sandboxID)
}

// retryRouteSuspensions retries queued suspensions in one background worker so a stalled
// proxy cannot stall heartbeats. A promoted, replaced, or deleted owner leaves the queue.
func (m *SandboxManager) retryRouteSuspensions(ctx context.Context) {
	m.mu.Lock()
	if m.routeSuspendRetrying || len(m.routeSuspendRetry) == 0 {
		m.mu.Unlock()
		return
	}
	m.routeSuspendRetrying = true
	pending := maps.Clone(m.routeSuspendRetry)
	m.mu.Unlock()
	ctx = observability.DetachRequest(ctx)
	go func() {
		for sandboxID, metadata := range pending {
			m.suspendUnavailableRoute(ctx, sandboxID, metadata)
		}
		m.mu.Lock()
		m.routeSuspendRetrying = false
		m.mu.Unlock()
	}()
}

func (m *SandboxManager) suspendRoute(ctx context.Context, publication RoutePublication) error {
	publisher, ok := m.routePublisher.(dataplane.RecoveryRoutePublisher)
	if !ok {
		return errors.New("proxy does not support reversible recovery suspension")
	}
	return publisher.SuspendRoute(ctx, publication)
}

func suspendedRoutePublication(identity fastletapi.SandboxIdentity) RoutePublication {
	generation := identity.RouteGeneration
	if generation <= 0 {
		generation = 1
	}
	return RoutePublication{SandboxUID: identity.SandboxUID, RouteGeneration: generation, Suspended: true}
}
