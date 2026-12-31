package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"k8s.io/klog/v2"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/observability"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	defaultRouteProbeTimeout      = 2 * time.Second
	reconcileProbeConcurrency     = 32
	maxReconcileConvergencePasses = 4
)

type reconciledSandbox struct {
	metadata   *SandboxMetadata
	identity   fastletapi.SandboxIdentity
	hasActions bool
}

type reconcileCandidate struct {
	owner    *SandboxMetadata
	snapshot SandboxMetadata
}

type resolvedReconcileRoute struct {
	publication       RoutePublication
	infraServices     []fastletinfra.ServiceEndpoint
	include           bool
	markedUnavailable bool
}

func cloneSandboxSnapshot(sandbox *SandboxMetadata) SandboxMetadata {
	snapshot := *sandbox
	snapshot.InfraServices = slices.Clone(sandbox.InfraServices)
	return snapshot
}

func isInfraPendingPhase(phase string) bool {
	return phase == sandboxStateInfraPending || phase == sandboxStateInitializingInfra || phase == sandboxStateInfraUnavailable
}

func (m *SandboxManager) withRouteProbeTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := m.routeProbeTimeout
	if timeout <= 0 {
		timeout = defaultRouteProbeTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

// ReconcileProxyRoutes is invoked after Fastlet Proxy reconnects. It rebuilds
// the volatile RouteStore from runtime-backed manager state and is the only
// operation that restores route readiness after a proxy control disconnect.
func (m *SandboxManager) ReconcileProxyRoutes(ctx context.Context) error {
	if m.routePublisher == nil {
		return nil
	}
	resolved := make(map[*SandboxMetadata]resolvedReconcileRoute)
	initial, pendingInfra := m.collectInitialReconcileCandidates()
	if pendingInfra {
		m.MarkProxyRouteUnavailable()
		return fmt.Errorf("reconcile proxy routes: %w", ErrInfraUnavailable)
	}
	if len(initial) > 0 {
		if err := m.probeReconcileCandidates(ctx, initial, resolved); err != nil {
			m.MarkProxyRouteUnavailable()
			return err
		}
	}
	for range maxReconcileConvergencePasses {
		m.routeMu.Lock()
		publications, publishedOwners, missing, pendingInfra := m.planReconcileCommit(resolved)
		if pendingInfra {
			m.routeMu.Unlock()
			m.MarkProxyRouteUnavailable()
			return fmt.Errorf("reconcile proxy routes: %w", ErrInfraUnavailable)
		}
		if len(missing) == 0 {
			if err := m.routePublisher.ReconcileRoutes(ctx, publications); err != nil {
				m.routeMu.Unlock()
				m.MarkProxyRouteUnavailable()
				return err
			}
			completed := m.completeReconciledSandboxes(publishedOwners)
			m.routeMu.Unlock()
			m.runReconciledCompletionHooks(ctx, completed)
			return nil
		}
		m.routeMu.Unlock()
		if err := m.probeReconcileCandidates(ctx, missing, resolved); err != nil {
			m.MarkProxyRouteUnavailable()
			return err
		}
	}
	m.MarkProxyRouteUnavailable()
	return fmt.Errorf("reconcile proxy routes: sandbox inventory did not stabilize")
}

func (m *SandboxManager) collectInitialReconcileCandidates() ([]reconcileCandidate, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	candidates := make([]reconcileCandidate, 0, len(m.sandboxes))
	for _, sandbox := range m.sandboxes {
		if sandbox.RecoveryRequired && !sandbox.BootRecoveryPending {
			return nil, true
		}
		if !m.runtimeWorkAllowedLocked(sandbox) {
			continue
		}
		if isInfraPendingPhase(sandbox.Phase) {
			return nil, true
		}
		candidates = append(candidates, reconcileCandidate{
			owner:    sandbox,
			snapshot: cloneSandboxSnapshot(sandbox),
		})
	}
	return candidates, false
}

func (m *SandboxManager) probeReconcileCandidates(
	ctx context.Context,
	candidates []reconcileCandidate,
	resolved map[*SandboxMetadata]resolvedReconcileRoute,
) error {
	if len(candidates) == 0 {
		return nil
	}
	batchCtx, cancelBatch := context.WithCancel(ctx)
	defer cancelBatch()

	type probeOutcome struct {
		ran   bool
		entry resolvedReconcileRoute
	}
	outcomes := make([]probeOutcome, len(candidates))
	jobs := make(chan int, len(candidates))
	for i := range candidates {
		jobs <- i
	}
	close(jobs)

	var (
		errMu    sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancelBatch()
	}

	workers := min(len(candidates), reconcileProbeConcurrency)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if batchCtx.Err() != nil {
					return
				}
				candidate := &candidates[idx]
				m.mu.RLock()
				allowed := m.runtimeWorkAllowedLocked(candidate.owner)
				m.mu.RUnlock()
				if !allowed {
					continue
				}
				publication, include, markedUnavailable, err := m.resolveReconcileRoute(batchCtx, &candidate.snapshot)
				if err != nil {
					recordErr(err)
					return
				}
				outcomes[idx] = probeOutcome{
					ran: true,
					entry: resolvedReconcileRoute{
						publication:       publication,
						infraServices:     candidate.snapshot.InfraServices,
						include:           include,
						markedUnavailable: markedUnavailable,
					},
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, outcome := range outcomes {
		if outcome.ran {
			resolved[candidates[i].owner] = outcome.entry
		}
	}
	return nil
}

func (m *SandboxManager) planReconcileCommit(
	resolved map[*SandboxMetadata]resolvedReconcileRoute,
) (publications []RoutePublication, publishedOwners []*SandboxMetadata, missing []reconcileCandidate, pendingInfra bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, sandbox := range m.sandboxes {
		if sandbox.RecoveryRequired {
			if sandbox.BootRecoveryPending && runtimeLiveRecoveryPhase(sandbox.Phase) {
				publications = append(publications, suspendedRoutePublication(sandbox.Config.Identity))
			} else if !sandbox.BootRecoveryPending {
				return nil, nil, nil, true
			}
			continue
		}
		if sandbox.Phase == sandboxStateRuntimeUnavailable {
			// Keep an unverified live attempt reversibly suspended so
			// ReconcileRoutes never tombstones its RouteGeneration.
			publications = append(publications, suspendedRoutePublication(sandbox.Config.Identity))
			continue
		}
		if !m.runtimeWorkAllowedLocked(sandbox) {
			continue
		}
		if isInfraPendingPhase(sandbox.Phase) {
			return nil, nil, nil, true
		}
		entry, ok := resolved[sandbox]
		if !ok || entry.markedUnavailable || !slices.Equal(entry.infraServices, sandbox.InfraServices) {
			missing = append(missing, reconcileCandidate{
				owner:    sandbox,
				snapshot: cloneSandboxSnapshot(sandbox),
			})
			continue
		}
		if !entry.include {
			continue
		}
		publications = append(publications, entry.publication)
		if !entry.publication.Suspended {
			publishedOwners = append(publishedOwners, sandbox)
		}
	}
	return publications, publishedOwners, missing, false
}

func (m *SandboxManager) completeReconciledSandboxes(publishedOwners []*SandboxMetadata) []reconciledSandbox {
	var completed []reconciledSandbox
	m.mu.Lock()
	defer m.mu.Unlock()
	readinessChanged := !m.routeReady
	for _, sandbox := range publishedOwners {
		uid := sandbox.Config.Identity.SandboxUID
		if m.sandboxes[uid] != sandbox || !m.runtimeWorkAllowedLocked(sandbox) || (sandbox.Phase != sandboxStateRoutePending && sandbox.Phase != sandboxStateRouteUnavailable) {
			continue
		}
		hasActions := len(sandbox.ActionBindingStatuses) > 0
		if !hasActions {
			sandbox.Phase = sandboxStateRunning
			m.recordDiagnosticLocked(uid, "info", "fastlet", sandboxStateRunning, "runtime, private network, Infra Components, proxy route, and Sandbox Actions are ready")
			klog.InfoS("sandbox data plane ready; route published", "sandboxID", uid)
			readinessChanged = true
		} else {
			sandbox.Phase = sandboxStatePublishingRoute
		}
		completed = append(completed, reconciledSandbox{
			metadata:   sandbox,
			identity:   sandbox.Config.Identity,
			hasActions: hasActions,
		})
	}
	m.routeReady = true
	if readinessChanged {
		m.signalReadinessChangedLocked()
	}
	return completed
}

func (m *SandboxManager) runReconciledCompletionHooks(ctx context.Context, completed []reconciledSandbox) {
	for _, entry := range completed {
		hookCtx, cancel := context.WithTimeout(
			observability.WithIdentity(context.WithoutCancel(ctx), runtimeIdentity(entry.identity)),
			5*time.Second,
		)
		m.recordActionHook(hookCtx, entry.metadata, actionapi.LifecycleHookDataPlaneReady, 2)
		cancel()
		if entry.hasActions {
			m.promoteDataPlaneReadyActions(entry.metadata)
		}
	}
}

func (m *SandboxManager) MarkProxyRouteUnavailable() {
	if m.routePublisher == nil {
		return
	}
	m.mu.Lock()
	m.routeReady = false
	ch := m.routeUnavailableCh
	m.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// RouteReady reports whether the Fastlet Proxy route store is currently synced.
func (m *SandboxManager) RouteReady() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.routePublisher == nil || m.routeReady
}

// RouteUnavailableNotify returns a buffered channel signaled whenever
// MarkProxyRouteUnavailable revokes Pod-wide route readiness.
func (m *SandboxManager) RouteUnavailableNotify() <-chan struct{} {
	return m.routeUnavailableCh
}

// isSandboxScopedRouteError reports whether a route publication error belongs
// solely to the target Sandbox (runtime already absent/exited or work canceled
// during teardown) rather than a Pod-wide proxy control-plane failure.
func (m *SandboxManager) isSandboxScopedRouteError(err error, metadata *SandboxMetadata) bool {
	if errors.Is(err, ErrSandboxNotFound) || errors.Is(err, runtimecontract.ErrRuntimeCapabilityUnavailable) {
		return true
	}
	if errors.Is(err, context.Canceled) {
		m.mu.RLock()
		stopped := !m.runtimeWorkAllowedLocked(metadata)
		m.mu.RUnlock()
		return stopped
	}
	return false
}

func (m *SandboxManager) suspendUnresponsiveReconcileRoute(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	err error,
) RoutePublication {
	msg := fmt.Sprintf("runtime access probe timed out: %v", err)
	m.markRuntimeUnavailable(ctx, identity.SandboxUID, identity, msg, false)
	klog.FromContext(ctx).Info("suspending proxy route during reconciliation for unresponsive Sandbox",
		"sandboxUID", identity.SandboxUID, "err", err)
	return suspendedRoutePublication(identity)
}

// resolveReconcileRoute builds the route publication for one Sandbox during
// bulk proxy reconciliation. An instance-scoped runtime ineligibility (exited,
// unresponsive, or unverified attempt) omits or suspends only that Sandbox so
// healthy siblings keep their routes, while systemic network/runtime failures
// still fail closed.
func (m *SandboxManager) resolveReconcileRoute(ctx context.Context, snapshot *SandboxMetadata) (RoutePublication, bool, bool, error) {
	probeCtx, cancelProbe := m.withRouteProbeTimeout(ctx)
	publication, err := m.routePublication(probeCtx, snapshot)
	if err == nil {
		cancelProbe()
		return publication, true, false, nil
	}
	probeTimedOut := ctx.Err() == nil && (errors.Is(probeCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded))
	cancelProbe()
	if ctx.Err() != nil {
		return RoutePublication{}, false, false, ctx.Err()
	}
	identity := snapshot.Config.Identity
	if probeTimedOut && !errors.Is(err, ErrSandboxNotFound) {
		return m.suspendUnresponsiveReconcileRoute(ctx, identity, err), true, true, nil
	}
	if !errors.Is(err, runtimecontract.ErrRuntimeCapabilityUnavailable) && !errors.Is(err, ErrSandboxNotFound) {
		return RoutePublication{}, false, false, err
	}
	inspectCtx, cancelInspect := m.withRouteProbeTimeout(ctx)
	inspected, inspectErr := m.runtime.InspectSandbox(inspectCtx, identity)
	inspectTimedOut := inspectErr != nil && ctx.Err() == nil && (errors.Is(inspectCtx.Err(), context.DeadlineExceeded) || errors.Is(inspectErr, context.DeadlineExceeded))
	cancelInspect()
	if ctx.Err() != nil {
		return RoutePublication{}, false, false, ctx.Err()
	}
	if errors.Is(inspectErr, ErrSandboxNotFound) || (inspectErr != nil && errors.Is(err, ErrSandboxNotFound)) {
		klog.FromContext(ctx).Info("skipping proxy route reconciliation for absent Sandbox",
			"sandboxUID", identity.SandboxUID, "err", err)
		return RoutePublication{}, false, false, nil
	}
	if inspectTimedOut {
		return m.suspendUnresponsiveReconcileRoute(ctx, identity, inspectErr), true, true, nil
	}
	if inspectErr != nil || inspected == nil {
		return RoutePublication{}, false, false, err
	}
	return m.classifyInspectedReconcileRoute(ctx, identity, inspected, err)
}

func (m *SandboxManager) classifyInspectedReconcileRoute(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	inspected *runtimecontract.Sandbox,
	probeErr error,
) (RoutePublication, bool, bool, error) {
	if inspected.RecoveryRequired {
		if inspected.BootRecoveryPending {
			return suspendedRoutePublication(identity), true, false, nil
		}
		return RoutePublication{}, false, false, fmt.Errorf("reconcile proxy routes: %w", ErrInfraUnavailable)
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
		return RoutePublication{}, false, false, nil
	}
	if !inspected.Observation.VerifiedRunning() {
		msg := inspected.Observation.Message
		if msg == "" {
			msg = string(inspected.Observation.State)
		}
		m.markRuntimeUnavailable(ctx, identity.SandboxUID, identity, msg, false)
		klog.FromContext(ctx).Info("suspending proxy route during reconciliation for unverified Sandbox",
			"sandboxUID", identity.SandboxUID, "observation", inspected.Observation.State)
		return suspendedRoutePublication(identity), true, true, nil
	}
	return RoutePublication{}, false, false, probeErr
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
	m.mu.RLock()
	if !m.runtimeWorkAllowedLocked(metadata) {
		m.mu.RUnlock()
		return fmt.Errorf("Sandbox is no longer accepting route publication")
	}
	snapshot := cloneSandboxSnapshot(metadata)
	m.mu.RUnlock()
	probeCtx, cancelProbe := m.withRouteProbeTimeout(ctx)
	publication, err := m.routePublication(probeCtx, &snapshot)
	probeTimedOut := ctx.Err() == nil && (errors.Is(probeCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded))
	cancelProbe()
	if err != nil {
		if !m.isSandboxScopedRouteError(err, metadata) && !probeTimedOut {
			m.MarkProxyRouteUnavailable()
		}
		return err
	}
	m.routeMu.Lock()
	defer m.routeMu.Unlock()
	m.mu.RLock()
	if !m.runtimeWorkAllowedLocked(metadata) || !slices.Equal(snapshot.InfraServices, metadata.InfraServices) {
		m.mu.RUnlock()
		return fmt.Errorf("Sandbox is no longer accepting route publication")
	}
	m.mu.RUnlock()
	if publisher, ok := m.routePublisher.(dataplane.RecoveryRoutePublisher); ok {
		if err := publisher.ResumeRoute(ctx, publication); err != nil {
			if !m.isSandboxScopedRouteError(err, metadata) {
				m.MarkProxyRouteUnavailable()
			}
			return err
		}
	}
	if err := m.routePublisher.ApplyRoute(ctx, publication); err != nil {
		if !m.isSandboxScopedRouteError(err, metadata) {
			m.MarkProxyRouteUnavailable()
		}
		return err
	}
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
	return m.routePublisher.RemoveRoute(ctx, publication)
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
	return m.suspendRoute(ctx, suspendedRoutePublication(identity))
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
