package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/observability"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type dataPlaneWorker struct {
	metadata *SandboxMetadata
	cancel   context.CancelFunc
	done     chan struct{}
}

const (
	initialDataPlaneRetry  = 100 * time.Millisecond
	maxDataPlaneRetry      = 2 * time.Second
	dataPlaneHealthPeriod  = time.Second
	dataPlaneHealthTimeout = time.Second
)

func (m *SandboxManager) initializeInfraInstance(ctx context.Context, metadata *SandboxMetadata) error {
	m.mu.RLock()
	allowed := m.runtimeWorkAllowedLocked(metadata)
	m.mu.RUnlock()
	if !allowed {
		return errors.New("Sandbox is no longer accepting Infra work")
	}
	if m.infraManager == nil {
		return nil
	}
	var instance fastletinfra.PreparedInstance
	var err error
	identity := metadata.Config.Identity
	network := metadata.Allocation.Network
	if network.IP != "" {
		instance, err = m.infraManager.InitializeInstance(ctx, &metadata.Config, network.IP)
	} else if m.caps.Access != nil {
		var access dataplane.AccessDescriptor
		access, err = m.caps.Access.GetAccessDescriptor(ctx, identity)
		if err == nil {
			switch access.Kind {
			case dataplane.AccessKindDirectIP:
				instance, err = m.infraManager.InitializeInstance(ctx, &metadata.Config, access.Address)
			default:
				err = fmt.Errorf("unsupported Infra access kind %q", access.Kind)
			}
		}
	} else {
		err = errors.New("runtime did not provide an Infra access descriptor")
	}
	m.mu.Lock()
	if !m.runtimeWorkAllowedLocked(metadata) {
		m.mu.Unlock()
		return errors.New("Sandbox changed while Infra Components were initializing")
	}
	metadata.InfraServices = append(metadata.InfraServices[:0], instance.Services...)
	metadata.InfraDiagnostics = append(metadata.InfraDiagnostics[:0], instance.Diagnostics...)
	m.mu.Unlock()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInfraUnavailable, err)
	}
	return nil
}

// startDataPlaneReconcile advances a runtime-ready Sandbox independently from
// the Create RPC. Capacity bounds the number of workers, and the metadata
// pointer plus instance fencing prevents an old worker from mutating a newer
// generation. The worker stays on the starting request's trace only while
// that request is open, so a never-ready Component cannot grow it without bound.
func (m *SandboxManager) startDataPlaneReconcile(ctx context.Context, metadata *SandboxMetadata, started time.Time) { //nolint:gocognit // pre-existing worker lifecycle; refactor tracked separately
	sandboxUID := metadata.Config.Identity.SandboxUID
	m.mu.Lock()
	if m.closing || !m.runtimeWorkAllowedLocked(metadata) ||
		(!dataPlaneWorkPending(metadata.Phase) && !(metadata.Phase == sandboxStateRunning && m.infraManager != nil)) {
		m.mu.Unlock()
		return
	}
	if worker, found := m.dataPlaneWorkers[sandboxUID]; found {
		if worker.metadata == metadata {
			m.mu.Unlock()
			return
		}
		worker.cancel()
	}
	// steadyCtx is the worker's own context; the request lends its span only
	// while it is open, so switching back releases the request-scoped chain.
	steadyCtx, cancel := context.WithCancel(observability.DetachRequest(observability.WithIdentity(ctx, runtimeIdentity(metadata.Config.Identity))))
	requestDone := ctx.Done()
	ctx = observability.InheritTrace(steadyCtx, ctx)
	done := make(chan struct{})
	m.dataPlaneWorkers[sandboxUID] = dataPlaneWorker{metadata: metadata, cancel: cancel, done: done}
	m.mu.Unlock()

	go func() {
		defer func() {
			defer close(done)
			cancel()
			m.mu.Lock()
			if worker, found := m.dataPlaneWorkers[sandboxUID]; found && worker.metadata == metadata {
				delete(m.dataPlaneWorkers, sandboxUID)
			}
			m.mu.Unlock()
		}()

		retryDelay := initialDataPlaneRetry
		readyObserved := false
		for attempt := 1; ; attempt++ {
			if requestDone != nil {
				select {
				case <-requestDone:
					ctx, requestDone = steadyCtx, nil
				default:
				}
			}
			ready, err := m.reconcileDataPlaneOnce(ctx, metadata)
			if ready {
				m.mu.RLock()
				completed := m.runtimeWorkAllowedLocked(metadata) && metadata.Phase == sandboxStateRunning
				m.mu.RUnlock()
				if err == nil && completed {
					if !readyObserved {
						observeDataPlaneReady(m.runtimeName, m.infraRevision, started, nil)
						readyObserved = true
						ctx, requestDone = steadyCtx, nil
					}
					if m.monitorDataPlaneHealth(ctx, metadata) {
						return
					}
					retryDelay = initialDataPlaneRetry
					attempt = 0
					continue
				}
				return
			}
			// The loop only writes in-memory diagnostics; without this line
			// a sandbox flapping between infra/route-unavailable phases is
			// invisible at default verbosity.
			klog.V(2).InfoS("data-plane reconcile attempt failed; retrying",
				"sandboxID", sandboxUID, "attempt", attempt, "retryDelay", retryDelay.String(), "err", err)
			timer := time.NewTimer(retryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			retryDelay = min(retryDelay*2, maxDataPlaneRetry)
		}
	}()
}

// monitorDataPlaneHealth keeps a named component routable only while its
// declared health probe succeeds. It runs locally in the Fastlet and therefore
// does not add Kubernetes watch latency to the data-plane availability signal.
// false means that the data plane was degraded and the caller must reconcile
// Infra readiness and route publication again.
func (m *SandboxManager) monitorDataPlaneHealth(ctx context.Context, metadata *SandboxMetadata) bool {
	if m.infraManager == nil {
		return true
	}
	m.mu.RLock()
	services := slices.Clone(metadata.InfraServices)
	privateIP := metadata.Allocation.Network.IP
	identity := metadata.Config.Identity
	m.mu.RUnlock()
	if len(services) == 0 {
		return true
	}
	needsSandboxIP := anyServiceNeedsSandboxIP(services)
	timer := time.NewTimer(dataPlaneHealthPeriod)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return true
		case <-timer.C:
		}

		m.mu.RLock()
		stillRunning := m.runtimeWorkAllowedLocked(metadata) && metadata.Phase == sandboxStateRunning
		m.mu.RUnlock()
		if !stillRunning {
			return true
		}

		diagnostics, err := m.runSteadyDataPlaneHealthProbe(ctx, identity, services, &privateIP, needsSandboxIP)
		if err != nil {
			if ctx.Err() != nil {
				return true
			}
			m.markDataPlaneUnhealthyWithDiagnostics(metadata, diagnostics, fmt.Errorf("%w: %w", ErrInfraUnavailable, err))
			return false
		}
		timer.Reset(dataPlaneHealthPeriod)
	}
}

func anyServiceNeedsSandboxIP(services []fastletinfra.ServiceEndpoint) bool {
	for _, service := range services {
		if !service.HostProcess {
			return true
		}
	}
	return false
}

func (m *SandboxManager) runSteadyDataPlaneHealthProbe(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	services []fastletinfra.ServiceEndpoint,
	privateIP *string,
	needsSandboxIP bool,
) ([]fastletinfra.ComponentDiagnostic, error) {
	probeContext, cancel := context.WithTimeout(ctx, dataPlaneHealthTimeout)
	defer cancel()
	targetIP := *privateIP
	if needsSandboxIP && targetIP == "" {
		resolvedIP, err := m.resolveSteadyProbeDirectIP(probeContext, identity)
		if err != nil {
			return nil, err
		}
		targetIP = resolvedIP
		*privateIP = resolvedIP
	}
	return m.infraManager.ProbeServices(probeContext, services, targetIP)
}

func (m *SandboxManager) resolveSteadyProbeDirectIP(ctx context.Context, identity fastletapi.SandboxIdentity) (string, error) {
	if m.caps.Access == nil {
		return "", errors.New("runtime did not provide an Infra access descriptor")
	}
	access, err := m.caps.Access.GetAccessDescriptor(ctx, identity)
	if err != nil {
		return "", err
	}
	if access.Kind != dataplane.AccessKindDirectIP {
		return "", fmt.Errorf("unsupported Infra access kind %q", access.Kind)
	}
	return access.Address, nil
}

func (m *SandboxManager) markDataPlaneUnhealthyWithDiagnostics(
	metadata *SandboxMetadata,
	diagnostics []fastletinfra.ComponentDiagnostic,
	healthErr error,
) {
	sandboxUID := metadata.Config.Identity.SandboxUID
	m.mu.Lock()
	if !m.runtimeWorkAllowedLocked(metadata) || metadata.Phase != sandboxStateRunning {
		m.mu.Unlock()
		return
	}
	if len(diagnostics) > 0 {
		metadata.InfraDiagnostics = append(metadata.InfraDiagnostics[:0], diagnostics...)
	}
	metadata.Phase = sandboxStateInfraUnavailable
	m.recordDiagnosticLocked(
		sandboxUID,
		"error",
		"infra",
		sandboxStateInfraUnavailable,
		fmt.Sprintf("Infra Component health changed after readiness: %v", healthErr),
	)
	m.mu.Unlock()

	// Route removal is identity fenced by the publication. Even if removal is
	// temporarily unavailable, the Fastlet state already stops new endpoint
	// resolution and the same worker immediately starts readiness recovery.
	removeContext, cancel := context.WithTimeout(context.Background(), time.Second)
	if err := m.removeRoute(removeContext, metadata); err != nil {
		m.recordDiagnostic(sandboxUID, "error", "route", "route-remove-failed", err.Error())
	}
	cancel()
}

func dataPlaneWorkPending(phase string) bool {
	switch phase {
	case sandboxStateInfraPending, sandboxStateInitializingInfra, sandboxStateInfraUnavailable, sandboxStateRoutePending, sandboxStatePublishingRoute, sandboxStateRouteUnavailable:
		return true
	default:
		return false
	}
}

func (m *SandboxManager) cancelDataPlaneReconcileLocked(metadata *SandboxMetadata) {
	sandboxUID := metadata.Config.Identity.SandboxUID
	worker, found := m.dataPlaneWorkers[sandboxUID]
	if !found || worker.metadata != metadata {
		return
	}
	delete(m.dataPlaneWorkers, sandboxUID)
	worker.cancel()
}

// reconcileDataPlaneOnce performs at most one Infra readiness attempt and one
// route publication attempt. A retryable failure is surfaced through the local
// phase while the runtime remains ready.
func (m *SandboxManager) reconcileDataPlaneOnce(ctx context.Context, metadata *SandboxMetadata) (ready bool, err error) {
	// Recovery callers carry no request identity; logs must still name the
	// Sandbox they converged.
	ctx = observability.WithIdentity(ctx, runtimeIdentity(metadata.Config.Identity))
	sandboxUID := metadata.Config.Identity.SandboxUID
	m.mu.Lock()
	if !m.runtimeWorkAllowedLocked(metadata) {
		m.mu.Unlock()
		return true, nil
	}
	switch metadata.Phase {
	case sandboxStateRunning:
		m.mu.Unlock()
		return true, nil
	case sandboxStateInfraPending, sandboxStateInfraUnavailable:
		metadata.Phase = sandboxStateInitializingInfra
		m.mu.Unlock()
	case sandboxStateRoutePending, sandboxStateRouteUnavailable:
		m.mu.Unlock()
		return m.publishDataPlaneRoute(ctx, metadata)
	case sandboxStateActionPending, sandboxStateActionUnavailable:
		m.mu.Unlock()
		return true, nil
	case sandboxStateTerminating, sandboxStateDeleteFailed, sandboxStateCreateCleanup, sandboxStateCreateCleanupFailed:
		m.mu.Unlock()
		return true, ctx.Err()
	case sandboxStateInitializingInfra, sandboxStatePublishingRoute:
		// Another recovery/reconnect path owns the transition.
		m.mu.Unlock()
		return false, nil
	default:
		phase := metadata.Phase
		m.mu.Unlock()
		return true, fmt.Errorf("runtime is in non-reconcilable phase %s", phase)
	}

	infraErr := m.initializeInfraInstance(ctx, metadata)
	m.mu.Lock()
	if !m.runtimeWorkAllowedLocked(metadata) || metadata.Phase != sandboxStateInitializingInfra {
		m.mu.Unlock()
		return true, nil
	}
	if infraErr != nil {
		metadata.Phase = sandboxStateInfraUnavailable
		m.recordDiagnosticLocked(sandboxUID, "error", "infra", sandboxStateInfraUnavailable, infraErr.Error())
		m.mu.Unlock()
		return false, infraErr
	}
	metadata.Phase = sandboxStateRoutePending
	m.recordDiagnosticLocked(sandboxUID, "info", "infra", sandboxStateRoutePending, "required Infra Components are ready; proxy route publication continues asynchronously")
	m.mu.Unlock()
	return m.publishDataPlaneRoute(ctx, metadata)
}

func (m *SandboxManager) publishDataPlaneRoute(ctx context.Context, metadata *SandboxMetadata) (bool, error) {
	sandboxUID := metadata.Config.Identity.SandboxUID
	m.mu.Lock()
	if !m.runtimeWorkAllowedLocked(metadata) {
		m.mu.Unlock()
		return true, nil
	}
	if metadata.Phase != sandboxStateRoutePending && metadata.Phase != sandboxStateRouteUnavailable {
		done := !dataPlaneWorkPending(metadata.Phase)
		m.mu.Unlock()
		return done, nil
	}
	metadata.Phase = sandboxStatePublishingRoute
	m.mu.Unlock()

	publishErr := m.publishRoute(ctx, metadata)
	routeApplied := publishErr == nil
	if publishErr == nil && m.routePublisher != nil {
		m.mu.RLock()
		restoreSnapshot := !m.routeReady
		m.mu.RUnlock()
		if restoreSnapshot {
			publishErr = m.ReconcileProxyRoutes(ctx)
		}
	}
	m.mu.Lock()
	if !m.runtimeWorkAllowedLocked(metadata) || metadata.Phase != sandboxStatePublishingRoute {
		m.mu.Unlock()
		if routeApplied {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			if removeErr := m.removeRoute(cleanupCtx, metadata); removeErr != nil {
				klog.V(2).InfoS("stale route removal after reconcile race failed", "sandboxID", sandboxUID, "err", removeErr)
			}
			cancel()
		}
		return true, nil
	}
	if publishErr != nil {
		metadata.Phase = sandboxStateRouteUnavailable
		m.recordDiagnosticLocked(sandboxUID, "error", "route", sandboxStateRouteUnavailable, publishErr.Error())
		m.mu.Unlock()
		return false, publishErr
	}
	hasActions := len(metadata.ActionBindingStatuses) > 0
	if !hasActions {
		metadata.Phase = sandboxStateRunning
		m.recordDiagnosticLocked(sandboxUID, "info", "fastlet", sandboxStateRunning, "runtime, private network, Infra Components, proxy route, and Sandbox Actions are ready")
		klog.InfoS("sandbox data plane ready; route published", "sandboxID", sandboxUID)
		m.signalReadinessChangedLocked()
	}
	m.mu.Unlock()
	m.recordActionHook(ctx, metadata, actionapi.LifecycleHookDataPlaneReady, 2)
	if hasActions {
		m.promoteDataPlaneReadyActions(metadata)
	}
	return true, nil
}

func actionStatusesReady(statuses []fastletapi.ActionBindingStatus) bool {
	for _, status := range statuses {
		if status.State != string(apiv1alpha2.ActionReady) {
			return false
		}
	}
	return true
}

// ReconcilePendingInfra is called after profile artifacts become Prepared and
// on subsequent recovery retries. New Create calls use the asynchronous worker
// above and never wait for this method.
func (m *SandboxManager) ReconcilePendingInfra(ctx context.Context) error {
	m.mu.RLock()
	pending := make([]*SandboxMetadata, 0)
	for _, metadata := range m.sandboxes {
		if dataPlaneWorkPending(metadata.Phase) {
			pending = append(pending, metadata)
		}
	}
	m.mu.RUnlock()
	var result error
	for _, metadata := range pending {
		ready, err := m.reconcileDataPlaneOnce(ctx, metadata)
		if err != nil {
			result = errors.Join(result, fmt.Errorf("sandbox %s: %w", metadata.Config.Identity.SandboxUID, err))
		} else if !ready {
			result = errors.Join(result, fmt.Errorf("sandbox %s data plane is still initializing", metadata.Config.Identity.SandboxUID))
		}
	}
	m.mu.RLock()
	running := make([]*SandboxMetadata, 0, len(m.sandboxes))
	for _, metadata := range m.sandboxes {
		if metadata.Phase == sandboxStateRunning && m.infraManager != nil {
			running = append(running, metadata)
		}
	}
	m.mu.RUnlock()
	for _, metadata := range running {
		m.startDataPlaneReconcile(ctx, metadata, time.Now())
	}
	return result
}
