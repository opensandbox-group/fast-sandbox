package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/klog/v2"

	fastletcache "fast-sandbox/internal/fastlet/cache"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	// 4 x 30s (120s) covers a 90s overlaybd-ublkd / janitor rolling restart window.
	reapAttemptTimeout         = 30 * time.Second
	reapMaxAttempts            = 4
	reapingResourceWaitTimeout = 2 * time.Second
	reapingResourcePollTick    = 10 * time.Millisecond
)

var (
	reapRetryBackoff = []time.Duration{
		100 * time.Millisecond,
		250 * time.Millisecond,
		500 * time.Millisecond,
	}
	reapShutdownGraceTimeout = 5 * time.Second
)

type reapingEntry struct {
	identity fastletapi.SandboxIdentity
	done     chan struct{}
	err      error
}

// tryReleasePausedSync executes the fast synchronous release path for a
// checkpointed Sandbox: confirm strict Action retirement, remove the proxy
// route, stop the VMM and persist InstancePhaseReaping, release admission
// capacity, and hand resource reclamation to a background reaper goroutine.
func (m *SandboxManager) tryReleasePausedSync(
	ctx context.Context,
	sandboxUID string,
	metadata *SandboxMetadata,
	strictActions, wasCreating bool,
) (*fastletapi.DeleteSandboxResponse, bool, error) {
	if metadata == nil {
		admission, _, _ := m.State()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, RuntimeReleased: true}, true, nil
	}
	reaperCap := m.caps.AsyncReaper
	if reaperCap == nil || wasCreating {
		return nil, false, nil
	}

	m.mu.Lock()
	if m.sandboxes[sandboxUID] != metadata {
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, RuntimeReleased: true}, true, nil
	}
	if m.terminalFailureWorkers[sandboxUID] == metadata || m.deleteWorkers[sandboxUID] != nil {
		m.mu.Unlock()
		return nil, false, nil
	}
	m.deleteWorkers[sandboxUID] = metadata
	delete(m.createDeletePending, sandboxUID)
	if strictActions {
		metadata.Phase = sandboxStateDeleting
	}
	m.mu.Unlock()

	detached := false
	defer func() {
		if detached {
			return
		}
		m.mu.Lock()
		if m.deleteWorkers[sandboxUID] == metadata {
			delete(m.deleteWorkers, sandboxUID)
		}
		m.mu.Unlock()
	}()

	if failure := m.confirmStrictActionRetiredForFastRelease(ctx, sandboxUID, metadata, strictActions); failure != nil {
		admission, _, _ := m.State()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, true, failure
	}
	if routeErr := m.removeRoute(ctx, metadata); routeErr != nil {
		m.markFastReleaseFailed(sandboxUID, metadata, "route", routeErr)
		failure := fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, fmt.Sprintf("remove Fastlet Proxy route: %v", routeErr), true, routeErr)
		admission, _, _ := m.State()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, true, failure
	}
	if stopErr := reaperCap.StopAndMarkReaping(ctx, metadata.Config.Identity); stopErr != nil {
		m.markFastReleaseFailed(sandboxUID, metadata, "runtime", stopErr)
		failure := fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, fmt.Sprintf("stop paused runtime for reaping: %v", stopErr), true, stopErr)
		admission, _, _ := m.State()
		return &fastletapi.DeleteSandboxResponse{Admission: admission, Error: failure}, true, failure
	}

	reaper := &reapingEntry{
		identity: metadata.Config.Identity,
		done:     make(chan struct{}),
	}
	m.mu.Lock()
	if m.deleteWorkers[sandboxUID] == metadata {
		delete(m.deleteWorkers, sandboxUID)
	}
	detached = true
	if m.sandboxes[sandboxUID] == metadata {
		identity := metadata.Config.Identity
		m.recordTombstoneLocked(fastletapi.SandboxIdentity{
			SandboxUID: sandboxUID, InstanceGeneration: identity.InstanceGeneration,
			RuntimeInstanceID: identity.RuntimeInstanceID, AssignmentAttempt: identity.AssignmentAttempt,
			FastletPodUID: identity.FastletPodUID,
		})
		m.removeSandboxLocked(sandboxUID)
		delete(m.runtimeMessages, sandboxUID)
		delete(m.createDeletePending, sandboxUID)
		m.reaping[sandboxUID] = reaper
		m.cacheProtection.Unprotect(metadata.Config.Desired.Image, fastletcache.ProtectActive)
		m.cacheProtection.ProtectHotUntil(metadata.Config.Desired.Image, m.clock.Now().Add(time.Hour))
		m.recordDiagnosticLocked(sandboxUID, "info", "fastlet", "reaping", "proxy route removed, VMM stopped, and admission released; background reaping started")
	} else {
		reaper = nil
	}
	admission := m.admissionStatusLocked()
	m.mu.Unlock()

	if reaper != nil {
		go m.runBackgroundReaper(observability.InheritTrace(observability.DetachRequest(ctx), ctx), sandboxUID, reaper)
	}
	return &fastletapi.DeleteSandboxResponse{Admission: admission, RuntimeReleased: true}, true, nil
}

func (m *SandboxManager) confirmStrictActionRetiredForFastRelease(
	ctx context.Context,
	sandboxUID string,
	metadata *SandboxMetadata,
	strictActions bool,
) *fastletapi.FastletError {
	if !strictActions {
		return nil
	}
	var err error
	if m.actionManager == nil {
		err = errors.New("strict Action Handler is unavailable; runtime cleanup is blocked")
	} else {
		confirmCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = m.actionManager.ConfirmOwnerRetired(confirmCtx, actionAttachment(metadata))
		cancel()
	}
	if err != nil {
		m.markFastReleaseFailed(sandboxUID, metadata, "action", err)
		return fastletErrorWithCause(fastletapi.ErrorActionUnavailable, fmt.Sprintf("strict Action owner retirement unconfirmed: %v", err), true, err)
	}
	return nil
}

func (m *SandboxManager) markFastReleaseFailed(sandboxUID string, metadata *SandboxMetadata, component string, err error) {
	m.mu.Lock()
	if m.sandboxes[sandboxUID] == metadata {
		metadata.Phase = sandboxStateDeleteFailed
		m.recordDiagnosticLocked(sandboxUID, "error", component, sandboxStateDeleteFailed, err.Error())
	}
	m.mu.Unlock()
	klog.ErrorS(err, "fast paused runtime release failed; retaining admission capacity", "sandboxID", sandboxUID, "component", component)
}

func (m *SandboxManager) runBackgroundReaper(ctx context.Context, sandboxUID string, reaper *reapingEntry) {
	ctx = observability.WithIdentity(ctx, runtimeIdentity(reaper.identity))
	ctx, span := observability.Start(ctx, "fastlet.delete.reaper")
	var lastErr error
	defer func() {
		observability.End(span, lastErr)
		m.mu.Lock()
		if lastErr == nil {
			if m.reaping[sandboxUID] == reaper {
				delete(m.reaping, sandboxUID)
			}
			m.recordDiagnosticLocked(sandboxUID, "info", "fastlet", "reaped", "background runtime resource reclamation completed")
		} else {
			reaper.err = lastErr
			m.recordDiagnosticLocked(sandboxUID, "error", "runtime", "reap-failed", lastErr.Error())
		}
		m.notifyReapingChangedLocked()
		m.mu.Unlock()
		close(reaper.done)
		if lastErr != nil {
			klog.FromContext(ctx).Error(lastErr, "background paused runtime reaping failed; deferred to next create or restart recovery", "sandboxID", sandboxUID)
		} else {
			klog.FromContext(ctx).Info("background paused runtime reaping completed", "sandboxID", sandboxUID)
		}
	}()

	reaperCap := m.caps.AsyncReaper
	if reaperCap == nil {
		return
	}
	for attempt := range reapMaxAttempts {
		if attempt > 0 {
			delay := reapRetryBackoff[min(attempt-1, len(reapRetryBackoff)-1)]
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				lastErr = ctx.Err()
				return
			case <-timer.C:
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, reapAttemptTimeout)
		err := reaperCap.ReapSandbox(attemptCtx, reaper.identity)
		cancel()
		if err == nil {
			lastErr = nil
			return
		}
		lastErr = err
	}
}

func (m *SandboxManager) notifyReapingChangedLocked() {
	if m.reapingChanged != nil {
		close(m.reapingChanged)
	}
	m.reapingChanged = make(chan struct{})
}

type pendingReaperLaunch struct {
	sandboxUID string
	entry      *reapingEntry
}

// retryFailedReapersLocked replaces any finished-with-error reaping entries so
// a pool drain retries transient cleanup failures instead of blocking forever.
func (m *SandboxManager) retryFailedReapersLocked() []pendingReaperLaunch {
	if m.caps.AsyncReaper == nil || len(m.reaping) == 0 {
		return nil
	}
	var launches []pendingReaperLaunch
	for uid, entry := range m.reaping {
		select {
		case <-entry.done:
		default:
			continue
		}
		if entry.err == nil {
			delete(m.reaping, uid)
			continue
		}
		replacement := &reapingEntry{
			identity: entry.identity,
			done:     make(chan struct{}),
		}
		m.reaping[uid] = replacement
		launches = append(launches, pendingReaperLaunch{sandboxUID: uid, entry: replacement})
	}
	return launches
}

func (m *SandboxManager) launchBackgroundReapers(launches []pendingReaperLaunch) {
	for _, item := range launches {
		go m.runBackgroundReaper(context.Background(), item.sandboxUID, item.entry)
	}
}

// activeReaperDoneChannels snapshots completion channels of in-flight
// background reapers so Close can await them during graceful shutdown.
func (m *SandboxManager) activeReaperDoneChannels() []chan struct{} {
	m.mu.RLock()
	active := make([]chan struct{}, 0, len(m.reaping))
	for _, entry := range m.reaping {
		select {
		case <-entry.done:
		default:
			active = append(active, entry.done)
		}
	}
	m.mu.RUnlock()
	return active
}

func waitDoneChannelsWithTimeout(channels []chan struct{}, timeout time.Duration) bool {
	if len(channels) == 0 {
		return true
	}
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for _, done := range channels {
		select {
		case <-done:
		case <-timer.C:
			return false
		}
	}
	return true
}

// awaitReapingForCreate serializes an immediate same-UID Create/Resume behind
// any still-running background reaper for the prior incarnation, and briefly
// awaits in-flight reapers when a full-capacity Fastlet is waiting on a clean
// network slot to replenish.
func (m *SandboxManager) awaitReapingForCreate(ctx context.Context, sandboxUID string) *fastletapi.FastletError {
	if failure := m.awaitSameUIDReaper(ctx, sandboxUID); failure != nil {
		return failure
	}
	if !m.runtimeResourceAvailable() {
		m.awaitReapingNetworkSlot(ctx)
	}
	return nil
}

func (m *SandboxManager) awaitSameUIDReaper(ctx context.Context, sandboxUID string) *fastletapi.FastletError {
	for {
		m.mu.Lock()
		reaper := m.reaping[sandboxUID]
		m.mu.Unlock()
		if reaper == nil {
			return nil
		}
		select {
		case <-reaper.done:
		case <-ctx.Done():
			return fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, "timed out waiting for prior incarnation teardown", true, ctx.Err())
		}
		m.mu.Lock()
		stillSame := m.reaping[sandboxUID] == reaper
		reapErr := reaper.err
		m.mu.Unlock()
		if !stillSame || reapErr == nil {
			continue
		}
		// Previous background reap failed: retry synchronously before allowing
		// a new attempt to touch the same sandbox directories or devices.
		reaperCap := m.caps.AsyncReaper
		if reaperCap == nil {
			return fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, "prior incarnation teardown failed", true, reapErr)
		}
		if retryErr := reaperCap.ReapSandbox(ctx, reaper.identity); retryErr != nil {
			return fastletErrorWithCause(fastletapi.ErrorRuntimeUnavailable, fmt.Sprintf("prior incarnation teardown retry failed: %v", retryErr), true, retryErr)
		}
		m.mu.Lock()
		if m.reaping[sandboxUID] == reaper {
			delete(m.reaping, sandboxUID)
		}
		m.mu.Unlock()
		return nil
	}
}

func (m *SandboxManager) awaitReapingNetworkSlot(ctx context.Context) {
	deadline := time.NewTimer(reapingResourceWaitTimeout)
	defer deadline.Stop()
	sawActive := false
	for {
		if m.runtimeResourceAvailable() {
			return
		}
		m.mu.RLock()
		hasActive := false
		for _, entry := range m.reaping {
			select {
			case <-entry.done:
			default:
				hasActive = true
			}
			if hasActive {
				break
			}
		}
		changed := m.reapingChanged
		m.mu.RUnlock()
		if !hasActive {
			if !sawActive {
				return
			}
			// An active reaper just released its network slot; give async slot
			// replenishment a brief window before returning to admission.
			tick := time.NewTimer(reapingResourcePollTick)
			select {
			case <-tick.C:
			case <-deadline.C:
				tick.Stop()
				return
			case <-ctx.Done():
				tick.Stop()
				return
			}
			if m.runtimeResourceAvailable() {
				return
			}
			return
		}
		sawActive = true
		tick := time.NewTimer(reapingResourcePollTick)
		select {
		case <-changed:
			tick.Stop()
		case <-tick.C:
		case <-deadline.C:
			tick.Stop()
			return
		case <-ctx.Done():
			tick.Stop()
			return
		}
	}
}
