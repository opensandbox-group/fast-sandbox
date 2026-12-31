package fastletcontrol

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	clientgocache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/fastletsettings"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	// fastletAppLabelValue is the "app" label value marking a Pod as a platform-managed Fastlet.
	fastletAppLabelValue          = "sandbox-fastlet"
	defaultHeartbeatInterval      = 20 * time.Second
	defaultReadinessRetryInterval = time.Second
	defaultRecoveryProbeInterval  = time.Second
	defaultRequestTimeout         = 5 * time.Second
	defaultInitialSyncTimeout     = 10 * time.Second
	defaultInitialProbeTimeout    = 2 * time.Second
	defaultMaxConcurrent          = 8
)

var (
	_ ctrlmanager.Runnable               = (*Loop)(nil)
	_ ctrlmanager.LeaderElectionRunnable = (*Loop)(nil)
)

type HeartbeatClient interface {
	Heartbeat(ctx context.Context, fastletIP string, req *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error)
}

// Loop gets membership from the shared Kubernetes Pod informer and probes only
// those watched endpoints at a low-frequency, jittered, bounded concurrency.
// It never lists every Pod on each heartbeat cycle.
type Loop struct {
	Cache                  ctrlcache.Cache
	Registry               *placement.InMemoryRegistry
	FastletClient          HeartbeatClient
	Interval               time.Duration
	ReadinessRetryInterval time.Duration
	RecoveryProbeInterval  time.Duration
	RequestTimeout         time.Duration
	InitialSyncTimeout     time.Duration
	InitialProbeTimeout    time.Duration
	MaxConcurrent          int

	probeSemaphore   chan struct{}
	readinessProbeMu sync.Mutex
	readinessProbes  map[placement.FastletID]string

	setupMu         sync.Mutex
	podInformer     ctrlcache.Informer
	handlerReg      clientgocache.ResourceEventHandlerRegistration
	liveProbing     atomic.Bool
	liveCtxMu       sync.RWMutex
	liveCtx         context.Context
	initialSyncDone atomic.Bool
	bgMu            sync.Mutex
	stopping        bool
	bgWG            sync.WaitGroup
}

func NewLoop(cache ctrlcache.Cache, registry *placement.InMemoryRegistry, fastletClient HeartbeatClient) *Loop {
	return &Loop{
		Cache:                  cache,
		Registry:               registry,
		FastletClient:          fastletClient,
		Interval:               defaultHeartbeatInterval,
		ReadinessRetryInterval: defaultReadinessRetryInterval,
		RecoveryProbeInterval:  defaultRecoveryProbeInterval,
		RequestTimeout:         defaultRequestTimeout,
		InitialSyncTimeout:     defaultInitialSyncTimeout,
		InitialProbeTimeout:    defaultInitialProbeTimeout,
		MaxConcurrent:          defaultMaxConcurrent,
	}
}

// NeedLeaderElection returns false so both active and standby replicas maintain
// fresh Fastlet heartbeat observations and satisfy readiness probes.
func (l *Loop) NeedLeaderElection() bool {
	return false
}

// InitialSyncComplete reports whether the Pod informer handler has synced and
// the bounded initial Fastlet heartbeat discovery pass has finished.
func (l *Loop) InitialSyncComplete() bool {
	return l.initialSyncDone.Load()
}

// RegisterInformer registers the Pod informer and event handler before the
// manager starts its caches so WaitForCacheSync always tracks Fastlet Pods.
func (l *Loop) RegisterInformer(ctx context.Context) error {
	l.setupMu.Lock()
	defer l.setupMu.Unlock()
	if l.handlerReg != nil {
		return nil
	}
	if l.Cache == nil {
		return errors.New("Pod informer cache is required")
	}
	l.ensureProbeSemaphoreLocked()
	informer, err := l.Cache.GetInformer(ctx, &corev1.Pod{})
	if err != nil {
		return fmt.Errorf("get Fastlet Pod informer: %w", err)
	}
	reg, err := informer.AddEventHandler(clientgocache.ResourceEventHandlerFuncs{
		AddFunc: func(object any) {
			l.onPodAdd(object)
			if l.liveProbing.Load() {
				if probeCtx := l.currentLiveContext(); probeCtx != nil {
					if info, ok := probeCandidate(object); ok {
						l.probeAsync(probeCtx, info)
					}
				}
			}
		},
		UpdateFunc: func(previous, current any) {
			l.onPodUpdate(previous, current)
			if l.liveProbing.Load() && shouldProbeUpdate(previous, current) {
				if probeCtx := l.currentLiveContext(); probeCtx != nil {
					if info, ok := probeCandidate(current); ok {
						l.probeAsync(probeCtx, info)
					}
				}
			}
		},
		DeleteFunc: l.onPodDelete,
	})
	if err != nil {
		return fmt.Errorf("register Fastlet Pod informer handler: %w", err)
	}
	l.podInformer = informer
	l.handlerReg = reg
	return nil
}

func (l *Loop) unregisterInformer() {
	l.setupMu.Lock()
	informer := l.podInformer
	reg := l.handlerReg
	l.podInformer = nil
	l.handlerReg = nil
	l.setupMu.Unlock()
	if informer != nil && reg != nil {
		_ = informer.RemoveEventHandler(reg)
	}
}

func (l *Loop) Start(ctx context.Context) error {
	logger := klog.Background().WithName("fastlet-heartbeat-loop")
	l.bgMu.Lock()
	l.stopping = false
	l.bgMu.Unlock()
	if err := l.RegisterInformer(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		logger.Error(err, "Initialize Fastlet heartbeat loop")
		return err
	}
	l.setLiveContext(ctx)
	defer func() {
		l.liveProbing.Store(false)
		l.unregisterInformer()
		l.bgMu.Lock()
		l.stopping = true
		l.bgMu.Unlock()
		l.setLiveContext(nil)
		l.bgWG.Wait()
	}()

	if !l.Cache.WaitForCacheSync(ctx) {
		if ctx.Err() != nil {
			return nil
		}
		logger.Info("pod informer stopped before cache sync")
		return errors.New("pod informer stopped before cache sync")
	}
	if !clientgocache.WaitForCacheSync(ctx.Done(), l.handlerRegistration().HasSynced) {
		if ctx.Err() != nil {
			return nil
		}
		logger.Info("pod informer event handler stopped before sync")
		return errors.New("pod informer event handler stopped before sync")
	}

	l.Registry.SetStaleAfter(3 * l.effectiveInterval())
	// Enable event-driven probing before taking the initial snapshot so no Pod
	// becoming Ready during startup can slip between initialSync and watch updates.
	l.liveProbing.Store(true)

	remaining, retries := l.initialSweep(ctx)
	if ctx.Err() != nil {
		return nil
	}
	if len(remaining) > 0 {
		l.bgWG.Add(1)
		go func() {
			defer l.bgWG.Done()
			l.probeRemaining(ctx, remaining)
			l.scheduleRetries(ctx, retries)
		}()
	} else {
		l.scheduleRetries(ctx, retries)
	}

	l.bgWG.Add(1)
	go func() {
		defer l.bgWG.Done()
		l.runNodeRuntimeRecoveryLoop(ctx)
	}()
	for {
		timer := time.NewTimer(l.nextInterval())
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
			l.syncOnce(ctx)
		}
	}
}

func probeCandidate(object any) (placement.FastletInfo, bool) {
	pod, ok := object.(*corev1.Pod)
	if !ok || pod.Labels["app"] != fastletAppLabelValue {
		return placement.FastletInfo{}, false
	}
	info := fastletInfoFromPod(pod)
	return info, info.PodReady
}

func shouldProbeUpdate(previous, current any) bool {
	oldPod, oldOK := previous.(*corev1.Pod)
	newPod, newOK := current.(*corev1.Pod)
	if !newOK || newPod.Labels["app"] != fastletAppLabelValue {
		return false
	}
	newInfo := fastletInfoFromPod(newPod)
	if !newInfo.PodReady {
		return false
	}
	if !oldOK || oldPod.Labels["app"] != fastletAppLabelValue {
		return true
	}
	oldInfo := fastletInfoFromPod(oldPod)
	return !oldInfo.PodReady || oldInfo.PodUID != newInfo.PodUID || oldInfo.PodIP != newInfo.PodIP ||
		(oldInfo.DrainRequested && !newInfo.DrainRequested)
}

func (l *Loop) onPodUpdate(previous, current any) {
	oldPod, oldOK := previous.(*corev1.Pod)
	newPod, newOK := current.(*corev1.Pod)
	if oldOK && oldPod.Labels["app"] == fastletAppLabelValue &&
		(!newOK || newPod.Labels["app"] != fastletAppLabelValue || newPod.Name != oldPod.Name || newPod.UID != oldPod.UID) {
		l.Registry.RemoveIfPodUID(placement.NewFastletID(oldPod.Namespace, oldPod.Name), string(oldPod.UID))
	}
	if newOK {
		l.onPodAdd(newPod)
	}
}

func (l *Loop) effectiveInterval() time.Duration {
	if l.Interval <= 0 {
		return defaultHeartbeatInterval
	}
	return l.Interval
}

func (l *Loop) effectiveRequestTimeout() time.Duration {
	if l.RequestTimeout <= 0 {
		return defaultRequestTimeout
	}
	return l.RequestTimeout
}

func (l *Loop) effectiveMaxConcurrent() int {
	if l.MaxConcurrent <= 0 {
		return defaultMaxConcurrent
	}
	return l.MaxConcurrent
}

func (l *Loop) effectiveInitialSyncTimeout() time.Duration {
	if l.InitialSyncTimeout <= 0 {
		return defaultInitialSyncTimeout
	}
	return l.InitialSyncTimeout
}

func (l *Loop) effectiveInitialProbeTimeout() time.Duration {
	requestTimeout := l.effectiveRequestTimeout()
	probeTimeout := l.InitialProbeTimeout
	if probeTimeout <= 0 {
		probeTimeout = defaultInitialProbeTimeout
	}
	return min(requestTimeout, probeTimeout)
}

func (l *Loop) ensureProbeSemaphoreLocked() chan struct{} {
	if l.probeSemaphore == nil {
		l.probeSemaphore = make(chan struct{}, l.effectiveMaxConcurrent())
	}
	return l.probeSemaphore
}

func (l *Loop) ensureProbeSemaphore() chan struct{} {
	l.setupMu.Lock()
	defer l.setupMu.Unlock()
	return l.ensureProbeSemaphoreLocked()
}

func (l *Loop) handlerRegistration() clientgocache.ResourceEventHandlerRegistration {
	l.setupMu.Lock()
	defer l.setupMu.Unlock()
	return l.handlerReg
}

func (l *Loop) setLiveContext(ctx context.Context) {
	l.liveCtxMu.Lock()
	l.liveCtx = ctx
	l.liveCtxMu.Unlock()
}

func (l *Loop) currentLiveContext() context.Context {
	l.liveCtxMu.RLock()
	defer l.liveCtxMu.RUnlock()
	return l.liveCtx
}

func (l *Loop) nextInterval() time.Duration {
	return time.Duration(float64(l.effectiveInterval()) * (0.8 + rand.Float64()*0.4)) //nolint:gosec // non-cryptographic jitter for heartbeat probe scheduling
}

func (l *Loop) onPodAdd(object any) {
	pod, ok := object.(*corev1.Pod)
	if !ok || pod.Labels["app"] != fastletAppLabelValue {
		return
	}
	l.Registry.UpsertPod(fastletInfoFromPod(pod))
}

func (l *Loop) onPodDelete(object any) {
	pod, ok := object.(*corev1.Pod)
	if !ok {
		if tombstone, tombstoneOK := object.(clientgocache.DeletedFinalStateUnknown); tombstoneOK {
			pod, ok = tombstone.Obj.(*corev1.Pod)
		}
	}
	if ok && pod.Labels["app"] == fastletAppLabelValue {
		l.Registry.RemoveIfPodUID(placement.NewFastletID(pod.Namespace, pod.Name), string(pod.UID))
	}
}

func fastletInfoFromPod(pod *corev1.Pod) placement.FastletInfo {
	resourceCapacity := placement.ResourceDemand{}
	if encoded := pod.Annotations[fastletsettings.CommitmentCapacityAnnotation]; encoded != "" {
		if decoded, err := fastletsettings.DecodeCommitmentCapacity(encoded); err == nil {
			resourceCapacity.CPU = decoded.CPU
			resourceCapacity.Memory = decoded.Memory
		}
	}
	var poolUID string
	for _, owner := range pod.OwnerReferences {
		if owner.Controller != nil && *owner.Controller && owner.APIVersion == apiv1alpha2.GroupVersion.String() &&
			owner.Kind == "SandboxPool" && owner.Name == pod.Labels["fast-sandbox.io/pool"] {
			poolUID = string(owner.UID)
			break
		}
	}
	return placement.FastletInfo{
		ID: placement.NewFastletID(pod.Namespace, pod.Name), Namespace: pod.Namespace,
		PodName: pod.Name, PodUID: string(pod.UID), PodIP: pod.Status.PodIP,
		NodeName: pod.Spec.NodeName, PoolName: pod.Labels["fast-sandbox.io/pool"],
		PoolUID:                poolUID,
		RuntimeName:            apiv1alpha2.RuntimeName(pod.Labels["fast-sandbox.io/runtime"]),
		RuntimeProfileHash:     pod.Annotations["fast-sandbox.io/runtime-profile-hash"],
		ResourceProfileHash:    pod.Annotations["fast-sandbox.io/resource-profile-hash"],
		InfraRevision:          pod.Annotations["fast-sandbox.io/infra-revision"],
		FastletRevision:        pod.Annotations[placement.AnnotationPodTemplateHash],
		ResourceCapacity:       resourceCapacity,
		DrainRequested:         placement.PodDrainRequested(pod),
		Draining:               placement.PodDrainRequested(pod),
		AwaitingSurgeAdmission: placement.PodAwaitingSurgeAdmission(pod),
		PodReady:               pod.DeletionTimestamp == nil && pod.Status.Phase == corev1.PodRunning && pod.Status.PodIP != "" && podConditionTrue(pod.Status.Conditions, corev1.PodReady),
		PodObservedAt:          time.Now(),
	}
}

func podConditionTrue(conditions []corev1.PodCondition, conditionType corev1.PodConditionType) bool {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (l *Loop) initialProbeCandidates() []placement.FastletInfo {
	all := l.Registry.GetAllFastlets()
	candidates := make([]placement.FastletInfo, 0, len(all))
	for _, info := range all {
		if info.PodReady && info.PodIP != "" {
			candidates = append(candidates, info)
		}
	}
	return candidates
}

type initialSweepStats struct {
	succeeded atomic.Int64
	unsettled atomic.Int64
	failed    atomic.Int64
	mu        sync.Mutex
	aborted   []placement.FastletInfo
	retries   []placement.FastletInfo
}

func (s *initialSweepStats) recordAborted(info placement.FastletInfo) {
	s.mu.Lock()
	s.aborted = append(s.aborted, info)
	s.mu.Unlock()
}

func (s *initialSweepStats) recordRetry(info placement.FastletInfo) {
	if info.DrainRequested {
		return
	}
	s.mu.Lock()
	s.retries = append(s.retries, info)
	s.mu.Unlock()
}

// initialSweep performs one bounded concurrent heartbeat pass over all Ready
// Fastlets already present at cache sync. It returns any candidates cut off by
// the startup budget (remaining) and any failed/unsettled candidates needing
// background retries (retries) so retries never contend on probeSemaphore while
// unprobed healthy Fastlets are still waiting for their first observation.
func (l *Loop) initialSweep(ctx context.Context) (remaining []placement.FastletInfo, retries []placement.FastletInfo) {
	logger := klog.Background().WithName("fastlet-heartbeat-loop")
	candidates := l.initialProbeCandidates()
	if len(candidates) == 0 {
		l.initialSyncDone.Store(true)
		logger.Info("initial fastlet heartbeat discovery completed with no ready fastlets")
		return nil, nil
	}

	sweepCtx, cancel := context.WithTimeout(ctx, l.effectiveInitialSyncTimeout())
	defer cancel()

	probeTimeout := l.effectiveInitialProbeTimeout()
	semaphore := l.ensureProbeSemaphore()
	workerCount := min(l.effectiveMaxConcurrent(), len(candidates))
	started := time.Now()

	var nextIndex atomic.Int64
	var stats initialSweepStats
	var group sync.WaitGroup
	for range workerCount {
		group.Add(1)
		go func() {
			defer group.Done()
			l.runInitialSweepWorker(sweepCtx, ctx, candidates, &nextIndex, semaphore, probeTimeout, &stats)
		}()
	}
	group.Wait()

	if ctx.Err() != nil {
		return nil, nil
	}

	remaining = append([]placement.FastletInfo(nil), stats.aborted...)
	if claimed := int(nextIndex.Load()); claimed < len(candidates) {
		remaining = append(remaining, candidates[claimed:]...)
	}
	retries = append([]placement.FastletInfo(nil), stats.retries...)

	l.initialSyncDone.Store(true)
	logger.Info("initial fastlet heartbeat discovery completed",
		"candidates", len(candidates),
		"succeeded", stats.succeeded.Load(),
		"unsettled", stats.unsettled.Load(),
		"failed", stats.failed.Load(),
		"remaining", len(remaining),
		"timedOut", errors.Is(sweepCtx.Err(), context.DeadlineExceeded),
		"duration", time.Since(started).String(),
	)
	return remaining, retries
}

func (l *Loop) scheduleRetries(ctx context.Context, candidates []placement.FastletInfo) {
	if ctx.Err() != nil {
		return
	}
	for _, info := range candidates {
		if ctx.Err() != nil {
			return
		}
		l.probeAsync(ctx, info)
	}
}

func (l *Loop) runInitialSweepWorker(
	sweepCtx, parentCtx context.Context,
	candidates []placement.FastletInfo,
	nextIndex *atomic.Int64,
	semaphore chan struct{},
	probeTimeout time.Duration,
	stats *initialSweepStats,
) {
	for sweepCtx.Err() == nil {
		idx := int(nextIndex.Add(1) - 1)
		if idx >= len(candidates) {
			return
		}
		if !l.probeInitialCandidate(sweepCtx, parentCtx, candidates[idx], semaphore, probeTimeout, stats) {
			return
		}
	}
}

func (l *Loop) probeInitialCandidate(
	sweepCtx, parentCtx context.Context,
	info placement.FastletInfo,
	semaphore chan struct{},
	probeTimeout time.Duration,
	stats *initialSweepStats,
) bool {
	select {
	case semaphore <- struct{}{}:
	case <-sweepCtx.Done():
		if parentCtx.Err() == nil {
			stats.recordAborted(info)
		}
		return false
	}
	settled, ok := l.probeOneResult(sweepCtx, info.HeartbeatTarget(), probeTimeout, 1)
	<-semaphore

	if !ok {
		if sweepCtx.Err() != nil {
			if parentCtx.Err() == nil {
				stats.recordAborted(info)
			}
			return false
		}
		stats.failed.Add(1)
		if parentCtx.Err() == nil {
			stats.recordRetry(info)
		}
		return true
	}
	stats.succeeded.Add(1)
	if !settled {
		stats.unsettled.Add(1)
		if parentCtx.Err() == nil {
			stats.recordRetry(info)
		}
	}
	return true
}

func (l *Loop) probeRemaining(ctx context.Context, candidates []placement.FastletInfo) {
	semaphore := l.ensureProbeSemaphore()
	timeout := l.effectiveRequestTimeout()
	workerCount := min(l.effectiveMaxConcurrent(), len(candidates))
	var nextIndex atomic.Int64
	var retryMu sync.Mutex
	var retries []placement.FastletInfo
	var group sync.WaitGroup
	for range workerCount {
		group.Add(1)
		go func() {
			defer group.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				idx := int(nextIndex.Add(1) - 1)
				if idx >= len(candidates) {
					return
				}
				info := candidates[idx]
				current, exists := l.Registry.GetFastletByID(info.ID)
				if !exists || current.PodUID != info.PodUID || !current.PodReady || !current.LastHeartbeat.IsZero() {
					continue
				}
				select {
				case semaphore <- struct{}{}:
				case <-ctx.Done():
					return
				}
				settled, ok := l.probeOneResult(ctx, current.HeartbeatTarget(), timeout, 1)
				<-semaphore
				if (!ok || !settled) && ctx.Err() == nil && !current.DrainRequested {
					retryMu.Lock()
					retries = append(retries, current)
					retryMu.Unlock()
				}
			}
		}()
	}
	group.Wait()
	l.scheduleRetries(ctx, retries)
}

func (l *Loop) syncOnce(ctx context.Context) {
	rawTargets := l.Registry.HeartbeatTargets()
	targets := make([]placement.HeartbeatTarget, 0, len(rawTargets))
	for _, target := range rawTargets {
		if target.PodIP != "" {
			targets = append(targets, target)
		}
	}
	l.probeTargetsBounded(ctx, targets)
}

func (l *Loop) probeTargetsBounded(ctx context.Context, targets []placement.HeartbeatTarget) {
	if len(targets) == 0 {
		return
	}
	timeout := l.effectiveRequestTimeout()
	semaphore := l.ensureProbeSemaphore()
	workerCount := min(l.effectiveMaxConcurrent(), len(targets))
	var nextIndex atomic.Int64
	var group sync.WaitGroup
	for range workerCount {
		group.Add(1)
		go func() {
			defer group.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				idx := int(nextIndex.Add(1) - 1)
				if idx >= len(targets) {
					return
				}
				select {
				case semaphore <- struct{}{}:
				case <-ctx.Done():
					return
				}
				l.probeOne(ctx, targets[idx], timeout, 1)
				<-semaphore
			}
		}()
	}
	group.Wait()
}

func (l *Loop) probeAsync(ctx context.Context, info placement.FastletInfo) {
	if ctx == nil || ctx.Err() != nil {
		return
	}
	l.bgMu.Lock()
	if l.stopping {
		l.bgMu.Unlock()
		return
	}
	if !l.beginReadinessProbe(info.ID, info.PodUID) {
		l.bgMu.Unlock()
		return
	}
	l.bgWG.Add(1)
	l.bgMu.Unlock()
	go func() {
		defer l.bgWG.Done()
		defer l.endReadinessProbe(info.ID, info.PodUID)
		l.probeUntilSchedulable(ctx, info)
	}()
}

func (l *Loop) beginReadinessProbe(id placement.FastletID, podUID string) bool {
	l.readinessProbeMu.Lock()
	defer l.readinessProbeMu.Unlock()
	if l.readinessProbes == nil {
		l.readinessProbes = make(map[placement.FastletID]string)
	}
	if l.readinessProbes[id] == podUID {
		return false
	}
	l.readinessProbes[id] = podUID
	return true
}

func (l *Loop) endReadinessProbe(id placement.FastletID, podUID string) {
	l.readinessProbeMu.Lock()
	defer l.readinessProbeMu.Unlock()
	if l.readinessProbes[id] == podUID {
		delete(l.readinessProbes, id)
	}
}

// probeUntilSchedulable closes the Pod-ready/registry-ready window without
// increasing the steady-state heartbeat frequency. Fastlet Infra preparation
// is asynchronous and does not produce another Kubernetes Pod update, so a
// first heartbeat can legitimately report InfraReady=false. In that case the
// normal jittered interval is too slow for a newly ready Pool.
func (l *Loop) probeUntilSchedulable(ctx context.Context, observed placement.FastletInfo) {
	retryInterval := l.ReadinessRetryInterval
	if retryInterval <= 0 {
		retryInterval = time.Second
	}
	maxRetryInterval := l.effectiveInterval()
	if maxRetryInterval < retryInterval {
		maxRetryInterval = retryInterval
	}
	semaphore := l.ensureProbeSemaphore()

	for attempt := 1; ; attempt++ {
		current, exists := l.Registry.GetFastletByID(observed.ID)
		if !exists || current.PodUID != observed.PodUID || !current.PodReady || current.DrainRequested {
			return
		}
		if !current.Draining && current.RuntimeReady && current.InfraReady && current.Capacity() > 0 && !current.LastHeartbeat.IsZero() {
			return
		}

		select {
		case semaphore <- struct{}{}:
		case <-ctx.Done():
			return
		}
		timeout := l.effectiveRequestTimeout()
		settled := l.probeOne(ctx, current.HeartbeatTarget(), timeout, attempt)
		<-semaphore
		if settled {
			return
		}
		// Keep the event-triggered retries inside the gap before the normal
		// heartbeat interval. If readiness still has not converged, the steady
		// loop takes over instead of leaving a second polling loop behind.
		nextRetryInterval := retryInterval * 2
		if nextRetryInterval >= maxRetryInterval {
			return
		}

		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			retryInterval = nextRetryInterval
		}
	}
}

// runNodeRuntimeRecoveryLoop sleeps idle while no node runtime is fenced and
// polls only fenced-node Fastlets at RecoveryProbeInterval (default 1s) once
// signaled, lifting stale node fences well before Kubernetes advances a
// maxUnavailable=1 DaemonSet rollout to the next node.
func (l *Loop) runNodeRuntimeRecoveryLoop(ctx context.Context) {
	if l.Registry == nil || l.FastletClient == nil {
		return
	}
	notify := l.Registry.NodeRuntimeFenceNotify()
	for {
		targets := l.Registry.FencedNodeRuntimeFastlets(time.Now())
		if len(targets) == 0 {
			if notify == nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-notify:
				continue
			}
		}
		interval := l.RecoveryProbeInterval
		if interval <= 0 {
			interval = defaultRecoveryProbeInterval
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		l.probeFencedNodeRuntimeOnce(ctx)
	}
}

func (l *Loop) probeFencedNodeRuntimeOnce(ctx context.Context) {
	fenced := l.Registry.FencedNodeRuntimeFastlets(time.Now())
	if len(fenced) == 0 {
		return
	}
	targets := make([]placement.HeartbeatTarget, 0, len(fenced))
	for index := range fenced {
		targets = append(targets, fenced[index].HeartbeatTarget())
	}
	l.probeTargetsBounded(ctx, targets)
}

// probeOne returns true once the heartbeat carries an observation the
// registry can act on: either the Fastlet is draining (the drain settle is
// recorded and no further startup probing is useful), or it reports a
// complete readiness observation — a full Fastlet may still be ineligible,
// but positive capacity proves readiness initialization has converged and
// steady-state polling can resume.
func (l *Loop) probeOne(ctx context.Context, target placement.HeartbeatTarget, timeout time.Duration, attempt int) bool {
	settled, _ := l.probeOneResult(ctx, target, timeout, attempt)
	return settled
}

func (l *Loop) probeOneResult(ctx context.Context, target placement.HeartbeatTarget, timeout time.Duration, attempt int) (settled bool, ok bool) {
	logger := klog.Background().WithName("fastlet-heartbeat-loop")
	requestContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	heartbeat, err := l.FastletClient.Heartbeat(requestContext, target.PodIP, &fastletapi.HeartbeatRequest{
		Cache: target.Cache,
	})
	if err != nil {
		// Suppress error-level noise when the caller's own context expired
		// (shutdown or bounded initial sweep cutoff); real per-Fastlet failures
		// keep the first failure loud and downgrade repeats.
		if ctx.Err() != nil || attempt > 1 {
			logger.V(2).Info("fastlet heartbeat failed", "pod", target.PodName, "podUID", target.PodUID, "consecutiveFailures", attempt, "err", err)
		} else {
			logger.Error(err, "Fastlet Heartbeat failed", "pod", target.PodName, "podUID", target.PodUID)
		}
		return false, false
	}
	if err := l.Registry.ApplyHeartbeat(target.ID, target.PodUID, heartbeat, time.Now()); err != nil {
		if errors.Is(err, placement.ErrStaleHeartbeat) {
			logger.V(2).Info("ignoring out-of-order fastlet heartbeat", "pod", target.PodName, "podUID", target.PodUID)
			return false, false
		}
		logger.Error(err, "Reject Fastlet Heartbeat", "pod", target.PodName, "podUID", target.PodUID)
		return false, false
	}
	return heartbeat.Draining || (heartbeat.RuntimeReady && heartbeat.InfraReady && heartbeat.Admission.Capacity > 0), true
}
