package reconciler

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	warmSyncMaxConcurrent  = 8
	warmSyncRequestTimeout = 2 * time.Second
	warmSyncACKTTL         = time.Minute
	warmSyncInitialBackoff = 2 * time.Second
	warmSyncMaxBackoff     = time.Minute
	warmSyncConflictRetry  = time.Second
	warmSyncPruneInterval  = 5 * time.Minute
)

type WarmImageClient interface {
	SyncWarmImages(ctx context.Context, fastletIP string, req *fastletapi.SyncWarmImagesRequest) (*fastletapi.SyncWarmImagesResponse, error)
}

// Only one push per Pod can be outstanding. ACKs, errors and backoff all
// belong to the last target sent to that Fastlet process.
type warmPodSync struct {
	epoch              string
	revision           string
	generation         int64
	requiredGeneration int64
	inFlight           bool
	resync             bool
	ackedAt            time.Time
	lastError          string
	backoff            time.Duration
	retryAt            time.Time
}

// After A -> B -> A, the old heartbeat for A is insufficient even before
// the dispatcher has picked up the new A. A capacity-only edit needs no push.
func (p *warmPodSync) needsFence(info *placement.FastletInfo, revision string) bool {
	if p == nil || p.epoch != info.CacheEpoch {
		return false
	}
	if p.revision != revision {
		return p.generation > info.WarmImagesGeneration
	}
	return p.requiredGeneration > info.WarmImagesGeneration
}

// WarmImageSyncer dispatches warm-image updates only on the elected leader.
// Heartbeats remain the source of truth for Pool status.
type WarmImageSyncer struct {
	cache, durableReader client.Reader
	registry             placement.FastletRegistry
	rpc                  WarmImageClient
	events               chan event.GenericEvent
	now                  func() time.Time
	sem                  chan struct{}

	mu    sync.Mutex
	queue workqueue.TypedDelayingInterface[types.NamespacedName]
	pods  map[string]*warmPodSync
}

func NewWarmImageSyncer(cache, durableReader client.Reader, registry placement.FastletRegistry, rpc WarmImageClient) *WarmImageSyncer {
	if durableReader == nil {
		durableReader = cache
	}
	return &WarmImageSyncer{
		cache: cache, durableReader: durableReader, registry: registry, rpc: rpc,
		events: make(chan event.GenericEvent, 256),
		now:    time.Now,
		sem:    make(chan struct{}, warmSyncMaxConcurrent),
		pods:   make(map[string]*warmPodSync),
	}
}

func (s *WarmImageSyncer) NeedLeaderElection() bool {
	return true
}

func (s *WarmImageSyncer) ObserveHeartbeat(obs placement.HeartbeatObservation) {
	if obs.PoolName == "" {
		return
	}
	s.mu.Lock()
	queue := s.queue
	s.mu.Unlock()
	if queue == nil {
		return
	}
	key := types.NamespacedName{Namespace: obs.Namespace, Name: obs.PoolName}
	if obs.WarmSyncNeeded {
		queue.AddAfter(key, 0)
	}
	if obs.WarmStatusChanged {
		s.notifyStatus(key)
	}
}

func (s *WarmImageSyncer) notifyStatus(key types.NamespacedName) {
	select {
	case s.events <- event.GenericEvent{Object: &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
	}}:
	default:
		// Periodic Pool reconciliation also refreshes status.
	}
}

func (s *WarmImageSyncer) enqueue(key types.NamespacedName, delay time.Duration) {
	s.mu.Lock()
	queue := s.queue
	s.mu.Unlock()
	if queue != nil && key.Name != "" {
		queue.AddAfter(key, delay)
	}
}

func (s *WarmImageSyncer) Start(ctx context.Context) error {
	// Creating the queue here keeps standby replicas free of pending work.
	queue := workqueue.NewTypedDelayingQueue[types.NamespacedName]()
	s.mu.Lock()
	s.queue = queue
	s.mu.Unlock()
	s.seedDynamicPools(ctx, queue)

	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(warmSyncPruneInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				queue.ShutDown()
				return
			case <-ticker.C:
				s.pruneStaleState()
			}
		}
	})
	for ctx.Err() == nil {
		key, shutdown := queue.Get()
		if shutdown {
			break
		}
		s.dispatchPool(ctx, key, &wg)
		queue.Done(key)
	}
	wg.Wait()
	s.mu.Lock()
	s.queue = nil
	s.mu.Unlock()
	return nil
}

func (s *WarmImageSyncer) seedDynamicPools(ctx context.Context, queue workqueue.TypedDelayingInterface[types.NamespacedName]) {
	var pools apiv1alpha2.SandboxPoolList
	if err := s.cache.List(ctx, &pools); err != nil {
		if ctx.Err() == nil {
			klog.V(2).InfoS("warm-image syncer failed to seed SandboxPools on leader start", "err", err)
		}
		return
	}
	for i := range pools.Items {
		pool := &pools.Items[i]
		if pool.DeletionTimestamp == nil &&
			pool.Spec.FastletTemplate.Annotations[apiv1alpha2.WarmImagesModeAnnotation] == apiv1alpha2.WarmImagesModePushV1 {
			queue.Add(types.NamespacedName{Namespace: pool.Namespace, Name: pool.Name})
		}
	}
}

func (s *WarmImageSyncer) dispatchPool(ctx context.Context, key types.NamespacedName, wg *sync.WaitGroup) {
	var pool apiv1alpha2.SandboxPool
	if err := s.durableReader.Get(ctx, key, &pool); err != nil {
		if !apierrors.IsNotFound(err) && ctx.Err() == nil {
			klog.V(2).InfoS("warm-image syncer failed to read SandboxPool", "pool", key.String(), "err", err)
		}
		return
	}
	if pool.DeletionTimestamp != nil || pool.Spec.FastletTemplate.Annotations[apiv1alpha2.WarmImagesModeAnnotation] != apiv1alpha2.WarmImagesModePushV1 {
		return
	}

	var pods corev1.PodList
	if err := s.cache.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels(poolLabels(pool.Name))); err != nil {
		if ctx.Err() == nil {
			klog.V(2).InfoS("warm-image syncer failed to list Fastlet Pods", "pool", key.String(), "err", err)
		}
		return
	}
	images := fastletapi.CanonicalWarmImages(pool.Spec.WarmImages)
	revision := fastletapi.WarmImagesRevision(images)
	now := s.now()
	var nextRetry time.Time
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !activeWarmPod(&pool, pod) || pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" ||
			pod.Annotations[apiv1alpha2.WarmImagesModeAnnotation] != apiv1alpha2.WarmImagesModePushV1 {
			continue
		}
		info, ok := s.registry.GetFastletByID(placement.NewFastletID(pod.Namespace, pod.Name))
		if !ok || info.PodUID != string(pod.UID) || info.PodIP == "" || info.LastHeartbeat.IsZero() || info.CacheEpoch == "" ||
			!info.SupportsCapability(fastletapi.CapabilityInPlaceWarmImages) {
			continue
		}
		send, retryAt := s.planPodSync(&info, pool.Generation, revision, now)
		if !retryAt.IsZero() && (nextRetry.IsZero() || retryAt.Before(nextRetry)) {
			nextRetry = retryAt
		}
		if send {
			req := fastletapi.SyncWarmImagesRequest{
				FastletPodUID: info.PodUID, ExpectedCacheEpoch: info.CacheEpoch,
				PoolGeneration: pool.Generation, Revision: revision, Images: images,
			}
			ip := info.PodIP
			wg.Go(func() { s.pushOne(ctx, key, ip, &req) })
		}
	}
	// The delaying queue coalesces retries by Pool, keeping the earliest one.
	if !nextRetry.IsZero() {
		s.enqueue(key, nextRetry.Sub(now))
	}
}

func (s *WarmImageSyncer) planPodSync(info *placement.FastletInfo, generation int64, revision string, now time.Time) (bool, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pods[info.PodUID]
	fenced := p.needsFence(info, revision)
	if !fenced && info.WarmImagesRevision == revision {
		if p != nil && !p.inFlight {
			delete(s.pods, info.PodUID)
		}
		return false, time.Time{}
	}
	if p != nil && p.inFlight {
		p.resync = true
		return false, time.Time{}
	}
	if p == nil || p.epoch != info.CacheEpoch || p.revision != revision {
		// Status may already be reading an older heartbeat when dispatch starts.
		p = &warmPodSync{epoch: info.CacheEpoch, revision: revision, requiredGeneration: info.WarmImagesGeneration}
		if fenced {
			p.requiredGeneration = generation
		}
		s.pods[info.PodUID] = p
	}
	if !p.ackedAt.IsZero() && now.Sub(p.ackedAt) < warmSyncACKTTL {
		return false, time.Time{}
	}
	if now.Before(p.retryAt) {
		return false, p.retryAt
	}
	p.inFlight = true
	p.generation = generation
	return true, time.Time{}
}

func (s *WarmImageSyncer) pushOne(ctx context.Context, key types.NamespacedName, ip string, req *fastletapi.SyncWarmImagesRequest) {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.pods, req.FastletPodUID)
		s.mu.Unlock()
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, warmSyncRequestTimeout)
	defer cancel()
	_, err := s.rpc.SyncWarmImages(reqCtx, ip, req)

	now := s.now()
	s.mu.Lock()
	p := s.pods[req.FastletPodUID]
	resync := p.resync
	p.inFlight, p.resync = false, false
	prevError := p.lastError
	var delay time.Duration
	if err == nil {
		p.ackedAt = now
		p.lastError, p.backoff, p.retryAt = "", 0, time.Time{}
	} else {
		p.ackedAt = time.Time{}
		p.lastError = boundedStatusMessage(err.Error())
		var failure *fastletapi.FastletError
		if errors.As(err, &failure) && (failure.Code == fastletapi.ErrorConflict || failure.Code == fastletapi.ErrorStaleGeneration) {
			p.backoff = min(max(2*p.backoff, warmSyncConflictRetry), warmSyncMaxBackoff)
			delay = p.backoff
		} else {
			p.backoff = min(max(2*p.backoff, warmSyncInitialBackoff), warmSyncMaxBackoff)
			delay = time.Duration(float64(p.backoff) * (0.85 + rand.Float64()*0.30)) //nolint:gosec // non-cryptographic retry jitter
		}
		p.retryAt = now.Add(delay)
	}
	notifyStatus := p.lastError != prevError
	s.mu.Unlock()

	if resync {
		s.enqueue(key, 0)
	}
	if err != nil {
		if ctx.Err() == nil && prevError == "" {
			klog.ErrorS(err, "Warm-image push failed; scheduled retry", "pool", key.String(), "podUID", req.FastletPodUID, "retryIn", delay)
		} else {
			klog.V(2).InfoS("warm-image push failed", "pool", key.String(), "podUID", req.FastletPodUID, "retryIn", delay, "err", err)
		}
		s.enqueue(key, delay)
	}
	if notifyStatus && ctx.Err() == nil {
		s.notifyStatus(key)
	}
}

func (s *WarmImageSyncer) syncStatus(info *placement.FastletInfo, revision string) (synced bool, lastError string) {
	synced = info.WarmImagesRevision == revision
	if s == nil {
		return synced, ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pods[info.PodUID]
	if p != nil && p.epoch == info.CacheEpoch && p.revision == revision {
		lastError = p.lastError
	}
	return synced && !p.needsFence(info, revision), lastError
}

func (s *WarmImageSyncer) pruneStaleState() {
	live := make(map[string]bool)
	for _, info := range s.registry.GetAllFastlets() {
		live[info.PodUID] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for uid, p := range s.pods {
		if !p.inFlight && !live[uid] {
			delete(s.pods, uid)
		}
	}
}
