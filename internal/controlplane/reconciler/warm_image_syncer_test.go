package reconciler

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/controlplane/placement"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletserver "fast-sandbox/internal/fastlet/server"
	"fast-sandbox/internal/fastletsettings"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/testutil"
)

func (s *WarmImageSyncer) syncPoolOnce(ctx context.Context, key client.ObjectKey) {
	var wg sync.WaitGroup
	s.dispatchPool(ctx, key, &wg)
	wg.Wait()
}

type fakeWarmImageClient struct {
	mu   sync.Mutex
	ips  []string
	push func(context.Context, string, *fastletapi.SyncWarmImagesRequest) error
}

func (f *fakeWarmImageClient) SyncWarmImages(ctx context.Context, ip string, req *fastletapi.SyncWarmImagesRequest) (*fastletapi.SyncWarmImagesResponse, error) {
	f.mu.Lock()
	f.ips = append(f.ips, ip)
	f.mu.Unlock()
	if f.push != nil {
		if err := f.push(ctx, ip, req); err != nil {
			return nil, err
		}
	}
	return &fastletapi.SyncWarmImagesResponse{
		FastletPodUID: req.FastletPodUID, CacheEpoch: req.ExpectedCacheEpoch, PoolGeneration: req.PoolGeneration, Revision: req.Revision,
	}, nil
}

func dynamicWarmPool() *apiv1alpha2.SandboxPool {
	pool := testSandboxPool("default", "pool-a")
	pool.Generation = 1
	pool.Spec = apiv1alpha2.SandboxPoolSpec{
		Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 2,
		Capacity:         apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 2},
		WarmImages:       []string{"alpine:latest"},
		SandboxResources: testSandboxResources(),
		FastletTemplate: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{apiv1alpha2.WarmImagesModeAnnotation: apiv1alpha2.WarmImagesModePushV1}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:v2"}}},
		},
	}
	return pool
}

func warmPoolClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.SandboxPool{}).WithObjects(objects...).Build()
}

func warmFastletPod(pool *apiv1alpha2.SandboxPool, name, ip string) *corev1.Pod {
	pod := fastletPod(name, "uid-"+name, ip)
	pod.Annotations = map[string]string{apiv1alpha2.WarmImagesModeAnnotation: apiv1alpha2.WarmImagesModePushV1}
	pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
	return pod
}

func applyWarmHeartbeat(t *testing.T, reg *placement.InMemoryRegistry, pod *corev1.Pod, epoch string, status fastletapi.FastletStatus) {
	t.Helper()
	id := placement.NewFastletID(pod.Namespace, pod.Name)
	reg.UpsertPod(placement.FastletInfo{
		ID: id, Namespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID),
		PodIP: pod.Status.PodIP, PoolName: pod.Labels[poolLabelKey], PodReady: true,
	})
	info, _ := reg.GetFastletByID(id)
	seq := uint64(1)
	if info.CacheEpoch == epoch {
		seq += info.HeartbeatSequence
	}
	status.FastletPodUID = string(pod.UID)
	require.NoError(t, reg.ApplyHeartbeat(id, string(pod.UID), &fastletapi.HeartbeatResponse{
		FastletStatus: status, Sequence: seq, Cache: fastletapi.CacheSnapshot{Epoch: epoch},
	}, time.Now()))
}

func TestSandboxPoolDynamicWarmImagesDecouplesTemplateHash(t *testing.T) {
	catalog := runtimecatalog.Builtin()
	profile, err := catalog.Resolve(apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)

	for _, mode := range []struct {
		name      string
		resources apiv1alpha2.SandboxResourceProfile
	}{
		{name: "LegacySlot", resources: testSandboxResources()},
		{name: "ResourceAware", resources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("100m"), resource.MustParse("128Mi"), resource.MustParse("2"), resource.MustParse("2"), 64,
		)},
	} {
		t.Run(mode.name, func(t *testing.T) {
			pool := dynamicWarmPool()
			pool.Spec.SandboxResources = mode.resources
			c := warmPoolClient(t, pool)
			r := &SandboxPoolReconciler{Client: c, Scheme: c.Scheme(), Catalog: catalog, FastletProxyImage: "fastlet-proxy:test"}
			var settingsRev, podHash string
			for _, images := range [][]string{
				{"alpine:latest"},
				{"alpine:latest", "ubuntu:24.04", "busybox:latest"},
				{"busybox:latest", "alpine:latest"},
				{},
			} {
				pool.Spec.WarmImages = images
				settings, err := buildFastletSettings(pool, profile)
				require.NoError(t, err)
				files, err := settings.Files()
				require.NoError(t, err)
				require.Equal(t, "[]", files[fastletsettings.WarmImagesKey])
				rev, err := settings.Revision()
				require.NoError(t, err)
				pod, err := r.constructPod(pool, profile)
				require.NoError(t, err)
				require.Equal(t, apiv1alpha2.WarmImagesModePushV1, pod.Annotations[apiv1alpha2.WarmImagesModeAnnotation])
				if settingsRev == "" {
					settingsRev, podHash = rev, pod.Annotations[placement.AnnotationPodTemplateHash]
					require.NotEmpty(t, settingsRev)
					require.NotEmpty(t, podHash)
				}
				require.Equal(t, settingsRev, rev)
				require.Equal(t, podHash, pod.Annotations[placement.AnnotationPodTemplateHash])
			}
		})
	}
}

func TestSandboxPoolInvalidWarmImagesModeBlockedWithCondition(t *testing.T) {
	pool := dynamicWarmPool()
	pool.Spec.FastletTemplate.Annotations[apiv1alpha2.WarmImagesModeAnnotation] = "push-v2"
	c := warmPoolClient(t, pool)
	r := &SandboxPoolReconciler{Client: c, Scheme: c.Scheme(), Catalog: runtimecatalog.Builtin(), FastletProxyImage: "fastlet-proxy:test"}
	res, err := r.Reconcile(t.Context(), poolRequest(pool))
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, res.RequeueAfter)

	var updated apiv1alpha2.SandboxPool
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pool), &updated))
	cond := apiMeta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced)
	require.NotNil(t, cond)
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, apiv1alpha2.ReasonInvalidWarmImagesMode, cond.Reason)
	var pods corev1.PodList
	require.NoError(t, c.List(t.Context(), &pods))
	require.Empty(t, pods.Items)

	// Fixing warm-images-mode must clear the stale InvalidWarmImagesMode condition
	// even while another prerequisite (InfraComponents) keeps the Pool blocked.
	updated.Spec.InfraComponents = []apiv1alpha2.InfraComponent{{Name: "invalid-infra"}}
	delete(updated.Spec.FastletTemplate.Annotations, apiv1alpha2.WarmImagesModeAnnotation)
	require.NoError(t, c.Update(t.Context(), &updated))
	res, err = r.Reconcile(t.Context(), poolRequest(&updated))
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, res.RequeueAfter)
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pool), &updated))
	require.Nil(t, apiMeta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced))
	infraCond := apiMeta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionInfraReady)
	require.NotNil(t, infraCond)
	require.Equal(t, metav1.ConditionFalse, infraCond.Status)
}

func TestWarmImageSyncerLeaderFilterUnrelatedGenAndABA(t *testing.T) {
	ctx := t.Context()
	pool := dynamicWarmPool()
	key := client.ObjectKeyFromObject(pool)
	pod := warmFastletPod(pool, "dynamic", "10.0.0.1")
	static := warmFastletPod(pool, "static", "10.0.0.2")
	static.Annotations = nil
	draining := warmFastletPod(pool, "draining", "10.0.0.3")
	draining.Annotations[placement.AnnotationDraining] = "true"
	legacy := warmFastletPod(pool, "legacy", "10.0.0.4")
	c := warmPoolClient(t, pool, pod, static, draining, legacy)
	reg := placement.NewInMemoryRegistry()
	capable := fastletapi.FastletStatus{Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages}}
	for _, p := range []*corev1.Pod{pod, static, draining} {
		applyWarmHeartbeat(t, reg, p, "epoch-1", capable)
	}
	applyWarmHeartbeat(t, reg, legacy, "epoch-1", fastletapi.FastletStatus{})

	now := time.Now()
	rpc := &fakeWarmImageClient{}
	syncer := NewWarmImageSyncer(c, c, reg, rpc)
	syncer.now = func() time.Time { return now }
	require.True(t, syncer.NeedLeaderElection())
	syncer.enqueue(key, 0)
	require.Nil(t, syncer.queue, "standby syncer must drop Enqueue")

	syncer.syncPoolOnce(ctx, key)
	require.Equal(t, []string{pod.Status.PodIP}, rpc.ips)
	syncer.syncPoolOnce(ctx, key)
	require.Len(t, rpc.ips, 1, "ACK should suppress pushes before the heartbeat")

	accepted := capable
	accepted.WarmImagesGeneration = pool.Generation
	accepted.WarmImagesRevision = fastletapi.WarmImagesRevision(pool.Spec.WarmImages)
	applyWarmHeartbeat(t, reg, pod, "epoch-1", accepted)
	pool.Generation++
	pool.Spec.Capacity.PoolMax = 10
	require.NoError(t, c.Update(ctx, pool))
	now = now.Add(2 * time.Minute)
	syncer.syncPoolOnce(ctx, key)
	require.Len(t, rpc.ips, 1, "unrelated changes should not push even after ACK expiry")

	// The heartbeat still reports A while B is accepted and the Pool returns to A.
	pool.Generation++
	pool.Spec.WarmImages = []string{"ubuntu:24.04"}
	require.NoError(t, c.Update(ctx, pool))
	syncer.syncPoolOnce(ctx, key)
	require.Len(t, rpc.ips, 2)

	pool.Generation++
	pool.Spec.WarmImages = []string{"alpine:latest"}
	require.NoError(t, c.Update(ctx, pool))
	r := &SandboxPoolReconciler{Registry: reg, WarmImageSyncer: syncer}
	pods := []corev1.Pod{*pod}
	obs := r.observePoolFastlets(pool, pods, "")
	require.Equal(t, apiv1alpha2.ReasonWarmImagesPendingHeartbeat, obs.warmImagesSynced.Reason, "before dispatch")
	syncer.syncPoolOnce(ctx, key)
	require.Len(t, rpc.ips, 3)
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, apiv1alpha2.ReasonWarmImagesPendingHeartbeat, obs.warmImagesSynced.Reason, "after ACK")
	accepted.WarmImagesGeneration = pool.Generation
	applyWarmHeartbeat(t, reg, pod, "epoch-1", accepted)
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, apiv1alpha2.ReasonWarmImagesAllSynced, obs.warmImagesSynced.Reason)

	applyWarmHeartbeat(t, reg, pod, "epoch-2", capable)
	syncer.syncPoolOnce(ctx, key)
	require.Len(t, rpc.ips, 4, "restart must invalidate the ACK")
}

func TestDynamicWarmImageStatusIgnoresStaleDemand(t *testing.T) {
	pool := dynamicWarmPool()
	pool.Generation = 3
	pod := warmFastletPod(pool, "fastlet", "10.0.0.1")
	pods := []corev1.Pod{*pod}
	c := warmPoolClient(t, pool, pod)
	reg := placement.NewInMemoryRegistry()
	hb := fastletapi.FastletStatus{
		Capabilities:         []string{fastletapi.CapabilityInPlaceWarmImages},
		WarmImagesGeneration: 1,
		WarmImagesRevision:   fastletapi.WarmImagesRevision(pool.Spec.WarmImages),
		WarmImages:           []fastletapi.WarmImageState{{Image: pool.Spec.WarmImages[0], State: "Cached"}},
	}
	applyWarmHeartbeat(t, reg, pod, "epoch", hb)
	observed := resourceFastletsForPoolChildren(reg, pool, pods)

	// A -> B -> A: B is confirmed after demand was sampled, then the push back to A fails.
	hb.WarmImagesGeneration = 2
	hb.WarmImagesRevision = fastletapi.WarmImagesRevision([]string{"busybox:latest"})
	hb.WarmImages = nil
	applyWarmHeartbeat(t, reg, pod, "epoch", hb)
	rpc := &fakeWarmImageClient{push: func(context.Context, string, *fastletapi.SyncWarmImagesRequest) error {
		return errors.New("connection refused")
	}}
	syncer := NewWarmImageSyncer(c, c, reg, rpc)
	r := &SandboxPoolReconciler{Registry: reg, WarmImageSyncer: syncer}
	demand := poolDemand{observedFastlets: observed}
	obs := r.buildPoolObservation(pool, pods, poolPrerequisites{}, demand, poolObservationInputs{})
	require.Equal(t, apiv1alpha2.ReasonWarmImagesPendingHeartbeat, obs.warmImagesSynced.Reason)

	syncer.syncPoolOnce(t.Context(), client.ObjectKeyFromObject(pool))
	stale := observed[podIdentity(pod)]
	synced, _ := syncer.syncStatus(&stale, stale.WarmImagesRevision)
	require.False(t, synced, "a push must fence heartbeats older than the one it observed")
	obs = r.buildPoolObservation(pool, pods, poolPrerequisites{}, demand, poolObservationInputs{})
	require.Equal(t, apiv1alpha2.ReasonWarmImagesSyncFailed, obs.warmImagesSynced.Reason)
	require.Zero(t, obs.warmImages[0].CachedFastlets)
}

func TestDynamicWarmImageStatusConditionsAndFailureIsolation(t *testing.T) {
	pool := dynamicWarmPool()
	key := client.ObjectKeyFromObject(pool)
	first := warmFastletPod(pool, "first", "10.0.1.1")
	second := warmFastletPod(pool, "second", "10.0.1.2")
	pods := []corev1.Pod{*first, *second}
	c := warmPoolClient(t, pool, first, second)
	reg := placement.NewInMemoryRegistry()
	now := time.Now()
	rpc := &fakeWarmImageClient{push: func(_ context.Context, ip string, _ *fastletapi.SyncWarmImagesRequest) error {
		if ip == second.Status.PodIP {
			return errors.New("connection refused")
		}
		return nil
	}}
	syncer := NewWarmImageSyncer(c, c, reg, rpc)
	syncer.now = func() time.Time { return now }
	r := &SandboxPoolReconciler{Registry: reg, WarmImageSyncer: syncer}

	obs := r.observePoolFastlets(pool, nil, "")
	require.Equal(t, metav1.ConditionTrue, obs.warmImagesSynced.Status)
	require.Equal(t, apiv1alpha2.ReasonWarmImagesNoActiveFastlets, obs.warmImagesSynced.Reason)

	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, metav1.ConditionFalse, obs.warmImagesSynced.Status)
	require.Equal(t, apiv1alpha2.ReasonWarmImagesPendingHeartbeat, obs.warmImagesSynced.Reason)
	require.Equal(t, []apiv1alpha2.WarmImageStatus{{
		Image: pool.Spec.WarmImages[0], DesiredFastlets: 2, ObservedGeneration: pool.Generation,
	}}, obs.warmImages)

	capable := fastletapi.FastletStatus{Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages}}
	applyWarmHeartbeat(t, reg, first, "epoch-1", capable)
	applyWarmHeartbeat(t, reg, second, "epoch-2", fastletapi.FastletStatus{})
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, metav1.ConditionFalse, obs.warmImagesSynced.Status)
	require.Equal(t, apiv1alpha2.ReasonWarmImagesCapabilityMissing, obs.warmImagesSynced.Reason)

	applyWarmHeartbeat(t, reg, second, "epoch-2", capable)
	syncer.syncPoolOnce(t.Context(), key)
	cached := capable
	cached.WarmImagesGeneration = pool.Generation
	cached.WarmImagesRevision = fastletapi.WarmImagesRevision(pool.Spec.WarmImages)
	cached.WarmImages = []fastletapi.WarmImageState{{Image: pool.Spec.WarmImages[0], State: "Cached"}}
	applyWarmHeartbeat(t, reg, first, "epoch-1", cached)
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, metav1.ConditionFalse, obs.warmImagesSynced.Status)
	require.Equal(t, apiv1alpha2.ReasonWarmImagesSyncFailed, obs.warmImagesSynced.Reason)
	require.Contains(t, obs.warmImagesSynced.Message, "connection refused")
	require.Equal(t, int32(1), obs.warmImages[0].CachedFastlets)

	rpc.push = nil
	now = now.Add(10 * time.Second)
	syncer.syncPoolOnce(t.Context(), key)
	require.Len(t, rpc.ips, 3)
	require.Equal(t, second.Status.PodIP, rpc.ips[2])
	applyWarmHeartbeat(t, reg, second, "epoch-2", cached)
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, metav1.ConditionTrue, obs.warmImagesSynced.Status)
	require.Equal(t, apiv1alpha2.ReasonWarmImagesAllSynced, obs.warmImagesSynced.Reason)
	require.Equal(t, int32(2), obs.warmImages[0].CachedFastlets)

	pool.Generation++
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, metav1.ConditionTrue, obs.warmImagesSynced.Status)
	require.Equal(t, int32(2), obs.warmImages[0].CachedFastlets, "unrelated generation change")

	pool.Generation++
	pool.Spec.WarmImages = nil
	cleared := capable
	cleared.WarmImagesGeneration = pool.Generation
	cleared.WarmImagesRevision = fastletapi.WarmImagesRevision(nil)
	applyWarmHeartbeat(t, reg, first, "epoch-1", cleared)
	applyWarmHeartbeat(t, reg, second, "epoch-2", cleared)
	obs = r.observePoolFastlets(pool, pods, "")
	require.Empty(t, obs.warmImages)
	require.Equal(t, metav1.ConditionTrue, obs.warmImagesSynced.Status)
	require.Equal(t, apiv1alpha2.ReasonWarmImagesAllSynced, obs.warmImagesSynced.Reason)

	apiMeta.SetStatusCondition(&pool.Status.Conditions, *obs.warmImagesSynced)
	require.True(t, (poolObservation{}).apply(pool))
	require.Nil(t, apiMeta.FindStatusCondition(pool.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced))
}

func TestWarmImageSyncerStartLoopAndInFlightResync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := dynamicWarmPool()
		pod := warmFastletPod(pool, "fastlet", "10.0.2.1")
		c := warmPoolClient(t, pool, pod)
		reg := placement.NewInMemoryRegistry()
		applyWarmHeartbeat(t, reg, pod, "epoch-1", fastletapi.FastletStatus{
			Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages},
		})

		release := make(chan struct{})
		var requests []*fastletapi.SyncWarmImagesRequest
		rpc := &fakeWarmImageClient{push: func(ctx context.Context, _ string, req *fastletapi.SyncWarmImagesRequest) error {
			requests = append(requests, req)
			if req.PoolGeneration == 1 {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}}
		syncer := NewWarmImageSyncer(c, c, reg, rpc)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- syncer.Start(ctx) }()
		synctest.Wait()

		key := client.ObjectKeyFromObject(pool)
		syncer.enqueue(key, 0)
		synctest.Wait()
		require.Len(t, requests, 1)

		pool.Generation++
		pool.Spec.WarmImages = append(pool.Spec.WarmImages, "busybox:latest")
		require.NoError(t, c.Update(ctx, pool))
		syncer.enqueue(key, 0)
		synctest.Wait()
		require.Len(t, requests, 1, "pushes to the same Pod must not overlap")

		close(release)
		synctest.Wait()
		require.Len(t, requests, 2)
		require.Equal(t, pool.Generation, requests[1].PoolGeneration)
		require.Equal(t, pool.Spec.WarmImages, requests[1].Images)
		cancel()
		require.NoError(t, <-done)
	})
}

func TestWarmImageSyncerConflictBackoffAndStatusChanges(t *testing.T) {
	pool := dynamicWarmPool()
	key := client.ObjectKeyFromObject(pool)
	pod := warmFastletPod(pool, "fastlet", "10.0.0.1")
	c := warmPoolClient(t, pool, pod)
	reg := placement.NewInMemoryRegistry()
	applyWarmHeartbeat(t, reg, pod, "epoch", fastletapi.FastletStatus{
		Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages},
	})
	failure := &fastletapi.FastletError{Code: fastletapi.ErrorConflict}
	rpc := &fakeWarmImageClient{push: func(context.Context, string, *fastletapi.SyncWarmImagesRequest) error {
		return failure
	}}
	now := time.Now()
	syncer := NewWarmImageSyncer(c, c, reg, rpc)
	syncer.now = func() time.Time { return now }
	for i, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		if i == 2 {
			failure.Code = fastletapi.ErrorStaleGeneration
		}
		syncer.syncPoolOnce(t.Context(), key)
		now = now.Add(time.Duration(seconds) * time.Second)
		require.Equal(t, now, syncer.pods[string(pod.UID)].retryAt)
	}
	require.Len(t, syncer.events, 2, "only the first error and changed error should notify")
	rpc.push = nil
	syncer.syncPoolOnce(t.Context(), key)
	require.Len(t, syncer.events, 3, "recovery should notify")
}

func TestWarmImageSyncerRetriesEachPodAfterBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := dynamicWarmPool()
		first := warmFastletPod(pool, "first", "10.0.2.1")
		second := warmFastletPod(pool, "second", "10.0.2.2")
		c := warmPoolClient(t, pool, first, second)
		reg := placement.NewInMemoryRegistry()
		for _, pod := range []*corev1.Pod{first, second} {
			applyWarmHeartbeat(t, reg, pod, "epoch", fastletapi.FastletStatus{
				Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages},
			})
		}
		start := time.Now()
		retries := make(chan string, 2)
		rpc := &fakeWarmImageClient{push: func(_ context.Context, ip string, _ *fastletapi.SyncWarmImagesRequest) error {
			if time.Now().After(start) {
				retries <- ip
				return nil
			}
			if ip == first.Status.PodIP {
				return &fastletapi.FastletError{Code: fastletapi.ErrorConflict}
			}
			return errors.New("unavailable")
		}}
		syncer := NewWarmImageSyncer(c, c, reg, rpc)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- syncer.Start(ctx) }()
		synctest.Wait()
		syncer.ObserveHeartbeat(placement.HeartbeatObservation{Namespace: pool.Namespace, PoolName: pool.Name, WarmSyncNeeded: true})
		synctest.Wait()
		time.Sleep(warmSyncConflictRetry)
		synctest.Wait()
		require.Len(t, retries, 1)
		require.Equal(t, first.Status.PodIP, <-retries)
		time.Sleep(warmSyncInitialBackoff)
		synctest.Wait()
		cancel()
		require.NoError(t, <-done)
		require.Len(t, retries, 1)
		require.Equal(t, second.Status.PodIP, <-retries)
		require.Len(t, rpc.ips, 4)
	})
}

type warmImageCache struct {
	mu     sync.Mutex
	pulled []string
}

func (c *warmImageCache) ListImages(context.Context) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.pulled), nil
}

func (c *warmImageCache) PullImage(_ context.Context, image string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pulled = append(c.pulled, image)
	return nil
}

func TestEndToEndDynamicWarmImagesHTTPConvergence(t *testing.T) {
	rt := &testutil.FakeRuntime{}
	cache := &warmImageCache{}
	backend := rt.Backend()
	backend.Capabilities.Cache = cache
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(backend, rt.Probe(), fastletsandbox.SandboxManagerConfig{
		Capacity: 2, FastletPodUID: "uid-fastlet", CacheEpoch: "epoch-1",
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { manager.RunWarmImageLoop(ctx) })
	defer func() {
		cancel()
		wg.Wait()
	}()
	server := httptest.NewServer(fastletserver.NewFastletServer(":0", manager).Handler())
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	rpc := fastletapi.NewFastletClient(addr.Port)
	pool := dynamicWarmPool()
	pod := warmFastletPod(pool, "fastlet", addr.IP.String())
	pods := []corev1.Pod{*pod}
	c := warmPoolClient(t, pool, pod)
	reg := placement.NewInMemoryRegistry()
	id := placement.NewFastletID(pod.Namespace, pod.Name)
	reg.UpsertPod(placement.FastletInfo{
		ID: id, Namespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID),
		PodIP: pod.Status.PodIP, PoolName: pool.Name, PodReady: true,
	})
	pollHeartbeat := func(ctx context.Context) {
		cur, _ := reg.GetFastletByID(id)
		hb, err := rpc.Heartbeat(ctx, pod.Status.PodIP, &fastletapi.HeartbeatRequest{Cache: cur.HeartbeatTarget().Cache})
		require.NoError(t, err)
		require.NoError(t, reg.ApplyHeartbeat(id, string(pod.UID), hb, time.Now()))
	}
	pollHeartbeat(ctx)
	syncer := NewWarmImageSyncer(c, c, reg, rpc)
	r := &SandboxPoolReconciler{Registry: reg, WarmImageSyncer: syncer}
	for i, images := range [][]string{{"alpine:latest"}, {"busybox:latest"}, nil} {
		pool.Generation = int64(i + 1)
		pool.Spec.WarmImages = images
		require.NoError(t, c.Update(ctx, pool))
		syncer.syncPoolOnce(ctx, client.ObjectKeyFromObject(pool))

		err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 2*time.Second, true, func(ctx context.Context) (bool, error) {
			pollHeartbeat(ctx)
			obs := r.observePoolFastlets(pool, pods, "")
			if obs.warmImagesSynced.Status != metav1.ConditionTrue || obs.warmImagesSynced.Reason != apiv1alpha2.ReasonWarmImagesAllSynced {
				return false, nil
			}
			require.Len(t, obs.warmImages, len(images))
			if len(images) == 0 {
				return true, nil
			}
			info, _ := reg.GetFastletByID(id)
			return obs.warmImages[0].Image == images[0] && obs.warmImages[0].CachedFastlets == 1 && slices.Contains(info.Images, images[0]), nil
		})
		require.NoError(t, err, "warmImages %v", images)
	}
	pulled, err := cache.ListImages(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"alpine:latest", "busybox:latest"}, pulled)
}

func TestWarmImageSyncerPrunesDeletedPodStateAndScopesFailEpoch(t *testing.T) {
	pool := dynamicWarmPool()
	pod := warmFastletPod(pool, "fastlet", "10.0.0.1")
	pods := []corev1.Pod{*pod}
	c := warmPoolClient(t, pool, pod)
	reg := placement.NewInMemoryRegistry()
	capable := fastletapi.FastletStatus{Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages}}
	applyWarmHeartbeat(t, reg, pod, "old", capable)
	rpc := &fakeWarmImageClient{push: func(context.Context, string, *fastletapi.SyncWarmImagesRequest) error {
		return &fastletapi.FastletError{Code: fastletapi.ErrorInProgress, Message: "old-epoch-failure", Retryable: true}
	}}
	syncer := NewWarmImageSyncer(c, c, reg, rpc)
	syncer.syncPoolOnce(t.Context(), client.ObjectKeyFromObject(pool))
	r := &SandboxPoolReconciler{Registry: reg, WarmImageSyncer: syncer}
	obs := r.observePoolFastlets(pool, pods, "")
	require.Equal(t, apiv1alpha2.ReasonWarmImagesSyncFailed, obs.warmImagesSynced.Reason)

	applyWarmHeartbeat(t, reg, pod, "new", capable)
	obs = r.observePoolFastlets(pool, pods, "")
	require.Equal(t, apiv1alpha2.ReasonWarmImagesPendingHeartbeat, obs.warmImagesSynced.Reason)
	rpc.push = nil
	syncer.syncPoolOnce(t.Context(), client.ObjectKeyFromObject(pool))
	require.Len(t, rpc.ips, 2, "a new epoch must bypass the previous retry delay")

	reg.RemoveIfPodUID(placement.NewFastletID(pod.Namespace, pod.Name), string(pod.UID))
	require.NotEmpty(t, syncer.pods)
	syncer.pruneStaleState()
	require.Empty(t, syncer.pods)
}

func TestWarmImageSyncerStandbyDropsEventsAndLeaderSeedsPools(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dynamicPool := dynamicWarmPool()
		staticPool := dynamicWarmPool()
		staticPool.Name = "pool-static"
		staticPool.Spec.FastletTemplate.Annotations = nil

		dynamicPod := warmFastletPod(dynamicPool, "fastlet-dyn", "10.0.3.1")
		staticPod := warmFastletPod(staticPool, "fastlet-static", "10.0.3.2")
		staticPod.Annotations = nil
		c := warmPoolClient(t, dynamicPool, staticPool, dynamicPod, staticPod)
		reg := placement.NewInMemoryRegistry()
		capable := fastletapi.FastletStatus{Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages}}
		applyWarmHeartbeat(t, reg, dynamicPod, "epoch-1", capable)
		applyWarmHeartbeat(t, reg, staticPod, "epoch-1", capable)

		rpc := &fakeWarmImageClient{}
		syncer := NewWarmImageSyncer(c, c, reg, rpc)

		// Standby must drop both queue work and Pool status notifications.
		syncer.ObserveHeartbeat(placement.HeartbeatObservation{
			Namespace: dynamicPool.Namespace, PoolName: dynamicPool.Name,
			WarmSyncNeeded: true, WarmStatusChanged: true,
		})
		require.Empty(t, syncer.events)

		// Becoming leader seeds existing push-v1 Pools from cache without waiting for Reconcile.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- syncer.Start(ctx) }()
		synctest.Wait()

		rpc.mu.Lock()
		require.Equal(t, []string{dynamicPod.Status.PodIP}, rpc.ips)
		rpc.mu.Unlock()

		// Once active, status transitions are forwarded to the Pool controller channel.
		syncer.ObserveHeartbeat(placement.HeartbeatObservation{
			Namespace: dynamicPool.Namespace, PoolName: dynamicPool.Name, WarmStatusChanged: true,
		})
		require.Len(t, syncer.events, 1)

		cancel()
		require.NoError(t, <-done)
	})
}

type countingPoolReader struct {
	client.Reader
	gets atomic.Int32
}

func (r *countingPoolReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.gets.Add(1)
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestBuildPoolObservationSkipsWarmSyncEnqueueWhenAllSynced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := dynamicWarmPool()
		pod := warmFastletPod(pool, "fastlet", "10.0.4.1")
		pods := []corev1.Pod{*pod}
		c := warmPoolClient(t, pool, pod)
		reg := placement.NewInMemoryRegistry()
		applyWarmHeartbeat(t, reg, pod, "epoch-1", fastletapi.FastletStatus{
			Capabilities:         []string{fastletapi.CapabilityInPlaceWarmImages},
			WarmImagesGeneration: pool.Generation,
			WarmImagesRevision:   fastletapi.WarmImagesRevision(pool.Spec.WarmImages),
			WarmImages:           []fastletapi.WarmImageState{{Image: pool.Spec.WarmImages[0], State: "Cached"}},
		})
		durable := &countingPoolReader{Reader: c}
		rpc := &fakeWarmImageClient{}
		syncer := NewWarmImageSyncer(c, durable, reg, rpc)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- syncer.Start(ctx) }()
		synctest.Wait()

		// Reset after initial leader seed; steady-state reconciles must not enqueue or hit durableReader.
		durable.gets.Store(0)
		r := &SandboxPoolReconciler{Registry: reg, WarmImageSyncer: syncer}
		obs := r.buildPoolObservation(pool, pods, poolPrerequisites{}, poolDemand{}, poolObservationInputs{})
		synctest.Wait()
		require.False(t, obs.warmSyncPending)
		require.Equal(t, apiv1alpha2.ReasonWarmImagesAllSynced, obs.warmImagesSynced.Reason)
		require.Zero(t, durable.gets.Load())
		require.Empty(t, rpc.ips)

		// Editing warmImages marks the Pool unsynced and immediately enqueues a push.
		pool.Generation++
		pool.Spec.WarmImages = append(pool.Spec.WarmImages, "busybox:latest")
		require.NoError(t, c.Update(ctx, pool))
		obs = r.buildPoolObservation(pool, pods, poolPrerequisites{}, poolDemand{}, poolObservationInputs{})
		synctest.Wait()
		require.True(t, obs.warmSyncPending)
		require.Equal(t, int32(1), durable.gets.Load())
		require.Equal(t, []string{pod.Status.PodIP}, rpc.ips)

		cancel()
		require.NoError(t, <-done)
	})
}
