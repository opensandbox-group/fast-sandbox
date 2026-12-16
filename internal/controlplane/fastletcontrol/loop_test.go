package fastletcontrol

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/fastletsettings"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type fakeHeartbeatClient struct {
	mu       sync.Mutex
	requests []fastletapi.HeartbeatRequest
	active   int
	max      int
	delay    time.Duration
	response func(fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse
}

func (f *fakeHeartbeatClient) Heartbeat(_ context.Context, _ string, request *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
	f.mu.Lock()
	f.requests = append(f.requests, *request)
	f.active++
	if f.active > f.max {
		f.max = f.active
	}
	delay := f.delay
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	f.mu.Lock()
	f.active--
	response := f.response(*request)
	f.mu.Unlock()
	return response, nil
}

func heartbeatFor(podUID, epoch string, sequence, revision uint64, full bool) *fastletapi.HeartbeatResponse {
	return &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: podUID, RuntimeReady: true, InfraReady: true, RuntimeProfileHash: "runtime-hash",
			Admission: fastletapi.AdmissionStatus{Capacity: 5, Used: 1, Running: 1},
		},
		Sequence: sequence,
		Cache:    fastletapi.CacheSnapshot{Epoch: epoch, Revision: revision, Full: full, Complete: true, Images: []string{"alpine:latest"}},
	}
}

func TestFastletInfoFromPodUsesWatchIdentityAndReadiness(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-uid-a"),
			Labels: map[string]string{"app": "sandbox-fastlet", "fast-sandbox.io/pool": "pool-a", "fast-sandbox.io/runtime": "container"},
			Annotations: map[string]string{
				"fast-sandbox.io/runtime-profile-hash": "runtime-hash", "fast-sandbox.io/resource-profile-hash": "resource-hash",
				fastletsettings.CommitmentCapacityAnnotation: `{"cpu":"750m","memory":"3Gi"}`,
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{
			Name: "fastlet", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("750m"), corev1.ResourceMemory: resource.MustParse("3Gi"),
			}},
		}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	info := fastletInfoFromPod(pod)
	require.Equal(t, "pod-uid-a", info.PodUID)
	require.True(t, info.PodReady)
	require.Equal(t, "runtime-hash", info.RuntimeProfileHash)
	require.Equal(t, "resource-hash", info.ResourceProfileHash)
	require.Equal(t, int64(750), info.ResourceCapacity.CPU.MilliValue())
	require.Equal(t, int64(3*1024*1024*1024), info.ResourceCapacity.Memory.Value())

	terminating := pod.DeepCopy()
	deletedAt := metav1.NewTime(time.Now())
	terminating.DeletionTimestamp = &deletedAt
	require.False(t, fastletInfoFromPod(terminating).PodReady,
		"a terminating Pod must stop contributing schedulable capacity before its delete event")
}

func TestDrainAnnotationImmediatelyExcludesPodAndHeartbeatCannotClearIt(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-uid-a"),
			Labels: map[string]string{"app": "sandbox-fastlet", "fast-sandbox.io/pool": "pool-a"},
			Annotations: map[string]string{
				placement.AnnotationDraining: "true",
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	registry := placement.NewInMemoryRegistry()
	registry.UpsertPod(fastletInfoFromPod(pod))
	info, exists := registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	require.True(t, info.DrainRequested)
	require.True(t, info.Draining)

	heartbeat := heartbeatFor("pod-uid-a", "boot-a", 1, 1, true)
	heartbeat.Draining = false
	require.NoError(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", heartbeat, time.Now()))
	info, exists = registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	require.True(t, info.Draining)
}

func TestReadyTransitionTriggersImmediateProbeOnlyOnce(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", UID: types.UID("pod-a"), Labels: map[string]string{"app": "sandbox-fastlet"}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"},
	}
	ready := pod.DeepCopy()
	ready.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.True(t, shouldProbeUpdate(pod, ready))
	require.False(t, shouldProbeUpdate(ready, ready.DeepCopy()))
	info, ok := probeCandidate(ready)
	require.True(t, ok)
	require.Equal(t, "10.0.0.1", info.PodIP)
}

func TestHeartbeatLoopUsesCacheCursorAndAppliesDelta(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	registry.UpsertPod(placement.FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.1",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	})
	client := &fakeHeartbeatClient{response: func(request fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse {
		if request.Cache.Epoch == "" {
			return heartbeatFor("pod-uid-a", "boot-a", 1, 1, true)
		}
		return heartbeatFor("pod-uid-a", "boot-a", 2, 1, false)
	}}
	loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: time.Second, MaxConcurrent: 1}
	loop.syncOnce(context.Background())
	loop.syncOnce(context.Background())
	client.mu.Lock()
	require.Len(t, client.requests, 2)
	require.Equal(t, fastletapi.CacheCursor{Epoch: "boot-a", Revision: 1}, client.requests[1].Cache)
	client.mu.Unlock()
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.Equal(t, []string{"alpine:latest"}, stored.Images)
	require.Equal(t, uint64(2), stored.HeartbeatSequence)
}

func TestReadyProbeRetriesUntilHeartbeatIsSchedulable(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	initial := placement.FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.1",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	}
	registry.UpsertPod(initial)
	attempt := 0
	client := &fakeHeartbeatClient{response: func(fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse {
		attempt++
		heartbeat := heartbeatFor("pod-uid-a", "boot-a", uint64(attempt), 1, true)
		heartbeat.InfraReady = attempt > 1
		return heartbeat
	}}
	loop := &Loop{
		Registry: registry, FastletClient: client, RequestTimeout: time.Second,
		ReadinessRetryInterval: time.Millisecond, MaxConcurrent: 1, probeSemaphore: make(chan struct{}, 1),
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	loop.probeUntilSchedulable(ctx, initial)

	client.mu.Lock()
	require.Len(t, client.requests, 2)
	client.mu.Unlock()
	stored, exists := registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	require.True(t, stored.RuntimeReady)
	require.True(t, stored.InfraReady)
	require.Equal(t, 5, stored.Capacity())
}

func TestReadyProbeFallsBackToSteadyPollingAfterFastRetries(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	initial := placement.FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.1",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	}
	registry.UpsertPod(initial)
	sequence := uint64(0)
	client := &fakeHeartbeatClient{response: func(fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse {
		sequence++
		heartbeat := heartbeatFor("pod-uid-a", "boot-a", sequence, 1, true)
		heartbeat.InfraReady = false
		return heartbeat
	}}
	loop := &Loop{
		Registry: registry, FastletClient: client, RequestTimeout: time.Second,
		Interval: 5 * time.Millisecond, ReadinessRetryInterval: time.Millisecond,
		MaxConcurrent: 1, probeSemaphore: make(chan struct{}, 1),
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	loop.probeUntilSchedulable(ctx, initial)

	client.mu.Lock()
	require.Len(t, client.requests, 3)
	client.mu.Unlock()
	stored, exists := registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	require.False(t, stored.InfraReady)
}

func TestReadinessProbeIsDeduplicatedPerPodIdentity(t *testing.T) {
	loop := &Loop{}
	require.True(t, loop.beginReadinessProbe("fastlet-a", "pod-uid-a"))
	require.False(t, loop.beginReadinessProbe("fastlet-a", "pod-uid-a"))
	require.True(t, loop.beginReadinessProbe("fastlet-a", "replacement-uid"))

	loop.endReadinessProbe("fastlet-a", "pod-uid-a")
	require.False(t, loop.beginReadinessProbe("fastlet-a", "replacement-uid"))
	loop.endReadinessProbe("fastlet-a", "replacement-uid")
	require.True(t, loop.beginReadinessProbe("fastlet-a", "replacement-uid"))
}

func TestHeartbeatLoopBoundsConcurrency(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	for index := 0; index < 20; index++ {
		id := placement.FastletID(string(rune('a' + index)))
		registry.UpsertPod(placement.FastletInfo{
			ID: id, PodName: string(id), PodUID: "uid-" + string(id), PodIP: "10.0.0.1",
			Namespace: "default", PoolName: "pool-a", PodReady: true,
		})
	}
	client := &fakeHeartbeatClient{delay: 5 * time.Millisecond, response: func(request fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse {
		return heartbeatFor("", "boot-a", 1, 1, true)
	}}
	// Responses deliberately carry a non-matching Pod UID: result application
	// rejects them, while this test measures dispatch concurrency, not applied
	// results.
	client.response = func(fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse {
		return heartbeatFor("wrong-but-safe-for-bound-test", "boot-a", 1, 1, true)
	}
	loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: time.Second, MaxConcurrent: 3}
	loop.syncOnce(context.Background())
	client.mu.Lock()
	defer client.mu.Unlock()
	require.LessOrEqual(t, client.max, 3)
	require.Equal(t, 20, len(client.requests))
}

func TestPodDeleteRemovesMembership(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	loop := &Loop{Registry: registry}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "fastlet-a", UID: types.UID("pod-uid-a"), Labels: map[string]string{"app": "sandbox-fastlet"},
	}}
	loop.onPodAdd(pod)
	_, exists := registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	loop.onPodDelete(pod)
	_, exists = registry.GetFastletByID("fastlet-a")
	require.False(t, exists)
}

func TestStaleDeleteEventCannotRemoveReplacementPod(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	loop := &Loop{Registry: registry}
	oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "fastlet-a", UID: types.UID("old-uid"), Labels: map[string]string{"app": "sandbox-fastlet"},
	}}
	newPod := oldPod.DeepCopy()
	newPod.UID = types.UID("new-uid")
	loop.onPodAdd(oldPod)
	loop.onPodAdd(newPod)
	loop.onPodDelete(oldPod)
	stored, exists := registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	require.Equal(t, "new-uid", stored.PodUID)
}

type routedHeartbeatClient struct {
	mu          sync.Mutex
	probedIPs   map[string]int
	unavailable map[string]bool
	seq         map[string]uint64
	podUIDByIP  map[string]string
}

func (c *routedHeartbeatClient) Heartbeat(_ context.Context, ip string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.probedIPs[ip]++
	c.seq[ip]++
	hb := heartbeatFor(c.podUIDByIP[ip], "boot-"+ip, c.seq[ip], 1, true)
	hb.NodeRuntimeUnavailable = c.unavailable[ip]
	return hb, nil
}

func (c *routedHeartbeatClient) setUnavailable(ip string, unavailable bool) {
	c.mu.Lock()
	c.unavailable[ip] = unavailable
	c.mu.Unlock()
}

func (c *routedHeartbeatClient) count(ip string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.probedIPs[ip]
}

func TestNodeRuntimeRecoveryLoopClearsFenceBeforeWaveHandoff(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	seed := func(name, podUID, ip, node, pool string, rt apiv1alpha2.RuntimeName) placement.FastletInfo {
		info := placement.FastletInfo{
			ID: placement.NewFastletID("default", name), Namespace: "default",
			PodName: name, PodUID: podUID, PodIP: ip, NodeName: node,
			PoolName: pool, RuntimeName: rt, RuntimeProfileHash: "runtime-hash",
			PodReady: true,
		}
		registry.UpsertPod(info)
		hb := heartbeatFor(podUID, "boot-"+ip, 1, 1, true)
		require.NoError(t, registry.ApplyHeartbeat(info.ID, podUID, hb, time.Now()))
		return info
	}

	fc1 := seed("fc-1", "uid-fc-1", "10.0.0.1", "node-1", "pool-fc", apiv1alpha2.RuntimeFirecracker)
	fc2 := seed("fc-2", "uid-fc-2", "10.0.0.2", "node-2", "pool-fc", apiv1alpha2.RuntimeFirecracker)
	_ = seed("ctr-1", "uid-ctr-1", "10.0.0.3", "node-1", "pool-ctr", apiv1alpha2.RuntimeContainer)

	client := &routedHeartbeatClient{
		probedIPs:   make(map[string]int),
		unavailable: map[string]bool{"10.0.0.1": true, "10.0.0.2": false, "10.0.0.3": false},
		seq:         map[string]uint64{"10.0.0.1": 1, "10.0.0.2": 1, "10.0.0.3": 1},
		podUIDByIP:  map[string]string{"10.0.0.1": "uid-fc-1", "10.0.0.2": "uid-fc-2", "10.0.0.3": "uid-ctr-1"},
	}
	loop := &Loop{
		Registry:              registry,
		FastletClient:         client,
		Interval:              20 * time.Second,
		RecoveryProbeInterval: 10 * time.Millisecond,
		RequestTimeout:        time.Second,
		MaxConcurrent:         4,
		probeSemaphore:        make(chan struct{}, 4),
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.runNodeRuntimeRecoveryLoop(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Idle when no node is fenced.
	time.Sleep(40 * time.Millisecond)
	require.Zero(t, client.count("10.0.0.1"))
	require.Zero(t, client.count("10.0.0.2"))
	require.Zero(t, client.count("10.0.0.3"))

	// Wave 1: Node 1 is fenced via RecordFeedback (ObservedAt > 2s ago so its 30s TTL is active
	// while clear grace has elapsed once recovery completes).
	registry.RecordFeedback(fc1.ID, placement.LocalFeedback{
		PodUID:     fc1.PodUID,
		Code:       fastletapi.ErrorRuntimeUnavailable,
		Reason:     fastletapi.AdmissionReasonNodeRuntimeUnavailable,
		ObservedAt: time.Now().Add(-3 * time.Second),
	})

	// Recovery loop probes only node-1's Firecracker Fastlet while node-1 is draining.
	require.Eventually(t, func() bool {
		return client.count("10.0.0.1") >= 2
	}, time.Second, 10*time.Millisecond)
	require.Zero(t, client.count("10.0.0.2"), "healthy node-2 must not be probed by recovery loop")
	require.Zero(t, client.count("10.0.0.3"), "co-located container Fastlet on node-1 must not be probed")

	// Node 1 finishes recovery; recovery loop lifts the 30s feedback fence promptly.
	client.setUnavailable("10.0.0.1", false)
	fcReq := func() []placement.FastletInfo {
		got, err := registry.SelectCandidates(placement.CandidateRequest{
			Namespace: "default", PoolName: "pool-fc",
			RuntimeName: apiv1alpha2.RuntimeFirecracker, RuntimeProfileHash: "runtime-hash",
			Now: time.Now(),
		}, 5)
		require.NoError(t, err)
		return got
	}
	require.Eventually(t, func() bool {
		return len(fcReq()) == 2
	}, time.Second, 10*time.Millisecond, "node-1 must reopen promptly without waiting for the 20s heartbeat or 30s TTL")

	// Wave 2: Kubernetes advances DaemonSet rollout to Node 2 -> Node 1 stays schedulable (zero 429 window).
	client.setUnavailable("10.0.0.2", true)
	registry.RecordFeedback(fc2.ID, placement.LocalFeedback{
		PodUID:     fc2.PodUID,
		Code:       fastletapi.ErrorRuntimeUnavailable,
		Reason:     fastletapi.AdmissionReasonNodeRuntimeUnavailable,
		ObservedAt: time.Now().Add(-3 * time.Second),
	})
	selected := fcReq()
	require.Len(t, selected, 1)
	require.Equal(t, fc1.ID, selected[0].ID, "wave handoff to node-2 must immediately route to recovered node-1")

	// Node 2 recovers; both nodes reopen and recovery loop returns to idle.
	client.setUnavailable("10.0.0.2", false)
	require.Eventually(t, func() bool {
		return len(fcReq()) == 2
	}, time.Second, 10*time.Millisecond)
	probesAfterRecovery := client.count("10.0.0.1") + client.count("10.0.0.2")
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, probesAfterRecovery, client.count("10.0.0.1")+client.count("10.0.0.2"), "recovery loop must return to idle after fences clear")
}
