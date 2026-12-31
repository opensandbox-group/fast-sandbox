package fastletcontrol

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientgocache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
			full := heartbeatFor("pod-uid-a", "boot-a", 1, 1, true)
			full.SandboxStatusesVersion = "status-a:1"
			full.SandboxStatuses = []fastletapi.SandboxStatus{{SandboxID: "sandbox-a"}}
			return full
		}
		delta := heartbeatFor("pod-uid-a", "boot-a", 2, 1, false)
		delta.Cache.Images = nil
		delta.SandboxStatuses = []fastletapi.SandboxStatus{{SandboxID: "sandbox-b"}}
		return delta
	}}
	loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: time.Second, MaxConcurrent: 1}
	loop.syncOnce(context.Background())
	loop.syncOnce(context.Background())
	require.Len(t, client.requests, 2)
	require.Equal(t, fastletapi.CacheCursor{}, client.requests[0].Cache)
	require.Equal(t, fastletapi.CacheCursor{Epoch: "boot-a", Revision: 1}, client.requests[1].Cache)
	require.Empty(t, client.requests[0].SandboxStatusesVersion)
	require.Equal(t, "status-a:1", client.requests[1].SandboxStatusesVersion)
	stored, exists := registry.GetFastletByID("fastlet-a")
	require.True(t, exists)
	require.Equal(t, []string{"alpine:latest"}, stored.Images)
	require.True(t, stored.CacheComplete)
	require.Equal(t, uint64(2), stored.HeartbeatSequence)
	require.Equal(t, map[string]fastletapi.SandboxStatus{"sandbox-b": {SandboxID: "sandbox-b"}}, stored.SandboxStatuses)
	require.Empty(t, registry.HeartbeatTargets()[0].SandboxStatusesVersion)
}

func TestPeriodicHeartbeatRefetchesSandboxStatusesOnceWithinProbeDeadline(t *testing.T) {
	for _, name := range []string{"feedback invalidates version", "wrong echo followed by another unchanged response"} {
		t.Run(name, func(t *testing.T) {
			registry := placement.NewInMemoryRegistry()
			pod := fastletInfoFromPod(readyFastletPod("fastlet-a", "pod-a", "10.0.0.1", true))
			registry.UpsertPod(pod)
			initial := heartbeatFor(pod.PodUID, "cache-a", 1, 1, true)
			initial.SandboxStatusesVersion = "status-a:1"
			initial.SandboxStatuses = []fastletapi.SandboxStatus{{SandboxID: "sandbox-a", AcceptedGeneration: 1}}
			observedAt := time.Now()
			require.NoError(t, registry.ApplyHeartbeat(pod.ID, pod.PodUID, initial, observedAt))
			feedback := initial.SandboxStatuses[0]
			feedback.AcceptedGeneration++
			var requests []fastletapi.HeartbeatRequest
			var deadlines []time.Time
			client := funcHeartbeatClient{fn: func(ctx context.Context, _ string, req *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
				deadline, hasDeadline := ctx.Deadline()
				require.True(t, hasDeadline)
				deadlines = append(deadlines, deadline)
				requests = append(requests, *req)
				response := heartbeatFor(pod.PodUID, "cache-a", uint64(len(requests)+1), 1, false)
				response.SandboxStatusesUnchanged = true
				response.SandboxStatusesVersion = initial.SandboxStatusesVersion
				switch len(requests) {
				case 1:
					if name == "feedback invalidates version" {
						registry.RecordFeedback(pod.ID, placement.LocalFeedback{PodUID: pod.PodUID, Sandbox: &feedback})
					} else {
						response.SandboxStatusesVersion = "wrong-version"
					}
				case 2:
					stored, _ := registry.GetFastletByID(pod.ID)
					require.Equal(t, observedAt, stored.LastHeartbeat)
					if name == "feedback invalidates version" {
						require.Equal(t, feedback, stored.SandboxStatuses[feedback.SandboxID])
						response.SandboxStatusesUnchanged = false
						response.SandboxStatusesVersion = "status-a:3"
						response.SandboxStatuses = []fastletapi.SandboxStatus{feedback}
					}
				}
				return response, nil
			}}
			loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: time.Second, MaxConcurrent: 1}
			loop.syncOnce(t.Context())
			require.Len(t, requests, 2)
			require.Equal(t, initial.SandboxStatusesVersion, requests[0].SandboxStatusesVersion)
			require.Empty(t, requests[1].SandboxStatusesVersion)
			require.Equal(t, requests[0].Cache, requests[1].Cache)
			require.Equal(t, deadlines[0], deadlines[1])
			stored, _ := registry.GetFastletByID(pod.ID)
			if name == "feedback invalidates version" {
				require.Equal(t, uint64(3), stored.HeartbeatSequence)
				require.Equal(t, "status-a:3", registry.HeartbeatTargets()[0].SandboxStatusesVersion)
			} else {
				require.Equal(t, initial.Sequence, stored.HeartbeatSequence)
				require.Equal(t, observedAt, stored.LastHeartbeat)
			}
		})
	}
}

func TestHeartbeatLoopRejectsResponseFromReplacedPod(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	oldPod := fastletInfoFromPod(readyFastletPod("fastlet-a", "old-uid", "10.0.0.1", true))
	newPod := fastletInfoFromPod(readyFastletPod("fastlet-a", "new-uid", "10.0.0.2", true))
	registry.UpsertPod(oldPod)
	require.NoError(t, registry.ApplyHeartbeat(oldPod.ID, oldPod.PodUID,
		heartbeatFor(oldPod.PodUID, "old-epoch", 1, 3, true), time.Now()))

	oldRequestStarted := make(chan struct{})
	releaseOldResponse := make(chan struct{})
	var addresses []string
	var cursors []fastletapi.CacheCursor
	client := funcHeartbeatClient{fn: func(ctx context.Context, ip string, req *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		addresses = append(addresses, ip)
		cursors = append(cursors, req.Cache)
		if ip == oldPod.PodIP {
			close(oldRequestStarted)
			select {
			case <-releaseOldResponse:
				return heartbeatFor(oldPod.PodUID, "old-epoch", 2, 4, true), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return heartbeatFor(newPod.PodUID, "new-epoch", 1, 1, true), nil
	}}
	loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: 5 * time.Second, MaxConcurrent: 1}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	oldRoundDone := make(chan struct{})
	go func() {
		defer close(oldRoundDone)
		loop.syncOnce(ctx)
	}()
	select {
	case <-oldRequestStarted:
	case <-ctx.Done():
		t.Fatal("old Pod probe did not reach the client")
	}

	registry.UpsertPod(newPod)
	before, exists := registry.GetFastletByID(newPod.ID)
	require.True(t, exists)
	close(releaseOldResponse)
	select {
	case <-oldRoundDone:
	case <-ctx.Done():
		t.Fatal("old Pod probe did not finish")
	}
	require.NoError(t, ctx.Err())
	after, exists := registry.GetFastletByID(newPod.ID)
	require.True(t, exists)
	require.Equal(t, before, after)

	loop.syncOnce(t.Context())
	require.Equal(t, []string{oldPod.PodIP, newPod.PodIP}, addresses)
	require.Equal(t, []fastletapi.CacheCursor{{Epoch: "old-epoch", Revision: 3}, {}}, cursors)
	stored, exists := registry.GetFastletByID(newPod.ID)
	require.True(t, exists)
	require.Equal(t, newPod.PodUID, stored.PodUID)
	require.Equal(t, "new-epoch", stored.CacheEpoch)
	require.Equal(t, uint64(1), stored.CacheRevision)
	require.Equal(t, uint64(1), stored.HeartbeatSequence)
	require.Equal(t, []string{"alpine:latest"}, stored.Images)
}

func TestHeartbeatLoopRetriesAfterRequestTimeout(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	pod := fastletInfoFromPod(readyFastletPod("fastlet-a", "pod-uid-a", "10.0.0.1", true))
	registry.UpsertPod(pod)
	var cursors []fastletapi.CacheCursor
	var timeoutErr error
	client := funcHeartbeatClient{fn: func(ctx context.Context, _ string, req *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		cursors = append(cursors, req.Cache)
		switch len(cursors) {
		case 1:
			return heartbeatFor(pod.PodUID, "boot-a", 1, 3, true), nil
		case 2:
			<-ctx.Done()
			timeoutErr = ctx.Err()
			return nil, timeoutErr
		default:
			return heartbeatFor(pod.PodUID, "boot-a", 2, 4, true), nil
		}
	}}
	loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: 20 * time.Millisecond, MaxConcurrent: 1}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	loop.syncOnce(ctx)
	before, exists := registry.GetFastletByID(pod.ID)
	require.True(t, exists)
	require.Equal(t, uint64(1), before.HeartbeatSequence)

	loop.syncOnce(ctx)
	require.ErrorIs(t, timeoutErr, context.DeadlineExceeded)
	require.NoError(t, ctx.Err())
	after, exists := registry.GetFastletByID(pod.ID)
	require.True(t, exists)
	require.Equal(t, before, after)

	loop.syncOnce(ctx)
	saved := fastletapi.CacheCursor{Epoch: "boot-a", Revision: 3}
	require.Equal(t, []fastletapi.CacheCursor{{}, saved, saved}, cursors)
	stored, exists := registry.GetFastletByID(pod.ID)
	require.True(t, exists)
	require.Equal(t, uint64(2), stored.HeartbeatSequence)
	require.Equal(t, uint64(4), stored.CacheRevision)
	require.True(t, stored.LastHeartbeat.After(before.LastHeartbeat))
}

func TestHeartbeatLoopProbesPodsWithAddresses(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	var mu sync.Mutex
	var addresses []string
	client := funcHeartbeatClient{fn: func(_ context.Context, ip string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		mu.Lock()
		addresses = append(addresses, ip)
		mu.Unlock()
		return heartbeatFor(ip, "boot-a", 1, 1, true), nil
	}}
	loop := &Loop{Registry: registry, FastletClient: client, RequestTimeout: time.Second, MaxConcurrent: 2}
	loop.syncOnce(t.Context())
	require.Empty(t, addresses)

	registry.UpsertPod(fastletInfoFromPod(readyFastletPod("no-address", "no-address-uid", "", true)))
	registry.UpsertPod(fastletInfoFromPod(readyFastletPod("unready", "10.0.0.1", "10.0.0.1", false)))
	draining := readyFastletPod("draining", "10.0.0.2", "10.0.0.2", true)
	draining.Annotations = map[string]string{placement.AnnotationDraining: "true"}
	registry.UpsertPod(fastletInfoFromPod(draining))

	loop.syncOnce(t.Context())
	require.ElementsMatch(t, []string{"10.0.0.1", "10.0.0.2"}, addresses)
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

type fakeHandlerReg struct {
	synced atomic.Bool
}

func (r *fakeHandlerReg) HasSynced() bool {
	return r.synced.Load()
}

type fakePodInformer struct {
	ctrlcache.Informer
	mu       sync.Mutex
	handlers []clientgocache.ResourceEventHandler
	reg      *fakeHandlerReg
}

func (f *fakePodInformer) AddEventHandler(handler clientgocache.ResourceEventHandler) (clientgocache.ResourceEventHandlerRegistration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handlers = append(f.handlers, handler)
	if f.reg == nil {
		f.reg = &fakeHandlerReg{}
	}
	return f.reg, nil
}

func (f *fakePodInformer) deliverInitialPods(pods ...*corev1.Pod) {
	f.mu.Lock()
	handlers := append([]clientgocache.ResourceEventHandler(nil), f.handlers...)
	reg := f.reg
	f.mu.Unlock()
	for _, pod := range pods {
		for _, handler := range handlers {
			handler.OnAdd(pod, true)
		}
	}
	if reg != nil {
		reg.synced.Store(true)
	}
}

func (f *fakePodInformer) deliverAdd(pod *corev1.Pod) {
	f.mu.Lock()
	handlers := append([]clientgocache.ResourceEventHandler(nil), f.handlers...)
	f.mu.Unlock()
	for _, handler := range handlers {
		handler.OnAdd(pod, false)
	}
}

func (f *fakePodInformer) deliverUpdate(previous, current *corev1.Pod) {
	f.mu.Lock()
	handlers := append([]clientgocache.ResourceEventHandler(nil), f.handlers...)
	f.mu.Unlock()
	for _, handler := range handlers {
		handler.OnUpdate(previous, current)
	}
}

type fakePodCache struct {
	ctrlcache.Cache
	informer *fakePodInformer
	synced   chan struct{}
}

func newFakePodCache() *fakePodCache {
	return &fakePodCache{
		informer: &fakePodInformer{},
		synced:   make(chan struct{}),
	}
}

func (c *fakePodCache) GetInformer(_ context.Context, _ client.Object, _ ...ctrlcache.InformerGetOption) (ctrlcache.Informer, error) {
	return c.informer, nil
}

func (c *fakePodCache) WaitForCacheSync(ctx context.Context) bool {
	select {
	case <-c.synced:
		return true
	case <-ctx.Done():
		return false
	}
}

type funcHeartbeatClient struct {
	fn func(ctx context.Context, ip string, req *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error)
}

func (c funcHeartbeatClient) Heartbeat(ctx context.Context, ip string, req *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
	return c.fn(ctx, ip, req)
}

func readyFastletPod(name, uid, ip string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID(uid),
			Labels: map[string]string{"app": "sandbox-fastlet", "fast-sandbox.io/pool": "pool-a"},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
}

func TestLoopNeedLeaderElectionAndCacheValidation(t *testing.T) {
	loop := NewLoop(nil, placement.NewInMemoryRegistry(), nil)
	require.False(t, loop.NeedLeaderElection())
	require.ErrorContains(t, loop.RegisterInformer(context.Background()), "cache is required")
}

func TestLoopInitialSweepCompletesImmediatelyWithNoFastlets(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	var calls atomic.Int32
	client := funcHeartbeatClient{fn: func(context.Context, string, *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		calls.Add(1)
		return nil, errors.New("unexpected probe")
	}}
	loop := NewLoop(podCache, registry, client)
	loop.Interval = time.Hour

	require.NoError(t, loop.RegisterInformer(context.Background()))
	require.False(t, loop.InitialSyncComplete())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	podCache.informer.deliverInitialPods()
	close(podCache.synced)

	require.Eventually(t, loop.InitialSyncComplete, time.Second, 5*time.Millisecond)
	require.Zero(t, calls.Load())

	cancel()
	require.NoError(t, <-done)
}

func TestLoopInitialSweepWaitsForProbesAndProbesReadyFastletsOnce(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	release := make(chan struct{})
	var mu sync.Mutex
	counts := make(map[string]int)
	uidByIP := map[string]string{
		"10.0.0.1": "uid-1",
		"10.0.0.2": "uid-2",
		"10.0.0.3": "uid-3",
	}
	client := funcHeartbeatClient{fn: func(ctx context.Context, ip string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		mu.Lock()
		counts[ip]++
		mu.Unlock()
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return heartbeatFor(uidByIP[ip], "boot-"+ip, 1, 1, true), nil
	}}

	loop := NewLoop(podCache, registry, client)
	loop.Interval = time.Hour
	loop.MaxConcurrent = 2
	loop.InitialSyncTimeout = 2 * time.Second

	require.NoError(t, loop.RegisterInformer(context.Background()))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	// Deliver initial list before cache sync flips; AddFunc must not launch
	// premature probeAsync calls before initialSweep runs.
	podCache.informer.deliverInitialPods(
		readyFastletPod("fastlet-1", "uid-1", "10.0.0.1", true),
		readyFastletPod("fastlet-2", "uid-2", "10.0.0.2", true),
		readyFastletPod("fastlet-3", "uid-3", "10.0.0.3", true),
		readyFastletPod("fastlet-unready", "uid-4", "10.0.0.4", false),
	)
	close(podCache.synced)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(counts) == 2
	}, time.Second, 5*time.Millisecond)
	require.False(t, loop.InitialSyncComplete(), "readyz must wait while initial sweep probes are still in flight")

	close(release)
	require.Eventually(t, loop.InitialSyncComplete, time.Second, 5*time.Millisecond)

	mu.Lock()
	require.Equal(t, map[string]int{"10.0.0.1": 1, "10.0.0.2": 1, "10.0.0.3": 1}, counts)
	mu.Unlock()

	for _, name := range []placement.FastletID{"fastlet-1", "fastlet-2", "fastlet-3"} {
		info, ok := registry.GetFastletByID(name)
		require.True(t, ok)
		require.False(t, info.LastHeartbeat.IsZero())
		require.True(t, info.RuntimeReady)
	}

	cancel()
	require.NoError(t, <-done)
}

func TestLoopInitialSweepUnblocksOnTimeoutAndProbesRemainingInBackground(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	uidByIP := map[string]string{
		"10.0.0.1": "uid-1",
		"10.0.0.2": "uid-2",
		"10.0.0.3": "uid-3",
	}
	var healthyAttempts atomic.Int32
	client := funcHeartbeatClient{fn: func(ctx context.Context, ip string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		if ip == "10.0.0.1" {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		// Delay briefly on the first attempt so the bounded initial sweep times out
		// before all remaining Fastlets finish, then complete quickly in background.
		if healthyAttempts.Add(1) == 1 {
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return heartbeatFor(uidByIP[ip], "boot-"+ip, 1, 1, true), nil
	}}

	loop := NewLoop(podCache, registry, client)
	loop.Interval = time.Hour
	loop.MaxConcurrent = 1
	loop.InitialSyncTimeout = 60 * time.Millisecond
	loop.InitialProbeTimeout = 50 * time.Millisecond
	loop.RequestTimeout = 200 * time.Millisecond

	require.NoError(t, loop.RegisterInformer(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	podCache.informer.deliverInitialPods(
		readyFastletPod("fastlet-1", "uid-1", "10.0.0.1", true),
		readyFastletPod("fastlet-2", "uid-2", "10.0.0.2", true),
		readyFastletPod("fastlet-3", "uid-3", "10.0.0.3", true),
	)
	close(podCache.synced)

	started := time.Now()
	require.Eventually(t, loop.InitialSyncComplete, time.Second, 5*time.Millisecond)
	require.Less(t, time.Since(started), 500*time.Millisecond, "initial sweep must not block readyz past its startup cap")

	// Remaining healthy Fastlets should still converge in the background
	// without waiting for the 1h steady-state Interval.
	require.Eventually(t, func() bool {
		info2, ok2 := registry.GetFastletByID("fastlet-2")
		info3, ok3 := registry.GetFastletByID("fastlet-3")
		return ok2 && ok3 && !info2.LastHeartbeat.IsZero() && !info3.LastHeartbeat.IsZero()
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	require.NoError(t, <-done)
}

func TestLoopInitialSweepHandsUnsettledFastletToBackgroundRetry(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	var attempt atomic.Uint64
	client := funcHeartbeatClient{fn: func(context.Context, string, *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		n := attempt.Add(1)
		hb := heartbeatFor("uid-1", "boot-1", n, 1, true)
		hb.InfraReady = n > 1
		return hb, nil
	}}

	loop := NewLoop(podCache, registry, client)
	loop.Interval = time.Hour
	loop.ReadinessRetryInterval = 10 * time.Millisecond
	loop.InitialSyncTimeout = time.Second

	require.NoError(t, loop.RegisterInformer(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	podCache.informer.deliverInitialPods(readyFastletPod("fastlet-1", "uid-1", "10.0.0.1", true))
	close(podCache.synced)

	require.Eventually(t, loop.InitialSyncComplete, time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		info, ok := registry.GetFastletByID("fastlet-1")
		return ok && info.InfraReady && info.HeartbeatSequence >= 2
	}, time.Second, 10*time.Millisecond)

	cancel()
	require.NoError(t, <-done)
}

func TestLoopCancelledBeforeInitialSweepNeverMarksReady(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	startedProbe := make(chan struct{}, 1)
	client := funcHeartbeatClient{fn: func(ctx context.Context, _ string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		select {
		case startedProbe <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}

	loop := NewLoop(podCache, registry, client)
	loop.Interval = time.Hour
	loop.InitialSyncTimeout = 5 * time.Second

	require.NoError(t, loop.RegisterInformer(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	podCache.informer.deliverInitialPods(readyFastletPod("fastlet-1", "uid-1", "10.0.0.1", true))
	close(podCache.synced)

	select {
	case <-startedProbe:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial probe to start")
	}

	cancel()
	require.NoError(t, <-done)
	require.False(t, loop.InitialSyncComplete())
}

func TestLoopInitialSweepDoesNotStarveHealthyFastletsWithRetries(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	healthyUIDs := map[string]string{
		"10.0.0.10": "uid-h1",
		"10.0.0.11": "uid-h2",
	}
	var mu sync.Mutex
	sweepCounts := make(map[string]int)
	var loop *Loop
	client := funcHeartbeatClient{fn: func(ctx context.Context, ip string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		if !loop.InitialSyncComplete() {
			mu.Lock()
			sweepCounts[ip]++
			mu.Unlock()
		}
		if uid, ok := healthyUIDs[ip]; ok {
			return heartbeatFor(uid, "boot-"+ip, 1, 1, true), nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}

	loop = NewLoop(podCache, registry, client)
	loop.Interval = time.Hour
	loop.MaxConcurrent = 2
	loop.InitialProbeTimeout = 40 * time.Millisecond
	loop.RequestTimeout = 180 * time.Millisecond
	loop.InitialSyncTimeout = 200 * time.Millisecond

	require.NoError(t, loop.RegisterInformer(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	// 4 unreachable + 2 healthy Fastlets at concurrency 2 take ~80-100ms when
	// retries are deferred until after initialSweep; mid-sweep probeAsync retries
	// with 180ms RequestTimeout would starve the healthy Fastlets past 200ms.
	podCache.informer.deliverInitialPods(
		readyFastletPod("dead-1", "uid-d1", "10.0.0.1", true),
		readyFastletPod("dead-2", "uid-d2", "10.0.0.2", true),
		readyFastletPod("dead-3", "uid-d3", "10.0.0.3", true),
		readyFastletPod("dead-4", "uid-d4", "10.0.0.4", true),
		readyFastletPod("healthy-1", "uid-h1", "10.0.0.10", true),
		readyFastletPod("healthy-2", "uid-h2", "10.0.0.11", true),
	)
	close(podCache.synced)

	require.Eventually(t, loop.InitialSyncComplete, time.Second, 5*time.Millisecond)

	for _, name := range []placement.FastletID{"healthy-1", "healthy-2"} {
		info, ok := registry.GetFastletByID(name)
		require.True(t, ok)
		require.False(t, info.LastHeartbeat.IsZero(), "healthy fastlet %s must be observed before /readyz opens", name)
	}
	mu.Lock()
	for ip, count := range sweepCounts {
		require.Equal(t, 1, count, "fastlet %s must only be probed once during initialSweep", ip)
	}
	mu.Unlock()

	cancel()
	require.NoError(t, <-done)
}

func TestLoopDynamicWatchEventsProbeAfterInitialSync(t *testing.T) {
	podCache := newFakePodCache()
	registry := placement.NewInMemoryRegistry()
	uidByIP := map[string]string{
		"10.0.0.20": "uid-added",
		"10.0.0.21": "uid-updated",
	}
	client := funcHeartbeatClient{fn: func(_ context.Context, ip string, _ *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
		uid, ok := uidByIP[ip]
		if !ok {
			return nil, errors.New("unexpected fastlet ip " + ip)
		}
		return heartbeatFor(uid, "boot-"+ip, 1, 1, true), nil
	}}

	loop := NewLoop(podCache, registry, client)
	loop.Interval = time.Hour

	require.NoError(t, loop.RegisterInformer(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- loop.Start(ctx) }()

	unreadyPod := readyFastletPod("fastlet-updated", "uid-updated", "10.0.0.21", false)
	podCache.informer.deliverInitialPods(unreadyPod)
	close(podCache.synced)

	require.Eventually(t, loop.InitialSyncComplete, time.Second, 5*time.Millisecond)

	// Post-sync OnAdd for a Ready Pod triggers live probing.
	podCache.informer.deliverAdd(readyFastletPod("fastlet-added", "uid-added", "10.0.0.20", true))
	require.Eventually(t, func() bool {
		info, ok := registry.GetFastletByID("fastlet-added")
		return ok && !info.LastHeartbeat.IsZero() && info.RuntimeReady
	}, time.Second, 5*time.Millisecond)

	// Post-sync OnUpdate transitioning PodReady false -> true triggers live probing.
	nowReadyPod := readyFastletPod("fastlet-updated", "uid-updated", "10.0.0.21", true)
	podCache.informer.deliverUpdate(unreadyPod, nowReadyPod)
	require.Eventually(t, func() bool {
		info, ok := registry.GetFastletByID("fastlet-updated")
		return ok && !info.LastHeartbeat.IsZero() && info.RuntimeReady
	}, time.Second, 5*time.Millisecond)

	cancel()
	require.NoError(t, <-done)
}
