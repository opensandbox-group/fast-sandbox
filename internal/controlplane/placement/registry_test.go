package placement

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/fastlet/resourceadmission"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/testutil"
)

var registryNow = time.Unix(1000, 0)

func TestFastletIDSeparatesNonDefaultNamespaces(t *testing.T) {
	require.Equal(t, FastletID("fastlet-a"), NewFastletID("default", "fastlet-a"))
	require.NotEqual(t, NewFastletID("tenant-a", "fastlet-a"), NewFastletID("tenant-b", "fastlet-a"))
}

func readyFastlet(id string, used, capacity int, images ...string) FastletInfo {
	return FastletInfo{
		ID: FastletID(id), Namespace: "default", PodName: id, PodUID: "uid-" + id,
		PodIP: "10.0.0.1", NodeName: "node-a", PoolName: "pool-a",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash",
		PodReady: true, RuntimeReady: true, InfraReady: true,
		Admission: fastletapi.AdmissionStatus{Capacity: capacity, Used: used, Running: used},
		Images:    append([]string(nil), images...), CacheEpoch: "boot-a", CacheRevision: 1, CacheComplete: true,
		SandboxStatuses: make(map[string]fastletapi.SandboxStatus), HeartbeatSequence: 1, LastHeartbeat: registryNow, PodObservedAt: registryNow,
	}
}

func seedFastlet(tb testing.TB, registry *InMemoryRegistry, info FastletInfo) {
	tb.Helper()
	pod := FastletInfo{
		ID: info.ID, Namespace: info.Namespace, PodName: info.PodName, PodUID: info.PodUID,
		PodIP: info.PodIP, NodeName: info.NodeName, PoolName: info.PoolName, PoolUID: info.PoolUID,
		RuntimeName: info.RuntimeName, RuntimeProfileHash: info.RuntimeProfileHash,
		ResourceProfileHash: info.ResourceProfileHash,
		InfraRevision:       info.InfraRevision, PodReady: info.PodReady, PodObservedAt: info.PodObservedAt,
		ResourceCapacity: info.ResourceCapacity, AwaitingSurgeAdmission: info.AwaitingSurgeAdmission,
	}
	registry.UpsertPod(pod)
	sequence := info.HeartbeatSequence
	if sequence == 0 {
		sequence = 1
	}
	if previous, exists := registry.GetFastletByID(info.ID); exists && previous.PodUID == info.PodUID && sequence <= previous.HeartbeatSequence {
		sequence = previous.HeartbeatSequence + 1
	}
	statuses := make([]fastletapi.SandboxStatus, 0, len(info.SandboxStatuses))
	for _, status := range info.SandboxStatuses {
		statuses = append(statuses, status)
	}
	epoch := info.CacheEpoch
	if epoch == "" {
		epoch = "boot-a"
	}
	heartbeat := &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			Capabilities:  info.Capabilities,
			FastletPodUID: info.PodUID, RuntimeReady: info.RuntimeReady, Draining: info.Draining,
			RuntimeProfileHash: info.RuntimeProfileHash, Admission: info.Admission, ResourceProfileHash: info.ResourceProfileHash,
			InfraRevision: info.InfraRevision, InfraReady: info.InfraReady,
			PreparedArtifacts: info.PreparedArtifacts, SandboxStatuses: statuses,
		},
		Sequence: sequence,
		Cache: fastletapi.CacheSnapshot{
			Epoch: epoch, Revision: info.CacheRevision, Full: true, Complete: info.CacheComplete, Images: info.Images,
		},
	}
	observedAt := info.LastHeartbeat
	if observedAt.IsZero() {
		observedAt = registryNow
	}
	require.NoError(tb, registry.ApplyHeartbeat(info.ID, info.PodUID, heartbeat, observedAt))
}

func candidate(image, stableKey string) CandidateRequest {
	return CandidateRequest{
		Namespace: "default", PoolName: "pool-a", RuntimeName: apiv1alpha2.RuntimeContainer,
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash",
		Image: image, StableKey: stableKey, Now: registryNow,
	}
}

func resourceAwareFastlet(id string, used int, state fastletapi.AdmissionState, revision uint64, images ...string) FastletInfo {
	info := readyFastlet(id, used, 10, images...)
	info.ResourceCapacity = ResourceDemand{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")}
	info.Admission.Resources = &fastletapi.ResourceAdmissionStatus{
		Version: "v2", Epoch: "resource-epoch-a", Revision: revision,
		Capacity:  fastletapi.SandboxResourceVector{CPU: "4", Memory: "8Gi"},
		Committed: fastletapi.SandboxResourceVector{CPU: fmt.Sprintf("%d", used), Memory: fmt.Sprintf("%dGi", used*2)},
		State:     state,
	}
	return info
}

func resourceAwareCandidate(image string) CandidateRequest {
	request := candidate(image, "resource-request-a")
	request.ResourceMode = apiv1alpha2.SandboxResourceModeResourceAware
	request.Demand = ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi")}
	return request
}

func TestSelectCandidatesTopKMatchesFullRanking(t *testing.T) {
	registry := NewInMemoryRegistry()
	request := resourceAwareCandidate("alpine:latest")
	request.Affinity = FastletAffinity{
		Mode: AffinityPreferred, FastletName: "fastlet-39", PodUID: "uid-fastlet-39",
	}
	for index := 0; index < 40; index++ {
		id := fmt.Sprintf("fastlet-%02d", index)
		info := resourceAwareFastlet(id, index%4, fastletapi.AdmissionStateOpen, 1)
		if index%2 == 0 {
			info.Images = []string{request.Image}
		}
		seedFastlet(t, registry, info)
	}

	for _, seed := range []string{"", "fastpath-a"} {
		registry.SetServerSeed(seed)
		all, err := registry.SelectCandidates(request, 0)
		require.NoError(t, err)
		require.Len(t, all, 40)
		require.Equal(t, FastletID("fastlet-39"), all[0].ID)

		for _, k := range []int{-1, 0, 1, 3, 32, 40, 41} {
			want := all
			if k > 0 {
				want = all[:min(k, len(all))]
			}
			// Each call can see a different map order, including a late winner.
			for range 16 {
				got, err := registry.SelectCandidates(request, k)
				require.NoError(t, err)
				require.Equal(t, want, got, "seed %q, k=%d", seed, k)
			}
		}

		for _, eligible := range []int{0, 2, 3} {
			filtered := request
			filtered.ExcludedFastlets = make(map[FastletID]struct{})
			for _, info := range all[eligible:] {
				filtered.ExcludedFastlets[info.ID] = struct{}{}
			}
			want, err := registry.SelectCandidates(filtered, 0)
			require.NoError(t, err)
			require.Equal(t, all[:eligible], want)
			got, err := registry.SelectCandidates(filtered, 3)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	}

	empty := NewInMemoryRegistry()
	for _, k := range []int{-1, 0, 1, 3, 32} {
		got, err := empty.SelectCandidates(request, k)
		require.NoError(t, err)
		require.Empty(t, got)
	}
}

func TestRankedFastletLess(t *testing.T) {
	for _, tc := range []struct {
		name       string
		best, next rankedFastlet
	}{
		{"preferred affinity before image", rankedFastlet{affinityHit: true}, rankedFastlet{imageHit: true}},
		{"image before load", rankedFastlet{imageHit: true, loadBucket: 9}, rankedFastlet{loadBucket: 1}},
		{"load before server order", rankedFastlet{loadBucket: 1, serverOrder: 9}, rankedFastlet{loadBucket: 2, serverOrder: 1}},
		{"server order before stable order", rankedFastlet{loadBucket: 2, serverOrder: 1, stableOrder: 9}, rankedFastlet{loadBucket: 2, serverOrder: 2, stableOrder: 1}},
		{"stable order before ID", rankedFastlet{id: "b", serverOrder: 2, stableOrder: 1}, rankedFastlet{id: "a", serverOrder: 2, stableOrder: 2}},
		{"ID when both hashes tie", rankedFastlet{id: "a", serverOrder: 2, stableOrder: 1}, rankedFastlet{id: "b", serverOrder: 2, stableOrder: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, rankedFastletLess(tc.best, tc.next))
			require.False(t, rankedFastletLess(tc.next, tc.best))
			require.False(t, rankedFastletLess(tc.best, tc.best))
		})
	}
}

func TestSelectCandidatesTopKRecordsUntruncatedCounts(t *testing.T) {
	registry := NewInMemoryRegistry()
	request := candidate("alpine:latest", "request-a")
	request.Affinity = FastletAffinity{Mode: AffinityPreferred, FastletName: "preferred"}
	seedFastlet(t, registry, readyFastlet("preferred", 0, 5))
	for _, id := range []string{"a", "b", "c", "d"} {
		seedFastlet(t, registry, readyFastlet(id, 0, 5, request.Image))
	}
	stale := readyFastlet("stale", 0, 5, request.Image)
	stale.LastHeartbeat = registryNow.Add(-2 * DefaultObservationStaleAfter)
	seedFastlet(t, registry, stale)
	missing := readyFastlet("missing", 0, 5, request.Image)
	missing.LastHeartbeat = time.Time{}
	registry.UpsertPod(missing)
	draining := readyFastlet("draining", 0, 5, request.Image)
	draining.Draining = true
	seedFastlet(t, registry, draining)

	candidateCount := func(state string) (uint64, float64) {
		registryCandidateCount.WithLabelValues(state)
		families, err := controllermetrics.Registry.Gather()
		require.NoError(t, err)
		for _, family := range families {
			if family.GetName() != "fast_sandbox_registry_candidate_count" {
				continue
			}
			for _, metric := range family.Metric {
				labels := metric.GetLabel()
				if len(labels) == 1 && labels[0].GetName() == "state" && labels[0].GetValue() == state {
					histogram := metric.GetHistogram()
					return histogram.GetSampleCount(), histogram.GetSampleSum()
				}
			}
		}
		t.Fatalf("candidate count metric for %q not found", state)
		return 0, 0
	}
	watchedCount, watchedSum := candidateCount("watched")
	eligibleCount, eligibleSum := candidateCount("eligible")
	const heartbeatMetric = "fast_sandbox_registry_heartbeat_age_seconds"
	staleLabels := map[string]string{"state": "stale"}
	missingLabels := map[string]string{"state": "missing"}
	staleBefore := gatheredHistogramCount(t, heartbeatMetric, staleLabels)
	missingBefore := gatheredHistogramCount(t, heartbeatMetric, missingLabels)
	const imageMetric = "fast_sandbox_image_affinity_result_total"
	const affinityMetric = "fast_sandbox_placement_affinity_result_total"
	imageMiss := map[string]string{"result": "miss"}
	preferredHit := map[string]string{"mode": string(AffinityPreferred), "result": "hit"}
	imageAffinityResult.WithLabelValues("miss")
	placementAffinityResult.WithLabelValues(string(AffinityPreferred), "hit")
	imageBefore := gatheredCounterValue(t, imageMetric, imageMiss)
	preferredBefore := gatheredCounterValue(t, affinityMetric, preferredHit)

	got, err := registry.SelectCandidates(request, 3)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, FastletID("preferred"), got[0].ID)
	count, sum := candidateCount("watched")
	require.Equal(t, watchedCount+1, count)
	require.Equal(t, watchedSum+8, sum)
	count, sum = candidateCount("eligible")
	require.Equal(t, eligibleCount+1, count)
	require.Equal(t, eligibleSum+5, sum)
	require.Equal(t, staleBefore+1, gatheredHistogramCount(t, heartbeatMetric, staleLabels))
	require.Equal(t, missingBefore+1, gatheredHistogramCount(t, heartbeatMetric, missingLabels))
	require.Equal(t, imageBefore+1, gatheredCounterValue(t, imageMetric, imageMiss))
	require.Equal(t, preferredBefore+1, gatheredCounterValue(t, affinityMetric, preferredHit))
}

func TestTopKPrefersImageThenLoadAndDoesNotAllocate(t *testing.T) {
	registry := NewInMemoryRegistry()
	seedFastlet(t, registry, readyFastlet("cache-hit", 4, 5, "alpine:latest"))
	seedFastlet(t, registry, readyFastlet("cache-miss", 0, 5, "ubuntu:24.04"))

	selected := registry.TopK(candidate("docker.io/library/alpine:latest", "request-a"), 2)
	require.Len(t, selected, 2)
	require.Equal(t, FastletID("cache-hit"), selected[0].ID, "cache hit precedes a less-loaded miss")
	stored, ok := registry.GetFastletByID("cache-hit")
	require.True(t, ok)
	require.Equal(t, 4, stored.Used(), "selection must not consume Registry capacity")
}

func TestTopKRequiresRootfsBootCapabilityBeforeRanking(t *testing.T) {
	r := NewInMemoryRegistry()
	req := candidate("alpine:latest", "override")
	req.RequiredCapability = fastletapi.CapabilityRootfsBootCreate
	seedFastlet(t, r, readyFastlet("old-warm", 0, 5, req.Image))
	require.Empty(t, r.TopK(req, 1))
	next := readyFastlet("new-cold", 0, 5)
	next.Capabilities = []string{fastletapi.CapabilityRootfsBootCreate}
	seedFastlet(t, r, next)
	got := r.TopK(req, 1)
	require.Len(t, got, 1)
	require.Equal(t, next.ID, got[0].ID)
}

func TestTopKMatchesFirecrackerCacheKeys(t *testing.T) {
	for _, test := range []struct {
		name            string
		image           string
		cachedReference string
		wantHit         bool
	}{
		{"image reference", "example.com/app:v1", "example.com/app:v1", true},
		{"raw reference", "docker.io/library/alpine:Latest", "docker.io/library/alpine:Latest", true},
		{"template ID", "Template-AbC123", "Template-AbC123", true},
		{"different tag", "example.com/app:v2", "example.com/app:v1", false},
		{"normalized alias is distinct", "docker.io/library/alpine:latest", "alpine:latest", false},
		{"checkpoint is distinct", "example.com/app:v1", "checkpoint:sha256:checkpoint-digest", false},
		{"no image requested", "", "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			registry := NewInMemoryRegistry()
			cacheKey := fmt.Sprintf("%x", sha256.Sum256([]byte(test.cachedReference)))
			cached := readyFastlet("cached", 4, 5, cacheKey)
			uncached := readyFastlet("uncached", 0, 5)
			cached.RuntimeName, uncached.RuntimeName = apiv1alpha2.RuntimeFirecracker, apiv1alpha2.RuntimeFirecracker
			seedFastlet(t, registry, cached)
			seedFastlet(t, registry, uncached)
			request := candidate(test.image, "request-a")
			request.RuntimeName = apiv1alpha2.RuntimeFirecracker

			selected := registry.TopK(request, 1)
			require.Len(t, selected, 1)
			want := uncached.ID
			if test.wantHit {
				want = cached.ID
			}
			require.Equal(t, want, selected[0].ID)
		})
	}
}

func TestTopKDoesNotMutateAdmission(t *testing.T) {
	registry := NewInMemoryRegistry()
	registry.clock = func() time.Time { return registryNow }
	seedFastlet(t, registry, readyFastlet("fastlet-a", 0, 5))
	firstChoice := registry.TopK(candidate("alpine:latest", "request-a"), 1)
	secondChoice := registry.TopK(candidate("alpine:latest", "request-b"), 1)
	require.Len(t, firstChoice, 1)
	require.Len(t, secondChoice, 1)
	require.Equal(t, firstChoice[0].ID, secondChoice[0].ID)
	stored, _ := registry.GetFastletByID(firstChoice[0].ID)
	require.Equal(t, 0, stored.Used())
}

func TestTopKExcludesPreviouslyTriedFastletsBeforeRanking(t *testing.T) {
	registry := NewInMemoryRegistry()
	seedFastlet(t, registry, readyFastlet("tried-hit", 0, 5, "alpine:latest"))
	seedFastlet(t, registry, readyFastlet("spare-miss", 0, 5))
	request := candidate("alpine:latest", "request-a")
	request.ExcludedFastlets = map[FastletID]struct{}{"tried-hit": {}}
	selected := registry.TopK(request, 1)
	require.Len(t, selected, 1)
	require.Equal(t, FastletID("spare-miss"), selected[0].ID)
	stored, _ := registry.GetFastletByID("tried-hit")
	require.Zero(t, stored.Used())
	require.Len(t, registry.TopK(candidate("alpine:latest", "request-b"), 2), 2, "exclusion is request-local")
}

func TestTopKHardFiltersStaleDrainingProfilesAndCapacity(t *testing.T) {
	registry := NewInMemoryRegistry()
	stale := readyFastlet("stale", 0, 5)
	stale.LastHeartbeat = registryNow.Add(-time.Minute)
	draining := readyFastlet("draining", 0, 5)
	draining.Draining = true
	wrongProfile := readyFastlet("wrong-profile", 0, 5)
	wrongProfile.RuntimeProfileHash = "other"
	full := readyFastlet("full", 5, 5)
	ready := readyFastlet("ready", 1, 5)
	for _, info := range []FastletInfo{stale, draining, wrongProfile, full, ready} {
		seedFastlet(t, registry, info)
	}
	selected := registry.TopK(candidate("alpine:latest", "request-a"), 3)
	require.Len(t, selected, 1)
	require.Equal(t, FastletID("ready"), selected[0].ID)
}

func TestTopKScopesPoolUIDOnlyWhenRequested(t *testing.T) {
	registry := NewInMemoryRegistry()
	owned := readyFastlet("owned", 0, 5)
	owned.PoolUID = "pool-uid"
	oldPool := readyFastlet("previous-pool", 0, 5)
	oldPool.PoolUID = "previous-pool-uid"
	untagged := readyFastlet("untagged", 0, 5)
	for _, info := range []FastletInfo{owned, oldPool, untagged} {
		seedFastlet(t, registry, info)
	}
	request := candidate("alpine:latest", "request-a")
	selected := registry.TopK(request, 3)
	require.Len(t, selected, 3, "an empty request UID matches by Pool name even when a Fastlet has no UID")
	request.PoolUID = owned.PoolUID
	selected = registry.TopK(request, 3)
	require.Len(t, selected, 1, "UID-scoped placement excludes a previous Pool incarnation and untagged Fastlets")
	require.Equal(t, owned.ID, selected[0].ID)
}

func TestTopKResourceAwareFiltersCommitmentBeforeCacheRanking(t *testing.T) {
	registry := NewInMemoryRegistry()
	cpuFull := resourceAwareFastlet("cpu-full-cache-hit", 4, fastletapi.AdmissionStateOpen, 1, "alpine:latest")
	memoryFull := resourceAwareFastlet("memory-full-cache-hit", 2, fastletapi.AdmissionStateOpen, 1, "alpine:latest")
	memoryFull.ResourceCapacity.Memory = resource.MustParse("4Gi")
	eligible := resourceAwareFastlet("eligible-cache-miss", 1, fastletapi.AdmissionStateOpen, 1)
	for _, info := range []FastletInfo{cpuFull, memoryFull, eligible} {
		seedFastlet(t, registry, info)
	}

	selected := registry.TopK(resourceAwareCandidate("alpine:latest"), 3)
	require.Len(t, selected, 1)
	require.Equal(t, FastletID("eligible-cache-miss"), selected[0].ID)
}

func TestTopKResourceAwareRequiresFreshOpenState(t *testing.T) {
	registry := NewInMemoryRegistry()
	open := resourceAwareFastlet("open-cache-miss", 1, fastletapi.AdmissionStateOpen, 1)
	deprecated := resourceAwareFastlet("deprecated-degraded-cache-hit", 0, fastletapi.AdmissionState("DEGRADED"), 1, "alpine:latest")
	blocked := resourceAwareFastlet("blocked", 0, fastletapi.AdmissionStateBlocked, 1)
	unknown := resourceAwareFastlet("unknown", 0, fastletapi.AdmissionStateUnknown, 1)
	stale := resourceAwareFastlet("stale", 0, fastletapi.AdmissionStateOpen, 1)
	stale.LastHeartbeat = registryNow.Add(-time.Minute)
	for _, info := range []FastletInfo{open, deprecated, blocked, unknown, stale} {
		seedFastlet(t, registry, info)
	}

	selected := registry.TopK(resourceAwareCandidate("alpine:latest"), 10)
	require.Len(t, selected, 1)
	require.Equal(t, FastletID("open-cache-miss"), selected[0].ID)
}

func TestTopKWaitsForFirstSurgeAdmission(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("surge", 0, fastletapi.AdmissionStateOpen, 1)
	info.AwaitingSurgeAdmission = true
	seedFastlet(t, registry, info)
	request := resourceAwareCandidate("alpine:latest")
	require.Empty(t, registry.TopK(request, 1))
	info.AwaitingSurgeAdmission = false
	registry.UpsertPod(info)
	require.Len(t, registry.TopK(request, 1), 1)
}

func TestResourceSchedulabilityAppliesRejectionCooldownToEveryConsumer(t *testing.T) {
	info := resourceAwareFastlet("cooldown", 1, fastletapi.AdmissionStateOpen, 2)
	info.ResourceReceivedAt = registryNow
	info.ResourceCommitted = ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi")}
	info.RejectedUntil = registryNow.Add(5 * time.Second)

	view := ResourceSchedulability(info, registryNow, DefaultObservationStaleAfter)
	require.False(t, view.Schedulable)
	require.Zero(t, view.FreeSlots)
	require.Zero(t, view.FreeResources.CPU.Sign())
	require.Zero(t, view.FreeResources.Memory.Sign())
	require.Zero(t, EffectiveFreeCapacity(
		info, ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi")},
		registryNow, DefaultObservationStaleAfter,
	))
}

func TestTopKPropagatesFreshHostMemoryPressureAcrossPools(t *testing.T) {
	for _, reason := range []fastletapi.AdmissionReason{
		fastletapi.AdmissionReasonHostMemoryPressure,
		fastletapi.AdmissionReasonNodeMemoryPressure,
	} {
		t.Run(string(reason), func(t *testing.T) {
			registry := NewInMemoryRegistry()
			pressured := resourceAwareFastlet("pressured", 0, fastletapi.AdmissionStateBlocked, 2)
			pressured.PoolName = "pool-b"
			pressured.PodReady = false
			pressured.Admission.Resources.Reason = reason
			sameNodeOpen := resourceAwareFastlet("same-node-open", 0, fastletapi.AdmissionStateOpen, 2, "alpine:latest")
			otherNodeOpen := resourceAwareFastlet("other-node-open", 0, fastletapi.AdmissionStateOpen, 2)
			otherNodeOpen.NodeName = "node-b"
			for _, info := range []FastletInfo{pressured, sameNodeOpen, otherNodeOpen} {
				seedFastlet(t, registry, info)
			}

			request := resourceAwareCandidate("alpine:latest")
			request.Affinity = FastletAffinity{Mode: AffinityPreferred, FastletName: sameNodeOpen.PodName, PodUID: sameNodeOpen.PodUID}
			selected := registry.TopK(request, 10)
			require.Len(t, selected, 1)
			require.Equal(t, otherNodeOpen.ID, selected[0].ID)

			request.ResourceMode = apiv1alpha2.SandboxResourceModeLegacySlot
			selected = registry.TopK(request, 1)
			require.Len(t, selected, 1)
			require.Equal(t, sameNodeOpen.ID, selected[0].ID)
		})
	}
}

func TestResourceBlockedNodesObservationBoundaries(t *testing.T) {
	cutoff := registryNow.Add(-DefaultObservationStaleAfter)
	stale := cutoff.Add(-time.Nanosecond)
	for _, tc := range []struct {
		name    string
		change  func(*FastletInfo)
		blocked bool
	}{
		{name: "timestamps at freshness cutoff", blocked: true},
		{name: "empty node", change: func(info *FastletInfo) { info.NodeName = "" }},
		{name: "missing resource status", change: func(info *FastletInfo) { info.Admission.Resources = nil }},
		{name: "non-v2 resource status", change: func(info *FastletInfo) { info.Admission.Resources.Version = "v1" }},
		{name: "open state", change: func(info *FastletInfo) { info.Admission.Resources.State = fastletapi.AdmissionStateOpen }},
		{name: "local memory pressure", change: func(info *FastletInfo) {
			info.Admission.Resources.Reason = fastletapi.AdmissionReasonFastletMemoryHighWatermark
		}},
		{name: "missing heartbeat", change: func(info *FastletInfo) { info.LastHeartbeat = time.Time{} }},
		{name: "stale heartbeat", change: func(info *FastletInfo) { info.LastHeartbeat = stale }},
		{name: "missing resource receipt", change: func(info *FastletInfo) { info.ResourceReceivedAt = time.Time{} }},
		{name: "stale resource receipt", change: func(info *FastletInfo) { info.ResourceReceivedAt = stale }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := resourceAwareFastlet("reporter", 0, fastletapi.AdmissionStateBlocked, 1)
			info.Admission.Resources.Reason = fastletapi.AdmissionReasonHostMemoryPressure
			info.LastHeartbeat = cutoff
			info.ResourceReceivedAt = cutoff
			if tc.change != nil {
				tc.change(&info)
			}
			blocked := resourceBlockedNodes([]*fastletSlot{{info: info}}, registryNow, DefaultObservationStaleAfter)
			if tc.blocked {
				require.Equal(t, map[string]struct{}{info.NodeName: {}}, blocked)
			} else {
				require.Empty(t, blocked)
			}
		})
	}
}

type admissionSample resourceadmission.Sample

func (s *admissionSample) Read() (resourceadmission.Sample, error) {
	return resourceadmission.Sample(*s), nil
}

type heartbeatAdmissionSetter struct {
	status *fastletapi.ResourceAdmissionStatus
}

func (s heartbeatAdmissionSetter) SetResourceAdmissionState(state fastletapi.AdmissionState, reason fastletapi.AdmissionReason) error {
	s.status.State = state
	s.status.Reason = reason
	s.status.Revision++
	return nil
}

func TestTopKRecoversAcrossPoolsWhenHostMemoryPressureClears(t *testing.T) {
	for _, tc := range []struct {
		name          string
		localPressure bool
	}{
		{name: "both pools recover"},
		{name: "only the pool with local pressure stays blocked", localPressure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := NewInMemoryRegistry()
			config := resourceadmission.DefaultConfig()
			now := registryNow
			fastlets := []FastletInfo{
				resourceAwareFastlet("fastlet-a", 0, fastletapi.AdmissionStateUnknown, 1),
				resourceAwareFastlet("fastlet-b", 0, fastletapi.AdmissionStateUnknown, 1),
			}
			fastlets[1].PoolName = "pool-b"
			var samples [2]admissionSample
			var observers [2]*resourceadmission.Observer
			for i, info := range fastlets {
				samples[i] = admissionSample{MemoryLimitBytes: 100, HostMemoryObserved: true}
				observer, err := resourceadmission.NewObserver(&samples[i], heartbeatAdmissionSetter{info.Admission.Resources}, config)
				require.NoError(t, err)
				observers[i] = observer
			}

			heartbeat := func(i int, usage uint64, hostAvailable float64) {
				samples[i].MemoryCurrentBytes = usage
				samples[i].HostAvailableRatio = hostAvailable
				observers[i].ObserveOnce()
				fastlets[i].LastHeartbeat = now
				seedFastlet(t, registry, fastlets[i])
			}
			observe := func(usageA uint64, hostAvailable float64) {
				now = now.Add(time.Second)
				heartbeat(0, usageA, hostAvailable)
				heartbeat(1, 50, hostAvailable)
			}
			assertCandidates := func(wantA, wantB int) {
				t.Helper()
				for i, want := range []int{wantA, wantB} {
					info := fastlets[i]
					request := resourceAwareCandidate("alpine:latest")
					request.PoolName = info.PoolName
					request.Now = now
					selected := registry.TopK(request, 1)
					require.Len(t, selected, want, "candidates for %s", info.PoolName)
					if want > 0 {
						require.Equal(t, info.ID, selected[0].ID)
					}
				}
			}

			observe(50, 0.30)
			assertCandidates(1, 1)
			now = now.Add(time.Second)
			heartbeat(0, 85, 0.04)
			assertCandidates(0, 0)
			heartbeat(1, 50, 0.04)

			if tc.localPressure {
				for range 3 {
					observe(92, 0.04)
					assertCandidates(0, 0)
				}
			}

			for range 4 {
				observe(85, 0.30)
				assertCandidates(0, 0)
			}
			observe(85, 0.30)
			if tc.localPressure {
				assertCandidates(0, 1)
				stored, ok := registry.GetFastletByID(fastlets[0].ID)
				require.True(t, ok)
				require.Equal(t, fastletapi.AdmissionReasonFastletMemoryHighWatermark, stored.Admission.Resources.Reason)
				for range 4 {
					observe(80, 0.30)
					assertCandidates(0, 1)
				}
				observe(80, 0.30)
			}
			assertCandidates(1, 1)
		})
	}
}

func TestStablePerturbationIsDeterministic(t *testing.T) {
	registry := NewInMemoryRegistry()
	for _, id := range []string{"fastlet-a", "fastlet-b", "fastlet-c"} {
		seedFastlet(t, registry, readyFastlet(id, 0, 5))
	}
	first := registry.TopK(candidate("alpine:latest", "request-a"), 3)
	second := registry.TopK(candidate("alpine:latest", "request-a"), 3)
	require.Equal(t, first, second)
	other := registry.TopK(candidate("alpine:latest", "request-b"), 3)
	require.NotEqual(t, []FastletID{first[0].ID, first[1].ID, first[2].ID}, []FastletID{other[0].ID, other[1].ID, other[2].ID})
}

func TestServerSeedCreatesStrongSoftPreferenceWithinLoadBucket(t *testing.T) {
	registry := NewInMemoryRegistry()
	for _, id := range []string{"fastlet-a", "fastlet-b", "fastlet-c", "fastlet-d"} {
		seedFastlet(t, registry, readyFastlet(id, 0, 10))
	}

	firstChoices := make(map[FastletID]struct{})
	for index := 0; index < 32; index++ {
		registry.SetServerSeed(fmt.Sprintf("server-%d", index))
		selected := registry.TopK(candidate("alpine:latest", "same-sandbox"), 1)
		require.Len(t, selected, 1)
		firstChoices[selected[0].ID] = struct{}{}
	}
	require.Greater(t, len(firstChoices), 1, "different FastPath replicas should not all prefer the same Fastlet")

	registry = NewInMemoryRegistry()
	registry.SetServerSeed("server-with-soft-preference")
	lessLoaded := readyFastlet("less-loaded", 0, 10)
	moreLoaded := readyFastlet("more-loaded", 2, 10)
	seedFastlet(t, registry, lessLoaded)
	seedFastlet(t, registry, moreLoaded)
	selected := registry.TopK(candidate("alpine:latest", "same-sandbox"), 1)
	require.Equal(t, FastletID("less-loaded"), selected[0].ID,
		"the seed must not override a different coarse load bucket")
}

func TestLocalReservationsCloseEventuallyConsistentResourceCapacity(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 0, fastletapi.AdmissionStateOpen, 1)
	seedFastlet(t, registry, info)
	demand := ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi")}

	for range 4 {
		require.True(t, registry.ReserveLocal(info.ID, demand))
	}
	require.False(t, registry.ReserveLocal(info.ID, demand), "the fifth in-flight create exceeds the local commitment view")
	require.Empty(t, registry.TopK(resourceAwareCandidate("alpine:latest"), 1))

	registry.ReleaseLocal(info.ID, demand)
	require.Len(t, registry.TopK(resourceAwareCandidate("alpine:latest"), 1), 1)
	stored, ok := registry.GetFastletByID(info.ID)
	require.True(t, ok)
	require.Equal(t, 3, stored.InFlightSlots)
	require.Equal(t, int64(3000), stored.InFlightResources.CPU.MilliValue())
	expectedMemory := resource.MustParse("6Gi")
	require.Equal(t, expectedMemory.Value(), stored.InFlightResources.Memory.Value())
}

func TestPodReplacementClearsOldHeartbeatState(t *testing.T) {
	registry := NewInMemoryRegistry()
	old := readyFastlet("fastlet-a", 1, 5, "alpine:latest")
	seedFastlet(t, registry, old)
	registry.UpsertPod(FastletInfo{
		ID: old.ID, Namespace: old.Namespace, PodName: old.PodName, PodUID: "replacement-uid",
		PodIP: "10.0.0.2", PoolName: old.PoolName, PodReady: true, PodObservedAt: registryNow,
	})
	replaced, _ := registry.GetFastletByID(old.ID)
	require.Equal(t, "replacement-uid", replaced.PodUID)
	require.False(t, replaced.RuntimeReady)
	require.Zero(t, replaced.Capacity())
	require.Empty(t, replaced.Images)
	require.True(t, replaced.LastHeartbeat.IsZero())
}

func TestSamePodWatchUpdatePreservesHeartbeatButRefreshesExpectedProfiles(t *testing.T) {
	registry := NewInMemoryRegistry()
	existing := readyFastlet("fastlet-a", 1, 5, "alpine:latest")
	seedFastlet(t, registry, existing)

	registry.UpsertPod(FastletInfo{
		ID: existing.ID, Namespace: existing.Namespace, PodName: existing.PodName, PodUID: existing.PodUID,
		PodIP: existing.PodIP, PoolName: existing.PoolName, PodReady: true, PodObservedAt: registryNow.Add(time.Second),
		RuntimeProfileHash: "new-runtime-hash", ResourceProfileHash: "new-resource-hash",
	})

	updated, _ := registry.GetFastletByID(existing.ID)
	require.True(t, updated.RuntimeReady)
	require.Equal(t, existing.HeartbeatSequence, updated.HeartbeatSequence)
	require.Equal(t, existing.Images, updated.Images)
	require.Equal(t, "new-runtime-hash", updated.RuntimeProfileHash)
	require.Equal(t, "new-resource-hash", updated.ResourceProfileHash)
}

func TestApplyHeartbeatFencesPodUIDSequenceAndCacheRevision(t *testing.T) {
	registry := NewInMemoryRegistry()
	registry.UpsertPod(FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.1",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	})
	heartbeat := &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: "pod-uid-a", RuntimeReady: true, RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash",
			Admission: fastletapi.AdmissionStatus{Capacity: 5, Used: 2, Running: 2},
		},
		Sequence: 1, Cache: fastletapi.CacheSnapshot{Epoch: "boot-a", Revision: 1, Full: true, Complete: true, Images: []string{"alpine:latest"}},
	}
	require.NoError(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", heartbeat, registryNow))
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.True(t, stored.RuntimeReady)
	require.Equal(t, 2, stored.Used())
	require.Equal(t, []string{"alpine:latest"}, stored.Images)

	unchanged := *heartbeat
	unchanged.Sequence = 2
	unchanged.Cache = fastletapi.CacheSnapshot{Epoch: "boot-a", Revision: 1, Full: false, Complete: true}
	require.NoError(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", &unchanged, registryNow.Add(time.Second)))
	stored, _ = registry.GetFastletByID("fastlet-a")
	require.Equal(t, []string{"alpine:latest"}, stored.Images)

	gap := unchanged
	gap.Sequence = 3
	gap.Cache.Revision = 2
	require.NoError(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", &gap, registryNow.Add(2*time.Second)))
	stored, _ = registry.GetFastletByID("fastlet-a")
	require.False(t, stored.CacheComplete)
	require.Empty(t, stored.Images)

	require.ErrorIs(t, registry.ApplyHeartbeat("fastlet-a", "wrong-pod", heartbeat, registryNow), ErrStalePodIdentity)
	require.ErrorIs(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", heartbeat, registryNow), ErrStaleHeartbeat)
}

func TestApplyHeartbeatCarriesCapabilitiesAndPodReplacementClearsThem(t *testing.T) {
	registry := NewInMemoryRegistry()
	registry.UpsertPod(FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.1",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	})
	heartbeat := &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: "pod-uid-a", RuntimeReady: true,
			Capabilities: []string{fastletapi.CapabilityRootfsOnlySnapshots},
			Admission:    fastletapi.AdmissionStatus{Capacity: 5, Used: 2, Running: 2},
		},
		Sequence: 1, Cache: fastletapi.CacheSnapshot{Epoch: "boot-a", Revision: 1, Full: true, Complete: true},
	}
	require.NoError(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", heartbeat, registryNow))
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.True(t, stored.SupportsCapability(fastletapi.CapabilityRootfsOnlySnapshots))
	require.False(t, stored.SupportsCapability("something-else"))

	// A Pod refresh under the same UID preserves heartbeat-learned facts.
	registry.UpsertPod(FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.2",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	})
	stored, _ = registry.GetFastletByID("fastlet-a")
	require.True(t, stored.SupportsCapability(fastletapi.CapabilityRootfsOnlySnapshots))

	// A replaced Pod inherits nothing: the capability is lost until the new
	// Fastlet advertises it again (fail closed during version skew).
	registry.UpsertPod(FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-b", PodIP: "10.0.0.3",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
	})
	stored, _ = registry.GetFastletByID("fastlet-a")
	require.False(t, stored.SupportsCapability(fastletapi.CapabilityRootfsOnlySnapshots))
}

func TestApplyHeartbeatFailsClosedOnProfileMismatch(t *testing.T) {
	registry := NewInMemoryRegistry()
	registry.UpsertPod(FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-uid-a", PodIP: "10.0.0.1",
		Namespace: "default", PoolName: "pool-a", PodReady: true,
		RuntimeProfileHash: "expected-runtime", ResourceProfileHash: "expected-resource",
	})
	heartbeat := heartbeatWithProfilesForRegistry("other-runtime", "expected-resource")
	require.ErrorIs(t, registry.ApplyHeartbeat("fastlet-a", "pod-uid-a", heartbeat, registryNow), ErrProfileMismatch)
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.False(t, stored.RuntimeReady)
}

func heartbeatWithProfilesForRegistry(runtimeHash, resourceHash string) *fastletapi.HeartbeatResponse {
	return &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: "pod-uid-a", RuntimeReady: true, RuntimeProfileHash: runtimeHash, ResourceProfileHash: resourceHash,
			Admission: fastletapi.AdmissionStatus{Capacity: 5},
		},
		Sequence: 1, Cache: fastletapi.CacheSnapshot{Epoch: "boot-a", Revision: 1, Full: true, Complete: true},
	}
}

func TestLocalCapacityFeedbackSuppressesCandidateUntilHeartbeat(t *testing.T) {
	registry := NewInMemoryRegistry()
	seedFastlet(t, registry, readyFastlet("fastlet-a", 0, 5))
	registry.RecordFeedback("fastlet-a", LocalFeedback{
		Code: fastletapi.ErrorCapacityRejected, ObservedAt: registryNow, RetryAfter: 10 * time.Second,
	})
	require.Empty(t, registry.TopK(candidate("alpine:latest", "request-a"), 1))
	request := candidate("alpine:latest", "request-a")
	request.Now = registryNow.Add(11 * time.Second)
	require.Len(t, registry.TopK(request, 1), 1)
}

func TestResourceRejectionFeedbackFencesOlderHealthyHeartbeat(t *testing.T) {
	registry := NewInMemoryRegistry()
	initial := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 1)
	seedFastlet(t, registry, initial)

	rejected := initial.Admission
	rejectedResources := *initial.Admission.Resources
	rejectedResources.Revision = 3
	rejectedResources.State = fastletapi.AdmissionStateBlocked
	rejectedResources.Reason = fastletapi.AdmissionReasonFastletMemoryHighWatermark
	rejected.Resources = &rejectedResources
	registry.RecordFeedback("fastlet-a", LocalFeedback{
		Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonFastletMemoryHighWatermark,
		Admission: &rejected, ObservedAt: registryNow.Add(time.Second), RetryAfter: time.Minute,
	})

	older := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 2)
	older.HeartbeatSequence = 2
	seedFastlet(t, registry, older)
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.Equal(t, uint64(3), stored.Admission.Resources.Revision)
	require.Equal(t, fastletapi.AdmissionStateBlocked, stored.Admission.Resources.State)

	recovered := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 4)
	recovered.HeartbeatSequence = 3
	recovered.LastHeartbeat = registryNow.Add(2 * time.Second)
	seedFastlet(t, registry, recovered)
	stored, _ = registry.GetFastletByID("fastlet-a")
	require.Equal(t, uint64(4), stored.Admission.Resources.Revision)
	require.Equal(t, fastletapi.AdmissionStateOpen, stored.Admission.Resources.State)
	require.True(t, stored.RejectedUntil.IsZero())
}

func TestSameResourceRevisionRefreshesLocalFreshness(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 7)
	seedFastlet(t, registry, info)

	refresh := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 7)
	refresh.HeartbeatSequence = 2
	refresh.LastHeartbeat = registryNow.Add(20 * time.Second)
	seedFastlet(t, registry, refresh)
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.Equal(t, registryNow.Add(20*time.Second), stored.ResourceReceivedAt)
}

func TestNewResourceEpochHeartbeatSupersedesRejectionFence(t *testing.T) {
	registry := NewInMemoryRegistry()
	initial := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateBlocked, 8)
	initial.Admission.Resources.Reason = fastletapi.AdmissionReasonFastletMemoryHighWatermark
	seedFastlet(t, registry, initial)
	registry.RecordFeedback("fastlet-a", LocalFeedback{
		Code: fastletapi.ErrorCapacityRejected, Admission: &initial.Admission, ObservedAt: registryNow,
	})

	restarted := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 1)
	restarted.Admission.Resources.Epoch = "resource-epoch-b"
	restarted.HeartbeatSequence = 2
	restarted.CacheEpoch = "boot-b"
	restarted.LastHeartbeat = registryNow.Add(time.Second)
	seedFastlet(t, registry, restarted)
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.Equal(t, "resource-epoch-b", stored.Admission.Resources.Epoch)
	require.Equal(t, fastletapi.AdmissionStateOpen, stored.Admission.Resources.State)
	require.True(t, stored.RejectedUntil.IsZero())
}

func TestRegistryViewsConvergeWithoutSharedAllocationState(t *testing.T) {
	left, right := NewInMemoryRegistry(), NewInMemoryRegistry()
	left.clock = func() time.Time { return registryNow }
	right.clock = func() time.Time { return registryNow }
	for _, registry := range []*InMemoryRegistry{left, right} {
		seedFastlet(t, registry, readyFastlet("fastlet-a", 1, 5, "alpine:latest"))
		seedFastlet(t, registry, readyFastlet("fastlet-b", 0, 5, "ubuntu:24.04"))
	}
	require.Equal(t, left.TopK(candidate("alpine:latest", "request-a"), 2), right.TopK(candidate("alpine:latest", "request-a"), 2))
	for _, id := range []FastletID{"fastlet-a", "fastlet-b"} {
		leftInfo, _ := left.GetFastletByID(id)
		rightInfo, _ := right.GetFastletByID(id)
		require.Equal(t, leftInfo, rightInfo, "selection does not create divergent slot ownership")
	}
}

func TestCreateFeedbackPublishesExactSandboxObservation(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 0, fastletapi.AdmissionStateOpen, 1)
	seedFastlet(t, registry, info)
	observation := fastletapi.SandboxStatus{
		SandboxID: "sandbox-a", InstanceGeneration: 2, AssignmentAttempt: 3,
		Runtime: fastletapi.RuntimeObservation{State: fastletapi.RuntimeStateCreating},
	}
	registry.RecordFeedback(info.ID, LocalFeedback{Sandbox: &observation, ObservedAt: registryNow.Add(time.Second)})

	stored, ok := registry.GetFastletByID(info.ID)
	require.True(t, ok)
	require.Equal(t, observation, stored.SandboxStatuses[observation.SandboxID])
}

func TestFeedbackAcceptsNewEpochOnlyFromObservedBase(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 7)
	seedFastlet(t, registry, info)

	restarted := resourceAwareFastlet("fastlet-a", 2, fastletapi.AdmissionStateOpen, 1).Admission
	restarted.Resources.Epoch = "resource-epoch-b"
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID: info.PodUID, BaseResourceEpoch: "resource-epoch-a", BaseResourceRevision: 7,
		Admission: &restarted, ObservedAt: registryNow.Add(time.Second),
	})
	stored, _ := registry.GetFastletByID(info.ID)
	require.Equal(t, "resource-epoch-b", stored.Admission.Resources.Epoch)
	require.Equal(t, 2, stored.Used())

	delayedOldProcess := info.Admission
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID: info.PodUID, BaseResourceEpoch: "resource-epoch-a", BaseResourceRevision: 7,
		Admission: &delayedOldProcess, ObservedAt: registryNow.Add(2 * time.Second),
	})
	stored, _ = registry.GetFastletByID(info.ID)
	require.Equal(t, "resource-epoch-b", stored.Admission.Resources.Epoch,
		"a response based on the previous process cannot replace the accepted restart epoch")
}

func TestStaleRejectionCannotPenalizeNewerAdmission(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 2, fastletapi.AdmissionStateOpen, 10)
	seedFastlet(t, registry, info)

	stale := resourceAwareFastlet("fastlet-a", 3, fastletapi.AdmissionStateBlocked, 9).Admission
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID: info.PodUID, Code: fastletapi.ErrorCapacityRejected,
		Admission: &stale, ObservedAt: registryNow.Add(time.Second), RetryAfter: time.Minute,
	})
	stored, _ := registry.GetFastletByID(info.ID)
	require.Equal(t, uint64(10), stored.Admission.Resources.Revision)
	require.True(t, stored.RejectedUntil.IsZero(), "a rejected stale snapshot cannot install a new cooldown")
}

func TestFeedbackFencesPodAndSandboxIdentity(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 3)
	info.SandboxStatuses = map[string]fastletapi.SandboxStatus{
		"sandbox-a": {SandboxID: "sandbox-a", InstanceGeneration: 2, AssignmentAttempt: 3, AcceptedGeneration: 5},
	}
	seedFastlet(t, registry, info)

	newerAdmission := resourceAwareFastlet("fastlet-a", 2, fastletapi.AdmissionStateOpen, 4).Admission
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID: "replacement-pod", Admission: &newerAdmission,
		Sandbox:    &fastletapi.SandboxStatus{SandboxID: "sandbox-a", InstanceGeneration: 3, AssignmentAttempt: 1},
		ObservedAt: registryNow.Add(time.Second),
	})
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID:     info.PodUID,
		Sandbox:    &fastletapi.SandboxStatus{SandboxID: "sandbox-a", InstanceGeneration: 1, AssignmentAttempt: 9},
		ObservedAt: registryNow.Add(2 * time.Second),
	})

	stored, _ := registry.GetFastletByID(info.ID)
	require.Equal(t, uint64(3), stored.Admission.Resources.Revision)
	require.Equal(t, int64(2), stored.SandboxStatuses["sandbox-a"].InstanceGeneration)
	require.Equal(t, int64(3), stored.SandboxStatuses["sandbox-a"].AssignmentAttempt)
}

func TestSuccessfulFeedbackClearsAcceptedRejectionFence(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 1)
	seedFastlet(t, registry, info)
	rejected := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateBlocked, 2).Admission
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID: info.PodUID, Code: fastletapi.ErrorCapacityRejected,
		Admission: &rejected, ObservedAt: registryNow, RetryAfter: time.Minute,
	})

	recovered := resourceAwareFastlet("fastlet-a", 1, fastletapi.AdmissionStateOpen, 3).Admission
	registry.RecordFeedback(info.ID, LocalFeedback{
		PodUID: info.PodUID, BaseResourceEpoch: "resource-epoch-a", BaseResourceRevision: 2,
		Admission: &recovered, ObservedAt: registryNow.Add(time.Second),
	})
	stored, _ := registry.GetFastletByID(info.ID)
	require.True(t, stored.RejectedUntil.IsZero())
	require.Equal(t, uint64(3), stored.Admission.Resources.Revision)
}

func TestGetReturnsDeepCopy(t *testing.T) {
	registry := NewInMemoryRegistry()
	seedFastlet(t, registry, readyFastlet("fastlet-a", 0, 5, "alpine:latest"))
	copy, _ := registry.GetFastletByID("fastlet-a")
	copy.Images[0] = "mutated"
	copy.SandboxStatuses["x"] = fastletapi.SandboxStatus{SandboxID: "x"}
	stored, _ := registry.GetFastletByID("fastlet-a")
	require.Equal(t, []string{"alpine:latest"}, stored.Images)
	require.Empty(t, stored.SandboxStatuses)
}

func TestTopKReturnsDeepCopy(t *testing.T) {
	registry := NewInMemoryRegistry()
	info := readyFastlet("fastlet-a", 0, 5, "alpine:latest")
	info.PreparedArtifacts = []string{"component-artifact-a"}
	info.SandboxStatuses["sandbox-a"] = fastletapi.SandboxStatus{
		SandboxID: "sandbox-a",
		InfraComponents: []fastletapi.InfraComponentDiagnostic{{
			Component: "execd",
			State:     "ready",
		}},
	}
	seedFastlet(t, registry, info)

	selected := registry.TopK(candidate("alpine:latest", "request-a"), 1)
	require.Len(t, selected, 1)
	selected[0].Images[0] = "mutated"
	selected[0].PreparedArtifacts[0] = "mutated"
	selectedStatus := selected[0].SandboxStatuses["sandbox-a"]
	selectedStatus.SandboxID = "mutated"
	selectedStatus.InfraComponents[0].State = "mutated"
	selected[0].SandboxStatuses["sandbox-a"] = selectedStatus

	stored, ok := registry.GetFastletByID("fastlet-a")
	require.True(t, ok)
	require.Equal(t, []string{"alpine:latest"}, stored.Images)
	require.Equal(t, []string{"component-artifact-a"}, stored.PreparedArtifacts)
	require.Equal(t, "sandbox-a", stored.SandboxStatuses["sandbox-a"].SandboxID)
	require.Equal(t, "ready", stored.SandboxStatuses["sandbox-a"].InfraComponents[0].State)
}

func TestTopKIsSafeDuringConcurrentRegistryUpdates(t *testing.T) {
	registry := NewInMemoryRegistry()
	seedFastlet(t, registry, readyFastlet("fastlet-a", 0, 5, "alpine:latest"))
	seedFastlet(t, registry, readyFastlet("fastlet-b", 4, 5, "ubuntu:24.04"))

	start := make(chan struct{})
	var updates sync.WaitGroup
	updates.Add(1)
	go func() {
		defer updates.Done()
		<-start
		for index := 0; index < 200; index++ {
			image := "alpine:latest"
			if index%2 == 0 {
				image = "ubuntu:24.04"
			}
			seedFastlet(t, registry, readyFastlet("fastlet-a", index%4, 5, image))
		}
	}()

	close(start)
	for index := 0; index < 200; index++ {
		selected := registry.TopK(candidate("alpine:latest", "request-a"), 1)
		require.Len(t, selected, 1)
		require.Equal(t, FastletID("fastlet-a"), selected[0].ID)
		selected[0].Images[0] = "caller-mutated"
	}
	updates.Wait()
	stored, ok := registry.GetFastletByID("fastlet-a")
	require.True(t, ok)
	require.NotEqual(t, "caller-mutated", stored.Images[0])
}

func TestTopKResourceAwareDuringConcurrentPressureHeartbeats(t *testing.T) {
	registry := NewInMemoryRegistry()
	reporter := resourceAwareFastlet("reporter", 0, fastletapi.AdmissionStateOpen, 1)
	reporter.PoolName = "pool-b"
	sameNode := resourceAwareFastlet("same-node", 0, fastletapi.AdmissionStateOpen, 1, "alpine:latest")
	otherNode := resourceAwareFastlet("other-node", 0, fastletapi.AdmissionStateOpen, 1)
	otherNode.NodeName = "node-b"
	for _, info := range []FastletInfo{reporter, sameNode, otherNode} {
		seedFastlet(t, registry, info)
	}

	request := resourceAwareCandidate("alpine:latest")
	request.Now = registryNow.Add(time.Second)
	selectedIDs := func() []FastletID {
		selected := registry.TopK(request, 2)
		ids := make([]FastletID, len(selected))
		for index, info := range selected {
			ids[index] = info.ID
		}
		return ids
	}
	open := []FastletID{sameNode.ID, otherNode.ID}
	blocked := []FastletID{otherNode.ID}
	require.Equal(t, open, selectedIDs())

	heartbeat := &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: reporter.PodUID, RuntimeReady: reporter.RuntimeReady, InfraReady: reporter.InfraReady,
			RuntimeProfileHash: reporter.RuntimeProfileHash, ResourceProfileHash: reporter.ResourceProfileHash,
			Admission: reporter.Admission,
		},
		Cache: fastletapi.CacheSnapshot{Epoch: reporter.CacheEpoch, Revision: reporter.CacheRevision},
	}
	applyHeartbeat := func(revision uint64, pressured bool) error {
		heartbeat.Sequence = revision
		status := heartbeat.Admission.Resources
		status.Revision = revision
		status.State = fastletapi.AdmissionStateOpen
		status.Reason = ""
		if pressured {
			status.State = fastletapi.AdmissionStateBlocked
			status.Reason = fastletapi.AdmissionReasonHostMemoryPressure
		}
		return registry.ApplyHeartbeat(reporter.ID, reporter.PodUID, heartbeat, registryNow.Add(time.Duration(revision)*time.Millisecond))
	}

	start := make(chan struct{})
	updated := make(chan error, 1)
	go func() {
		<-start
		for revision := uint64(2); revision <= 200; revision++ {
			if err := applyHeartbeat(revision, revision%2 == 0); err != nil {
				updated <- err
				return
			}
		}
		updated <- nil
	}()
	close(start)
	for range 200 {
		assert.Contains(t, [][]FastletID{blocked, open}, selectedIDs())
	}
	require.NoError(t, <-updated)
	require.Equal(t, blocked, selectedIDs())
	require.NoError(t, applyHeartbeat(201, false))
	require.Equal(t, open, selectedIDs())
}

func TestStaleRegistryHintsCannotExceedFastletCapacity(t *testing.T) {
	registry := NewInMemoryRegistry()
	registry.clock = func() time.Time { return registryNow }
	// Deliberately stale/optimistic local view: it never observes any of the
	// successful admissions below and continues returning the same candidate.
	seedFastlet(t, registry, readyFastlet("fastlet-a", 0, 100))
	fakeRuntime := &testutil.FakeRuntime{}
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(fakeRuntime.Backend(), fakeRuntime.Probe(), fastletsandbox.SandboxManagerConfig{
		Capacity: 5, FastletPodUID: "uid-fastlet-a",
	})
	require.NoError(t, err)
	successes := 0
	for index := 0; index < 100; index++ {
		sandboxUID := fmt.Sprintf("sandbox-%03d", index)
		require.Len(t, registry.TopK(candidate("alpine:latest", sandboxUID), 1), 1)
		_, err = manager.CreateSandbox(context.Background(), &fastletapi.CreateSandboxRequest{
			RequestID:      "request-" + sandboxUID,
			Identity:       fastletapi.SandboxIdentity{SandboxUID: sandboxUID, Namespace: "default", Name: sandboxUID, InstanceGeneration: 1, RuntimeInstanceID: "runtime-" + sandboxUID, AssignmentAttempt: 1, FastletPodUID: "uid-fastlet-a"},
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			SpecGeneration: 1,
		})
		if err == nil {
			successes++
		}
	}
	require.Equal(t, 5, successes)
	admission, _, _ := manager.State()
	require.Equal(t, 5, admission.Used)
}

func TestNodeRuntimeUnavailableFencesEntireNodeAndPreservesRequiredAffinity(t *testing.T) {
	registry := NewInMemoryRegistry()
	now := registryNow
	registry.clock = func() time.Time { return now }

	a1 := readyFastlet("fastlet-a1", 0, 5)
	a1.NodeName = "node-a"
	a2 := readyFastlet("fastlet-a2", 0, 5)
	a2.NodeName = "node-a"
	a2.PodIP = "10.0.0.2"
	b1 := readyFastlet("fastlet-b1", 0, 5)
	b1.NodeName = "node-b"
	b1.PodIP = "10.0.0.3"
	seedFastlet(t, registry, a1)
	seedFastlet(t, registry, a2)
	seedFastlet(t, registry, b1)

	selectIDs := func(at time.Time) []FastletID {
		req := candidate("alpine:latest", "sb-1")
		req.Now = at
		got, err := registry.SelectCandidates(req, 5)
		require.NoError(t, err)
		ids := make([]FastletID, 0, len(got))
		for _, item := range got {
			ids = append(ids, item.ID)
		}
		return ids
	}

	// Channel 1: feedback on fastlet-a1 fences BOTH fastlet-a1 and fastlet-a2 on node-a.
	registry.RecordFeedback(a1.ID, LocalFeedback{
		PodUID:     a1.PodUID,
		Code:       fastletapi.ErrorRuntimeUnavailable,
		Reason:     fastletapi.AdmissionReasonNodeRuntimeUnavailable,
		ObservedAt: now,
	})
	require.Equal(t, []FastletID{b1.ID}, selectIDs(now.Add(time.Second)))

	// Required affinity (LocalOnly) on node-a still selects fastlet-a1 so it rides out via dial retries.
	reqAffinity := candidate("alpine:latest", "sb-local")
	reqAffinity.Now = now.Add(time.Second)
	reqAffinity.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: a1.PodName, PodUID: a1.PodUID}
	reqAffinity.AllowDraining = true
	pinned, err := registry.SelectCandidates(reqAffinity, 1)
	require.NoError(t, err)
	require.Len(t, pinned, 1)
	require.Equal(t, a1.ID, pinned[0].ID)

	// A stale heartbeat from sibling a2 within nodeRuntimeClearGrace does NOT clear the node fence.
	hb := func(info FastletInfo, seq uint64, unavailable bool, at time.Time) {
		require.NoError(t, registry.ApplyHeartbeat(info.ID, info.PodUID, &fastletapi.HeartbeatResponse{
			FastletStatus: fastletapi.FastletStatus{
				FastletPodUID:          info.PodUID,
				RuntimeReady:           true,
				InfraReady:             true,
				RuntimeProfileHash:     info.RuntimeProfileHash,
				ResourceProfileHash:    info.ResourceProfileHash,
				Admission:              info.Admission,
				NodeRuntimeUnavailable: unavailable,
			},
			Sequence: seq,
			Cache:    fastletapi.CacheSnapshot{Epoch: info.CacheEpoch, Revision: 1, Full: true, Complete: true},
		}, at))
	}
	hb(a2, 2, false, now.Add(500*time.Millisecond))
	require.Equal(t, []FastletID{b1.ID}, selectIDs(now.Add(time.Second)))

	// A healthy heartbeat after nodeRuntimeClearGrace clears the node fence once no sibling reports unavailable.
	hb(a1, 2, false, now.Add(3*time.Second))
	require.ElementsMatch(t, []FastletID{a1.ID, a2.ID, b1.ID}, selectIDs(now.Add(3*time.Second)))

	// Channel 2: heartbeat NodeRuntimeUnavailable=true on a1 fences both a1 and a2 past the 15s feedback TTL.
	hb(a1, 3, true, now.Add(4*time.Second))
	hb(a2, 3, false, now.Add(4*time.Second))
	hb(b1, 2, false, now.Add(4*time.Second))
	require.Equal(t, []FastletID{b1.ID}, selectIDs(now.Add(25*time.Second)))

	// When all nodes report NodeRuntimeUnavailable, SelectCandidates returns empty (fail fast).
	hb(b1, 3, true, now.Add(25*time.Second))
	require.Empty(t, selectIDs(now.Add(25*time.Second)))

	// Recovery on node-a reopens both a1 and a2 immediately.
	hb(a1, 4, false, now.Add(26*time.Second))
	hb(a2, 4, false, now.Add(26*time.Second))
	require.ElementsMatch(t, []FastletID{a1.ID, a2.ID}, selectIDs(now.Add(26*time.Second)))
}

func TestNodeRuntimeFenceScopedByRuntimeAndBridgesHeartbeatInterval(t *testing.T) {
	registry := NewInMemoryRegistry()
	now := registryNow
	registry.clock = func() time.Time { return now }

	fcA := readyFastlet("fc-a", 0, 5)
	fcA.NodeName = "node-a"
	fcA.RuntimeName = apiv1alpha2.RuntimeFirecracker
	fcA.PoolName = "pool-fc"

	fcA2 := readyFastlet("fc-a2", 0, 5)
	fcA2.NodeName = "node-a"
	fcA2.PodIP = "10.0.0.2"
	fcA2.RuntimeName = apiv1alpha2.RuntimeFirecracker
	fcA2.PoolName = "pool-fc"

	fcB := readyFastlet("fc-b", 0, 5)
	fcB.NodeName = "node-b"
	fcB.PodIP = "10.0.0.3"
	fcB.RuntimeName = apiv1alpha2.RuntimeFirecracker
	fcB.PoolName = "pool-fc"

	ctrA := readyFastlet("ctr-a", 0, 5)
	ctrA.NodeName = "node-a"
	ctrA.PodIP = "10.0.0.4"
	ctrA.RuntimeName = apiv1alpha2.RuntimeContainer
	ctrA.PoolName = "pool-ctr"

	seedFastlet(t, registry, fcA)
	seedFastlet(t, registry, fcA2)
	seedFastlet(t, registry, fcB)
	seedFastlet(t, registry, ctrA)

	selectFor := func(pool string, rt apiv1alpha2.RuntimeName, at time.Time) []FastletID {
		req := candidate("alpine:latest", "sb-1")
		req.PoolName = pool
		req.RuntimeName = rt
		req.Now = at
		got, err := registry.SelectCandidates(req, 5)
		require.NoError(t, err)
		ids := make([]FastletID, 0, len(got))
		for _, item := range got {
			ids = append(ids, item.ID)
		}
		return ids
	}

	// Firecracker feedback fences both Firecracker Fastlets on node-a through a full 24s heartbeat interval.
	registry.RecordFeedback(fcA.ID, LocalFeedback{
		PodUID:     fcA.PodUID,
		Code:       fastletapi.ErrorRuntimeUnavailable,
		Reason:     fastletapi.AdmissionReasonNodeRuntimeUnavailable,
		ObservedAt: now,
	})
	require.Equal(t, []FastletID{fcB.ID}, selectFor("pool-fc", apiv1alpha2.RuntimeFirecracker, now.Add(24*time.Second)))

	// Co-located container runtime on node-a stays schedulable.
	require.Equal(t, []FastletID{ctrA.ID}, selectFor("pool-ctr", apiv1alpha2.RuntimeContainer, now.Add(5*time.Second)))

	// A healthy heartbeat from co-located container Fastlet on node-a must NOT clear the Firecracker fence.
	require.NoError(t, registry.ApplyHeartbeat(ctrA.ID, ctrA.PodUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID:          ctrA.PodUID,
			RuntimeReady:           true,
			InfraReady:             true,
			RuntimeProfileHash:     ctrA.RuntimeProfileHash,
			ResourceProfileHash:    ctrA.ResourceProfileHash,
			Admission:              ctrA.Admission,
			NodeRuntimeUnavailable: false,
		},
		Sequence: 2,
		Cache:    fastletapi.CacheSnapshot{Epoch: ctrA.CacheEpoch, Revision: 1, Full: true, Complete: true},
	}, now.Add(5*time.Second)))
	require.Equal(t, []FastletID{fcB.ID}, selectFor("pool-fc", apiv1alpha2.RuntimeFirecracker, now.Add(6*time.Second)))

	// A Firecracker heartbeat marking NodeRuntimeUnavailable also leaves co-located container unaffected.
	require.NoError(t, registry.ApplyHeartbeat(fcA.ID, fcA.PodUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID:          fcA.PodUID,
			RuntimeReady:           true,
			InfraReady:             true,
			RuntimeProfileHash:     fcA.RuntimeProfileHash,
			ResourceProfileHash:    fcA.ResourceProfileHash,
			Admission:              fcA.Admission,
			NodeRuntimeUnavailable: true,
		},
		Sequence: 2,
		Cache:    fastletapi.CacheSnapshot{Epoch: fcA.CacheEpoch, Revision: 1, Full: true, Complete: true},
	}, now.Add(6*time.Second)))
	require.Equal(t, []FastletID{ctrA.ID}, selectFor("pool-ctr", apiv1alpha2.RuntimeContainer, now.Add(6*time.Second)))
	require.Equal(t, []FastletID{fcB.ID}, selectFor("pool-fc", apiv1alpha2.RuntimeFirecracker, now.Add(6*time.Second)))
}

func TestFencedNodeRuntimeFastletsAndNotify(t *testing.T) {
	registry := NewInMemoryRegistry()
	now := registryNow
	registry.clock = func() time.Time { return now }

	fcA := readyFastlet("fc-a", 0, 5)
	fcA.NodeName = "node-a"
	fcA.RuntimeName = apiv1alpha2.RuntimeFirecracker
	fcA.PoolName = "pool-fc"

	fcANotReady := readyFastlet("fc-a-notready", 0, 5)
	fcANotReady.NodeName = "node-a"
	fcANotReady.PodIP = "10.0.0.2"
	fcANotReady.PodReady = false
	fcANotReady.RuntimeName = apiv1alpha2.RuntimeFirecracker
	fcANotReady.PoolName = "pool-fc"

	fcB := readyFastlet("fc-b", 0, 5)
	fcB.NodeName = "node-b"
	fcB.PodIP = "10.0.0.3"
	fcB.RuntimeName = apiv1alpha2.RuntimeFirecracker
	fcB.PoolName = "pool-fc"

	ctrA := readyFastlet("ctr-a", 0, 5)
	ctrA.NodeName = "node-a"
	ctrA.PodIP = "10.0.0.4"
	ctrA.RuntimeName = apiv1alpha2.RuntimeContainer
	ctrA.PoolName = "pool-ctr"

	seedFastlet(t, registry, fcA)
	seedFastlet(t, registry, fcANotReady)
	seedFastlet(t, registry, fcB)
	seedFastlet(t, registry, ctrA)

	require.Empty(t, registry.FencedNodeRuntimeFastlets(now))

	registry.RecordFeedback(fcA.ID, LocalFeedback{
		PodUID:     fcA.PodUID,
		Code:       fastletapi.ErrorRuntimeUnavailable,
		Reason:     fastletapi.AdmissionReasonNodeRuntimeUnavailable,
		ObservedAt: now,
	})
	select {
	case <-registry.NodeRuntimeFenceNotify():
	default:
		t.Fatal("expected RecordFeedback to signal NodeRuntimeFenceNotify")
	}

	targets := registry.FencedNodeRuntimeFastlets(now.Add(time.Second))
	require.Len(t, targets, 1)
	require.Equal(t, fcA.ID, targets[0].ID, "only ready Firecracker Fastlets on node-a should be probed")

	// Heartbeat reporting NodeRuntimeUnavailable also signals recovery probing.
	require.NoError(t, registry.ApplyHeartbeat(fcB.ID, fcB.PodUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID:          fcB.PodUID,
			RuntimeReady:           true,
			InfraReady:             true,
			RuntimeProfileHash:     fcB.RuntimeProfileHash,
			ResourceProfileHash:    fcB.ResourceProfileHash,
			Admission:              fcB.Admission,
			NodeRuntimeUnavailable: true,
		},
		Sequence: 2,
		Cache:    fastletapi.CacheSnapshot{Epoch: fcB.CacheEpoch, Revision: 1, Full: true, Complete: true},
	}, now.Add(time.Second)))
	select {
	case <-registry.NodeRuntimeFenceNotify():
	default:
		t.Fatal("expected NodeRuntimeUnavailable heartbeat to signal NodeRuntimeFenceNotify")
	}
	targets = registry.FencedNodeRuntimeFastlets(now.Add(time.Second))
	require.Len(t, targets, 2)

	// Clearing both nodes empties FencedNodeRuntimeFastlets.
	for _, info := range []FastletInfo{fcA, fcB} {
		require.NoError(t, registry.ApplyHeartbeat(info.ID, info.PodUID, &fastletapi.HeartbeatResponse{
			FastletStatus: fastletapi.FastletStatus{
				FastletPodUID:          info.PodUID,
				RuntimeReady:           true,
				InfraReady:             true,
				RuntimeProfileHash:     info.RuntimeProfileHash,
				ResourceProfileHash:    info.ResourceProfileHash,
				Admission:              info.Admission,
				NodeRuntimeUnavailable: false,
			},
			Sequence: 3,
			Cache:    fastletapi.CacheSnapshot{Epoch: info.CacheEpoch, Revision: 1, Full: true, Complete: true},
		}, now.Add(3*time.Second)))
	}
	require.Empty(t, registry.FencedNodeRuntimeFastlets(now.Add(3*time.Second)))
}
