package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestRegistryPreservesAndResetsWarmImagesMetadata(t *testing.T) {
	reg := NewInMemoryRegistry()
	pod := FastletInfo{ID: "fastlet-a", Namespace: "default", PodName: "fastlet-a", PodUID: "uid-1"}
	reg.UpsertPod(pod)
	rev := fastletapi.WarmImagesRevision([]string{"alpine:latest"})
	require.NoError(t, reg.ApplyHeartbeat(pod.ID, pod.PodUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: pod.PodUID, WarmImagesGeneration: 4, WarmImagesRevision: rev,
			Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages},
		},
		Sequence: 1,
		Cache:    fastletapi.CacheSnapshot{Epoch: "epoch-1"},
	}, registryNow))

	reg.UpsertPod(pod)
	info, ok := reg.GetFastletByID(pod.ID)
	require.True(t, ok)
	require.Equal(t, int64(4), info.WarmImagesGeneration)
	require.Equal(t, rev, info.WarmImagesRevision)
	require.True(t, info.SupportsCapability(fastletapi.CapabilityInPlaceWarmImages))

	pod.PodUID = "uid-2"
	reg.UpsertPod(pod)
	info, ok = reg.GetFastletByID(pod.ID)
	require.True(t, ok)
	require.Zero(t, info.WarmImagesGeneration)
	require.Empty(t, info.WarmImagesRevision)
	require.False(t, info.SupportsCapability(fastletapi.CapabilityInPlaceWarmImages))
}

func TestApplyHeartbeatWithObservationAtomicAndSteadyState(t *testing.T) {
	reg := NewInMemoryRegistry()
	pod := FastletInfo{
		ID: "fastlet-a", Namespace: "default", PodName: "fastlet-a", PodUID: "uid-1", PoolName: "pool-a",
		PushWarmImages: true,
	}
	reg.UpsertPod(pod)
	hb := &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{FastletPodUID: pod.PodUID},
		Sequence:      1,
		Cache:         fastletapi.CacheSnapshot{Epoch: "epoch-1"},
	}
	obs, err := reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.NoError(t, err)
	require.Equal(t, HeartbeatObservation{
		Namespace: pod.Namespace, PoolName: pod.PoolName, PodName: pod.PodName, PodUID: pod.PodUID,
		WarmSyncNeeded: true, WarmStatusChanged: true,
	}, obs)

	hb.Sequence++
	obs, err = reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.NoError(t, err)
	require.False(t, obs.WarmSyncNeeded)
	require.False(t, obs.WarmStatusChanged)

	hb.Cache.Epoch = "epoch-2"
	hb.Sequence = 1
	obs, err = reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.NoError(t, err)
	require.True(t, obs.WarmSyncNeeded)
	require.True(t, obs.WarmStatusChanged, "restart invalidates errors even with no reported images")

	hb.Sequence++
	hb.Capabilities = []string{fastletapi.CapabilityInPlaceWarmImages}
	obs, err = reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.NoError(t, err)
	require.True(t, obs.WarmSyncNeeded)
	require.True(t, obs.WarmStatusChanged, "capability appeared")

	hb.Sequence++
	hb.WarmImagesGeneration = 1
	hb.WarmImagesRevision = fastletapi.WarmImagesRevision([]string{"alpine:latest"})
	hb.WarmImages = []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Pulling"}}
	obs, err = reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.NoError(t, err)
	require.True(t, obs.WarmSyncNeeded)
	require.True(t, obs.WarmStatusChanged)

	hb.Sequence++
	hb.WarmImages[0].State = "Cached"
	obs, err = reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.NoError(t, err)
	require.False(t, obs.WarmSyncNeeded)
	require.True(t, obs.WarmStatusChanged)

	_, err = reg.ApplyHeartbeatWithObservation(pod.ID, pod.PodUID, hb, registryNow)
	require.ErrorIs(t, err, ErrStaleHeartbeat)

	staticPod := FastletInfo{ID: "fastlet-static", Namespace: "default", PodName: "fastlet-static", PodUID: "uid-s", PoolName: "pool-static"}
	reg.UpsertPod(staticPod)
	staticHB := &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: staticPod.PodUID, Capabilities: []string{fastletapi.CapabilityInPlaceWarmImages},
		},
		Sequence: 1,
		Cache:    fastletapi.CacheSnapshot{Epoch: "epoch-s1"},
	}
	obs, err = reg.ApplyHeartbeatWithObservation(staticPod.ID, staticPod.PodUID, staticHB, registryNow)
	require.NoError(t, err)
	require.False(t, obs.WarmSyncNeeded, "static Pods must not trigger push-v1 syncer lookups")
	require.False(t, obs.WarmStatusChanged)

	staticHB.Cache.Epoch = "epoch-s2"
	staticHB.Sequence = 1
	obs, err = reg.ApplyHeartbeatWithObservation(staticPod.ID, staticPod.PodUID, staticHB, registryNow)
	require.NoError(t, err)
	require.False(t, obs.WarmSyncNeeded)
	require.False(t, obs.WarmStatusChanged)

	staticHB.Sequence++
	staticHB.WarmImages = []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Cached"}}
	obs, err = reg.ApplyHeartbeatWithObservation(staticPod.ID, staticPod.PodUID, staticHB, registryNow)
	require.NoError(t, err)
	require.False(t, obs.WarmSyncNeeded)
	require.True(t, obs.WarmStatusChanged, "warm-image state transition still refreshes Pool status")
}
