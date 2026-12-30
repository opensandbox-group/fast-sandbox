package fastletcontrol

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestLoopOnFastletObservedTriggersOnTransitionsOnly(t *testing.T) {
	reg := placement.NewInMemoryRegistry()
	dynamicPod := readyFastletPod("fastlet-a", "uid-1", "10.0.0.1", true)
	dynamicPod.Annotations = map[string]string{apiv1alpha2.WarmImagesModeAnnotation: apiv1alpha2.WarmImagesModePushV1}
	info := fastletInfoFromPod(dynamicPod)
	require.True(t, info.PushWarmImages)
	reg.UpsertPod(info)

	hb := heartbeatFor(info.PodUID, "epoch-1", 1, 1, true)
	hb.Capabilities = []string{fastletapi.CapabilityInPlaceWarmImages}
	loop := NewLoop(nil, reg, &fakeHeartbeatClient{
		response: func(fastletapi.HeartbeatRequest) *fastletapi.HeartbeatResponse { return hb },
	})
	var events []placement.HeartbeatObservation
	loop.OnFastletObserved = func(ev placement.HeartbeatObservation) { events = append(events, ev) }

	loop.probeOne(t.Context(), info.HeartbeatTarget(), time.Second, 1)
	require.Len(t, events, 1)
	require.True(t, events[0].WarmSyncNeeded)
	require.True(t, events[0].WarmStatusChanged)

	hb.Sequence++
	loop.probeOne(t.Context(), info.HeartbeatTarget(), time.Second, 1)
	require.Len(t, events, 1)

	hb.Sequence++
	hb.WarmImagesGeneration = 2
	hb.WarmImagesRevision = fastletapi.WarmImagesRevision([]string{"alpine:latest"})
	hb.WarmImages = []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Cached"}}
	loop.probeOne(t.Context(), info.HeartbeatTarget(), time.Second, 1)
	require.Len(t, events, 2)
	require.True(t, events[1].WarmSyncNeeded)
	require.True(t, events[1].WarmStatusChanged)

	hb = heartbeatFor(info.PodUID, "epoch-2", 1, 1, true)
	hb.Capabilities = []string{fastletapi.CapabilityInPlaceWarmImages}
	loop.probeOne(t.Context(), info.HeartbeatTarget(), time.Second, 1)
	require.Len(t, events, 3)
	require.True(t, events[2].WarmSyncNeeded)
	require.True(t, events[2].WarmStatusChanged)

	staticInfo := fastletInfoFromPod(readyFastletPod("fastlet-static", "uid-2", "10.0.0.2", true))
	require.False(t, staticInfo.PushWarmImages)
	reg.UpsertPod(staticInfo)
	hb = heartbeatFor(staticInfo.PodUID, "epoch-s1", 1, 1, true)
	hb.Capabilities = []string{fastletapi.CapabilityInPlaceWarmImages}
	loop.probeOne(t.Context(), staticInfo.HeartbeatTarget(), time.Second, 1)
	require.Len(t, events, 3, "static Fastlet first heartbeat must not trigger warm-image sync")
}
