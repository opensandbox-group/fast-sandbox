package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestFastletServerSyncWarmImagesAndHeartbeat(t *testing.T) {
	rt := newServerRuntime()
	manager := newServerManager(t, rt, false)
	srv := NewFastletServer(":0", manager)
	handler := srv.Handler()

	hbRec := httptest.NewRecorder()
	handler.ServeHTTP(hbRec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
	require.Equal(t, http.StatusOK, hbRec.Code)

	var hb fastletapi.HeartbeatResponse
	require.NoError(t, json.Unmarshal(hbRec.Body.Bytes(), &hb))
	require.Contains(t, hb.Capabilities, fastletapi.CapabilityInPlaceWarmImages)
	require.Empty(t, hb.WarmImagesRevision)
	require.NotEmpty(t, hb.Cache.Epoch)

	// Invalid request -> HTTP 400.
	badBody, err := json.Marshal(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-a", ExpectedCacheEpoch: hb.Cache.Epoch, PoolGeneration: 0, Images: []string{},
	})
	require.NoError(t, err)
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, httptest.NewRequest(http.MethodPost, fastletapi.SyncWarmImagesPath, bytes.NewReader(badBody)))
	require.Equal(t, http.StatusBadRequest, badRec.Code)

	// Stale CacheEpoch -> HTTP 409.
	imgs := []string{"alpine:latest", "busybox:latest"}
	rev := fastletapi.WarmImagesRevision(imgs)
	conflictBody, err := json.Marshal(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-a", ExpectedCacheEpoch: "stale-epoch", PoolGeneration: 2, Revision: rev, Images: imgs,
	})
	require.NoError(t, err)
	conflictRec := httptest.NewRecorder()
	handler.ServeHTTP(conflictRec, httptest.NewRequest(http.MethodPost, fastletapi.SyncWarmImagesPath, bytes.NewReader(conflictBody)))
	require.Equal(t, http.StatusConflict, conflictRec.Code)

	// Valid sync -> HTTP 200 and updated atomic heartbeat.
	okBody, err := json.Marshal(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-a", ExpectedCacheEpoch: hb.Cache.Epoch, PoolGeneration: 2, Revision: rev, Images: imgs,
	})
	require.NoError(t, err)
	okRec := httptest.NewRecorder()
	handler.ServeHTTP(okRec, httptest.NewRequest(http.MethodPost, fastletapi.SyncWarmImagesPath, bytes.NewReader(okBody)))
	require.Equal(t, http.StatusOK, okRec.Code)

	var syncResp fastletapi.SyncWarmImagesResponse
	require.NoError(t, json.Unmarshal(okRec.Body.Bytes(), &syncResp))
	require.Equal(t, int64(2), syncResp.PoolGeneration)
	require.Equal(t, rev, syncResp.Revision)

	hbRec2 := httptest.NewRecorder()
	handler.ServeHTTP(hbRec2, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
	require.Equal(t, http.StatusOK, hbRec2.Code)

	var hb2 fastletapi.HeartbeatResponse
	require.NoError(t, json.Unmarshal(hbRec2.Body.Bytes(), &hb2))
	require.Equal(t, int64(2), hb2.WarmImagesGeneration)
	require.Equal(t, rev, hb2.WarmImagesRevision)
	require.Len(t, hb2.WarmImages, 2)
}

func TestConcurrentHeartbeatsPreserveWarmImagesGenerationOrder(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	srv := NewFastletServer(":0", manager)
	const readers, iterations = 2, 1000
	generations := make([]int64, readers*iterations)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range readers {
		wg.Go(func() {
			r := httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil)
			<-start
			for range iterations {
				hb := srv.heartbeat(r, fastletapi.CacheCursor{})
				// The registry orders observations by sequence, regardless of arrival order.
				generations[hb.Sequence-1] = hb.WarmImagesGeneration
			}
		})
	}

	images := []string{"alpine:latest"}
	req := fastletapi.SyncWarmImagesRequest{
		FastletPodUID: manager.FastletPodUID(), ExpectedCacheEpoch: manager.CacheEpoch(),
		Images: images, Revision: fastletapi.WarmImagesRevision(images),
	}
	close(start)
	for i := range iterations {
		req.PoolGeneration = int64(i + 1)
		_, err := manager.SyncWarmImages(&req)
		require.NoError(t, err)
	}
	wg.Wait()
	for i := 1; i < len(generations); i++ {
		if generations[i] < generations[i-1] {
			t.Fatalf("heartbeat sequence %d to %d regressed warmImages generation from %d to %d", i, i+1, generations[i-1], generations[i])
		}
	}
}

func TestFastletServerSyncWarmImagesUnsupportedReturns501(t *testing.T) {
	rt := newServerRuntime()
	probe := func(context.Context) runtimecontract.CapabilityReport {
		return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestRuntimeReady"}
	}
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(
		runtimecontract.Backend{Runtime: rt, Capabilities: runtimecontract.Capabilities{}},
		probe,
		fastletsandbox.SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"},
	)
	require.NoError(t, err)

	srv := NewFastletServer(":0", manager)
	handler := srv.Handler()

	hbRec := httptest.NewRecorder()
	handler.ServeHTTP(hbRec, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
	require.Equal(t, http.StatusOK, hbRec.Code)

	var hb fastletapi.HeartbeatResponse
	require.NoError(t, json.Unmarshal(hbRec.Body.Bytes(), &hb))
	require.NotContains(t, hb.Capabilities, fastletapi.CapabilityInPlaceWarmImages)

	body, err := json.Marshal(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-a", ExpectedCacheEpoch: hb.Cache.Epoch,
		PoolGeneration: 1, Revision: fastletapi.WarmImagesRevision(nil), Images: []string{},
	})
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, fastletapi.SyncWarmImagesPath, bytes.NewReader(body)))
	require.Equal(t, http.StatusNotImplemented, rec.Code)

	var resp fastletapi.SyncWarmImagesResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.NotNil(t, resp.Error)
	require.Equal(t, fastletapi.ErrorWarmImagesUnsupported, resp.Error.Code)
}
