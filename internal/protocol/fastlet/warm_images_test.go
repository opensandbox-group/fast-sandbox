package fastlet

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCanonicalWarmImages(t *testing.T) {
	require.Equal(t, []string{}, CanonicalWarmImages(nil))
	require.Equal(t, []string{}, CanonicalWarmImages([]string{"", "   ", "\t\n"}))

	encoded, err := json.Marshal(CanonicalWarmImages(nil))
	require.NoError(t, err)
	require.Equal(t, "[]", string(encoded))

	require.Equal(
		t,
		[]string{"Repo/App:V1", "alpine:latest", "ubuntu:24.04"},
		CanonicalWarmImages([]string{"  Repo/App:V1  ", "", "alpine:latest", "Repo/App:V1", "  ", "ubuntu:24.04", " alpine:latest"}),
	)
}

func TestWarmImagesRevisionOrderIndependentAndNonEmptyForEmpty(t *testing.T) {
	revNil := WarmImagesRevision(nil)
	revEmpty := WarmImagesRevision([]string{})
	revSpaces := WarmImagesRevision([]string{"  ", ""})
	require.NotEmpty(t, revNil)
	require.Equal(t, revNil, revEmpty)
	require.Equal(t, revNil, revSpaces)

	revAB := WarmImagesRevision([]string{"alpine:latest", "ubuntu:24.04"})
	revBA := WarmImagesRevision([]string{" ubuntu:24.04 ", "alpine:latest", "alpine:latest"})
	require.Equal(t, revAB, revBA)
	require.NotEqual(t, revEmpty, revAB)
	require.NotEqual(t, revAB, WarmImagesRevision([]string{"alpine:latest"}))
}

func TestFastletClientSyncWarmImages(t *testing.T) {
	var received SyncWarmImagesRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, SyncWarmImagesPath, r.URL.Path)
		require.NoError(t, json.NewDecoder(r.Body).Decode(&received))
		if received.ExpectedCacheEpoch == "stale-epoch" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(&SyncWarmImagesResponse{
				FastletPodUID: received.FastletPodUID,
				CacheEpoch:    "epoch-2",
				Error:         &FastletError{Code: ErrorConflict, Message: "cache epoch mismatch", Retryable: true},
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&SyncWarmImagesResponse{
			FastletPodUID:  received.FastletPodUID,
			CacheEpoch:     received.ExpectedCacheEpoch,
			PoolGeneration: received.PoolGeneration,
			Revision:       received.Revision,
		})
	}))
	defer server.Close()

	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(parsed.Port())
	require.NoError(t, err)
	client := NewFastletClient(port)

	images := []string{"alpine:latest", "busybox:latest"}
	rev := WarmImagesRevision(images)
	resp, err := client.SyncWarmImages(context.Background(), parsed.Hostname(), &SyncWarmImagesRequest{
		FastletPodUID:      "pod-1",
		ExpectedCacheEpoch: "epoch-1",
		PoolGeneration:     3,
		Revision:           rev,
		Images:             images,
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), resp.PoolGeneration)
	require.Equal(t, rev, resp.Revision)
	require.Equal(t, images, received.Images)

	_, err = client.SyncWarmImages(context.Background(), parsed.Hostname(), &SyncWarmImagesRequest{
		FastletPodUID:      "pod-1",
		ExpectedCacheEpoch: "stale-epoch",
		PoolGeneration:     3,
		Revision:           rev,
		Images:             images,
	})
	var failure *FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, ErrorConflict, failure.Code)
	require.True(t, failure.Retryable)
}
