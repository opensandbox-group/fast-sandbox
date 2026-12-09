package ocitemplate

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	registrytest "github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry/remote/auth"
)

func TestProbeRemoteBlobsExist(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)

	backing := registrytest.New()
	var fail500 bool
	var hideDigest string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail500 {
			http.Error(w, "upstream failure", http.StatusInternalServerError)
			return
		}
		if hideDigest != "" && r.Method == http.MethodHead && strings.Contains(r.URL.Path, hideDigest) {
			http.NotFound(w, r)
			return
		}
		backing.ServeHTTP(w, r)
	}))
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")
	repoPath := host + "/checkpoints/live"
	creds := func(context.Context, string) (auth.Credential, error) {
		return auth.EmptyCredential, nil
	}

	repo, ref, err := Repository(repoPath+":seed", creds, WithPlainHTTP(true))
	require.NoError(t, err)

	layer1Data := []byte("snapfiles-layer-1")
	layer2Data := []byte("snapfiles-layer-2")
	desc1 := content.NewDescriptorFromBytes(OverlayBDLayerMediaType, layer1Data)
	desc2 := content.NewDescriptorFromBytes(OverlayBDLayerMediaType, layer2Data)
	require.NoError(t, repo.Blobs().Push(context.Background(), desc1, strings.NewReader(string(layer1Data))))
	require.NoError(t, repo.Blobs().Push(context.Background(), desc2, strings.NewReader(string(layer2Data))))

	// Empty list returns true without error.
	ok, err := ProbeRemoteBlobsExist(context.Background(), repoPath, nil, creds, WithPlainHTTP(true))
	require.NoError(t, err)
	require.True(t, ok)

	// Both blobs present -> returns true and populates confirmed-remote cache.
	ok, err = ProbeRemoteBlobsExist(context.Background(), repoPath, []oci.Descriptor{desc1, desc2}, creds, WithPlainHTTP(true))
	require.NoError(t, err)
	require.True(t, ok)

	credFP, hasCredFP := destinationCredFingerprint(context.Background(), ref, creds)
	require.True(t, hasCredFP)
	key2 := makeConfirmedRemoteBlobKey(repo.Reference, true, credFP, desc2.Digest)
	require.True(t, defaultConfirmedRemoteBlobCache.Has(key2))

	// Simulate registry GC deleting desc2: live HEAD returns false and evicts stale cache entry.
	hideDigest = desc2.Digest.String()
	ok, err = ProbeRemoteBlobsExist(context.Background(), repoPath, []oci.Descriptor{desc1, desc2}, creds, WithPlainHTTP(true))
	require.NoError(t, err)
	require.False(t, ok)
	require.False(t, defaultConfirmedRemoteBlobCache.Has(key2))

	// Missing completely unknown blob returns false without error.
	hideDigest = ""
	missingDesc := oci.Descriptor{
		MediaType: OverlayBDLayerMediaType,
		Digest:    digest.FromString("never-uploaded"),
		Size:      14,
	}
	ok, err = ProbeRemoteBlobsExist(context.Background(), repoPath, []oci.Descriptor{desc1, missingDesc}, creds, WithPlainHTTP(true))
	require.NoError(t, err)
	require.False(t, ok)

	// Registry 500 surfaces as an error.
	fail500 = true
	ok, err = ProbeRemoteBlobsExist(context.Background(), repoPath, []oci.Descriptor{desc1}, creds, WithPlainHTTP(true))
	require.Error(t, err)
	require.False(t, ok)
	fail500 = false

	// Context cancellation between descriptor #0 succeeding and remaining workers
	// running must fail closed with ctx.Err(), never reporting (true, nil).
	probeCtx, cancelProbe := context.WithCancel(context.Background())
	cancelOnFirst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && strings.Contains(r.URL.Path, desc1.Digest.String()) {
			cancelProbe()
		}
		backing.ServeHTTP(w, r)
	}))
	defer cancelOnFirst.Close()
	cancelRepo := strings.TrimPrefix(cancelOnFirst.URL, "http://") + "/checkpoints/live"
	ok, err = ProbeRemoteBlobsExist(probeCtx, cancelRepo, []oci.Descriptor{desc1, missingDesc}, creds, WithPlainHTTP(true))
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
}
