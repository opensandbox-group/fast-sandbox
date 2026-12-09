package ocitemplate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	registrytest "github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/retry"
)

func resetDefaultRemoteCacheForTest(t *testing.T) *atomic.Int64 {
	t.Helper()
	defaultConfirmedRemoteBlobCache.Reset()
	defaultVerifiedLocalBlobCache.Reset()
	nowNano := &atomic.Int64{}
	nowNano.Store(time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC).UnixNano())
	prevNow := defaultConfirmedRemoteBlobCache.now
	defaultConfirmedRemoteBlobCache.now = func() time.Time {
		return time.Unix(0, nowNano.Load()).UTC()
	}
	t.Cleanup(func() {
		defaultConfirmedRemoteBlobCache.now = prevNow
		defaultConfirmedRemoteBlobCache.Reset()
		defaultVerifiedLocalBlobCache.Reset()
	})
	return nowNano
}

type multiLayerFixture struct {
	dir             string
	configDesc      oci.Descriptor
	inheritedLayers []oci.Descriptor
	inheritedData   map[digest.Digest][]byte
	stagingLayer    oci.Descriptor
}

func makeMultiLayerPairFixture(t *testing.T, sourceRepo string, inheritedCount int) multiLayerFixture {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "manifest"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "blobs/sha256"), 0o750))

	cfgBytes := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`)
	cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, cfgBytes)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", cfgDesc.Digest.Encoded()), cfgBytes, 0o640))

	stagingBytes := []byte("fresh-local-upper-layer")
	stagingDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, stagingBytes)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", stagingDesc.Digest.Encoded()), stagingBytes, 0o640))

	inheritedLayers := make([]oci.Descriptor, 0, inheritedCount)
	inheritedData := make(map[digest.Digest][]byte, inheritedCount)
	sources := make(map[string]string, inheritedCount)
	rootLayers := make([]oci.Descriptor, 0, inheritedCount+1)
	for i := range inheritedCount {
		data := []byte(fmt.Sprintf("inherited-base-layer-%02d", i))
		desc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, data)
		inheritedLayers = append(inheritedLayers, desc)
		inheritedData[desc.Digest] = data
		sources[desc.Digest.String()] = sourceRepo
		rootLayers = append(rootLayers, desc)
	}
	rootLayers = append(rootLayers, stagingDesc)

	rootManifest, err := json.Marshal(oci.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: oci.MediaTypeImageManifest,
		Config:    cfgDesc,
		Layers:    rootLayers,
	})
	require.NoError(t, err)
	snapManifest, err := json.Marshal(oci.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: oci.MediaTypeImageManifest,
		Config:    cfgDesc,
		Layers:    []oci.Descriptor{stagingDesc},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/root.json"), rootManifest, 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/snap.json"), snapManifest, 0o640))

	index, err := json.Marshal(map[string]any{
		"images": []localImage{
			{Name: "snapshot:x_rootfs", File: "root.json", Digest: digest.FromBytes(rootManifest).String()},
			{Name: "snapshot:x_snapfiles", File: "snap.json", Digest: digest.FromBytes(snapManifest).String()},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/index.json"), index, 0o640))

	rawSources, err := json.Marshal(sources)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), rawSources, 0o600))

	return multiLayerFixture{
		dir:             dir,
		configDesc:      cfgDesc,
		inheritedLayers: inheritedLayers,
		inheritedData:   inheritedData,
		stagingLayer:    stagingDesc,
	}
}

func TestConfirmedRemoteBlobCacheLRUEviction(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	cache := newConfirmedRemoteBlobCache(2, time.Hour)
	cache.now = func() time.Time { return now }

	k1 := confirmedRemoteBlobKey{registry: "r.example", repository: "dst/snap", digest: digest.FromString("1")}
	k2 := confirmedRemoteBlobKey{registry: "r.example", repository: "dst/snap", digest: digest.FromString("2")}
	k3 := confirmedRemoteBlobKey{registry: "r.example", repository: "dst/snap", digest: digest.FromString("3")}

	cache.Put(k1)
	cache.Put(k2)
	// Touch k1 so k2 becomes the least-recently-used entry.
	require.True(t, cache.Has(k1))
	cache.Put(k3)

	require.True(t, cache.Has(k1))
	require.False(t, cache.Has(k2), "least recently used entry must be evicted")
	require.True(t, cache.Has(k3))

	now = now.Add(time.Hour)
	require.False(t, cache.Has(k1), "entry must expire at TTL boundary")
	require.False(t, cache.Has(k3), "entry must expire at TTL boundary")
}

func TestPreparePublishConcurrentProbesCancellationAndOrdering(t *testing.T) {
	ctx := t.Context()

	t.Run("bounded-concurrency-and-deterministic-required-local-order", func(t *testing.T) {
		resetDefaultRemoteCacheForTest(t)
		dstHandler := registrytest.New()

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && strings.Contains(r.URL.Path, "/blobs/") {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(25 * time.Millisecond)
				inFlight.Add(-1)
			}
			dstHandler.ServeHTTP(w, r)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		fixture := makeMultiLayerPairFixture(t, host+"/src/base", 10)
		localCache := t.TempDir()

		dstRepo, _, err := Repository(host+"/dst/snap:seed", nil)
		require.NoError(t, err)

		// Put odd-indexed layers in localBlobCacheDir and even-indexed layers remotely
		// so both local-cache-first and concurrent remote probes execute together.
		var wantRequired []string
		for i, desc := range fixture.inheritedLayers {
			if i%2 == 1 {
				p := filepath.Join(localCache, "sha256", desc.Digest.Encoded())
				require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
				require.NoError(t, os.WriteFile(p, fixture.inheritedData[desc.Digest], 0o600))
				wantRequired = append(wantRequired, desc.Digest.String())
			} else {
				require.NoError(t, dstRepo.Blobs().Push(ctx, desc, bytes.NewReader(fixture.inheritedData[desc.Digest])))
			}
		}

		// Prime is 1 even layer; remaining 4 even layers fan out up to concurrency 4.
		prepared, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s1", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.True(t, prepared.LocalConsumable)
		require.Equal(t, wantRequired, prepared.Published.RequiredLocalBlobs, "RequiredLocalBlobs must preserve deterministic descriptor order")
		require.Greater(t, maxInFlight.Load(), int32(1), "uncached remote probes after priming must execute concurrently")
		require.LessOrEqual(t, maxInFlight.Load(), int32(preparePublishProbeConcurrency), "remote probe concurrency must stay bounded")
	})

	t.Run("fast-cancellation-on-missing-layer", func(t *testing.T) {
		resetDefaultRemoteCacheForTest(t)
		var missingDigest digest.Digest
		var canceledCount atomic.Int32
		var firstDigest digest.Digest
		slowEntered := make(chan struct{}, 8)

		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && strings.Contains(r.URL.Path, "/blobs/") {
				sum := digest.Digest(r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:])
				switch sum {
				case firstDigest:
					w.Header().Set("Content-Length", "23")
					w.Header().Set("Docker-Content-Digest", sum.String())
					w.WriteHeader(http.StatusOK)
					return
				case missingDigest:
					// Wait until at least one sibling probe is blocked in-flight so
					// cancellation of concurrent probes is asserted deterministically.
					select {
					case <-slowEntered:
					case <-time.After(time.Second):
					}
					w.WriteHeader(http.StatusNotFound)
					return
				default:
					select {
					case slowEntered <- struct{}{}:
					default:
					}
					select {
					case <-r.Context().Done():
						canceledCount.Add(1)
						return
					case <-time.After(5 * time.Second):
						w.WriteHeader(http.StatusOK)
						return
					}
				}
			}
			// Decline mount for missing layer.
			w.WriteHeader(http.StatusNotFound)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		fixture := makeMultiLayerPairFixture(t, host+"/dst/snap", 6)
		firstDigest = fixture.inheritedLayers[0].Digest
		missingDigest = fixture.inheritedLayers[1].Digest

		started := time.Now()
		prepared, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:cancel", []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.False(t, prepared.LocalConsumable)
		require.Empty(t, prepared.Published.RequiredLocalBlobs)
		require.Less(t, time.Since(started), 2*time.Second, "missing descriptor must cancel remaining slow probes promptly")
		require.Eventually(t, func() bool {
			return canceledCount.Load() >= 1
		}, time.Second, 5*time.Millisecond, "in-flight probes must observe context cancellation")
	})
}

func TestPreparePublishAuthPrimingAvoidsBearerTokenStorm(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu          sync.Mutex
		dstBlobs    = map[digest.Digest][]byte{}
		srcBlobs    = map[digest.Digest][]byte{}
		tokenCalls  atomic.Int32
		mountCalls  atomic.Int32
		pullTokens  atomic.Int32
		mountTokens atomic.Int32
	)

	var server *httptest.Server
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			tokenCalls.Add(1)
			scopes := r.URL.Query()["scope"]
			joined := strings.Join(scopes, " ")
			token := "pull-token"
			if strings.Contains(joined, "push") || strings.Contains(joined, "src/base") {
				mountTokens.Add(1)
				token = "mount-token"
			} else {
				pullTokens.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      token,
				"expires_in": 300,
			})
			return
		}

		authHeader := r.Header.Get("Authorization")
		if r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/") {
			if authHeader != "Bearer pull-token" && authHeader != "Bearer mount-token" {
				w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="registry",scope="repository:dst/snap:pull"`, server.URL))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			mu.Lock()
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/") && r.URL.Query().Get("from") == "src/base" {
			if authHeader != "Bearer mount-token" {
				w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="registry",scope="repository:dst/snap:pull,push repository:src/base:pull"`, server.URL))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			sum := digest.Digest(r.URL.Query().Get("mount"))
			mountCalls.Add(1)
			mu.Lock()
			data, ok := srcBlobs[sum]
			if ok {
				dstBlobs[sum] = data
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	fixture := makeMultiLayerPairFixture(t, host+"/src/base", 10)
	for sum, data := range fixture.inheritedData {
		srcBlobs[sum] = data
	}

	creds := func(_ context.Context, _ string) (auth.Credential, error) {
		return auth.Credential{Username: "alice", Password: "secret"}, nil
	}

	prepared, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:cold-auth", []byte(`{}`), creds, "")
	require.NoError(t, err)
	require.True(t, prepared.LocalConsumable)
	require.EqualValues(t, 10, mountCalls.Load())
	// Auth priming runs descriptor 0 sequentially (fetching 1 pull token + 1 mount token),
	// so the remaining 9 concurrent workers reuse the cached tokens with zero token storm.
	require.EqualValues(t, 1, pullTokens.Load(), "pull token must be fetched once during priming")
	require.EqualValues(t, 1, mountTokens.Load(), "mount token must be fetched once during priming")
	require.EqualValues(t, 2, tokenCalls.Load(), "cold 10-layer cross-repo prepare must not cause an N-way Bearer token storm")
}

func TestConfirmedRemoteBlobCacheWarmHitTTLCredIsolationAndAsyncRevalidation(t *testing.T) {
	nowNano := resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu             sync.Mutex
		srcBlobs       = map[digest.Digest][]byte{}
		dstBlobs       = map[digest.Digest][]byte{}
		dstManifests   = map[string][]byte{}
		headCount      atomic.Int32
		mountCount     atomic.Int32
		totalReqCount  atomic.Int32
		inheritedHeads atomic.Int32
		inheritedSet   = map[digest.Digest]struct{}{}
	)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalReqCount.Add(1)
		switch {
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/"):
			headCount.Add(1)
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			if _, ok := inheritedSet[sum]; ok {
				inheritedHeads.Add(1)
			}
			mu.Lock()
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/") && r.URL.Query().Get("from") == "src/base":
			mountCount.Add(1)
			sum := digest.Digest(r.URL.Query().Get("mount"))
			mu.Lock()
			data, ok := srcBlobs[sum]
			if ok {
				dstBlobs[sum] = data
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			w.Header().Set("Location", "/v2/dst/snap/blobs/uploads/session-1")
			w.WriteHeader(http.StatusAccepted)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			sum := digest.Digest(r.URL.Query().Get("digest"))
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			mu.Lock()
			dstBlobs[sum] = buf.Bytes()
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			ref := strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/manifests/")
			mu.Lock()
			raw, ok := dstManifests[ref]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(raw)))
			w.Header().Set("Docker-Content-Digest", digest.FromBytes(raw).String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			ref := strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/manifests/")
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			raw := buf.Bytes()
			sum := digest.FromBytes(raw)
			mu.Lock()
			dstManifests[ref] = raw
			dstManifests[sum.String()] = raw
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	fixture := makeMultiLayerPairFixture(t, host+"/src/base", 4)
	for sum, data := range fixture.inheritedData {
		srcBlobs[sum] = data
		inheritedSet[sum] = struct{}{}
	}

	credsA := func(_ context.Context, _ string) (auth.Credential, error) {
		return auth.Credential{Username: "tenant-a", Password: "pw-a"}, nil
	}
	credsB := func(_ context.Context, _ string) (auth.Credential, error) {
		return auth.Credential{Username: "tenant-b", Password: "pw-b"}, nil
	}

	// 1. Cold publish: PreparePublishVerifiedStaging mounts all 4 layers and marks them live-confirmed.
	preparedCold, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s1", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.True(t, preparedCold.LocalConsumable)
	require.EqualValues(t, 4, mountCount.Load())

	// Background PushPrepared skips redundant Exists HEADs on live-confirmed layers.
	inheritedHeads.Store(0)
	require.NoError(t, PushPrepared(ctx, preparedCold, fixture.dir, credsA))
	require.Zero(t, inheritedHeads.Load(), "PushPrepared must skip duplicate Exists probes for layers live-confirmed during PreparePublish")

	// 2. Warm repeat publish: 0 remote requests during PreparePublishVerifiedStaging.
	totalReqCount.Store(0)
	preparedWarm, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s2", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.True(t, preparedWarm.LocalConsumable)
	require.Empty(t, preparedWarm.Published.RequiredLocalBlobs)
	require.Zero(t, totalReqCount.Load(), "warm PreparePublish must make zero remote requests")

	// 3. Different credentials must NOT share cache hits.
	totalReqCount.Store(0)
	preparedB, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s-b", []byte(`{}`), credsB, "")
	require.NoError(t, err)
	require.True(t, preparedB.LocalConsumable)
	require.EqualValues(t, 4, totalReqCount.Load(), "different credentials must not reuse another credential's cache entries")

	// 4. Async sliding refresh: advance 5h (< 6h TTL), run PushPrepared on warm publish ->
	// PushPrepared revalidates cached layers via Exists and refreshes TTL by another 6h.
	nowNano.Add(int64(5 * time.Hour))
	inheritedHeads.Store(0)
	require.NoError(t, PushPrepared(ctx, preparedWarm, fixture.dir, credsA))
	require.EqualValues(t, 4, inheritedHeads.Load(), "PushPrepared must asynchronously revalidate long-TTL cache hits")

	// Advance another 2h (total 7h > original 6h TTL, but < 5h + 6h sliding TTL) -> still hot!
	nowNano.Add(int64(2 * time.Hour))
	totalReqCount.Store(0)
	preparedRefreshed, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s3", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.True(t, preparedRefreshed.LocalConsumable)
	require.Zero(t, totalReqCount.Load(), "sliding TTL refresh in PushPrepared must keep active templates cached past initial TTL")

	// 5. Async self-healing when a cached blob disappears remotely (e.g. registry GC).
	vanished := fixture.inheritedLayers[0].Digest
	mu.Lock()
	delete(dstBlobs, vanished)
	mu.Unlock()

	totalReqCount.Store(0)
	preparedHeal, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s4", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.True(t, preparedHeal.LocalConsumable)
	require.Zero(t, totalReqCount.Load())

	mountCount.Store(0)
	require.NoError(t, PushPrepared(ctx, preparedHeal, fixture.dir, credsA))
	require.EqualValues(t, 1, mountCount.Load(), "PushPrepared must self-heal a vanished cached blob via cross-repo Mount")
	mu.Lock()
	_, restored := dstBlobs[vanished]
	mu.Unlock()
	require.True(t, restored, "self-healed blob must exist in destination repository again")

	// If vanished blob is also absent from source repo, PushPrepared (once past
	// the short revalidation-skip window) invalidates the cache entry and errors.
	nowNano.Add(int64(confirmedRemoteBlobRevalidateInterval + time.Second))
	mu.Lock()
	delete(dstBlobs, vanished)
	delete(srcBlobs, vanished)
	mu.Unlock()
	preparedGone, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s5", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.True(t, preparedGone.LocalConsumable)
	require.Error(t, PushPrepared(ctx, preparedGone, fixture.dir, credsA))

	// Subsequent PreparePublish sees the invalidated entry and probes remotely -> LocalConsumable=false.
	preparedAfterInvalidation, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s6", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.False(t, preparedAfterInvalidation.LocalConsumable, "invalidated cache entry must not stay cached after PushPrepared detects remote absence")

	// Restore vanished blob and confirm full TTL expiration causes a remote probe.
	mu.Lock()
	dstBlobs[vanished] = fixture.inheritedData[vanished]
	mu.Unlock()
	nowNano.Add(int64(confirmedRemoteBlobCacheTTL + time.Minute))
	totalReqCount.Store(0)
	preparedExpired, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s7", []byte(`{}`), credsA, "")
	require.NoError(t, err)
	require.True(t, preparedExpired.LocalConsumable)
	require.EqualValues(t, 4, totalReqCount.Load(), "expired cache entries must re-probe remotely")
}

func TestPushLocalBlobMountsBeforeLocalCacheUpload(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu            sync.Mutex
		srcBlobs      = map[digest.Digest][]byte{}
		dstBlobs      = map[digest.Digest][]byte{}
		dstManifests  = map[string][]byte{}
		totalReqs     atomic.Int32
		mountCalls    atomic.Int32
		layerPutCalls atomic.Int32
		targetLayer   digest.Digest
	)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalReqs.Add(1)
		switch {
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/"):
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			mu.Lock()
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/") &&
			r.URL.Query().Get("mount") == targetLayer.String() && r.URL.Query().Get("from") == "src/base":
			mountCalls.Add(1)
			mu.Lock()
			data, ok := srcBlobs[targetLayer]
			if ok {
				dstBlobs[targetLayer] = data
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Docker-Content-Digest", targetLayer.String())
			w.WriteHeader(http.StatusCreated)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			w.Header().Set("Location", "/v2/dst/snap/blobs/uploads/session-1")
			w.WriteHeader(http.StatusAccepted)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			sum := digest.Digest(r.URL.Query().Get("digest"))
			if sum == targetLayer {
				layerPutCalls.Add(1)
			}
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			mu.Lock()
			dstBlobs[sum] = buf.Bytes()
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			ref := strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/manifests/")
			mu.Lock()
			raw, ok := dstManifests[ref]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(raw)))
			w.Header().Set("Docker-Content-Digest", digest.FromBytes(raw).String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			ref := strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/manifests/")
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			raw := buf.Bytes()
			sum := digest.FromBytes(raw)
			mu.Lock()
			dstManifests[ref] = raw
			dstManifests[sum.String()] = raw
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	layerData := []byte("snapshot data")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)
	targetLayer = layerDesc.Digest
	srcBlobs[targetLayer] = layerData

	dir := localPairFixture(t)
	require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", layerDesc.Digest.Encoded())))
	rawSources, err := json.Marshal(map[string]string{layerDesc.Digest.String(): host + "/src/base"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), rawSources, 0o600))

	localCache := t.TempDir()
	cachedPath := filepath.Join(localCache, "sha256", layerDesc.Digest.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(cachedPath), 0o700))
	require.NoError(t, os.WriteFile(cachedPath, layerData, 0o600))

	// Local-cache-first skips remote HEAD/Mount during synchronous PreparePublishVerifiedStaging.
	totalReqs.Store(0)
	prepared, err := PreparePublishVerifiedStaging(ctx, dir, host+"/dst/snap:chained", []byte(`{}`), nil, localCache)
	require.NoError(t, err)
	require.True(t, prepared.LocalConsumable)
	require.Equal(t, []string{layerDesc.Digest.String()}, prepared.Published.RequiredLocalBlobs)
	require.Zero(t, totalReqs.Load(), "local-cache-first PreparePublishVerifiedStaging must make zero remote calls")

	// Background PushPrepared uses metadata-only cross-repo Mount instead of uploading from localCache.
	layerPutCalls.Store(0)
	mountCalls.Store(0)
	require.NoError(t, PushPrepared(ctx, prepared, dir, nil))
	require.EqualValues(t, 1, mountCalls.Load(), "PushPrepared must mount same-registry cross-repo layer before falling back to local cache upload")
	require.Zero(t, layerPutCalls.Load(), "PushPrepared must not upload the layer from localBlobCacheDir when Mount succeeds")
}

func TestVerifiedLocalBlobProvenanceCache(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	t.Run("lru-eviction", func(t *testing.T) {
		tmp := t.TempDir()
		cache := newVerifiedLocalBlobCache(2)
		makeFile := func(name, contentStr string) (os.FileInfo, oci.Descriptor) {
			p := filepath.Join(tmp, name)
			data := []byte(contentStr)
			require.NoError(t, os.WriteFile(p, data, 0o600))
			info, err := os.Lstat(p)
			require.NoError(t, err)
			return info, content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, data)
		}
		i1, d1 := makeFile("b1", "one")
		i2, d2 := makeFile("b2", "two")
		i3, d3 := makeFile("b3", "three")

		cache.Record(i1, d1)
		cache.Record(i2, d2)
		require.True(t, cache.Has(i1, d1))
		cache.Record(i3, d3)

		require.True(t, cache.Has(i1, d1))
		require.False(t, cache.Has(i2, d2), "least recently used inode must be evicted")
		require.True(t, cache.Has(i3, d3))
	})

	t.Run("chained-snapshot-hardlink-provenance-and-restart-reverify", func(t *testing.T) {
		resetDefaultRemoteCacheForTest(t)
		var remoteReqs atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			remoteReqs.Add(1)
			w.WriteHeader(http.StatusNotFound)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		layerData := []byte("snapshot data")
		layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)

		// Snapshot 1 stages the layer freshly packed by fsb-vm pack.
		snap1Dir := localPairFixture(t)
		snap1Prepared, err := PreparePublishVerifiedStaging(ctx, snap1Dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.True(t, snap1Prepared.LocalConsumable)

		// Simulate fsb-vm cache-checkpoint hardlinking Snapshot 1's staging blob
		// into localBlobCacheDir and updating LRU mtime via Chtimes.
		localCache := t.TempDir()
		cachedPath := filepath.Join(localCache, "sha256", layerDesc.Digest.Encoded())
		require.NoError(t, os.MkdirAll(filepath.Dir(cachedPath), 0o700))
		require.NoError(t, os.Link(filepath.Join(snap1Dir, "blobs/sha256", layerDesc.Digest.Encoded()), cachedPath))
		later := time.Now().Add(time.Minute)
		require.NoError(t, os.Chtimes(cachedPath, later, later))

		cachedInfo, err := os.Lstat(cachedPath)
		require.NoError(t, err)
		require.True(t, defaultVerifiedLocalBlobCache.Has(cachedInfo, layerDesc), "hard-linked staging blob must inherit verified inode provenance even after Chtimes")

		// Snapshot 2 inherits Snapshot 1's layer while Snapshot 1 is still Publishing.
		snap2Dir := localPairFixture(t)
		require.NoError(t, os.Remove(filepath.Join(snap2Dir, "blobs/sha256", layerDesc.Digest.Encoded())))
		rawSources, err := json.Marshal(map[string]string{layerDesc.Digest.String(): host + "/dst/snap"})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(snap2Dir, RemoteSourcesName), rawSources, 0o600))

		remoteReqs.Store(0)
		snap2Prepared, err := PreparePublishVerifiedStaging(ctx, snap2Dir, host+"/dst/snap:s2", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.True(t, snap2Prepared.LocalConsumable)
		require.Equal(t, []string{layerDesc.Digest.String()}, snap2Prepared.Published.RequiredLocalBlobs)
		require.Zero(t, remoteReqs.Load(), "chained snapshot must resolve attested local blob with zero remote requests")

		// Simulate process restart (cold provenance cache): valid file is SHA-256 verified
		// once on first encounter and then admitted into defaultVerifiedLocalBlobCache.
		defaultVerifiedLocalBlobCache.Reset()
		require.False(t, defaultVerifiedLocalBlobCache.Has(cachedInfo, layerDesc))
		snap3Prepared, err := PreparePublishVerifiedStaging(ctx, snap2Dir, host+"/dst/snap:s3", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.True(t, snap3Prepared.LocalConsumable)
		require.True(t, defaultVerifiedLocalBlobCache.Has(cachedInfo, layerDesc), "first-time SHA-256 verified cache entry must be recorded for subsequent O(1) reuse")
	})
}

func TestRevalidateInheritedBlobsContextCanceledPreservesCache(t *testing.T) {
	nowNano := resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu       sync.Mutex
		dstBlobs = map[digest.Digest][]byte{}
	)
	var cancelPush context.CancelFunc
	var headCalls atomic.Int32

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/") {
			n := headCalls.Add(1)
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			mu.Lock()
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			if n == 1 && cancelPush != nil {
				// Cancel the parent context immediately after the priming HEAD succeeds
				// so remaining concurrent workers exit before probing rest[...].
				cancelPush()
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	fixture := makeMultiLayerPairFixture(t, host+"/src/base", 4)
	for sum, data := range fixture.inheritedData {
		dstBlobs[sum] = data
	}

	// Warm the confirmed-remote cache via an initial PreparePublishVerifiedStaging.
	_, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
	require.NoError(t, err)

	// Second PreparePublish hits the confirmed-remote cache (liveConfirmedBlobs is empty).
	// Advance past the short fresh skip-revalidate window so PushPrepared runs
	// revalidateInheritedBlobs across all 4 layers.
	nowNano.Add(int64(confirmedRemoteBlobRevalidateInterval + time.Minute))
	preparedWarm, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s2", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.True(t, preparedWarm.LocalConsumable)

	headCalls.Store(0)
	pushCtx, cancel := context.WithCancel(ctx)
	cancelPush = cancel
	defer cancel()

	err = PushPrepared(pushCtx, preparedWarm, fixture.dir, nil)
	require.ErrorIs(t, err, context.Canceled, "canceled revalidation must return context.Canceled instead of nil")

	// All 4 layers must still be present in defaultConfirmedRemoteBlobCache (no false invalidation).
	headCalls.Store(0)
	preparedAfter, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s3", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.True(t, preparedAfter.LocalConsumable)
	require.Zero(t, headCalls.Load(), "canceled PushPrepared revalidation must not evict unprobed layers from confirmed-remote cache")
}

func TestShouldReuseLiveConfirmedBlobsChecksPlainHTTP(t *testing.T) {
	credFP := [32]byte{1}
	prepared := &PreparedPublish{
		liveConfirmedBlobs:         map[digest.Digest]struct{}{digest.FromString("layer"): {}},
		preparedPlainHTTP:          false,
		preparedCredFingerprint:    credFP,
		preparedHasCredFingerprint: true,
	}
	httpsRepo, _, err := Repository("registry.example/dst/snap:s1", nil, WithPlainHTTP(false))
	require.NoError(t, err)
	httpRepo, _, err := Repository("registry.example/dst/snap:s1", nil, WithPlainHTTP(true))
	require.NoError(t, err)

	require.True(t, shouldReuseLiveConfirmedBlobs(prepared, httpsRepo, credFP, true, 1))
	require.False(t, shouldReuseLiveConfirmedBlobs(prepared, httpRepo, credFP, true, 1), "PlainHTTP mismatch must prevent reusing liveConfirmedBlobs")
	require.False(t, shouldReuseLiveConfirmedBlobs(prepared, httpsRepo, credFP, true, 2), "retries must not skip Exists revalidation")
	require.False(t, shouldReuseLiveConfirmedBlobs(prepared, httpsRepo, [32]byte{2}, true, 1), "credential mismatch must prevent reusing liveConfirmedBlobs")
}

func TestInheritBlobContextCanceledDuringMountSkipsLocalCachePush(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)

	var (
		mountCalls atomic.Int32
		putCalls   atomic.Int32
		cancelFn   context.CancelFunc
	)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && strings.Contains(r.URL.Path, "/blobs/"):
			w.WriteHeader(http.StatusNotFound)
			return
		case r.Method == http.MethodPost && r.URL.Query().Get("from") == "src/base":
			mountCalls.Add(1)
			cancelFn()
			<-r.Context().Done()
			return
		case r.Method == http.MethodPut:
			putCalls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	layerData := []byte("cached-layer-bytes")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)

	localCache := t.TempDir()
	cachedPath := filepath.Join(localCache, "sha256", layerDesc.Digest.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(cachedPath), 0o700))
	require.NoError(t, os.WriteFile(cachedPath, layerData, 0o600))

	repo, _, err := Repository(host+"/dst/snap:s1", nil)
	require.NoError(t, err)

	reqCtx, cancel := context.WithCancel(t.Context())
	cancelFn = cancel
	defer cancel()

	_, err = inheritBlob(reqCtx, repo, layerDesc, host+"/src/base", "rootfs", nil, localCache, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, mountCalls.Load())
	require.Zero(t, putCalls.Load(), "canceled Mount must return immediately without falling back to local cache upload")
}

func TestRevalidateInheritedBlobsEvictsConfirmedMissOnPartialFailure(t *testing.T) {
	nowNano := resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu             sync.Mutex
		dstBlobs       = map[digest.Digest][]byte{}
		missingLayer   digest.Digest
		failLayer      digest.Digest
		probedAfterRun atomic.Int32
	)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/") {
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			mu.Lock()
			shouldFail := sum == failLayer
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if shouldFail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if !ok {
				probedAfterRun.Add(1)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	fixture := makeMultiLayerPairFixture(t, host+"/dst/snap", 4)
	for sum, data := range fixture.inheritedData {
		dstBlobs[sum] = data
	}
	missingLayer = fixture.inheritedLayers[0].Digest

	// Warm all 4 layers into defaultConfirmedRemoteBlobCache.
	preparedCold, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.True(t, preparedCold.LocalConsumable)

	// Advance past the fresh skip-revalidate window, delete layer 0 remotely, and
	// inject a 500 on layer 1 so probeExistsConcurrent fails after priming layer 0.
	nowNano.Add(int64(confirmedRemoteBlobRevalidateInterval + time.Minute))
	mu.Lock()
	delete(dstBlobs, missingLayer)
	failLayer = fixture.inheritedLayers[1].Digest
	mu.Unlock()

	preparedWarm, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s2", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.True(t, preparedWarm.LocalConsumable)

	err = PushPrepared(ctx, preparedWarm, fixture.dir, nil)
	require.Error(t, err)

	// Layer 0 was definitively observed missing and MUST be evicted from cache,
	// so the next PreparePublishVerifiedStaging fails closed instead of hitting cache.
	mu.Lock()
	failLayer = ""
	mu.Unlock()
	probedAfterRun.Store(0)
	preparedNext, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s3", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.False(t, preparedNext.LocalConsumable, "confirmed missing layer must be evicted even when a sibling probe fails")
	require.GreaterOrEqual(t, probedAfterRun.Load(), int32(1))
}

func TestPushPreparedFreshWindowSkipsRevalidationAndRevalidatesOnRetry(t *testing.T) {
	nowNano := resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu             sync.Mutex
		dstBlobs       = map[digest.Digest][]byte{}
		dstManifests   = map[string][]byte{}
		inheritedSet   = map[digest.Digest]struct{}{}
		inheritedHeads atomic.Int32
		manifestStatus atomic.Int32
	)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/"):
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			if _, ok := inheritedSet[sum]; ok {
				inheritedHeads.Add(1)
			}
			mu.Lock()
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			w.Header().Set("Location", "/v2/dst/snap/blobs/uploads/session-1")
			w.WriteHeader(http.StatusAccepted)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			sum := digest.Digest(r.URL.Query().Get("digest"))
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			mu.Lock()
			dstBlobs[sum] = buf.Bytes()
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			ref := strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/manifests/")
			mu.Lock()
			raw, ok := dstManifests[ref]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(raw)))
			w.Header().Set("Docker-Content-Digest", digest.FromBytes(raw).String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			if code := manifestStatus.Swap(0); code != 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(int(code))
				_, _ = fmt.Fprintf(w, `{"errors":[{"code":"MANIFEST_BLOB_UNKNOWN","message":"injected %d"}]}`, code)
				return
			}
			ref := strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/manifests/")
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			raw := buf.Bytes()
			sum := digest.FromBytes(raw)
			mu.Lock()
			dstManifests[ref] = raw
			dstManifests[sum.String()] = raw
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	fixture := makeMultiLayerPairFixture(t, host+"/src/base", 4)
	for sum, data := range fixture.inheritedData {
		dstBlobs[sum] = data
		inheritedSet[sum] = struct{}{}
	}

	// Warm the cache at t = 0.
	_, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s0", []byte(`{}`), nil, "")
	require.NoError(t, err)

	// 1. Within the fresh window (t = 2m): PushPrepared (attempt 1) skips inherited HEADs.
	nowNano.Add(int64(2 * time.Minute))
	preparedFresh, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
	require.NoError(t, err)
	inheritedHeads.Store(0)
	require.NoError(t, PushPrepared(ctx, preparedFresh, fixture.dir, nil))
	require.Zero(t, inheritedHeads.Load(), "PushPrepared within fresh window must skip redundant inherited HEAD probes")

	// 2. On retry (attempt 2) even within the fresh window: PushPrepared must revalidate all inherited layers.
	preparedRetry, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s2", []byte(`{}`), nil, "")
	require.NoError(t, err)
	manifestStatus.Store(http.StatusServiceUnavailable)
	inheritedHeads.Store(0)
	require.Error(t, PushPrepared(ctx, preparedRetry, fixture.dir, nil))
	require.Zero(t, inheritedHeads.Load(), "attempt 1 skips HEAD within fresh window")

	require.NoError(t, PushPrepared(ctx, preparedRetry, fixture.dir, nil))
	require.EqualValues(t, 4, inheritedHeads.Load(), "attempt 2 retry must revalidate inherited layers even within fresh window")

	// 3. Past the fresh window: attempt 1 revalidates all 4 inherited layers.
	nowNano.Add(int64(confirmedRemoteBlobRevalidateInterval + time.Second))
	preparedStale, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s3", []byte(`{}`), nil, "")
	require.NoError(t, err)
	inheritedHeads.Store(0)
	require.NoError(t, PushPrepared(ctx, preparedStale, fixture.dir, nil))
	require.EqualValues(t, 4, inheritedHeads.Load(), "PushPrepared past fresh window must revalidate cached layers")

	// 4. If a registry rejects manifest PUT with 400 after fresh-skipping, invalidate skipped entries.
	preparedReject, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s4", []byte(`{}`), nil, "")
	require.NoError(t, err)
	manifestStatus.Store(http.StatusBadRequest)
	require.Error(t, PushPrepared(ctx, preparedReject, fixture.dir, nil))

	inheritedHeads.Store(0)
	_, err = PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s5", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.EqualValues(t, 4, inheritedHeads.Load(), "400 manifest rejection after fresh skip must invalidate skipped cache entries")
}

func TestPushPreparedManifestRejectionEvictsLiveConfirmedBlobs(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	var (
		mu             sync.Mutex
		dstBlobs       = map[digest.Digest][]byte{}
		inheritedSet   = map[digest.Digest]struct{}{}
		inheritedHeads atomic.Int32
	)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/"):
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			if _, ok := inheritedSet[sum]; ok {
				inheritedHeads.Add(1)
			}
			mu.Lock()
			data, ok := dstBlobs[sum]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusOK)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			w.Header().Set("Location", "/v2/dst/snap/blobs/uploads/session-1")
			w.WriteHeader(http.StatusAccepted)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			sum := digest.Digest(r.URL.Query().Get("digest"))
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			mu.Lock()
			dstBlobs[sum] = buf.Bytes()
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", sum.String())
			w.WriteHeader(http.StatusCreated)
			return
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			w.WriteHeader(http.StatusNotFound)
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/manifests/"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"errors":[{"code":"MANIFEST_BLOB_UNKNOWN","message":"blob missing"}]}`))
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	fixture := makeMultiLayerPairFixture(t, host+"/dst/snap", 2)
	for sum, data := range fixture.inheritedData {
		dstBlobs[sum] = data
		inheritedSet[sum] = struct{}{}
	}

	// Cold prepare live-confirms both inherited layers (populating liveConfirmedBlobs + cache).
	prepared, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.True(t, prepared.LocalConsumable)

	// Simulate layer disappearing before manifest PUT returns 400 MANIFEST_BLOB_UNKNOWN.
	mu.Lock()
	delete(dstBlobs, fixture.inheritedLayers[0].Digest)
	mu.Unlock()
	require.Error(t, PushPrepared(ctx, prepared, fixture.dir, nil))

	// Reused liveConfirmedBlobs must have been evicted so the next PreparePublish probes remotely and fails closed.
	inheritedHeads.Store(0)
	preparedNext, err := PreparePublishVerifiedStaging(ctx, fixture.dir, host+"/dst/snap:s2", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.False(t, preparedNext.LocalConsumable, "400 manifest rejection must evict reused liveConfirmedBlobs")
	require.GreaterOrEqual(t, inheritedHeads.Load(), int32(1))
}

func TestPushLocalBlobNegativeHEADEvictsStagingBlobCache(t *testing.T) {
	resetDefaultRemoteCacheForTest(t)
	ctx := t.Context()

	layerData := []byte("snapshot data")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)
	cfgData := []byte(`{"architecture":"amd64","os":"linux"}`)
	cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, cfgData)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/"):
			sum := digest.Digest(strings.TrimPrefix(r.URL.Path, "/v2/dst/snap/blobs/"))
			if sum == cfgDesc.Digest {
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(cfgData)))
				w.Header().Set("Docker-Content-Digest", sum.String())
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/"):
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	dir := localPairFixture(t)

	repo, ref, err := Repository(host+"/dst/snap:s1", nil)
	require.NoError(t, err)
	credFP, ok := destinationCredFingerprint(ctx, ref, nil)
	require.True(t, ok)

	// Pre-populate the 6h cache with the staging layer digest (simulating an earlier publish
	// followed by remote deletion).
	cacheKey := makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, credFP, layerDesc.Digest)
	defaultConfirmedRemoteBlobCache.Put(cacheKey)
	require.True(t, defaultConfirmedRemoteBlobCache.Has(cacheKey))

	prepared, err := PreparePublishVerifiedStaging(ctx, dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
	require.NoError(t, err)
	require.Error(t, PushPrepared(ctx, prepared, dir, nil), "upload fails with 503 after negative HEAD")
	require.False(t, defaultConfirmedRemoteBlobCache.Has(cacheKey), "negative HEAD on staging blob must evict stale positive cache entry even when upload fails")
}
