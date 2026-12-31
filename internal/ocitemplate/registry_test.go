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

	registrytest "github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/retry"

	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
)

func TestSingleImageRootfsPublishAndResolve(t *testing.T) {
	ctx := t.Context()
	handler := registrytest.New()
	configReads, otherBlobReads := atomic.Int32{}, atomic.Int32{}
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "manifest"), 0750))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "blobs/sha256"), 0750))
	state := []byte("{\"opaque\":true}\n")
	statePath := filepath.Join(dir, "policy.json")
	require.NoError(t, os.WriteFile(statePath, state, 0600))
	vm := []byte(`{
		"schemaVersion":1,"runtime":"firecracker",
		"machine":{"vcpuCount":1,"memoryMiB":256,"rootfsSizeMiB":1024,"rootfsDrivePath":"rootfs.img"},
		"kernel":{"version":"6.1.177","cmdline":"root=/dev/vda rw"},
		"compatibility":{"cpuArch":"x86_64","firecrackerVersion":"1.17.0"},
		"platform":{"snapshotMode":"rootfsOnly","stateFiles":{"policy.json":{"sha256":"` + digest.FromBytes(state).Encoded() + `","sizeBytes":16}}}
	}`)
	stateLink := filepath.Join(dir, "policy-link.json")
	require.NoError(t, os.Symlink(statePath, stateLink))
	_, err := EncodeRootfsConfig([]byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`), vm, map[string]string{"policy.json": stateLink})
	require.ErrorContains(t, err, "invalid OCI metadata file")
	encoded, err := EncodeRootfsConfig([]byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`), vm, map[string]string{"policy.json": statePath})
	require.NoError(t, err)
	config := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, encoded)
	layer := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, []byte("layer"))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", config.Digest.Encoded()), encoded, 0640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", layer.Digest.Encoded()), []byte("layer"), 0640))
	manifest, err := json.Marshal(oci.Manifest{Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: oci.MediaTypeImageManifest, Config: config, Layers: []oci.Descriptor{layer}, Annotations: map[string]string{AnnotationRootfsMetadata: RootfsMetadataVersion}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/root.json"), manifest, 0640))
	index, err := json.Marshal(map[string]any{"images": []localImage{{Name: "snapshot:x_rootfs", File: "root.json", Digest: digest.FromBytes(manifest).String()}}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/index.json"), index, 0640))
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
			if strings.HasSuffix(r.URL.Path, config.Digest.String()) {
				configReads.Add(1)
			} else {
				otherBlobReads.Add(1)
			}
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()
	destination := strings.TrimPrefix(server.URL, "https://") + "/ns/root:build"
	pub, err := PushForCache(ctx, dir, destination, vm, nil)
	require.NoError(t, err)
	require.Len(t, pub.Manifests, 1)
	for _, raw := range pub.Manifests {
		var manifest oci.Manifest
		require.NoError(t, json.Unmarshal(raw, &manifest))
		require.NotContains(t, manifest.Annotations, AnnotationTemplateID, "legacy pair readers must reject the new format")
	}
	for _, source := range []string{destination, pub.Reference} {
		payload, err := resolveTestPair(t, ctx, source, nil)
		require.NoError(t, err)
		require.JSONEq(t, string(pub.Metadata), string(payload))
		pair, err := Decode(payload)
		require.NoError(t, err)
		require.Empty(t, pair.Snapfiles)
		require.Equal(t, strings.TrimPrefix(pub.Reference, Prefix), pair.Rootfs)
		require.Equal(t, state, pair.Metadata.StateFiles["policy.json"])
	}
	require.EqualValues(t, 2, configReads.Load())
	require.Zero(t, otherBlobReads.Load())
	var legacy oci.Manifest
	require.NoError(t, json.Unmarshal(manifest, &legacy))
	legacy.Annotations = map[string]string{AnnotationTemplateID: "legacy"}
	legacyBytes, err := json.Marshal(legacy)
	require.NoError(t, err)
	repo, _, err := Repository(destination, nil)
	require.NoError(t, err)
	legacyDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, legacyBytes)
	require.NoError(t, repo.Manifests().PushReference(ctx, legacyDesc, bytes.NewReader(legacyBytes), "legacy_rootfs"))
	_, err = resolveTestPair(t, ctx, strings.TrimSuffix(destination, "build")+"legacy", nil)
	require.ErrorContains(t, err, "missing its snapfiles manifest")
	require.ErrorContains(t, DeletePair(ctx, pub.Reference, "other", nil), "snapshot ID or digest mismatch")
	require.NoError(t, DeletePair(ctx, pub.Reference, "build", nil))
	retained, err := repo.Blobs().Exists(ctx, layer)
	require.NoError(t, err)
	require.True(t, retained, "shared data layers are reclaimed only by registry GC")
	_, err = resolveTestPair(t, ctx, pub.Reference, nil)
	require.ErrorIs(t, err, errdef.ErrNotFound)
	require.NoError(t, DeletePair(ctx, pub.Reference, "build", nil))
}

func TestLogicalPairIDEndingInRootfs(t *testing.T) {
	server := httptest.NewTLSServer(registrytest.New())
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()
	destination := strings.TrimPrefix(server.URL, "https://") + "/ns/pair:nightly_rootfs"
	pinned, _, err := Push(t.Context(), localPairFixture(t), destination, []byte("{}"), nil)
	require.NoError(t, err)
	want, err := resolveTestPair(t, t.Context(), pinned, nil)
	require.NoError(t, err)
	got, err := resolveTestPair(t, t.Context(), destination, nil)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
}

func TestDecodeRequiresImmutablePair(t *testing.T) {
	digest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, test := range []struct {
		name, root, snap string
		valid            bool
	}{
		{"digests", "r.example/ns/t@" + digest, "r.example/ns/t@" + digest, true},
		{"mutable root", "r.example/ns/t:rootfs", "r.example/ns/t@" + digest, false},
		{"missing snapfiles", "r.example/ns/t@" + digest, "", false},
		{"invalid digest", "r.example/ns/t@sha256:bad", "r.example/ns/t@" + digest, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, err := json.Marshal(map[string]any{"oci": Pair{Rootfs: test.root, Snapfiles: test.snap}})
			require.NoError(t, err)
			pair, err := Decode(raw)
			if test.valid {
				require.NoError(t, err)
				require.NotNil(t, pair)
			} else {
				require.Error(t, err)
			}
		})
	}
	pair, err := Decode([]byte(`{"files":{}}`))
	require.NoError(t, err)
	require.Nil(t, pair)
}

// Full registry round trip checks commit ordering, immutable refs and that
// resolving a template never fetches its rootfs or snapshot layer blobs.
func TestPublishResolveMetadataOnly(t *testing.T) {
	var blockReads atomic.Int32
	var published []string
	handler := registrytest.New()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && strings.Contains(r.URL.Path, "/blobs/") && r.URL.Path != "" {
			// Layer digest is distinct from all JSON config blobs.
			if strings.HasSuffix(r.URL.Path, digest.FromString("layer").String()) {
				blockReads.Add(1)
			}
		}
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
			published = append(published, r.URL.Path)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "manifest"), 0750))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "blobs/sha256"), 0750))
	config := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, []byte(`{}`))
	layer := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, []byte("layer"))
	for _, blob := range []struct {
		desc oci.Descriptor
		data []byte
	}{{config, []byte(`{}`)}, {layer, []byte("layer")}} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", blob.desc.Digest.Encoded()), blob.data, 0640))
	}
	manifest := oci.Manifest{Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: oci.MediaTypeImageManifest, Config: config, Layers: []oci.Descriptor{layer}}
	raw, err := json.Marshal(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/pair.json"), raw, 0640))
	index := map[string]any{"images": []map[string]string{{"name": "template:x_rootfs", "manifest_file": "pair.json", "manifest_digest": digest.FromBytes(raw).String()}, {"name": "template:x_snapfiles", "manifest_file": "pair.json", "manifest_digest": digest.FromBytes(raw).String()}}}
	raw, err = json.Marshal(index)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/index.json"), raw, 0640))
	dest := strings.TrimPrefix(server.URL, "https://") + "/ns/template:build"
	ref, sum, err := Push(context.Background(), dir, dest, []byte(`{"machine":{"vcpu":"1","memory":"512Mi"}}`), nil)
	require.NoError(t, err)
	require.Contains(t, ref, "@sha256:"+sum)
	require.Equal(t, []string{"/v2/ns/template/manifests/build_rootfs", "/v2/ns/template/manifests/build_snapfiles"}, published, "only two data images, with snapfiles last")
	repo, _, err := Repository(ref, nil)
	require.NoError(t, err)
	desc, err := repo.Resolve(context.Background(), "build_snapfiles")
	require.NoError(t, err)
	require.Equal(t, "sha256:"+sum, desc.Digest.String())
	snapRaw, err := fetchSmall(context.Background(), repo, desc)
	require.NoError(t, err)
	var snapManifest oci.Manifest
	require.NoError(t, json.Unmarshal(snapRaw, &snapManifest))
	require.Equal(t, "build", snapManifest.Annotations[AnnotationTemplateID])
	require.Len(t, snapManifest.Layers, 1)
	require.Equal(t, oci.MediaTypeImageConfig, snapManifest.Config.MediaType)
	for _, logical := range []string{dest, strings.TrimSuffix(dest, "build") + "build_snapfiles"} {
		_, err = resolveTestPair(t, context.Background(), logical, nil)
		require.NoError(t, err, "resolve paired tags without a third image")
	}
	cached, err := PushForCache(context.Background(), dir, dest, []byte(`{"machine":{"vcpu":"1","memory":"512Mi"}}`), nil)
	require.NoError(t, err)
	require.Equal(t, ref, cached.Reference)
	resolved, err := resolveTestPair(t, context.Background(), ref, nil)
	require.NoError(t, err)
	require.JSONEq(t, string(resolved), string(cached.Metadata))
	require.NotEmpty(t, cached.Manifests)
	for reference, raw := range cached.Manifests {
		require.True(t, strings.HasSuffix(reference, "@"+digest.FromBytes(raw).String()))
	}
	// The same immutable publication can be retried, but not overwritten.
	repeated, _, err := Push(context.Background(), dir, dest, []byte(`{"machine":{"vcpu":"1","memory":"512Mi"}}`), nil)
	require.NoError(t, err)
	require.Equal(t, ref, repeated)
	_, _, err = Push(context.Background(), dir, dest, []byte(`{"platform":{"checkpoint":{"sandboxUID":"new-owner","namespace":"tenant"}}}`), nil)
	require.ErrorContains(t, err, "refusing to overwrite")

	// A separate build can publish changed content into the same repository
	// under its own UUID without altering the original immutable pair.
	nextDestination := strings.TrimSuffix(dest, ":build") + ":8a4fa491-2ea1-4c5f-9f26-682ed926dc22"
	nextRef, _, err := Push(context.Background(), dir, nextDestination, []byte(`{"machine":{"vcpu":"2"}}`), nil)
	require.NoError(t, err)
	require.NotEqual(t, ref, nextRef)
	oldMetadata, err := resolveTestPair(t, context.Background(), ref, nil)
	require.NoError(t, err)
	require.NotContains(t, string(oldMetadata), `"machine"`)
	newMetadata, err := resolveTestPair(t, context.Background(), nextRef, nil)
	require.NoError(t, err)
	require.NotContains(t, string(newMetadata), `"machine"`)

	payload, err := resolveTestPair(t, context.Background(), ref, nil)
	require.NoError(t, err)
	pair, err := Decode(payload)
	require.NoError(t, err)
	require.Contains(t, pair.Rootfs, "@sha256:")
	require.Zero(t, blockReads.Load(), "metadata resolution must not download data layers")
	// An incremental export carries its parent descriptor without a local
	// layer file. Copy it into another repository before publishing the pair.
	sources, err := json.Marshal(map[string]string{layer.Digest.String(): strings.Split(dest, ":build")[0]})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), sources, 0600))
	require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", layer.Digest.Encoded())))
	checkpoint := strings.TrimPrefix(server.URL, "https://") + "/snapshots/checkpoint:delta"
	checkpointRef, _, err := Push(context.Background(), dir, checkpoint, []byte(`{"machine":{"vcpu":"1"}}`), nil)
	require.NoError(t, err)
	_, err = resolveTestPair(t, context.Background(), checkpointRef, nil)
	require.NoError(t, err)
	copied, _, err := Repository(checkpointRef, nil)
	require.NoError(t, err)
	present, err := copied.Blobs().Exists(context.Background(), layer)
	require.NoError(t, err)
	require.True(t, present)
	// A parent blob missing in both repositories cannot be inherited.
	missing := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, []byte("missing parent"))
	_, err = inheritBlob(context.Background(), copied, missing, strings.TrimPrefix(server.URL, "https://")+"/absent/base", "rootfs", nil, "", nil)
	require.Error(t, err)
	// A corrupted local blob must not publish a new template commit point.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", layer.Digest.Encoded()), []byte("broken"), 0640))
	_, _, err = Push(context.Background(), dir, strings.TrimSuffix(dest, "build")+"broken", []byte(`{}`), nil)
	require.Error(t, err)
	repo, parsed, err := Repository(strings.TrimSuffix(dest, "build")+"broken", nil)
	require.NoError(t, err)
	_, err = repo.Resolve(context.Background(), parsed.Reference+"_snapfiles")
	require.Error(t, err)
}

// Resolving both images must share the repository's bearer token without
// downloading any config or layer blobs.
func TestResolveSharesRepositoryAuthAndValidatesPair(t *testing.T) {
	for _, mode := range []string{"valid", "missing-rootfs", "missing-snapfiles", "legacy-metadata"} {
		t.Run(mode, func(t *testing.T) {
			var tokens, blobReads atomic.Int32
			documents := map[string][]byte{}
			heads := map[string]int{}
			var server *httptest.Server
			server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/token" {
					tokens.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"token":"test-token","expires_in":300}`))
					return
				}
				if r.Header.Get("Authorization") != "Bearer test-token" {
					w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="registry",scope="repository:team/template:pull"`, server.URL))
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if strings.Contains(r.URL.Path, "/blobs/") {
					blobReads.Add(1)
				}
				raw, ok := documents[r.URL.Path]
				if !ok {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
				w.Header().Set("Content-Length", fmt.Sprint(len(raw)))
				w.Header().Set("Docker-Content-Digest", digest.FromBytes(raw).String())
				if r.Method == http.MethodHead {
					heads[r.URL.Path]++
					return
				}
				_, _ = w.Write(raw)
			}))
			defer server.Close()
			old := retry.DefaultClient
			retry.DefaultClient = server.Client()
			defer func() { retry.DefaultClient = old }()
			repo := strings.TrimPrefix(server.URL, "https://") + "/team/template"
			config := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, []byte(`{}`))
			if mode == "legacy-metadata" {
				config.MediaType = "application/vnd.fast-sandbox.template.v1+json"
			}
			root, err := json.Marshal(oci.Manifest{Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: oci.MediaTypeImageManifest, Config: config})
			require.NoError(t, err)
			snap, err := json.Marshal(oci.Manifest{Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: oci.MediaTypeImageManifest, Config: config, Annotations: map[string]string{AnnotationTemplateID: "build"}})
			require.NoError(t, err)
			rootPath := "/v2/team/template/manifests/build_rootfs"
			snapSum := digest.FromBytes(snap).String()
			snapPath := "/v2/team/template/manifests/" + snapSum
			if mode != "missing-rootfs" {
				documents[rootPath] = root
			}
			if mode != "missing-snapfiles" {
				documents[snapPath] = snap
			}
			got, err := resolveTestPair(t, context.Background(), repo+"@"+snapSum, nil)
			switch mode {
			case "valid":
				require.NoError(t, err)
				pair, err := Decode(got)
				require.NoError(t, err)
				require.Equal(t, &Pair{Rootfs: repo + "@" + digest.FromBytes(root).String(), Snapfiles: repo + "@" + snapSum}, pair)
				require.EqualValues(t, 1, tokens.Load(), "both manifest reads must share one token cache")
				require.Equal(t, 1, heads[rootPath])
				require.Equal(t, 1, heads[snapPath])
			case "legacy-metadata":
				require.ErrorContains(t, err, "unexpected template config media type")
				require.Zero(t, heads[rootPath], "reject the old metadata image before resolving the pair")
			default:
				require.Error(t, err)
			}
			require.Zero(t, blobReads.Load(), "resolution must not fetch config or layer blobs")
		})
	}
}

func TestValidatePublishRepository(t *testing.T) {
	for _, reference := range []string{"oci://registry.example.com/team/templates", "oci://localhost:5000/templates", "oci://[::1]:5000/team/templates"} {
		require.NoError(t, ValidatePublishRepository(reference))
	}
	for _, reference := range []string{"registry.example.com/templates", "oci://registry.example.com/templates:tag", "oci://registry.example.com/templates@sha256:" + strings.Repeat("a", 64), "oci://registry.example.com/templates:", "oci://registry.example.com/templates@", "oci://registry.example.com/", "oci://registry.example.com", "oci://user:password@registry.example.com/templates", "oci://registry.example.com/UPPER"} {
		require.Error(t, ValidatePublishRepository(reference), reference)
	}
}

func resolveTestPair(t *testing.T, ctx context.Context, reference string, credentials CredentialFunc) ([]byte, error) {
	t.Helper()
	repo, ref, err := Repository(reference, credentials)
	if err != nil {
		return nil, err
	}
	return ResolveFrom(ctx, ref, repo)
}

func TestPushForCacheRecordsOCIArtifactPushSpans(t *testing.T) {
	spans := observabilitytest.Install(t)
	server := httptest.NewTLSServer(registrytest.New())
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	destination := strings.TrimPrefix(server.URL, "https://") + "/ns/pair:trace-push"
	ctx, caller := observability.Start(t.Context(), "fastlet.firecracker.snapshot.oci_push")
	_, err := PushForCache(ctx, localPairFixture(t), destination, []byte("{}"), nil)
	caller.End()
	require.NoError(t, err)

	traceID := caller.SpanContext().TraceID()
	for _, removed := range []string{"ocitemplate.push", "ocitemplate.push.image", "ocitemplate.push.blob", "ocitemplate.push.manifest"} {
		require.Empty(t, spans.Named(removed), "%s wrapper should stay flattened onto oci_push", removed)
	}
	pushSpans := spans.Named("fastlet.firecracker.snapshot.oci_push")
	require.Len(t, pushSpans, 1)
	require.Equal(t, traceID, pushSpans[0].SpanContext().TraceID())
	require.Contains(t, pushSpans[0].Attributes(), attribute.Int("fast_sandbox.oci_image_count", 2))
	uploadedAttr := int64(0)
	for _, attr := range pushSpans[0].Attributes() {
		if attr.Key == "fast_sandbox.uploaded_blobs_count" {
			uploadedAttr = attr.Value.AsInt64()
		}
	}
	require.Positive(t, uploadedAttr)

	// Re-pushing the same blobs records reused counts and 0 uploaded blobs/bytes on oci_push.
	repushCtx, repushCaller := observability.Start(t.Context(), "fastlet.firecracker.snapshot.oci_push")
	_, err = PushForCache(repushCtx, localPairFixture(t), destination, []byte("{}"), nil)
	repushCaller.End()
	require.NoError(t, err)
	repushTraceID := repushCaller.SpanContext().TraceID()
	foundRepush := false
	for _, span := range spans.Named("fastlet.firecracker.snapshot.oci_push") {
		if span.SpanContext().TraceID() == repushTraceID {
			foundRepush = true
			require.Contains(t, span.Attributes(), attribute.Int("fast_sandbox.uploaded_blobs_count", 0))
			require.Contains(t, span.Attributes(), attribute.Int64("fast_sandbox.uploaded_bytes", 0))
		}
	}
	require.True(t, foundRepush)
}

func localRootfsOnlyFixture(t *testing.T) (string, []byte) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "manifest"), 0750))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "blobs/sha256"), 0750))
	state := []byte("{\"opaque\":true}\n")
	statePath := filepath.Join(dir, "policy.json")
	require.NoError(t, os.WriteFile(statePath, state, 0600))
	vm := []byte(`{
		"schemaVersion":1,"runtime":"firecracker",
		"machine":{"vcpuCount":1,"memoryMiB":256,"rootfsSizeMiB":1024,"rootfsDrivePath":"rootfs.img"},
		"kernel":{"version":"6.1.177","cmdline":"root=/dev/vda rw"},
		"compatibility":{"cpuArch":"x86_64","firecrackerVersion":"1.17.0"},
		"platform":{"snapshotMode":"rootfsOnly","stateFiles":{"policy.json":{"sha256":"` + digest.FromBytes(state).Encoded() + `","sizeBytes":16}}}
	}`)
	encoded, err := EncodeRootfsConfig([]byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`), vm, map[string]string{"policy.json": statePath})
	require.NoError(t, err)
	config := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, encoded)
	layer := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, []byte("rootfs-layer"))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", config.Digest.Encoded()), encoded, 0640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blobs/sha256", layer.Digest.Encoded()), []byte("rootfs-layer"), 0640))
	manifest, err := json.Marshal(oci.Manifest{
		Versioned:   specs.Versioned{SchemaVersion: 2},
		MediaType:   oci.MediaTypeImageManifest,
		Config:      config,
		Layers:      []oci.Descriptor{layer},
		Annotations: map[string]string{AnnotationRootfsMetadata: RootfsMetadataVersion},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/root.json"), manifest, 0640))
	index, err := json.Marshal(map[string]any{"images": []localImage{{Name: "snapshot:x_rootfs", File: "root.json", Digest: digest.FromBytes(manifest).String()}}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest/index.json"), index, 0640))
	return dir, vm
}

func TestPrepareAndPushPreparedMatchesPushForCacheByteForByte(t *testing.T) {
	ctx := t.Context()
	var requests atomic.Int32
	handler := registrytest.New()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")

	t.Run("full-pair", func(t *testing.T) {
		dir := localPairFixture(t)
		meta := []byte(`{"platform":{"checkpoint":{"sandboxUID":"sb-1","namespace":"tenant-a"}}}`)
		dest := host + "/ns/pair:cp-1"

		requests.Store(0)
		prepared, err := PreparePublish(ctx, dir, dest, meta, nil, "")
		require.NoError(t, err)
		require.Zero(t, requests.Load(), "same-repo PreparePublish must not hit the registry")
		require.True(t, prepared.LocalConsumable)
		require.NotEmpty(t, prepared.ArtifactDigest)
		require.True(t, strings.HasSuffix(prepared.Published.Reference, "@sha256:"+prepared.ArtifactDigest))

		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))

		// Verify remote manifests match prepared bytes identically.
		repo, _, err := Repository(prepared.Published.Reference, nil)
		require.NoError(t, err)
		for refStr, wantBytes := range prepared.Published.Manifests {
			_, dgst, ok := strings.Cut(refStr, "@")
			require.True(t, ok)
			desc, err := repo.Resolve(ctx, dgst)
			require.NoError(t, err)
			gotBytes, err := fetchSmall(ctx, repo, desc)
			require.NoError(t, err)
			require.Equal(t, []byte(wantBytes), gotBytes, "pushed manifest must be byte-identical to prepared manifest")
		}

		// Compare against PushForCache on the exact same inputs.
		fromPushForCache, err := PushForCache(ctx, dir, dest, meta, nil)
		require.NoError(t, err)
		require.Equal(t, fromPushForCache.Reference, prepared.Published.Reference)
		require.Equal(t, fromPushForCache.Metadata, prepared.Published.Metadata)
		require.Equal(t, fromPushForCache.Manifests, prepared.Published.Manifests)
	})

	t.Run("rootfs-only", func(t *testing.T) {
		dir, vm := localRootfsOnlyFixture(t)
		dest := host + "/ns/rootfs:snap-1"

		requests.Store(0)
		prepared, err := PreparePublish(ctx, dir, dest, vm, nil, "")
		require.NoError(t, err)
		require.Zero(t, requests.Load(), "same-repo RootfsOnly PreparePublish must not hit the registry")
		require.True(t, prepared.LocalConsumable)
		require.True(t, strings.HasSuffix(prepared.Published.Reference, "@sha256:"+prepared.ArtifactDigest))
		require.Len(t, prepared.Published.Manifests, 1)

		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))

		fromPushForCache, err := PushForCache(ctx, dir, dest, vm, nil)
		require.NoError(t, err)
		require.Equal(t, fromPushForCache.Reference, prepared.Published.Reference)
		require.Equal(t, fromPushForCache.Metadata, prepared.Published.Metadata)
		require.Equal(t, fromPushForCache.Manifests, prepared.Published.Manifests)
	})
}

func TestPreparePublishCrossRepoAndCrossRegistryLocalConsumable(t *testing.T) {
	ctx := t.Context()
	layerData := []byte("snapshot data")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)

	setupCrossRepoFixture := func(t *testing.T, sourceRepo string) string {
		t.Helper()
		dir := localPairFixture(t)
		require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", layerDesc.Digest.Encoded())))
		raw, err := json.Marshal(map[string]string{layerDesc.Digest.String(): sourceRepo})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), raw, 0600))
		return dir
	}

	t.Run("same-registry-cross-repo-mount-succeeds", func(t *testing.T) {
		srcHandler, dstHandler := registrytest.New(), registrytest.New()
		var mountCalls atomic.Int32
		var server *httptest.Server
		server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/dst/snap/blobs/uploads/") &&
				r.URL.Query().Get("mount") == layerDesc.Digest.String() && r.URL.Query().Get("from") == "src/base" {
				mountCalls.Add(1)
				dstRepo, _, repoErr := Repository(strings.TrimPrefix(server.URL, "https://")+"/dst/snap:mount", nil)
				if repoErr != nil {
					http.Error(w, repoErr.Error(), http.StatusInternalServerError)
					return
				}
				if pushErr := dstRepo.Blobs().Push(r.Context(), layerDesc, bytes.NewReader(layerData)); pushErr != nil {
					http.Error(w, pushErr.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Docker-Content-Digest", layerDesc.Digest.String())
				w.WriteHeader(http.StatusCreated)
				return
			}
			if strings.HasPrefix(r.URL.Path, "/v2/src/base/") {
				srcHandler.ServeHTTP(w, r)
				return
			}
			dstHandler.ServeHTTP(w, r)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		srcRepo, _, err := Repository(host+"/src/base:v1", nil)
		require.NoError(t, err)
		require.NoError(t, srcRepo.Blobs().Push(ctx, layerDesc, bytes.NewReader(layerData)))

		dir := setupCrossRepoFixture(t, host+"/src/base")
		prepared, err := PreparePublish(ctx, dir, host+"/dst/snap:s1", []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.EqualValues(t, 1, mountCalls.Load(), "PreparePublish must execute metadata-only cross-repo Mount when destination lacks the blob")
		require.True(t, prepared.LocalConsumable, "successful metadata-only mount makes cross-repo artifact locally consumable")
		require.Empty(t, prepared.Published.RequiredLocalBlobs)

		dstRepo, _, err := Repository(prepared.Published.Reference, nil)
		require.NoError(t, err)
		exists, err := dstRepo.Blobs().Exists(ctx, layerDesc)
		require.NoError(t, err)
		require.True(t, exists, "parent layer must already be mounted in destination repository")

		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))
	})

	t.Run("same-registry-cross-repo-mount-202-refuses-stream", func(t *testing.T) {
		srcHandler, dstHandler := registrytest.New(), registrytest.New()
		var sourceReads, mountCalls atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Query().Get("mount") != "" && r.URL.Query().Get("from") != "" {
				mountCalls.Add(1)
				// Simulate a registry that declines cross-repo mount with 202 Accepted
				// (opening a normal upload session) to exercise refuseMountStream.
				reqCopy := r.Clone(r.Context())
				reqCopy.URL.RawQuery = ""
				dstHandler.ServeHTTP(w, reqCopy)
				return
			}
			if strings.HasPrefix(r.URL.Path, "/v2/src/base/") {
				if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
					sourceReads.Add(1)
				}
				srcHandler.ServeHTTP(w, r)
				return
			}
			dstHandler.ServeHTTP(w, r)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		srcRepo, _, err := Repository(host+"/src/base:v1", nil)
		require.NoError(t, err)
		require.NoError(t, srcRepo.Blobs().Push(ctx, layerDesc, bytes.NewReader(layerData)))

		dir := setupCrossRepoFixture(t, host+"/src/base")
		prepared, err := PreparePublish(ctx, dir, host+"/dst/snap:s202", []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.EqualValues(t, 1, mountCalls.Load())
		require.False(t, prepared.LocalConsumable, "202 mount fallback without local blob cache must degrade LocalConsumable=false")
		require.Zero(t, sourceReads.Load(), "refuseMountStream must prevent PreparePublish from streaming the source blob")

		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))
		require.Positive(t, sourceReads.Load(), "PushPrepared streams the parent blob after 202 mount fallback")
	})

	t.Run("same-registry-cross-repo-mount-rejected-degrades", func(t *testing.T) {
		srcHandler, dstHandler := registrytest.New(), registrytest.New()
		var sourceReads atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("from") != "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if strings.HasPrefix(r.URL.Path, "/v2/src/base/") {
				if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
					sourceReads.Add(1)
				}
				srcHandler.ServeHTTP(w, r)
				return
			}
			dstHandler.ServeHTTP(w, r)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		srcRepo, _, err := Repository(host+"/src/base:v1", nil)
		require.NoError(t, err)
		require.NoError(t, srcRepo.Blobs().Push(ctx, layerDesc, bytes.NewReader(layerData)))

		dir := setupCrossRepoFixture(t, host+"/src/base")
		prepared, err := PreparePublish(ctx, dir, host+"/dst/snap:s2", []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.False(t, prepared.LocalConsumable, "mount rejection without local blob cache must degrade LocalConsumable=false")
		require.Zero(t, sourceReads.Load(), "PreparePublish must never stream parent blobs")

		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))
		require.Positive(t, sourceReads.Load(), "PushPrepared streams the parent blob")
	})

	t.Run("cross-registry-depends-on-local-blob-cache", func(t *testing.T) {
		srcServer := httptest.NewServer(registrytest.New())
		defer srcServer.Close()
		dstServer := httptest.NewServer(registrytest.New())
		defer dstServer.Close()

		srcHost := strings.TrimPrefix(srcServer.URL, "http://")
		dstHost := strings.TrimPrefix(dstServer.URL, "http://")
		srcRepo, _, err := Repository(srcHost+"/src/base:v1", nil, WithPlainHTTP(true))
		require.NoError(t, err)
		require.NoError(t, srcRepo.Blobs().Push(ctx, layerDesc, bytes.NewReader(layerData)))

		dir := setupCrossRepoFixture(t, srcHost+"/src/base")
		preparedNoCache, err := PreparePublish(ctx, dir, dstHost+"/dst/snap:s3", []byte(`{}`), nil, "", WithPlainHTTP(true))
		require.NoError(t, err)
		require.False(t, preparedNoCache.LocalConsumable, "cross-registry without local parent blob must set LocalConsumable=false")

		localCache := t.TempDir()
		blobFile := filepath.Join(localCache, "sha256", layerDesc.Digest.Encoded())
		require.NoError(t, os.MkdirAll(filepath.Dir(blobFile), 0700))
		require.NoError(t, os.WriteFile(blobFile, layerData, 0600))
		preparedWithCache, err := PreparePublish(ctx, dir, dstHost+"/dst/snap:s3", []byte(`{}`), nil, localCache, WithPlainHTTP(true))
		require.NoError(t, err)
		require.True(t, preparedWithCache.LocalConsumable, "cross-registry with verified local parent blob is locally consumable")
		require.Equal(t, []string{layerDesc.Digest.String()}, preparedWithCache.Published.RequiredLocalBlobs,
			"inherited blobs served only from local cache must be tracked for fail-closed pinning")
	})

	t.Run("conflicting-duplicate-descriptor-size-rejected", func(t *testing.T) {
		dir := localPairFixture(t)
		snapPath := filepath.Join(dir, "manifest/snapfiles.json")
		raw, err := os.ReadFile(snapPath)
		require.NoError(t, err)
		var snap oci.Manifest
		require.NoError(t, json.Unmarshal(raw, &snap))
		snap.Layers[0].Size++
		updated, err := json.Marshal(snap)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(snapPath, updated, 0640))

		indexPath := filepath.Join(dir, "manifest/index.json")
		indexRaw, err := os.ReadFile(indexPath)
		require.NoError(t, err)
		var index struct {
			Images []localImage `json:"images"`
		}
		require.NoError(t, json.Unmarshal(indexRaw, &index))
		for i := range index.Images {
			if strings.HasSuffix(index.Images[i].Name, "_snapfiles") {
				index.Images[i].Digest = digest.FromBytes(updated).String()
			}
		}
		updatedIndex, err := json.Marshal(index)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(indexPath, updatedIndex, 0640))

		_, err = PreparePublish(ctx, dir, "registry.example/ns/pair:bad-size", []byte(`{}`), nil, "")
		require.ErrorContains(t, err, "conflicting blob size")
	})

	t.Run("inherited-config-not-added-to-required-local-blobs", func(t *testing.T) {
		server := httptest.NewTLSServer(registrytest.New())
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		host := strings.TrimPrefix(server.URL, "https://")
		cfgBytes := []byte(`{"architecture":"amd64","os":"linux"}`)
		cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, cfgBytes)

		dir := localPairFixture(t)
		require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", cfgDesc.Digest.Encoded())))
		rawSources, err := json.Marshal(map[string]string{cfgDesc.Digest.String(): host + "/ns/src"})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), rawSources, 0600))

		localCache := t.TempDir()
		cachedCfg := filepath.Join(localCache, "sha256", cfgDesc.Digest.Encoded())
		require.NoError(t, os.MkdirAll(filepath.Dir(cachedCfg), 0700))
		require.NoError(t, os.WriteFile(cachedCfg, cfgBytes, 0600))

		prepared, err := PreparePublish(ctx, dir, host+"/ns/dst:cfg", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.False(t, prepared.LocalConsumable, "missing config cannot rely on localBlobCacheDir")
		require.Empty(t, prepared.Published.RequiredLocalBlobs)
	})
}

func TestPushForCacheSkipsPrepareMountProbes(t *testing.T) {
	ctx := t.Context()
	srcHandler, dstHandler := registrytest.New(), registrytest.New()
	var mountPosts atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Get("from") != "" {
			mountPosts.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v2/src/base/") {
			srcHandler.ServeHTTP(w, r)
			return
		}
		dstHandler.ServeHTTP(w, r)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	layerData := []byte("snapshot data")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)
	srcRepo, _, err := Repository(host+"/src/base:v1", nil)
	require.NoError(t, err)
	require.NoError(t, srcRepo.Blobs().Push(ctx, layerDesc, bytes.NewReader(layerData)))

	dir := localPairFixture(t)
	require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", layerDesc.Digest.Encoded())))
	rawSources, err := json.Marshal(map[string]string{layerDesc.Digest.String(): host + "/src/base"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), rawSources, 0600))

	_, err = PushForCache(ctx, dir, host+"/dst/snap:legacy", []byte(`{}`), nil)
	require.NoError(t, err)
	// The pair has 2 manifests referencing the same inherited layer; after the
	// first image uploads it, the second hits Exists==true. Without prepare-stage
	// probing, only 1 cross-repo mount attempt occurs.
	require.EqualValues(t, 1, mountPosts.Load(), "PushForCache must not duplicate mount probes in prepare")
}

func TestPushLocalBlobRepairsMissingParentFromLocalCache(t *testing.T) {
	ctx := t.Context()
	server := httptest.NewTLSServer(registrytest.New())
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	host := strings.TrimPrefix(server.URL, "https://")
	layerData := []byte("snapshot data")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)

	// Simulate Sandbox B snapshotting after Snapshot A's upload failed: layer D_A is
	// absent from both staging and the remote registry, but present in localBlobCacheDir.
	dir := localPairFixture(t)
	require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", layerDesc.Digest.Encoded())))
	rawSources, err := json.Marshal(map[string]string{layerDesc.Digest.String(): host + "/ns/chain"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), rawSources, 0600))

	localCache := t.TempDir()
	cachedPath := filepath.Join(localCache, "sha256", layerDesc.Digest.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(cachedPath), 0700))

	// When the same-repo parent layer is absent from both the registry and the
	// local blob cache, PreparePublish must fail closed (LocalConsumable=false).
	preparedAbsent, err := PreparePublish(ctx, dir, host+"/ns/chain:snap-absent", []byte(`{}`), nil, localCache)
	require.NoError(t, err)
	require.False(t, preparedAbsent.LocalConsumable, "missing same-repo parent absent from local cache must not be locally consumable")
	require.Empty(t, preparedAbsent.Published.RequiredLocalBlobs)

	// A corrupted local cache file must never be uploaded or marked consumable.
	require.NoError(t, os.WriteFile(cachedPath, []byte("corrupted!!!!"), 0600))
	preparedCorrupt, err := PreparePublish(ctx, dir, host+"/ns/chain:snap-corrupt", []byte(`{}`), nil, localCache)
	require.NoError(t, err)
	require.False(t, preparedCorrupt.LocalConsumable)
	require.Empty(t, preparedCorrupt.Published.RequiredLocalBlobs)
	require.Error(t, PushPrepared(ctx, preparedCorrupt, dir, nil))

	// Restore valid bytes in localBlobCacheDir and verify chain repair push succeeds,
	// with the cache-only parent recorded in RequiredLocalBlobs for fail-closed pinning.
	require.NoError(t, os.WriteFile(cachedPath, layerData, 0600))
	prepared, err := PreparePublish(ctx, dir, host+"/ns/chain:snap-b", []byte(`{}`), nil, localCache)
	require.NoError(t, err)
	require.True(t, prepared.LocalConsumable)
	require.Equal(t, []string{layerDesc.Digest.String()}, prepared.Published.RequiredLocalBlobs)
	require.NoError(t, PushPrepared(ctx, prepared, dir, nil))

	repo, _, err := Repository(prepared.Published.Reference, nil)
	require.NoError(t, err)
	exists, err := repo.Blobs().Exists(ctx, layerDesc)
	require.NoError(t, err)
	require.True(t, exists, "missing parent layer must be backfilled from local blob cache")
	resolved, err := resolveTestPair(t, ctx, prepared.Published.Reference, nil)
	require.NoError(t, err)
	require.JSONEq(t, string(prepared.Published.Metadata), string(resolved))
}

func TestPushPreparedRetryIdempotency(t *testing.T) {
	ctx := t.Context()
	handler := registrytest.New()
	var failFirst atomic.Int32
	failFirst.Store(1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") && failFirst.Add(-1) >= 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()

	dir := localPairFixture(t)
	dest := strings.TrimPrefix(server.URL, "https://") + "/ns/retry:cp-1"
	prepared, err := PreparePublish(ctx, dir, dest, []byte(`{}`), nil, "")
	require.NoError(t, err)

	require.Error(t, PushPrepared(ctx, prepared, dir, nil), "first upload fails on transient 503")
	require.NoError(t, PushPrepared(ctx, prepared, dir, nil), "second upload succeeds with identical prepared manifests")

	repo, _, err := Repository(prepared.Published.Reference, nil)
	require.NoError(t, err)
	desc, err := repo.Resolve(ctx, "cp-1_snapfiles")
	require.NoError(t, err)
	require.Equal(t, "sha256:"+prepared.ArtifactDigest, desc.Digest.String())
}

func TestPreparePublishVerifiedStagingSkipsStagingRehashButVerifiesLocalCache(t *testing.T) {
	ctx := t.Context()
	server := httptest.NewTLSServer(registrytest.New())
	defer server.Close()
	old := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = old }()
	host := strings.TrimPrefix(server.URL, "https://")

	t.Run("skips-staging-sha256-but-enforces-size-type-and-push-check", func(t *testing.T) {
		dir := localPairFixture(t)
		layerData := []byte("snapshot data")
		layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)
		layerPath := filepath.Join(dir, "blobs/sha256", layerDesc.Digest.Encoded())

		require.NoError(t, os.WriteFile(layerPath, []byte("SNAPSHOT DATA"), 0o640))
		_, err := PreparePublish(ctx, dir, host+"/ns/pair:full-check", []byte(`{}`), nil, "")
		require.ErrorContains(t, err, "blob digest/size mismatch")

		prepared, err := PreparePublishVerifiedStaging(ctx, dir, host+"/ns/pair:fast-check", []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.True(t, prepared.LocalConsumable)
		require.ErrorContains(t, PushPrepared(ctx, prepared, dir, nil), "blob digest/size mismatch",
			"PushPrepared must still verify staging blob digests before uploading")

		require.NoError(t, os.WriteFile(layerPath, []byte("short"), 0o640))
		_, err = PreparePublishVerifiedStaging(ctx, dir, host+"/ns/pair:bad-size", []byte(`{}`), nil, "")
		require.ErrorContains(t, err, "blob digest/size mismatch")

		target := filepath.Join(t.TempDir(), "real")
		require.NoError(t, os.WriteFile(target, layerData, 0o640))
		require.NoError(t, os.Remove(layerPath))
		require.NoError(t, os.Symlink(target, layerPath))
		_, err = PreparePublishVerifiedStaging(ctx, dir, host+"/ns/pair:symlink", []byte(`{}`), nil, "")
		require.ErrorContains(t, err, "blob digest/size mismatch")
	})

	t.Run("inherited-local-cache-verifies-unattested-sha256-and-excludes-config", func(t *testing.T) {
		defaultConfirmedRemoteBlobCache.Reset()
		defaultVerifiedLocalBlobCache.Reset()
		dir := localPairFixture(t)
		layerData := []byte("snapshot data")
		layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerData)
		require.NoError(t, os.Remove(filepath.Join(dir, "blobs/sha256", layerDesc.Digest.Encoded())))
		rawSources, err := json.Marshal(map[string]string{layerDesc.Digest.String(): host + "/ns/parent"})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, RemoteSourcesName), rawSources, 0o600))

		localCache := t.TempDir()
		cachedPath := filepath.Join(localCache, "sha256", layerDesc.Digest.Encoded())
		require.NoError(t, os.MkdirAll(filepath.Dir(cachedPath), 0o700))
		require.NoError(t, os.WriteFile(cachedPath, []byte("CORRUPTED!!!!"), 0o600))

		// Both PreparePublish and PreparePublishVerifiedStaging must reject an
		// unattested same-sized corrupted file in localBlobCacheDir via SHA-256.
		preparedFull, err := PreparePublish(ctx, dir, host+"/ns/parent:child-full", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.False(t, preparedFull.LocalConsumable, "PreparePublish must fail SHA-256 verification on corrupted local cache entry")

		preparedFast, err := PreparePublishVerifiedStaging(ctx, dir, host+"/ns/parent:child-fast", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.False(t, preparedFast.LocalConsumable, "PreparePublishVerifiedStaging must fail SHA-256 verification on unattested corrupted local cache entry")
		require.Error(t, PushPrepared(ctx, preparedFast, dir, nil), "PushPrepared must refuse to upload corrupted local cache entry")

		// Wrong size in localBlobCacheDir is rejected.
		require.NoError(t, os.WriteFile(cachedPath, []byte("short"), 0o600))
		preparedBadSize, err := PreparePublishVerifiedStaging(ctx, dir, host+"/ns/parent:child-size", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.False(t, preparedBadSize.LocalConsumable)

		// Non-layer config blobs must never be satisfied from localBlobCacheDir.
		// Use a fresh empty registry so earlier subtests' config blob uploads are absent.
		cfgServer := httptest.NewTLSServer(registrytest.New())
		defer cfgServer.Close()
		prevClient := retry.DefaultClient
		retry.DefaultClient = cfgServer.Client()
		defer func() { retry.DefaultClient = prevClient }()
		cfgHost := strings.TrimPrefix(cfgServer.URL, "https://")

		cfgData := []byte(`{"architecture":"amd64","os":"linux"}`)
		cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, cfgData)
		cfgDir := localPairFixture(t)
		require.NoError(t, os.Remove(filepath.Join(cfgDir, "blobs/sha256", cfgDesc.Digest.Encoded())))
		rawCfgSources, err := json.Marshal(map[string]string{cfgDesc.Digest.String(): cfgHost + "/ns/parent-cfg"})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(cfgDir, RemoteSourcesName), rawCfgSources, 0o600))
		cachedCfgPath := filepath.Join(localCache, "sha256", cfgDesc.Digest.Encoded())
		require.NoError(t, os.WriteFile(cachedCfgPath, cfgData, 0o600))

		preparedCfg, err := PreparePublishVerifiedStaging(ctx, cfgDir, cfgHost+"/ns/parent-cfg:child-cfg", []byte(`{}`), nil, localCache)
		require.NoError(t, err)
		require.False(t, preparedCfg.LocalConsumable, "non-layer config blobs must remain excluded from localBlobCacheDir")
	})
}

func TestProvisionalCheckpointRefAndRemoteProbe(t *testing.T) {
	t.Run("parse-provisional-ref", func(t *testing.T) {
		ref := ProvisionalCheckpointRef("pod-1", "r.example:5000/ns/ckpt:snap-1")
		require.Equal(t, "oci-provisional://pod-1/r.example:5000/ns/ckpt:snap-1", ref)
		require.True(t, IsProvisionalCheckpointRef(ref))

		podUID, destination, snapID, ok := ParseProvisionalCheckpointRef(ref)
		require.True(t, ok)
		require.Equal(t, "pod-1", podUID)
		require.Equal(t, "r.example:5000/ns/ckpt:snap-1", destination)
		require.Equal(t, "snap-1", snapID)

		localRef := ProvisionalCheckpointRef("", Prefix+"r.example/ns/ckpt:snap-2")
		podUID, destination, snapID, ok = ParseProvisionalCheckpointRef(localRef)
		require.True(t, ok)
		require.Equal(t, "local", podUID)
		require.Equal(t, "r.example/ns/ckpt:snap-2", destination)
		require.Equal(t, "snap-2", snapID)

		for _, bad := range []string{
			"",
			"oci://r.example/ns/ckpt:snap-1",
			"oci-provisional://pod-1/snap-only",
			"oci-provisional://pod-1/r.example/ns/ckpt",
			"oci-provisional://pod-1/r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
			"oci-provisional:///r.example/ns/ckpt:snap-1",
		} {
			_, _, _, ok = ParseProvisionalCheckpointRef(bad)
			require.False(t, ok, "expected %q to fail ParseProvisionalCheckpointRef", bad)
		}
	})

	t.Run("probe-remote-provisional-checkpoint-verifies-owner-and-pair", func(t *testing.T) {
		ctx := t.Context()
		server := httptest.NewTLSServer(registrytest.New())
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()
		host := strings.TrimPrefix(server.URL, "https://")

		dir := localPairFixture(t)
		destination := host + "/ns/ckpt:ckpt-probe-1"
		metadata := []byte(`{"platform":{"checkpoint":{"sandboxUID":"sb-owner","namespace":"tenant-a"}}}`)

		// Absent before upload.
		_, _, found, err := ProbeProvisionalCheckpoint(ctx, destination, "sb-owner", "tenant-a", "ckpt-probe-1", nil)
		require.NoError(t, err)
		require.False(t, found)

		prepared, err := PreparePublish(ctx, dir, destination, metadata, nil, "")
		require.NoError(t, err)
		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))

		// Found with exact immutable ref and digest when owner matches.
		immutableRef, artifactDigest, found, err := ProbeProvisionalCheckpoint(ctx, destination, "sb-owner", "tenant-a", "ckpt-probe-1", nil)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, prepared.Published.Reference, immutableRef)
		require.Equal(t, prepared.ArtifactDigest, artifactDigest)

		// Fail closed on owner or snapshot mismatch.
		_, _, found, err = ProbeProvisionalCheckpoint(ctx, destination, "sb-other", "tenant-a", "ckpt-probe-1", nil)
		require.NoError(t, err)
		require.False(t, found)

		_, _, found, err = ProbeProvisionalCheckpoint(ctx, destination, "sb-owner", "tenant-b", "ckpt-probe-1", nil)
		require.NoError(t, err)
		require.False(t, found)

		_, _, found, err = ProbeProvisionalCheckpoint(ctx, destination, "sb-owner", "tenant-a", "ckpt-other", nil)
		require.NoError(t, err)
		require.False(t, found)

		// Missing paired _rootfs manifest must also fail closed.
		repo, ref, err := Repository(destination, nil)
		require.NoError(t, err)
		_, _, found, err = ProbeProvisionalCheckpointFrom(ctx, ref, missingTagMetadataRepo{
			MetadataRepository: repo,
			missingRef:         "ckpt-probe-1_rootfs",
		}, "sb-owner", "tenant-a", "ckpt-probe-1")
		require.NoError(t, err)
		require.False(t, found)
	})
}

type missingTagMetadataRepo struct {
	MetadataRepository
	missingRef string
}

func (m missingTagMetadataRepo) Resolve(ctx context.Context, reference string) (oci.Descriptor, error) {
	if reference == m.missingRef {
		return oci.Descriptor{}, errdef.ErrNotFound
	}
	return m.MetadataRepository.Resolve(ctx, reference)
}

func TestPushPreparedUploadsAllBlobsBeforeAnyManifest(t *testing.T) {
	t.Run("cancel-during-snapfiles-blob-leaves-no-orphan-rootfs-tag", func(t *testing.T) {
		baseCtx := t.Context()
		handler := registrytest.New()
		dir := localPairFixture(t)

		var manifestPutCount atomic.Int32
		var cancelUpload context.CancelFunc
		var snapLayerDigest string

		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
				manifestPutCount.Add(1)
			}
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/blobs/uploads/") &&
				snapLayerDigest != "" && r.URL.Query().Get("digest") == snapLayerDigest {
				if cancelUpload != nil {
					cancelUpload()
				}
				return
			}
			handler.ServeHTTP(w, r)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		dest := strings.TrimPrefix(server.URL, "https://") + "/ns/cancel:cp-cancel"
		prepared, err := PreparePublish(baseCtx, dir, dest, []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.Len(t, prepared.images, 2)
		require.NotEmpty(t, prepared.images[1].manifest.Layers)
		snapLayerDigest = prepared.images[1].manifest.Layers[0].Digest.String()

		pushCtx, cancel := context.WithCancel(baseCtx)
		cancelUpload = cancel
		defer cancel()

		err = PushPrepared(pushCtx, prepared, dir, nil)
		require.Error(t, err)
		require.Zero(t, manifestPutCount.Load(), "no manifest tag may be pushed before all blobs across both images complete")

		repo, _, err := Repository(dest, nil)
		require.NoError(t, err)
		_, err = repo.Resolve(baseCtx, "cp-cancel_rootfs")
		require.ErrorIs(t, err, errdef.ErrNotFound, "canceled Full upload must not leave an orphan _rootfs tag")
		_, err = repo.Resolve(baseCtx, "cp-cancel_snapfiles")
		require.ErrorIs(t, err, errdef.ErrNotFound)
	})

	t.Run("manifest-order-remains-rootfs-then-snapfiles-after-all-blobs", func(t *testing.T) {
		ctx := t.Context()
		handler := registrytest.New()
		var (
			mu         sync.Mutex
			seenEvents []string
		)
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				mu.Lock()
				switch {
				case strings.Contains(r.URL.Path, "/blobs/uploads/"):
					seenEvents = append(seenEvents, "blob")
				case strings.HasSuffix(r.URL.Path, "/manifests/cp-order_rootfs"):
					seenEvents = append(seenEvents, "manifest:rootfs")
				case strings.HasSuffix(r.URL.Path, "/manifests/cp-order_snapfiles"):
					seenEvents = append(seenEvents, "manifest:snapfiles")
				}
				mu.Unlock()
			}
			handler.ServeHTTP(w, r)
		}))
		defer server.Close()
		old := retry.DefaultClient
		retry.DefaultClient = server.Client()
		defer func() { retry.DefaultClient = old }()

		dir := localPairFixture(t)
		dest := strings.TrimPrefix(server.URL, "https://") + "/ns/order:cp-order"
		prepared, err := PreparePublish(ctx, dir, dest, []byte(`{}`), nil, "")
		require.NoError(t, err)
		require.NoError(t, PushPrepared(ctx, prepared, dir, nil))

		mu.Lock()
		events := append([]string(nil), seenEvents...)
		mu.Unlock()
		require.GreaterOrEqual(t, len(events), 3)
		require.Equal(t, "manifest:rootfs", events[len(events)-2])
		require.Equal(t, "manifest:snapfiles", events[len(events)-1])
		for _, ev := range events[:len(events)-2] {
			require.Equal(t, "blob", ev, "all blob PUTs must precede all manifest PUTs")
		}
	})
}
