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
	"sync/atomic"
	"testing"

	registrytest "github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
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
	_, err = inheritBlob(context.Background(), copied, missing, strings.TrimPrefix(server.URL, "https://")+"/absent/base", "rootfs", nil)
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
	push := spans.Named("ocitemplate.push")
	require.Len(t, push, 1)
	require.Equal(t, traceID, push[0].SpanContext().TraceID())
	require.Equal(t, caller.SpanContext().SpanID(), push[0].Parent().SpanID())

	images := spans.Named("ocitemplate.push.image")
	require.Len(t, images, 2)
	roles := make(map[string]bool, 2)
	for _, span := range images {
		require.Equal(t, traceID, span.SpanContext().TraceID())
		require.Equal(t, push[0].SpanContext().SpanID(), span.Parent().SpanID())
		role, ok := observabilitytest.Attribute(span, "fast_sandbox.oci_image_role")
		require.True(t, ok)
		roles[role] = true
	}
	require.True(t, roles["rootfs"] && roles["snapfiles"])

	blobs := spans.Named("ocitemplate.push.blob")
	require.NotEmpty(t, blobs)
	for _, span := range blobs {
		require.Equal(t, oteltrace.SpanKindClient, span.SpanKind())
		require.Equal(t, traceID, span.SpanContext().TraceID())
		role, ok := observabilitytest.Attribute(span, "fast_sandbox.oci_image_role")
		require.True(t, ok)
		require.NotEmpty(t, role)
	}

	manifests := spans.Named("ocitemplate.push.manifest")
	require.Len(t, manifests, 2)
	for _, span := range manifests {
		require.Equal(t, oteltrace.SpanKindClient, span.SpanKind())
		require.Equal(t, traceID, span.SpanContext().TraceID())
	}

	// Re-pushing the same blobs hits registry existence checks and aggregates
	// reused counts on ocitemplate.push.image without emitting per-blob spans.
	repushCtx, repushCaller := observability.Start(t.Context(), "fastlet.firecracker.snapshot.oci_push")
	_, err = PushForCache(repushCtx, localPairFixture(t), destination, []byte("{}"), nil)
	repushCaller.End()
	require.NoError(t, err)
	repushTraceID := repushCaller.SpanContext().TraceID()
	for _, span := range spans.Named("ocitemplate.push.blob") {
		require.NotEqual(t, repushTraceID, span.SpanContext().TraceID(), "cache-hit blobs must not emit per-blob spans")
	}
	repushImages := 0
	for _, span := range spans.Named("ocitemplate.push.image") {
		if span.SpanContext().TraceID() == repushTraceID {
			repushImages++
			require.Contains(t, span.Attributes(), attribute.Int("fast_sandbox.uploaded_blobs_count", 0))
			require.Contains(t, span.Attributes(), attribute.Int64("fast_sandbox.uploaded_bytes", 0))
		}
	}
	require.Equal(t, 2, repushImages)
}
