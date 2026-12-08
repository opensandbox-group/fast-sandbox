package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"

	"fast-sandbox/internal/overlaybdtemplate"
)

func templateRegistry(t *testing.T) (string, dockerConfig, *atomic.Int64, func()) {
	t.Helper()
	root := cacheTestManifest(t, "rootfs")
	var snap oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "snapfiles"), &snap))
	snap.Annotations = map[string]string{
		overlaybdtemplate.AnnotationTemplateID:   "checkpoint-1",
		overlaybdtemplate.AnnotationSandboxUID:   "sandbox-1",
		overlaybdtemplate.AnnotationNamespace:    "tenant-a",
		overlaybdtemplate.AnnotationCheckpointID: "checkpoint-1",
	}
	snapRaw, err := json.Marshal(snap)
	require.NoError(t, err)
	requests := &atomic.Int64{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		username, password, _ := r.BasicAuth()
		if username != "reader" || password != "pool-secret" {
			w.Header().Set("WWW-Authenticate", `Basic realm="registry"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var raw []byte
		switch strings.TrimPrefix(r.URL.Path, "/v2/team/template/") {
		case "manifests/checkpoint-1_rootfs", "manifests/" + digest.FromBytes(root).String():
			raw = root
		case "manifests/checkpoint-1_snapfiles", "manifests/" + digest.FromBytes(snapRaw).String():
			raw = snapRaw
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		w.Header().Set("Docker-Content-Digest", digest.FromBytes(raw).String())
		if r.Method != http.MethodHead {
			_, _ = w.Write(raw)
		}
	}))
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "http://")
	repository := host + "/team/template"
	config := dockerConfig{Auths: map[string]authEntry{host + "/team": {Username: "reader", Password: "pool-secret"}}}
	return overlaybdtemplate.Prefix + repository + "@" + digest.FromBytes(snapRaw).String(), config, requests, server.Close
}

func TestTemplateReferenceUsesPoolAuthAndCachesEntirePairOffline(t *testing.T) {
	setupManifestCache(t)
	reference, config, requests, closeRegistry := templateRegistry(t)
	anonymous := templateFile{Template: templateRef{Reference: reference}}
	require.Error(t, resolveTemplate(context.Background(), &anonymous, dockerConfig{}), "private templates require Pool credentials on the first resolution")
	first := templateFile{SandboxID: "first", Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplate(context.Background(), &first, config))
	for _, image := range []string{first.rootfsRef(), first.snapfilesRef()} {
		_, err := resolveImage(context.Background(), image, config)
		require.NoError(t, err)
	}
	require.Contains(t, string(first.Metadata), `"sandboxUID":"sandbox-1"`)
	require.NotContains(t, string(first.Metadata), "spoofed")
	coldRequests := requests.Load()
	require.Positive(t, coldRequests)
	closeRegistry()
	second := templateFile{SandboxID: "second", Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplate(context.Background(), &second, config))
	require.Equal(t, first.Template.Rootfs, second.Template.Rootfs)
	require.Equal(t, first.Template.Snapfiles, second.Template.Snapfiles)
	require.JSONEq(t, string(first.Metadata), string(second.Metadata))
	for _, image := range []string{second.rootfsRef(), second.snapfilesRef()} {
		_, err := resolveImage(context.Background(), image, config)
		require.NoError(t, err)
	}
	require.Equal(t, coldRequests, requests.Load(), "warm preparation must not query registry metadata")

	rotated := dockerConfig{Auths: map[string]authEntry{strings.SplitN(strings.TrimPrefix(reference, overlaybdtemplate.Prefix), "/", 2)[0]: {Username: "other", Password: "other-secret"}}}
	third := templateFile{Template: templateRef{Reference: reference}}
	require.Error(t, resolveTemplate(context.Background(), &third, rotated), "another access context cannot reuse cached metadata")
}

func TestTemplateTagIsResolvedAgainAndCacheCorruptionIsRepaired(t *testing.T) {
	setupManifestCache(t)
	reference, config, requests, _ := templateRegistry(t)
	template := templateFile{Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplate(context.Background(), &template, config))
	ref, err := parseRegistryReference(strings.TrimPrefix(reference, overlaybdtemplate.Prefix))
	require.NoError(t, err)
	path, err := createManifestCachePath(ref, config)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path+".template", []byte(`{"oci":null}`), 0600))
	for range 2 {
		template = templateFile{Template: templateRef{Reference: reference}}
		require.NoError(t, resolveTemplate(context.Background(), &template, config))
	}
	tag := strings.SplitN(reference, "@", 2)[0] + ":checkpoint-1"
	template = templateFile{Template: templateRef{Reference: tag}}
	require.NoError(t, resolveTemplate(context.Background(), &template, config))
	before := requests.Load()
	template = templateFile{Template: templateRef{Reference: tag}}
	require.NoError(t, resolveTemplate(context.Background(), &template, config))
	require.Greater(t, requests.Load(), before, "mutable tags must not silently become immutable")
}

func TestLocalManifestOnlyHitsCacheWithoutNetworkAndFailsDeterministicallyOnMiss(t *testing.T) {
	setupBlobCache(t)

	// 1. Full pair cached locally via cacheCheckpointWithPin resolves with zero network requests.
	reference, config, requests, _ := templateRegistry(t)
	warm := templateFile{Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplate(t.Context(), &warm, config))
	_, err := resolveImage(t.Context(), warm.rootfsRef(), config)
	require.NoError(t, err)
	_, err = resolveImage(t.Context(), warm.snapfilesRef(), config)
	require.NoError(t, err)
	coldRequests := requests.Load()

	localHit := templateFile{Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplateLocalOnly(t.Context(), &localHit, config))
	require.Equal(t, warm.rootfsRef(), localHit.rootfsRef())
	require.Equal(t, warm.snapfilesRef(), localHit.snapfilesRef())
	_, err = resolveImageLocalOnly(t.Context(), localHit.rootfsRef(), config)
	require.NoError(t, err)
	_, err = resolveImageLocalOnly(t.Context(), localHit.snapfilesRef(), config)
	require.NoError(t, err)
	require.Equal(t, coldRequests, requests.Load(), "local-manifest-only hit must make zero registry requests")

	// 2. Missing local entries return errLocalArtifactUnavailable with prefix and zero network requests.
	missingRef := strings.SplitN(reference, "@", 2)[0] + "@" + digest.FromString("absent-manifest").String()
	missingTpl := templateFile{Template: templateRef{Reference: missingRef}}
	err = resolveTemplateLocalOnly(t.Context(), &missingTpl, config)
	require.Error(t, err)
	require.True(t, errors.Is(err, errLocalArtifactUnavailable))
	require.True(t, strings.HasPrefix(err.Error(), "local artifact unavailable:"))

	_, err = resolveImageLocalOnly(t.Context(), strings.TrimPrefix(missingRef, overlaybdtemplate.Prefix), config)
	require.Error(t, err)
	require.True(t, errors.Is(err, errLocalArtifactUnavailable))
	require.True(t, strings.HasPrefix(err.Error(), "local artifact unavailable:"))

	// 3. Mutable tags are rejected without hitting the registry.
	tagRef := strings.SplitN(reference, "@", 2)[0] + ":checkpoint-1"
	tagTpl := templateFile{Template: templateRef{Reference: tagRef}}
	err = resolveTemplateLocalOnly(t.Context(), &tagTpl, config)
	require.Error(t, err)
	require.True(t, errors.Is(err, errLocalArtifactUnavailable))
	require.True(t, strings.HasPrefix(err.Error(), "local artifact unavailable:"))

	_, err = resolveImageLocalOnly(t.Context(), strings.TrimPrefix(tagRef, overlaybdtemplate.Prefix), config)
	require.Error(t, err)
	require.True(t, errors.Is(err, errLocalArtifactUnavailable))
	require.Equal(t, coldRequests, requests.Load(), "local-manifest-only misses must never contact the registry")

	// 4. RootfsOnly cached via cacheCheckpointWithPin resolves manifest + config locally with zero network.
	doc := rootfsBootManifest()
	vm, err := json.Marshal(doc)
	require.NoError(t, err)
	cfgBytes, err := overlaybdtemplate.EncodeRootfsConfig(minimalImageConfig(), vm, nil)
	require.NoError(t, err)
	cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, cfgBytes)
	var rootManifest oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "rootfs-local-only"), &rootManifest))
	rootManifest.Config = cfgDesc
	rootManifest.Annotations = map[string]string{overlaybdtemplate.AnnotationRootfsMetadata: overlaybdtemplate.RootfsMetadataVersion}
	rootRaw, err := json.Marshal(rootManifest)
	require.NoError(t, err)
	reg := newManifestCacheRegistry(t, rootRaw)
	reg.mu.Lock()
	reg.deny = true
	reg.mu.Unlock()
	rootRef := reg.reference(digest.FromBytes(rootRaw).String())
	meta, err := json.Marshal(map[string]any{"oci": overlaybdtemplate.Pair{
		Rootfs:   rootRef,
		Metadata: &overlaybdtemplate.RootfsMetadata{Manifest: vm},
	}})
	require.NoError(t, err)
	published := &overlaybdtemplate.PublishedCheckpoint{
		Reference: overlaybdtemplate.Prefix + rootRef,
		Metadata:  meta,
		Manifests: map[string]json.RawMessage{rootRef: rootRaw},
	}
	staging := t.TempDir()
	artifactsDir := filepath.Join(staging, "artifacts")
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs/sha256"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", cfgDesc.Digest.Encoded()), cfgBytes, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", rootManifest.Layers[0].Digest.Encoded()), []byte("rootfs-local-only"), 0600))
	require.NoError(t, cacheCheckpointWithPin(t.Context(), published, dockerConfig{}, artifactsDir, filepath.Join(staging, "pins")))

	rootfsTpl := templateFile{Template: templateRef{Reference: published.Reference}}
	require.NoError(t, resolveTemplateLocalOnly(t.Context(), &rootfsTpl, dockerConfig{}))
	require.NotNil(t, rootfsTpl.RootfsMetadata)
	_, err = resolveImageLocalOnly(t.Context(), rootfsTpl.rootfsRef(), dockerConfig{})
	require.NoError(t, err)
	require.Zero(t, reg.requestCount())

	// Missing/corrupt RootfsOnly config fails with errLocalArtifactUnavailable and zero network requests.
	parsedRoot, err := parseRegistryReference(rootRef)
	require.NoError(t, err)
	parsedRoot.Reference = cfgDesc.Digest.String()
	cfgCachePath, err := createManifestCachePath(parsedRoot, dockerConfig{})
	require.NoError(t, err)
	require.NoError(t, os.Remove(cfgCachePath))
	rootfsMiss := templateFile{Template: templateRef{Reference: published.Reference}}
	err = resolveTemplateLocalOnly(t.Context(), &rootfsMiss, dockerConfig{})
	require.Error(t, err)
	require.True(t, errors.Is(err, errLocalArtifactUnavailable))
	require.True(t, strings.HasPrefix(err.Error(), "local artifact unavailable:"))
	require.Zero(t, reg.requestCount())

	// 5. Verify create CLI command registers --local-manifest-only and --namespace.
	createCmd := newCreateCommand()
	flag := createCmd.Flags().Lookup("local-manifest-only")
	require.NotNil(t, flag)
	require.Equal(t, "false", flag.DefValue)
	nsFlag := createCmd.Flags().Lookup("namespace")
	require.NotNil(t, nsFlag)
	require.Equal(t, "", nsFlag.DefValue)
}

func cacheCheckpointWithPin(ctx context.Context, result *overlaybdtemplate.PublishedCheckpoint, config dockerConfig, artifacts, pinDir string) error {
	return cacheCheckpointWithPinNamespace(ctx, result, config, artifacts, pinDir, "")
}

func resolveTemplateLocalOnly(ctx context.Context, template *templateFile, config dockerConfig) error {
	return resolveTemplateLocalOnlyInNamespace(ctx, template, config, "")
}

func resolveImageLocalOnly(ctx context.Context, imageRef string, config dockerConfig) (resolvedImage, error) {
	return resolveImageLocalOnlyInNamespace(ctx, imageRef, config, "")
}

func TestLocalManifestOnlySurvivesCredentialRotationWithNamespaceFence(t *testing.T) {
	setupManifestCache(t)
	prevBlobMax := global.blobCacheMaxBytes
	global.blobCacheMaxBytes = 1 << 20
	t.Cleanup(func() { global.blobCacheMaxBytes = prevBlobMax })

	// 1. Prepare a Full template pair and pin it under credential A in namespace "tenant-a".
	rootRaw := cacheTestManifest(t, "cred-rot-root")
	var rootManifest oci.Manifest
	require.NoError(t, json.Unmarshal(rootRaw, &rootManifest))
	snapRaw := cacheTestManifest(t, "cred-rot-snap")
	var snapManifest oci.Manifest
	require.NoError(t, json.Unmarshal(snapRaw, &snapManifest))
	reg := newManifestCacheRegistry(t, rootRaw)
	reg.mu.Lock()
	reg.deny = true
	reg.mu.Unlock()

	rootRef := reg.reference(digest.FromBytes(rootRaw).String())
	snapRef := reg.reference(digest.FromBytes(snapRaw).String())
	parsedRef, err := parseRegistryReference(rootRef)
	require.NoError(t, err)
	meta, err := json.Marshal(map[string]any{"oci": overlaybdtemplate.Pair{
		Rootfs:    rootRef,
		Snapfiles: snapRef,
	}})
	require.NoError(t, err)
	published := &overlaybdtemplate.PublishedCheckpoint{
		Reference: overlaybdtemplate.Prefix + snapRef,
		Metadata:  meta,
		Manifests: map[string]json.RawMessage{
			rootRef: rootRaw,
			snapRef: snapRaw,
		},
	}

	staging := t.TempDir()
	artifactsDir := filepath.Join(staging, "artifacts")
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs/sha256"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", rootManifest.Layers[0].Digest.Encoded()), []byte("cred-rot-root"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", snapManifest.Layers[0].Digest.Encoded()), []byte("cred-rot-snap"), 0o600))

	credA, err := parseDockerConfig(`{"auths":{"` + parsedRef.Registry + `":{"username":"user-v1","password":"pass-v1"}}}`)
	require.NoError(t, err)
	credB, err := parseDockerConfig(`{"auths":{"` + parsedRef.Registry + `":{"username":"user-v2","password":"pass-v2"}}}`)
	require.NoError(t, err)

	pinDir := filepath.Join(staging, ".cache-pins")
	require.NoError(t, cacheCheckpointWithPinNamespace(t.Context(), published, credA, artifactsDir, pinDir, "tenant-a"))

	// 2. Credential rotation (credA -> credB): normal local-only without namespace misses because credential hash changed.
	noNS := templateFile{Template: templateRef{Reference: published.Reference}}
	err = resolveTemplateLocalOnly(t.Context(), &noNS, credB)
	require.ErrorIs(t, err, errLocalArtifactUnavailable)

	// 3. Different namespace ("tenant-b") is fenced out even with rotated credentials.
	wrongNS := templateFile{Template: templateRef{Reference: published.Reference}}
	err = resolveTemplateLocalOnlyInNamespace(t.Context(), &wrongNS, credB, "tenant-b")
	require.ErrorIs(t, err, errLocalArtifactUnavailable)

	// 4. Same namespace ("tenant-a") with --local-manifest-only succeeds across credential rotation with zero registry requests.
	sameNS := templateFile{Template: templateRef{Reference: published.Reference}}
	require.NoError(t, resolveTemplateLocalOnlyInNamespace(t.Context(), &sameNS, credB, "tenant-a"))
	require.Equal(t, rootRef, sameNS.rootfsRef())
	require.Equal(t, snapRef, sameNS.snapfilesRef())

	_, err = resolveImageLocalOnlyInNamespace(t.Context(), rootRef, credB, "tenant-a")
	require.NoError(t, err)
	_, err = resolveImageLocalOnlyInNamespace(t.Context(), snapRef, credB, "tenant-a")
	require.NoError(t, err)
	require.Zero(t, reg.requestCount())

	// 5. Removing pinDir (DeleteSnapshot ack) immediately revokes the pinned publication lookup and allows LRU eviction.
	require.NoError(t, os.RemoveAll(pinDir))
	afterAck := templateFile{Template: templateRef{Reference: published.Reference}}
	err = resolveTemplateLocalOnlyInNamespace(t.Context(), &afterAck, credB, "tenant-a")
	require.ErrorIs(t, err, errLocalArtifactUnavailable)
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
}
