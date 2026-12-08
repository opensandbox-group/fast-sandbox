package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"

	"fast-sandbox/internal/overlaybdtemplate"
)

func TestPrewarmEntryPoint(t *testing.T) {
	if len(os.Args) < 4 || os.Args[2] != "--" {
		return
	}
	rootCmd.SetArgs(os.Args[3:])
	Execute()
}

func invokePrewarm(t *testing.T, cache, reference string, config dockerConfig) (string, error) {
	t.Helper()
	auth, err := json.Marshal(config)
	require.NoError(t, err)
	input, err := json.Marshal(templateFile{Template: templateRef{Reference: reference, Auth: templateAuth{DockerAuth: string(auth)}}})
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	root := t.TempDir()
	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestPrewarmEntryPoint$", "--",
		"--plain-http", "--manifest-cache-dir", cache, "--state-dir", filepath.Join(root, "state"),
		"--runtime-dir", filepath.Join(root, "runtime"), "--ublkd-socket", filepath.Join(root, "absent.sock"),
		"--cred-file", filepath.Join(root, "cred.json"), "prewarm")
	cmd.Stdin = bytes.NewReader(input)
	output, err := cmd.CombinedOutput()
	require.NoDirExists(t, filepath.Join(root, "state"))
	require.NoDirExists(t, filepath.Join(root, "runtime"))
	require.NoFileExists(t, filepath.Join(root, "cred.json"))
	return string(output), err
}

func TestPrewarmCachesPairForOfflineCreate(t *testing.T) {
	for _, selector := range []string{"digest", "tag"} {
		t.Run(selector, func(t *testing.T) {
			setupManifestCache(t)
			global.manifestCacheDir = t.TempDir()
			reference, config, requests, closeRegistry := templateRegistry(t)
			input := reference
			if selector == "tag" {
				input = strings.SplitN(reference, "@", 2)[0] + ":checkpoint-1"
			}
			output, err := invokePrewarm(t, global.manifestCacheDir, input, config)
			require.NoError(t, err, output)
			ref := strings.TrimPrefix(reference, overlaybdtemplate.Prefix)
			envelope, err := os.ReadFile(testManifestCachePath(t, ref, config) + ".template")
			require.NoError(t, err)
			pair, err := overlaybdtemplate.Decode(envelope)
			require.NoError(t, err)
			require.Equal(t, ref, pair.Snapfiles)
			for _, image := range pair.ImageRefs() {
				assertPrewarmedDigest(t, image, config)
			}
			assertOfflinePrewarmAndCreate(t, reference, config, closeRegistry)
			require.Positive(t, requests.Load())
		})
	}
}

func TestPrewarmRootfsConfigAndMovingTag(t *testing.T) {
	setupManifestCache(t)
	global.manifestCacheDir = t.TempDir()
	vm, err := json.Marshal(rootfsBootManifest())
	require.NoError(t, err)
	configPayload, err := overlaybdtemplate.EncodeRootfsConfig(minimalImageConfig(), vm, nil)
	require.NoError(t, err)
	configDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, configPayload)
	newManifest := func(layer string) []byte {
		var manifest oci.Manifest
		require.NoError(t, json.Unmarshal(cacheTestManifest(t, layer), &manifest))
		manifest.Config = configDesc
		manifest.Annotations = map[string]string{overlaybdtemplate.AnnotationRootfsMetadata: overlaybdtemplate.RootfsMetadataVersion}
		raw, err := json.Marshal(manifest)
		require.NoError(t, err)
		return raw
	}
	first, second := newManifest("rootfs-v1"), newManifest("rootfs-v2")
	firstDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, first)
	secondDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, second)
	var moved, corruptConfig atomic.Bool
	var tagRequests, configFetches atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/v2/team/template/") {
		case "manifests/latest":
			tagRequests.Add(1)
			if moved.Load() {
				writePrewarmRegistryObject(w, r, secondDesc, second)
			} else {
				writePrewarmRegistryObject(w, r, firstDesc, first)
			}
		case "manifests/" + firstDesc.Digest.String():
			writePrewarmRegistryObject(w, r, firstDesc, first)
		case "manifests/" + secondDesc.Digest.String():
			writePrewarmRegistryObject(w, r, secondDesc, second)
		case "blobs/" + configDesc.Digest.String():
			if r.Method == http.MethodGet {
				configFetches.Add(1)
			}
			raw := configPayload
			if corruptConfig.Load() {
				raw = bytes.Clone(raw)
				raw[0] = 'x'
			}
			writePrewarmRegistryObject(w, r, configDesc, raw)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	repository := strings.TrimPrefix(server.URL, "http://") + "/team/template"
	tag := overlaybdtemplate.Prefix + repository + ":latest"
	config := dockerConfig{}
	configRef := repository + "@" + configDesc.Digest.String()
	corruptConfig.Store(true)
	output, err := invokePrewarm(t, global.manifestCacheDir, tag, config)
	require.Error(t, err)
	require.Contains(t, output, "digest")
	require.NoFileExists(t, testManifestCachePath(t, configRef, config))
	corruptConfig.Store(false)
	output, err = invokePrewarm(t, global.manifestCacheDir, tag, config)
	require.NoError(t, err, output)
	assertPrewarmedDigest(t, repository+"@"+firstDesc.Digest.String(), config)
	assertPrewarmedDigest(t, configRef, config)
	beforeTag, beforeConfig := tagRequests.Load(), configFetches.Load()
	moved.Store(true)
	secondRef := repository + "@" + secondDesc.Digest.String()
	createTemplate := templateFile{Template: templateRef{Reference: tag}}
	require.NoError(t, resolveTemplate(t.Context(), &createTemplate, config))
	require.Equal(t, secondRef, createTemplate.rootfsRef())
	require.Greater(t, tagRequests.Load(), beforeTag, "Create must resolve the tag after it moves")

	beforeTag = tagRequests.Load()
	output, err = invokePrewarm(t, global.manifestCacheDir, tag, config)
	require.NoError(t, err, output)
	require.Greater(t, tagRequests.Load(), beforeTag)
	require.Equal(t, beforeConfig, configFetches.Load(), "unchanged config digest should be reused")
	assertPrewarmedDigest(t, secondRef, config)
	template := assertOfflinePrewarmAndCreate(t, overlaybdtemplate.Prefix+secondRef, config, server.Close)
	require.Empty(t, template.snapfilesRef())
	require.NotNil(t, template.RootfsMetadata)
	require.JSONEq(t, string(vm), string(template.RootfsMetadata.Manifest))
}

func TestPrewarmOmitsRegistryRedirectCredentials(t *testing.T) {
	configRaw := []byte(`{"architecture":"amd64"}`)
	configDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, configRaw)
	var manifest oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "rootfs"), &manifest))
	manifest.Config = configDesc
	manifest.Annotations = map[string]string{overlaybdtemplate.AnnotationRootfsMetadata: overlaybdtemplate.RootfsMetadataVersion}
	raw, err := json.Marshal(manifest)
	require.NoError(t, err)
	desc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, raw)

	const signature = "test-redirect-token"
	var redirects atomic.Int64
	blob := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("signature") == signature {
			redirects.Add(1)
		}
		// ORAS reports a Content-Length mismatch before it reads the config.
		_, _ = w.Write([]byte("short"))
	}))
	t.Cleanup(blob.Close)
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/team/template/manifests/" + desc.Digest.String():
			writePrewarmRegistryObject(w, r, desc, raw)
		case "/v2/team/template/blobs/" + configDesc.Digest.String():
			http.Redirect(w, r, blob.URL+"/object?signature="+signature, http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(registry.Close)

	reference := overlaybdtemplate.Prefix + strings.TrimPrefix(registry.URL, "http://") + "/team/template@" + desc.Digest.String()
	output, err := invokePrewarm(t, t.TempDir(), reference, dockerConfig{})
	require.Error(t, err)
	require.Positive(t, redirects.Load())
	require.Contains(t, output, "prepare OverlayBD template metadata: could not read or validate OverlayBD metadata")
	require.NotContains(t, output, blob.URL)
	require.NotContains(t, output, signature)
}

func TestPrewarmRejectsOversizedPairedRootfsWithoutEvicting(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run("cached="+strconv.FormatBool(cached), func(t *testing.T) {
			setupManifestCache(t)
			global.manifestCacheDir = t.TempDir()
			goodRef, goodConfig, _, closeGoodRegistry := templateRegistry(t)
			output, err := invokePrewarm(t, global.manifestCacheDir, goodRef, goodConfig)
			require.NoError(t, err, output)
			goodPath := testManifestCachePath(t, strings.TrimPrefix(goodRef, overlaybdtemplate.Prefix), goodConfig)

			rootRaw := append(cacheTestManifest(t, "rootfs"), bytes.Repeat([]byte(" "), overlaybdtemplate.MaxMetadataBytes)...)
			rootDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, rootRaw)
			var snap oci.Manifest
			require.NoError(t, json.Unmarshal(cacheTestManifest(t, "snapfiles"), &snap))
			snap.Annotations = map[string]string{overlaybdtemplate.AnnotationTemplateID: "build"}
			snapRaw, err := json.Marshal(snap)
			require.NoError(t, err)
			snapDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, snapRaw)
			var rootDownloads atomic.Int64
			registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v2/team/template/manifests/" + snapDesc.Digest.String():
					writePrewarmRegistryObject(w, r, snapDesc, snapRaw)
				case "/v2/team/template/manifests/build_rootfs", "/v2/team/template/manifests/" + rootDesc.Digest.String():
					if r.Method == http.MethodGet {
						rootDownloads.Add(1)
					}
					writePrewarmRegistryObject(w, r, rootDesc, rootRaw)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(registry.Close)
			repository := strings.TrimPrefix(registry.URL, "http://") + "/team/template"
			snapRef := repository + "@" + snapDesc.Digest.String()
			rootPath := testManifestCachePath(t, repository+"@"+rootDesc.Digest.String(), dockerConfig{})
			if cached {
				// Simulate metadata already populated by Create before prewarm.
				template := templateFile{Template: templateRef{Reference: overlaybdtemplate.Prefix + snapRef}}
				require.NoError(t, resolveTemplate(t.Context(), &template, dockerConfig{}))
				require.NoError(t, os.WriteFile(rootPath, rootRaw, 0600))
			}

			// Leave zero space for new entries so a premature write evicts the valid pair.
			cacheBytes := int64(0)
			err = filepath.WalkDir(global.manifestCacheDir, func(path string, entry os.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				info, err := entry.Info()
				if err != nil {
					return err
				}
				cacheBytes += info.Size()
				return nil
			})
			require.NoError(t, err)
			padding := filepath.Join(global.manifestCacheDir, "padding.json")
			require.NoError(t, os.WriteFile(padding, nil, 0600))
			require.NoError(t, os.Truncate(padding, manifestCacheMaxBytes-cacheBytes))
			old := time.Unix(100, 0)
			require.NoError(t, os.Chtimes(goodPath, old, old))

			output, err = invokePrewarm(t, global.manifestCacheDir, overlaybdtemplate.Prefix+snapRef, dockerConfig{})
			require.Error(t, err)
			require.Contains(t, output, "OCI manifest size is outside the 1 MiB limit")
			require.Zero(t, rootDownloads.Load())
			if !cached {
				snapPath := testManifestCachePath(t, snapRef, dockerConfig{})
				require.NoFileExists(t, snapPath)
				require.NoFileExists(t, snapPath+".template")
				require.NoFileExists(t, rootPath)
			}
			assertOfflinePrewarmAndCreate(t, goodRef, goodConfig, closeGoodRegistry)
		})
	}
}

func writePrewarmRegistryObject(w http.ResponseWriter, r *http.Request, desc oci.Descriptor, raw []byte) {
	w.Header().Set("Content-Type", desc.MediaType)
	w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
	w.Header().Set("Docker-Content-Digest", desc.Digest.String())
	if r.Method != http.MethodHead {
		_, _ = w.Write(raw)
	}
}

func TestPrewarmRequiresCacheWriteAndRetries(t *testing.T) {
	setupManifestCache(t)
	global.manifestCacheDir = filepath.Join(t.TempDir(), "cache")
	require.NoError(t, os.WriteFile(global.manifestCacheDir, []byte("blocked"), 0600))
	reference, config, _, _ := templateRegistry(t)
	output, err := invokePrewarm(t, global.manifestCacheDir, reference, config)
	require.Error(t, err)
	require.Contains(t, output, "write OverlayBD metadata cache")
	template := templateFile{Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplate(t.Context(), &template, config))
	for _, image := range []string{template.rootfsRef(), template.snapfilesRef()} {
		_, err := resolveImage(t.Context(), image, config)
		require.NoError(t, err, "create can still use registry metadata")
	}
	require.NoError(t, os.Remove(global.manifestCacheDir))
	output, err = invokePrewarm(t, global.manifestCacheDir, reference, config)
	require.NoError(t, err, output)
}

func TestPrewarmNotFoundAndCredentialRotation(t *testing.T) {
	cache := t.TempDir()
	reference, config, requests, _ := templateRegistry(t)
	output, err := invokePrewarm(t, cache, reference, config)
	require.NoError(t, err, output)
	repository, _, ok := strings.Cut(reference, "@")
	require.True(t, ok)
	missing := repository + "@" + digest.FromString("not-published").String()
	output, err = invokePrewarm(t, cache, missing, config)
	require.Error(t, err)
	require.Contains(t, output, "404")
	before := requests.Load()
	for key := range config.Auths {
		config.Auths[key] = authEntry{Username: "reader", Password: "rotated-secret"}
	}
	output, err = invokePrewarm(t, cache, reference, config)
	require.Error(t, err)
	require.Contains(t, output, "401")
	require.NotContains(t, output, "rotated-secret")
	require.Greater(t, requests.Load(), before, "changed credentials must authenticate again")
}

func TestPrewarmFailsForMissingOrForbiddenPairCompanion(t *testing.T) {
	var manifest oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "snapfiles"), &manifest))
	manifest.Annotations = map[string]string{overlaybdtemplate.AnnotationTemplateID: "build"}
	raw, err := json.Marshal(manifest)
	require.NoError(t, err)
	desc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, raw)
	var deny atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/team/template/manifests/"+desc.Digest.String() {
			writePrewarmRegistryObject(w, r, desc, raw)
			return
		}
		if deny.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	reference := overlaybdtemplate.Prefix + strings.TrimPrefix(server.URL, "http://") + "/team/template@" + desc.Digest.String()
	cache := t.TempDir()
	output, err := invokePrewarm(t, cache, reference, dockerConfig{})
	require.Error(t, err)
	require.Contains(t, output, "404")
	deny.Store(true)
	output, err = invokePrewarm(t, cache, reference, dockerConfig{})
	require.Error(t, err)
	require.Contains(t, output, "403")
}

func assertPrewarmedDigest(t *testing.T, reference string, config dockerConfig) {
	t.Helper()
	_, expected, ok := strings.Cut(reference, "@")
	require.True(t, ok)
	raw, err := os.ReadFile(testManifestCachePath(t, reference, config))
	require.NoError(t, err)
	require.Equal(t, expected, digest.FromBytes(raw).String())
}

func assertOfflinePrewarmAndCreate(t *testing.T, reference string, config dockerConfig, closeRegistry func()) templateFile {
	t.Helper()
	closeRegistry()
	output, err := invokePrewarm(t, global.manifestCacheDir, reference, config)
	require.NoError(t, err, output)
	template := templateFile{Template: templateRef{Reference: reference}}
	require.NoError(t, resolveTemplate(t.Context(), &template, config))
	_, err = resolveImage(t.Context(), template.rootfsRef(), config)
	require.NoError(t, err)
	if snap := template.snapfilesRef(); snap != "" {
		_, err = resolveImage(t.Context(), snap, config)
		require.NoError(t, err)
	}
	return template
}
