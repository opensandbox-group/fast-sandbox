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

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"

	"fast-sandbox/internal/ocitemplate"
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
			ref := strings.TrimPrefix(reference, ocitemplate.Prefix)
			envelope, err := os.ReadFile(testManifestCachePath(t, ref, config) + ".template")
			require.NoError(t, err)
			pair, err := ocitemplate.Decode(envelope)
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
	configPayload, err := ocitemplate.EncodeRootfsConfig(minimalImageConfig(), vm, nil)
	require.NoError(t, err)
	configDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, configPayload)
	newManifest := func(layer string) []byte {
		var manifest oci.Manifest
		require.NoError(t, json.Unmarshal(cacheTestManifest(t, layer), &manifest))
		manifest.Config = configDesc
		manifest.Annotations = map[string]string{ocitemplate.AnnotationRootfsMetadata: ocitemplate.RootfsMetadataVersion}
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
	tag := ocitemplate.Prefix + repository + ":latest"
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
	output, err = invokePrewarm(t, global.manifestCacheDir, tag, config)
	require.NoError(t, err, output)
	require.Greater(t, tagRequests.Load(), beforeTag)
	require.Equal(t, beforeConfig, configFetches.Load(), "unchanged config digest should be reused")
	secondRef := repository + "@" + secondDesc.Digest.String()
	assertPrewarmedDigest(t, secondRef, config)
	template := assertOfflinePrewarmAndCreate(t, ocitemplate.Prefix+secondRef, config, server.Close)
	require.Empty(t, template.snapfilesRef())
	require.NotNil(t, template.RootfsMetadata)
	require.JSONEq(t, string(vm), string(template.RootfsMetadata.Manifest))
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
	require.Contains(t, output, "cache template metadata content")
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
	manifest.Annotations = map[string]string{ocitemplate.AnnotationTemplateID: "build"}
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
	reference := ocitemplate.Prefix + strings.TrimPrefix(server.URL, "http://") + "/team/template@" + desc.Digest.String()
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
