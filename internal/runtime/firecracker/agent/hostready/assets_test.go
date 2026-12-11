package hostready

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/firecrackervmm"
)

// serveAssets spins an httptest server acting as the Firecracker release
// host. The fake tarball carries the release layout
// firecracker-v1.16.1-x86_64/firecracker-v1.16.1-x86_64 (and jailer).
func serveAssets(t *testing.T) *httptest.Server {
	t.Helper()
	var tarball []byte
	{
		buffer := &bytes.Buffer{}
		writer := gzip.NewWriter(buffer)
		archive := tar.NewWriter(writer)
		for _, name := range []string{"firecracker-v1.16.1-x86_64", "jailer-v1.16.1-x86_64"} {
			if err := archive.WriteHeader(&tar.Header{Name: "release-v1.16.1/" + name, Mode: 0o755, Size: int64(len(name))}); err != nil {
				t.Fatal(err)
			}
			if _, err := archive.Write([]byte(name)); err != nil {
				t.Fatal(err)
			}
		}
		if err := archive.Close(); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		tarball = buffer.Bytes()
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if regexp.MustCompile(`firecracker-.*\.tgz$`).MatchString(request.URL.Path) {
			writer.Write(tarball)
			return
		}
		http.NotFound(writer, request)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestAssetEnsureInstallsAndVerifies(t *testing.T) {
	if _, err := assetArch(); err != nil {
		t.Skipf("asset install only runs on supported arch: %v", err)
	}
	server := serveAssets(t)
	dir := filepath.Join(t.TempDir(), "fc")
	config := AssetConfig{
		Dir:         dir,
		FCVersion:   "v1.16.1",
		ReleaseBase: server.URL,
		VerifyBinary: func(path string) error {
			// The fake payload doubles as a marker: it exists -> ok.
			if _, err := os.Stat(path); err != nil {
				return errors.New("missing")
			}
			return nil
		},
	}
	if err := config.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure failed: %v", err)
	}
	for _, name := range []string{"firecracker", "jailer"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil || info.Size() == 0 {
			t.Fatalf("expected %s installed: err=%v", name, err)
		}
	}
}

func TestAssetEnsureIdempotent(t *testing.T) {
	server := serveAssets(t)
	dir := filepath.Join(t.TempDir(), "fc")
	config := AssetConfig{
		Dir:          dir,
		ReleaseBase:  server.URL,
		VerifyBinary: func(path string) error { return nil },
	}
	// Pre-create a verifiable layout: Ensure must short-circuit (no
	// network). Point the base at a closed server to prove it.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closed.Close()
	closedConfig := config
	closedConfig.ReleaseBase = closed.URL
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := closedConfig.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure must short-circuit on a verified layout: %v", err)
	}
}

func TestAssetEnsureDownloadFailureFails(t *testing.T) {
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closed.Close()
	config := AssetConfig{
		Dir:         filepath.Join(t.TempDir(), "fc"),
		ReleaseBase: closed.URL,
	}
	if err := config.Ensure(context.Background()); err == nil {
		t.Fatal("Ensure must fail when the release host is unreachable")
	}
}

func TestDownloadRejectsOversizedBody(t *testing.T) {
	// A body at/over the cap must error, not silently truncate into an
	// installable-looking blob.
	big := make([]byte, maxAssetBytes+1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(big)
	}))
	t.Cleanup(server.Close)
	config := AssetConfig{HTTPClient: server.Client()}
	err := config.download(context.Background(), server.URL+"/huge", filepath.Join(t.TempDir(), "out"))
	require.ErrorContains(t, err, "asset cap")
}

func TestDownloadAcceptsBodiesUnderTheCap(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("small blob"))
	}))
	t.Cleanup(server.Close)
	config := AssetConfig{HTTPClient: server.Client()}
	out := filepath.Join(t.TempDir(), "out")
	require.NoError(t, config.download(context.Background(), server.URL+"/ok", out))
	payload, err := os.ReadFile(out)
	require.NoError(t, err)
	require.Equal(t, "small blob", string(payload))
}

func TestDefaultHTTPClientCarriesTimeouts(t *testing.T) {
	require.NotSame(t, http.DefaultClient, AssetConfig{}.httpClient())
	transport, ok := defaultHTTPClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.Equal(t, defaultTLSHandshakeTimeout, transport.TLSHandshakeTimeout)
	require.Equal(t, defaultResponseHeaderTimeout, transport.ResponseHeaderTimeout)
	require.NotNil(t, transport.DialContext)
	require.True(t, transport.Proxy != nil)
}

func TestDownloadWithDefaultClientStillWorks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("default client blob"))
	}))
	t.Cleanup(server.Close)
	config := AssetConfig{}
	out := filepath.Join(t.TempDir(), "out")
	require.NoError(t, config.download(context.Background(), server.URL+"/ok", out))
	payload, err := os.ReadFile(out)
	require.NoError(t, err)
	require.Equal(t, "default client blob", string(payload))
}

// statOKVerifyBinary accepts any existing file as a "working" binary: the
// fake bundle payloads double as markers.
func statOKVerifyBinary(path string) error {
	if _, err := os.Stat(path); err != nil {
		return errors.New("missing")
	}
	return nil
}

// writeBundleFixture materializes an image-bundle dir with the fake
// assets and a real SHA256SUMS manifest (digests of the actual bytes).
func writeBundleFixture(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{
		"firecracker": []byte("fake firecracker binary"),
		"jailer":      []byte("fake jailer binary"),
	}
	manifest := &strings.Builder{}
	for _, name := range []string{"firecracker", "jailer"} {
		payload := files[name]
		if err := os.WriteFile(filepath.Join(dir, name), payload, 0o755); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(manifest, "%x  %s\n", sha256.Sum256(payload), name)
	}
	if err := os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(manifest.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// mustGlob is filepath.Glob for assertions.
func mustGlob(t *testing.T, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(pattern)
	require.NoError(t, err)
	return matches
}

func TestAssetEnsureInstallsFromBundle(t *testing.T) {
	if _, err := assetArch(); err != nil {
		t.Skipf("asset install only runs on supported arch: %v", err)
	}
	// The bundle is only served under stock pins (stock version, no
	// ReleaseBase override), so the config below must keep both. The
	// content assertions are the zero-network proof: a fallback to the
	// real release host would install different bytes.
	bundle := filepath.Join(t.TempDir(), "bundle")
	writeBundleFixture(t, bundle)
	dir := filepath.Join(t.TempDir(), "fc")
	config := AssetConfig{
		Dir:          dir,
		BundleDir:    bundle,
		VerifyBinary: statOKVerifyBinary,
	}
	require.NoError(t, config.Ensure(context.Background()))
	for _, asset := range []struct {
		name string
		want []byte
	}{
		{name: "firecracker", want: []byte("fake firecracker binary")},
		{name: "jailer", want: []byte("fake jailer binary")},
	} {
		info, err := os.Stat(filepath.Join(dir, asset.name))
		require.NoError(t, err, asset.name)
		require.NotZero(t, info.Size(), asset.name)
		installed, err := os.ReadFile(filepath.Join(dir, asset.name))
		require.NoError(t, err, asset.name)
		require.Equal(t, asset.want, installed, asset.name)
	}
	require.Empty(t, mustGlob(t, filepath.Join(dir, "*.download")), "no partial files may remain")
}

func TestAssetEnsureFallsBackToDownloadWhenBundleMissing(t *testing.T) {
	if _, err := assetArch(); err != nil {
		t.Skipf("asset install only runs on supported arch: %v", err)
	}
	// A missing bundle (bare-process run) must not fail Ensure.
	server := serveAssets(t)
	config := AssetConfig{
		Dir:          filepath.Join(t.TempDir(), "fc"),
		BundleDir:    filepath.Join(t.TempDir(), "no-such-bundle"),
		FCVersion:    "v1.16.1",
		ReleaseBase:  server.URL,
		VerifyBinary: statOKVerifyBinary,
	}
	require.NoError(t, config.Ensure(context.Background()))
	for _, name := range []string{"firecracker", "jailer"} {
		require.FileExists(t, filepath.Join(config.Dir, name))
	}
}

func TestBundleFallsBackOnDigestMismatch(t *testing.T) {
	// A tampered bundle file is refused; intact files still install.
	bundle := filepath.Join(t.TempDir(), "bundle")
	writeBundleFixture(t, bundle)
	if err := os.WriteFile(filepath.Join(bundle, "firecracker"), []byte("tampered"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "fc")
	config := AssetConfig{Dir: dir, BundleDir: bundle, VerifyBinary: statOKVerifyBinary}
	err := config.installFromBundle(dir)
	require.ErrorContains(t, err, "sha256 mismatch")
	require.FileExists(t, filepath.Join(dir, "jailer"), "intact files still install")
	require.NoFileExists(t, filepath.Join(dir, "firecracker"))
	require.Empty(t, mustGlob(t, filepath.Join(dir, "*.download")))
}

func TestBundleGating(t *testing.T) {
	// A custom FCVersion gates the whole bundle out (the download path
	// serves the pinned-away binaries).
	bundle := filepath.Join(t.TempDir(), "bundle")
	writeBundleFixture(t, bundle)

	customVersion := AssetConfig{
		Dir:          filepath.Join(t.TempDir(), "fc-version"),
		BundleDir:    bundle,
		FCVersion:    "v1.17.0",
		VerifyBinary: statOKVerifyBinary,
	}
	require.NoError(t, customVersion.installFromBundle(customVersion.Dir))
	require.NoFileExists(t, filepath.Join(customVersion.Dir, "firecracker"))
	require.NoFileExists(t, filepath.Join(customVersion.Dir, "jailer"))
}

func TestBundleMissingManifestIsAnError(t *testing.T) {
	config := AssetConfig{
		Dir:          filepath.Join(t.TempDir(), "fc"),
		BundleDir:    t.TempDir(),
		VerifyBinary: statOKVerifyBinary,
	}
	require.ErrorContains(t, config.installFromBundle(config.Dir), "SHA256SUMS")
}

func TestParseSHA256SumsRejectsShortDigest(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "SHA256SUMS")
	if err := os.WriteFile(path, []byte("deadbeef  firecracker\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := parseSHA256Sums(path)
	require.ErrorContains(t, err, "SHA256SUMS line 1: digest must be 64 lowercase hex characters")
}

func TestBundlePinsMatchGoDefaults(t *testing.T) {
	payload, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "firecrackervmm", "releases.json"))
	require.NoError(t, err)
	catalog, err := firecrackervmm.ParseCatalog(payload)
	require.NoError(t, err)
	require.Equal(t, DefaultFCVersion, "v"+catalog.LegacyVersion)
}

func versionBundleFixture(t *testing.T) string {
	t.Helper()
	bundle := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "catalog.json"), []byte(`{"schemaVersion":1,"legacyVersion":"1.16.1","versions":["1.16.1","1.17.0"]}`), 0o644))
	for _, version := range []string{"1.16.1", "1.17.0"} {
		dir := filepath.Join(bundle, "versions", version)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		var sums strings.Builder
		for _, name := range []string{"firecracker", "jailer"} {
			program := "Firecracker"
			if name == "jailer" {
				program = "Jailer"
			}
			raw := []byte("#!/bin/sh\necho '" + program + " v" + version + "'\n")
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), raw, 0o755))
			fmt.Fprintf(&sums, "%x  %s\n", sha256.Sum256(raw), name)
		}
		require.NoError(t, os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(sums.String()), 0o644))
	}
	return bundle
}

func TestVersionedAssetsAtomicAndImmutable(t *testing.T) {
	bundle, dir := versionBundleFixture(t), t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "firecracker"), []byte("legacy"), 0o755))
	c := AssetConfig{Dir: dir, BundleDir: bundle}
	var wg sync.WaitGroup
	failures := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); failures <- c.installVersionedBundle(t.Context()) }()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	require.FileExists(t, filepath.Join(dir, "catalog.json"))
	for _, v := range []string{"1.16.1", "1.17.0"} {
		require.FileExists(t, filepath.Join(dir, "versions", v, "firecracker"))
		require.FileExists(t, filepath.Join(dir, "versions", v, "jailer"))
	}
	old, err := os.ReadFile(filepath.Join(dir, "firecracker"))
	require.NoError(t, err)
	require.Equal(t, "legacy", string(old))
	require.Empty(t, mustGlob(t, filepath.Join(dir, "versions", ".install-*")))
	changed := filepath.Join(dir, "versions", "1.17.0", "firecracker")
	require.NoError(t, os.WriteFile(changed, []byte("changed"), 0o755))
	require.ErrorContains(t, c.installVersionedBundle(t.Context()), "checksum mismatch")
	raw, err := os.ReadFile(changed)
	require.NoError(t, err)
	require.Equal(t, "changed", string(raw), "never overwrite a live version")
}

func TestVersionedAssetsRejectIncompleteAndWrongVersion(t *testing.T) {
	for _, scenario := range []string{"missing-jailer", "wrong-version", "symlink", "cancelled"} {
		t.Run(scenario, func(t *testing.T) {
			bundle, dir := versionBundleFixture(t), t.TempDir()
			c := AssetConfig{Dir: dir, BundleDir: bundle}
			source := filepath.Join(bundle, "versions", "1.17.0")
			ctx := t.Context()
			switch scenario {
			case "missing-jailer":
				require.NoError(t, os.Remove(filepath.Join(source, "jailer")))
			case "wrong-version":
				raw := []byte("#!/bin/sh\necho 'Jailer v1.16.1'\n")
				require.NoError(t, os.WriteFile(filepath.Join(source, "jailer"), raw, 0o755))
				fc, err := os.ReadFile(filepath.Join(source, "firecracker"))
				require.NoError(t, err)
				sums := fmt.Sprintf("%x  firecracker\n%x  jailer\n", sha256.Sum256(fc), sha256.Sum256(raw))
				require.NoError(t, os.WriteFile(filepath.Join(source, "SHA256SUMS"), []byte(sums), 0o644))
			case "symlink":
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "versions"), 0o755))
				require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(dir, "versions", "1.17.0")))
			case "cancelled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			require.Error(t, c.installVersionedBundle(ctx))
			require.NoFileExists(t, filepath.Join(dir, "catalog.json"))
			require.NoFileExists(t, filepath.Join(dir, "versions", "1.17.0", "firecracker"))
			require.Empty(t, mustGlob(t, filepath.Join(dir, "versions", ".install-*")))
		})
	}
}
