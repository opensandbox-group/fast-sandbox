package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

func TestSanitizeFileName(t *testing.T) {
	cases := map[string]string{
		"redis:6.2.1_rootfs":    "redis_6.2.1_rootfs",
		"redis:6.2.1_snapfiles": "redis_6.2.1_snapfiles",
		"6.2.1_obd":             "6.2.1_obd",
		"sha256:ab/cd":          "sha256_ab_cd",
		"already-safe_1.2":      "already-safe_1.2",
	}
	for input, want := range cases {
		if got := sanitizeFileName(input); got != want {
			t.Errorf("sanitizeFileName(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestSourceManifestName(t *testing.T) {
	if got := sourceManifestName("6.2.1_obd"); got != "source-6.2.1_obd.json" {
		t.Errorf("tag-derived name = %q", got)
	}
	digestRef := "sha256:" + strings.Repeat("ab", 32)
	got := sourceManifestName(digestRef)
	if !strings.HasPrefix(got, "source-sha256_") || !strings.HasSuffix(got, ".json") {
		t.Errorf("digest-derived name = %q", got)
	}
}

func TestStagedArtifactLayout(t *testing.T) {
	outputDir := t.TempDir()
	staging, final, err := createStagedArtifactLayout(outputDir, "redis_7.2.4")
	if err != nil {
		t.Fatal(err)
	}
	if staging.root == final.root || filepath.Dir(staging.root) != outputDir {
		t.Fatalf("staging=%q final=%q", staging.root, final.root)
	}
	if err := os.WriteFile(staging.manifestPath("source.json"), []byte("manifest"), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(final.root); !os.IsNotExist(err) {
		t.Fatalf("final artifact exists before publish: %v", err)
	}
	if err := publishArtifactLayout(staging, final); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(final.manifestPath("source.json")); err != nil {
		t.Fatalf("published file: %v", err)
	}
	if _, _, err := createStagedArtifactLayout(outputDir, "redis_7.2.4"); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("existing artifact must not be replaced: %v", err)
	}

	staging, final, err = createStagedArtifactLayout(outputDir, "redis_7.2.5")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(staging.root) })
	if err := os.Mkdir(final.root, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := publishArtifactLayout(staging, final); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("publish race must not replace destination: %v", err)
	}
	if _, err := os.Stat(staging.root); err != nil {
		t.Fatalf("failed publish removed staging artifact: %v", err)
	}
}

func TestInstallBytes(t *testing.T) {
	layout := artifactLayout{root: t.TempDir()}
	payload := []byte(`{"architecture":"amd64","os":"linux"}`)

	desc, err := layout.installBytes(payload, ocispec.MediaTypeImageConfig)
	if err != nil {
		t.Fatalf("installBytes: %v", err)
	}
	if desc.MediaType != ocispec.MediaTypeImageConfig {
		t.Errorf("mediaType = %q", desc.MediaType)
	}
	if desc.Digest != sha256Digest(payload) || desc.Size != int64(len(payload)) {
		t.Errorf("descriptor = %s/%d", desc.Digest, desc.Size)
	}
	stored, err := os.ReadFile(layout.blobPath(desc.Digest))
	if err != nil || !bytes.Equal(stored, payload) {
		t.Errorf("stored blob mismatch: %v", err)
	}

	// Re-installing the same payload reuses the blob and stays idempotent.
	again, err := layout.installBytes(payload, ocispec.MediaTypeImageConfig)
	if err != nil || again.Digest != desc.Digest || again.Size != desc.Size || again.MediaType != desc.MediaType {
		t.Errorf("idempotent install: %+v vs %+v, %v", again, desc, err)
	}

	corrupt := bytes.Repeat([]byte("x"), len(payload))
	if err := os.WriteFile(layout.blobPath(desc.Digest), corrupt, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.installBytes(payload, ocispec.MediaTypeImageConfig); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Fatalf("same-size corrupted blob must fail: %v", err)
	}
}

func TestInstallFile(t *testing.T) {
	layout := artifactLayout{root: t.TempDir()}
	source := filepath.Join(t.TempDir(), "committed.layer")
	payload := bytes.Repeat([]byte("lsmt"), 4096)
	if err := os.WriteFile(source, payload, 0o640); err != nil {
		t.Fatal(err)
	}

	annotations := map[string]string{overlaybdBlobDigestAnnot: "placeholder"}
	desc, err := layout.installFile(source, overlaybdPlainLayerMediaType, annotations, "")
	if err != nil {
		t.Fatalf("installFile: %v", err)
	}
	if desc.Digest != sha256Digest(payload) || desc.Size != int64(len(payload)) {
		t.Errorf("descriptor = %s/%d, want content digest", desc.Digest, desc.Size)
	}
	if desc.Annotations[overlaybdBlobDigestAnnot] != "placeholder" {
		t.Errorf("annotations not propagated: %+v", desc.Annotations)
	}
	stored, err := os.ReadFile(layout.blobPath(desc.Digest))
	if err != nil || !bytes.Equal(stored, payload) {
		t.Errorf("stored blob mismatch: %v", err)
	}
}

func TestInstallFileRenamesInPlaceOnSameFilesystem(t *testing.T) {
	parent := t.TempDir()
	layout := artifactLayout{root: filepath.Join(parent, "artifacts")}
	source := filepath.Join(parent, "work.zfile")
	payload := bytes.Repeat([]byte("zfile"), 4096)
	if err := os.WriteFile(source, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}

	desc, err := layout.installFile(source, overlaybdZfileLayerMediaType, nil, "")
	if err != nil {
		t.Fatalf("installFile: %v", err)
	}
	if _, err := os.Stat(source); !os.IsNotExist(err) {
		t.Fatalf("same-filesystem installFile should move source, stat err=%v", err)
	}
	afterInfo, err := os.Stat(layout.blobPath(desc.Digest))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(beforeInfo, afterInfo) {
		t.Fatalf("same-filesystem installFile copied instead of renaming in place")
	}
	if afterInfo.Mode().Perm() != 0o600 {
		t.Fatalf("blob mode = %o, want 0600", afterInfo.Mode().Perm())
	}
}

func TestInstallFileWithDigestSkipsRehashOnSameFilesystem(t *testing.T) {
	parent := t.TempDir()
	layout := artifactLayout{root: filepath.Join(parent, "artifacts")}
	source := filepath.Join(parent, "work.zfile")
	payload := []byte("precomputed-digest-payload")
	if err := os.WriteFile(source, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}

	precomputed := digest.FromString("distinct-precomputed-digest")
	desc, err := layout.installFile(source, overlaybdZfileLayerMediaType, nil, precomputed)
	if err != nil {
		t.Fatalf("installFile: %v", err)
	}
	if desc.Digest != precomputed || desc.Size != int64(len(payload)) {
		t.Fatalf("got digest=%s size=%d, want %s / %d", desc.Digest, desc.Size, precomputed, len(payload))
	}
	afterInfo, err := os.Stat(layout.blobPath(precomputed))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(beforeInfo, afterInfo) {
		t.Fatalf("installFile copied instead of renaming in place")
	}

	badSource := filepath.Join(parent, "bad.zfile")
	if err := os.WriteFile(badSource, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.installFile(badSource, overlaybdZfileLayerMediaType, nil, "sha256:not-hex"); err == nil {
		t.Fatalf("expected error for invalid precomputed digest")
	}
}

func TestImportVerifiedFile(t *testing.T) {
	parent := t.TempDir()
	layout := artifactLayout{root: filepath.Join(parent, "artifacts")}
	source := filepath.Join(parent, "overlaybd.commit")
	payload := []byte("converted native layer")
	if err := os.WriteFile(source, payload, 0o640); err != nil {
		t.Fatal(err)
	}
	srcInfo, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	desc := ocispec.Descriptor{
		MediaType: overlaybdPlainLayerMediaType,
		Digest:    sha256Digest(payload),
		Size:      int64(len(payload)),
	}
	if err := layout.importVerifiedFile(source, desc); err != nil {
		t.Fatalf("importVerifiedFile: %v", err)
	}
	if err := layout.checkBlob(desc); err != nil {
		t.Fatalf("imported blob: %v", err)
	}
	blobInfo, err := os.Stat(layout.blobPath(desc.Digest))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(srcInfo, blobInfo) {
		t.Fatalf("same-filesystem importVerifiedFile should hardlink source inode")
	}

	bad := desc
	bad.Size++
	if err := layout.importVerifiedFile(source, bad); err == nil || !strings.Contains(err.Error(), "size") {
		t.Fatalf("size mismatch error = %v", err)
	}

	// Cross-filesystem fallback copies and hashes in a single pass.
	copyLayout := artifactLayout{root: t.TempDir()}
	copyPayload := bytes.Repeat([]byte("cross-fs-converted-layer"), 128)
	copySource := filepath.Join(t.TempDir(), "crossfs.commit")
	if err := os.WriteFile(copySource, copyPayload, 0o640); err != nil {
		t.Fatal(err)
	}
	copyDesc := ocispec.Descriptor{
		MediaType: overlaybdPlainLayerMediaType,
		Digest:    sha256Digest(copyPayload),
		Size:      int64(len(copyPayload)),
	}
	failLink := func(string, string) error { return syscall.EXDEV }
	if err := copyLayout.importVerifiedFileWithLink(copySource, copyDesc, failLink); err != nil {
		t.Fatalf("importVerifiedFile cross-FS fallback: %v", err)
	}
	if err := copyLayout.checkBlob(copyDesc); err != nil {
		t.Fatalf("cross-FS imported blob: %v", err)
	}
	copySrcInfo, err := os.Stat(copySource)
	if err != nil {
		t.Fatal(err)
	}
	copyBlobInfo, err := os.Stat(copyLayout.blobPath(copyDesc.Digest))
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(copySrcInfo, copyBlobInfo) {
		t.Fatalf("cross-FS fallback must create an independent file")
	}

	// Corrupt payload on cross-FS fallback must fail without committing a blob or leaking temp files.
	corruptLayout := artifactLayout{root: t.TempDir()}
	wrongDesc := ocispec.Descriptor{
		MediaType: overlaybdPlainLayerMediaType,
		Digest:    sha256Digest(bytes.Repeat([]byte("x"), len(copyPayload))),
		Size:      int64(len(copyPayload)),
	}
	if err := corruptLayout.importVerifiedFileWithLink(copySource, wrongDesc, failLink); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Fatalf("corrupt cross-FS fallback error = %v, want digest mismatch", err)
	}
	entries, err := os.ReadDir(corruptLayout.blobDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("corrupt cross-FS import left files in blobDir: %v", entries)
	}
}

func TestMinimalImageConfig(t *testing.T) {
	payload := minimalImageConfig()
	var parsed struct {
		Architecture string `json:"architecture"`
		OS           string `json:"os"`
		Rootfs       struct {
			Type    string   `json:"type"`
			DiffIDs []string `json:"diff_ids"`
		} `json:"rootfs"`
	}
	if err := json.Unmarshal(payload, &parsed); err != nil {
		t.Fatalf("config must be valid JSON: %v", err)
	}
	if parsed.Architecture != runtime.GOARCH || parsed.OS != "linux" {
		t.Errorf("platform = %s/%s", parsed.OS, parsed.Architecture)
	}
	if parsed.Rootfs.Type != "layers" || len(parsed.Rootfs.DiffIDs) != 0 {
		t.Errorf("rootfs = %+v; block-device layers carry no diff_ids", parsed.Rootfs)
	}
}

func TestAssembleManifest(t *testing.T) {
	layout := artifactLayout{root: t.TempDir()}
	configDesc, err := layout.installBytes(minimalImageConfig(), ocispec.MediaTypeImageConfig)
	if err != nil {
		t.Fatal(err)
	}
	layers := []ocispec.Descriptor{
		{MediaType: overlaybdZfileLayerMediaType, Digest: sha256Digest([]byte("l1")), Size: 2},
		{MediaType: overlaybdZfileLayerMediaType, Digest: sha256Digest([]byte("l2")), Size: 2},
	}

	payload, desc, err := assembleManifest(configDesc, layers, nil)
	if err != nil {
		t.Fatalf("assembleManifest: %v", err)
	}
	if desc.MediaType != ocispec.MediaTypeImageManifest {
		t.Errorf("manifest mediaType = %q", desc.MediaType)
	}
	if desc.Digest != sha256Digest(payload) || desc.Size != int64(len(payload)) {
		t.Errorf("manifest descriptor does not match payload: %s/%d", desc.Digest, desc.Size)
	}

	var parsed ocispec.Manifest
	if err := json.Unmarshal(payload, &parsed); err != nil {
		t.Fatalf("manifest JSON: %v", err)
	}
	if parsed.SchemaVersion != 2 || parsed.MediaType != ocispec.MediaTypeImageManifest {
		t.Errorf("schemaVersion/mediaType = %d/%q", parsed.SchemaVersion, parsed.MediaType)
	}
	if len(parsed.Layers) != 2 || parsed.Layers[0].Digest != layers[0].Digest || parsed.Layers[1].Digest != layers[1].Digest {
		t.Errorf("layer order not preserved: %+v", parsed.Layers)
	}
	if parsed.Config.Digest != configDesc.Digest {
		t.Errorf("config descriptor = %s", parsed.Config.Digest)
	}
}

func TestWriteLayoutIndex(t *testing.T) {
	layout := artifactLayout{root: t.TempDir()}
	if err := layout.ensure(); err != nil {
		t.Fatal(err)
	}
	index := layoutIndex{
		SourceRef: "registry.hub.docker.com/overlaybd/redis:6.2.1_obd",
		SourceManifest: layoutIndexEntry{
			Name:           "registry.hub.docker.com/overlaybd/redis:6.2.1_obd",
			ManifestFile:   "source-6.2.1_obd.json",
			ManifestDigest: "sha256:" + strings.Repeat("11", 32),
		},
		Images: []layoutIndexEntry{
			{Name: "redis:6.2.1_rootfs", ManifestFile: "redis_6.2.1_rootfs.json", ManifestDigest: "sha256:" + strings.Repeat("22", 32)},
			{Name: "redis:6.2.1_snapfiles", ManifestFile: "redis_6.2.1_snapfiles.json", ManifestDigest: "sha256:" + strings.Repeat("33", 32)},
		},
	}
	if err := layout.writeLayoutIndex(index); err != nil {
		t.Fatalf("writeLayoutIndex: %v", err)
	}

	payload, err := os.ReadFile(filepath.Join(layout.manifestDir(), layoutIndexName))
	if err != nil {
		t.Fatalf("read index.json: %v", err)
	}
	var parsed layoutIndex
	if err := json.Unmarshal(payload, &parsed); err != nil {
		t.Fatalf("index.json must be valid JSON: %v", err)
	}
	if parsed.SchemaVersion != layoutIndexSchemaVersion {
		t.Errorf("schema_version = %d, want %d", parsed.SchemaVersion, layoutIndexSchemaVersion)
	}
	if parsed.SourceRef != index.SourceRef || len(parsed.Images) != 2 {
		t.Errorf("index round-trip mismatch: %+v", parsed)
	}
	if parsed.Images[0].ManifestFile != "redis_6.2.1_rootfs.json" ||
		parsed.Images[1].ManifestDigest != "sha256:"+strings.Repeat("33", 32) {
		t.Errorf("image entries mismatch: %+v", parsed.Images)
	}
}

// installValidPair installs a config blob and one layer blob, returning the
// assembled manifest referencing both.
func installValidPair(t *testing.T, layout artifactLayout) []byte {
	t.Helper()
	configDesc, err := layout.installBytes(minimalImageConfig(), ocispec.MediaTypeImageConfig)
	if err != nil {
		t.Fatal(err)
	}
	layerDesc, err := layout.installBytes([]byte("sealed layer bytes"), overlaybdZfileLayerMediaType)
	if err != nil {
		t.Fatal(err)
	}
	manifest, _, err := assembleManifest(configDesc, []ocispec.Descriptor{layerDesc}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestValidateLayout(t *testing.T) {
	layout := artifactLayout{root: t.TempDir()}
	manifest := installValidPair(t, layout)
	if err := layout.validateLayout(manifest); err != nil {
		t.Fatalf("complete layout must validate: %v", err)
	}

	// Parse the manifest back to locate the layer blob for tampering.
	var parsed ocispec.Manifest
	if err := json.Unmarshal(manifest, &parsed); err != nil {
		t.Fatal(err)
	}
	layerPath := layout.blobPath(parsed.Layers[0].Digest)

	// Missing blob.
	if err := os.Remove(layerPath); err != nil {
		t.Fatal(err)
	}
	if err := layout.validateLayout(manifest); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Errorf("missing blob must fail: %v", err)
	}

	// Size mismatch (shorter than recorded).
	if err := os.WriteFile(layerPath, []byte("xy"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := layout.validateLayout(manifest); err == nil || !strings.Contains(err.Error(), "size") {
		t.Errorf("size mismatch must fail: %v", err)
	}

	// Same length, corrupted content: digest mismatch.
	corrupt := bytes.Repeat([]byte("z"), len("sealed layer bytes"))
	if err := os.WriteFile(layerPath, corrupt, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := layout.validateLayout(manifest); err == nil || !strings.Contains(err.Error(), "content digest") {
		t.Errorf("digest mismatch must fail: %v", err)
	}

	// Manifest JSON that cannot be parsed fails fast.
	if err := layout.validateLayout([]byte("{not json")); err == nil {
		t.Error("unparseable manifest must fail")
	}
}

func TestTemplatePairValidatesLocalLayersBeforeIndex(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{false: "complete", true: "missing-rootfs"}[missing], func(t *testing.T) {
			layout, _, err := createStagedArtifactLayout(t.TempDir(), "build")
			if err != nil {
				t.Fatal(err)
			}
			base, err := layout.installBytes([]byte("rootfs base"), overlaybdPlainLayerMediaType)
			require.NoError(t, err)
			rootUpper, err := layout.installBytes([]byte("sealed rootfs upper"), overlaybdZfileLayerMediaType)
			require.NoError(t, err)
			snapLayer, err := layout.installBytes([]byte("sealed snapfiles"), overlaybdZfileLayerMediaType)
			require.NoError(t, err)
			names, err := parseOutput("build:test")
			if err != nil {
				t.Fatal(err)
			}
			if missing {
				if err := os.Remove(layout.blobPath(rootUpper.Digest)); err != nil {
					t.Fatal(err)
				}
			}
			config, err := layout.installBytes(minimalImageConfig(), ocispec.MediaTypeImageConfig)
			if err != nil {
				t.Fatal(err)
			}
			raw, desc, err := assembleManifest(config, []ocispec.Descriptor{base}, nil)
			if err != nil {
				t.Fatal(err)
			}
			source := fetchedImage{ManifestPath: layout.manifestPath("source.json"), ManifestDesc: desc}
			if err := os.WriteFile(source.ManifestPath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			pair, err := writeTemplatePair(layout, names, []ocispec.Descriptor{base, rootUpper}, snapLayer, "source:test", &source, 2)
			if missing {
				if err == nil {
					t.Fatal("missing local layer must fail")
				}
				if _, err := os.Stat(layout.manifestPath("index.json")); !os.IsNotExist(err) {
					t.Fatalf("invalid layout was indexed: %v", err)
				}
				return
			}
			require.NoError(t, err)
			rootfs, err := layout.readBuildImage(names.rootfsName(), pair.rootfs)
			require.NoError(t, err)
			require.Equal(t, []OverlayBDBSConfigLower{{File: layout.blobPath(base.Digest)}, {File: layout.blobPath(rootUpper.Digest)}}, localLowers(rootfs))
			snapfiles, err := layout.readBuildImage(names.snapfilesName(), pair.snapfiles)
			require.NoError(t, err)
			require.Equal(t, []OverlayBDBSConfigLower{{File: layout.blobPath(snapLayer.Digest)}}, localLowers(snapfiles))
			_, err = layout.readBuildImage(names.rootfsName(), pair.snapfiles)
			require.ErrorContains(t, err, "digest mismatch")
			require.ErrorContains(t, err, templateManifestName(names.rootfsName()))
		})
	}
}
