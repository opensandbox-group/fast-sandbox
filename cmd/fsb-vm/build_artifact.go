package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"syscall"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// This file owns the local artifact layout produced by `fsb-vm build`:
//
//	<output-dir>/
//	  blobs/sha256/<source layer digests + committed layers + config>
//	  manifest/<source-manifest>.json
//	          <name>_<tag>_rootfs.json
//	          <name>_<tag>_snapfiles.json
//	          index.json
//
// The layout is self-contained: every blob referenced by the two generated
// manifests exists under blobs/sha256/, so a later push step can upload the
// pair to any registry straight from this directory.

const (
	blobsDirName    = "blobs"
	sha256DirName   = "sha256"
	manifestDirName = "manifest"
	layoutIndexName = "index.json"
)

// artifactLayout addresses the output directories of one build.
type artifactLayout struct {
	root string
}

func (l artifactLayout) blobDir() string {
	return filepath.Join(l.root, blobsDirName, sha256DirName)
}

func (l artifactLayout) manifestDir() string {
	return filepath.Join(l.root, manifestDirName)
}

// blobPath maps a previously validated sha256 digest to its blob file.
func (l artifactLayout) blobPath(d digest.Digest) string {
	return filepath.Join(l.blobDir(), d.Encoded())
}

func validateSHA256Descriptor(desc ocispec.Descriptor, label string) error {
	if err := desc.Digest.Validate(); err != nil {
		return fmt.Errorf("%s has invalid digest %q: %w", label, desc.Digest, err)
	}
	if desc.Digest.Algorithm() != digest.SHA256 {
		return fmt.Errorf("%s uses unsupported digest algorithm %q (%s)", label, desc.Digest.Algorithm(), desc.Digest)
	}
	if desc.Size < 0 {
		return fmt.Errorf("%s has negative size %d", label, desc.Size)
	}
	return nil
}

// manifestPath maps a manifest file name into the manifest dir.
func (l artifactLayout) manifestPath(name string) string {
	return filepath.Join(l.manifestDir(), name)
}

// ensure creates the blob and manifest directories.
func (l artifactLayout) ensure() error {
	if err := os.MkdirAll(l.blobDir(), 0o750); err != nil {
		return fmt.Errorf("create blob directory: %w", err)
	}
	if err := os.MkdirAll(l.manifestDir(), 0o750); err != nil {
		return fmt.Errorf("create manifest directory: %w", err)
	}
	return nil
}

func createStagedArtifactLayout(outputDir, name string) (artifactLayout, artifactLayout, error) {
	if err := os.MkdirAll(outputDir, 0o750); err != nil {
		return artifactLayout{}, artifactLayout{}, fmt.Errorf("create artifact output directory: %w", err)
	}
	final := artifactLayout{root: filepath.Join(outputDir, name)}
	if _, err := os.Lstat(final.root); err == nil {
		return artifactLayout{}, artifactLayout{}, fmt.Errorf("artifact output %s already exists", final.root)
	} else if !os.IsNotExist(err) {
		return artifactLayout{}, artifactLayout{}, fmt.Errorf("check artifact output %s: %w", final.root, err)
	}
	stagingRoot, err := os.MkdirTemp(outputDir, "."+name+".tmp-")
	if err != nil {
		return artifactLayout{}, artifactLayout{}, fmt.Errorf("create artifact staging directory: %w", err)
	}
	staging := artifactLayout{root: stagingRoot}
	if err := staging.ensure(); err != nil {
		_ = os.RemoveAll(stagingRoot)
		return artifactLayout{}, artifactLayout{}, err
	}
	return staging, final, nil
}

func publishArtifactLayout(staging, final artifactLayout) error {
	if err := renameNoReplace(staging.root, final.root); err != nil {
		if errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
			return fmt.Errorf("artifact output %s already exists", final.root)
		}
		return fmt.Errorf("publish artifact %s: %w", final.root, err)
	}
	return nil
}

// unsafeNameChars matches every character not allowed in artifact file names.
var unsafeNameChars = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// sanitizeFileName turns an image name (redis:6.2.1_rootfs) into a safe
// manifest file name (redis_6.2.1_rootfs).
func sanitizeFileName(name string) string {
	return unsafeNameChars.ReplaceAllString(name, "_")
}

func templateManifestName(name string) string {
	return sanitizeFileName(name) + ".json"
}

// readBuildImage is limited to the just-written build manifests and their
// known digests. writeTemplatePairLayers already verified their local blobs.
func (l artifactLayout) readBuildImage(name string, expected digest.Digest) (fetchedImage, error) {
	path := l.manifestPath(templateManifestName(name))
	raw, err := os.ReadFile(path)
	if err != nil {
		return fetchedImage{}, fmt.Errorf("read build manifest %s: %w", path, err)
	}
	if actual := digest.FromBytes(raw); actual != expected {
		return fetchedImage{}, fmt.Errorf("build manifest %s digest mismatch: got %s, want %s", path, actual, expected)
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return fetchedImage{}, fmt.Errorf("decode build manifest %s: %w", path, err)
	}
	return fetchedImage{Layers: manifest.Layers, Layout: l}, nil
}

// sourceManifestName derives the stored file name of the downloaded source
// manifest from its reference (tag or digest).
func sourceManifestName(reference string) string {
	return "source-" + sanitizeFileName(reference) + ".json"
}

// installBytes writes payload as a blob addressed by its sha256 digest and
// returns the descriptor (with the given mediaType). The write is atomic.
func (l artifactLayout) installBytes(payload []byte, mediaType string) (ocispec.Descriptor, error) {
	sum := sha256.Sum256(payload)
	d := digest.NewDigestFromEncoded(digest.SHA256, hex.EncodeToString(sum[:]))
	desc := ocispec.Descriptor{MediaType: mediaType, Digest: d, Size: int64(len(payload))}
	final := l.blobPath(d)
	if _, err := os.Stat(final); err == nil {
		if err := checkFileDescriptor(final, desc); err != nil {
			return ocispec.Descriptor{}, fmt.Errorf("verify existing blob %s: %w", d, err)
		}
		return desc, nil
	} else if !os.IsNotExist(err) {
		return ocispec.Descriptor{}, fmt.Errorf("stat blob %s: %w", d, err)
	}
	if err := l.ensure(); err != nil {
		return ocispec.Descriptor{}, err
	}
	temp, err := os.CreateTemp(l.blobDir(), ".blob-*.tmp")
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("create temp blob: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if _, err := temp.Write(payload); err != nil {
		_ = temp.Close()
		return ocispec.Descriptor{}, fmt.Errorf("write temp blob: %w", err)
	}
	if err := temp.Close(); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("close temp blob: %w", err)
	}
	if err := os.Rename(tempName, final); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("commit blob %s: %w", final, err)
	}
	return desc, nil
}

// installFile moves srcPath into the blob store under its sha256 digest,
// skipping the local SHA-256 read pass on the same filesystem when knownDigest
// was streamed during production.
func (l artifactLayout) installFile(srcPath, mediaType string, annotations map[string]string, knownDigest digest.Digest) (ocispec.Descriptor, error) {
	if err := l.ensure(); err != nil {
		return ocispec.Descriptor{}, err
	}
	if knownDigest != "" && (knownDigest.Validate() != nil || knownDigest.Algorithm() != digest.SHA256) {
		return ocispec.Descriptor{}, fmt.Errorf("invalid precomputed digest %q", knownDigest)
	}
	var buf []byte
	if sameFilesystem(srcPath, l.blobDir()) {
		d, size, err := resolveBlobDigestAndSize(srcPath, knownDigest, &buf)
		if err != nil {
			return ocispec.Descriptor{}, err
		}
		_ = os.Chmod(srcPath, 0o600)
		final := l.blobPath(d)
		err = os.Rename(srcPath, final)
		if err == nil {
			return ocispec.Descriptor{
				MediaType:   mediaType,
				Digest:      d,
				Size:        size,
				Annotations: annotations,
			}, nil
		}
		if !errors.Is(err, syscall.EXDEV) {
			return ocispec.Descriptor{}, fmt.Errorf("commit blob %s: %w", final, err)
		}
	}
	if buf == nil {
		buf = make([]byte, 1<<20)
	}
	desc, err := l.copyInstallFile(srcPath, mediaType, annotations, buf)
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	if knownDigest != "" && desc.Digest != knownDigest {
		return ocispec.Descriptor{}, fmt.Errorf("copied blob digest %s does not match precomputed %s", desc.Digest, knownDigest)
	}
	return desc, nil
}

func resolveBlobDigestAndSize(srcPath string, knownDigest digest.Digest, buf *[]byte) (digest.Digest, int64, error) {
	if knownDigest != "" {
		info, err := os.Lstat(srcPath)
		if err != nil {
			return "", 0, fmt.Errorf("stat %s: %w", srcPath, err)
		}
		return knownDigest, info.Size(), nil
	}
	*buf = make([]byte, 1<<20)
	return hashFileWithBuffer(srcPath, *buf)
}

func sameFilesystem(srcPath, dstDir string) bool {
	srcInfo, err := os.Lstat(srcPath)
	if err != nil || !srcInfo.Mode().IsRegular() {
		return false
	}
	dstInfo, err := os.Stat(dstDir)
	if err != nil {
		return false
	}
	srcStat, ok1 := srcInfo.Sys().(*syscall.Stat_t)
	dstStat, ok2 := dstInfo.Sys().(*syscall.Stat_t)
	return ok1 && ok2 && srcStat.Dev == dstStat.Dev
}

func hashFileWithBuffer(path string, buf []byte) (digest.Digest, int64, error) {
	source, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("open %s: %w", path, err)
	}
	defer source.Close()
	hasher := sha256.New()
	size, err := io.CopyBuffer(hasher, source, buf)
	if err != nil {
		return "", 0, fmt.Errorf("read %s: %w", path, err)
	}
	return digest.NewDigestFromEncoded(digest.SHA256, hex.EncodeToString(hasher.Sum(nil))), size, nil
}

func (l artifactLayout) copyInstallFile(srcPath, mediaType string, annotations map[string]string, buf []byte) (ocispec.Descriptor, error) {
	source, err := os.Open(srcPath)
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("open %s: %w", srcPath, err)
	}
	defer source.Close()
	temp, err := os.CreateTemp(l.blobDir(), ".blob-*.tmp")
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("create temp blob: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	hasher := sha256.New()
	size, err := io.CopyBuffer(temp, io.TeeReader(source, hasher), buf)
	if err != nil {
		_ = temp.Close()
		return ocispec.Descriptor{}, fmt.Errorf("read %s: %w", srcPath, err)
	}
	if err := temp.Close(); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("close temp blob: %w", err)
	}
	d := digest.NewDigestFromEncoded(digest.SHA256, hex.EncodeToString(hasher.Sum(nil)))
	final := l.blobPath(d)
	if err := os.Rename(tempName, final); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("commit blob %s: %w", final, err)
	}
	return ocispec.Descriptor{
		MediaType:   mediaType,
		Digest:      d,
		Size:        size,
		Annotations: annotations,
	}, nil
}

func writeFileAtomic(path string, payload []byte, mode os.FileMode) error {
	return writeFileAtomicWithSync(path, payload, mode, true)
}

func writeFileAtomicNoSync(path string, payload []byte, mode os.FileMode) error {
	return writeFileAtomicWithSync(path, payload, mode, false)
}

func writeFileAtomicWithSync(path string, payload []byte, mode os.FileMode, syncDisk bool) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".write-*.tmp")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(mode); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(payload); err != nil {
		_ = temp.Close()
		return err
	}
	if syncDisk {
		if err := temp.Sync(); err != nil {
			_ = temp.Close()
			return err
		}
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(tempName, path)
}

func nextImportTempPath(dir string) (string, error) {
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("generate import temp name: %w", err)
	}
	return filepath.Join(dir, ".import-"+hex.EncodeToString(suffix[:])+".tmp"), nil
}

func verifyOpenFileDescriptor(file *os.File, info os.FileInfo, desc ocispec.Descriptor) error {
	if info.Size() != desc.Size {
		return fmt.Errorf("size %d, manifest records %d", info.Size(), desc.Size)
	}
	verifier := desc.Digest.Verifier()
	copied, err := io.Copy(verifier, file)
	if err != nil {
		return err
	}
	if copied != desc.Size {
		return fmt.Errorf("size %d, manifest records %d", copied, desc.Size)
	}
	if !verifier.Verified() {
		return fmt.Errorf("content digest does not match %s", desc.Digest)
	}
	return nil
}

func checkFileDescriptor(path string, desc ocispec.Descriptor) error {
	if err := validateSHA256Descriptor(desc, "blob descriptor"); err != nil {
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	return verifyOpenFileDescriptor(file, info, desc)
}

func (l artifactLayout) importVerifiedFile(srcPath string, desc ocispec.Descriptor) error {
	return l.importVerifiedFileWithLink(srcPath, desc, os.Link)
}

func (l artifactLayout) importVerifiedFileWithLink(srcPath string, desc ocispec.Descriptor, linkFn func(string, string) error) error {
	if err := validateSHA256Descriptor(desc, "blob descriptor"); err != nil {
		return fmt.Errorf("verify %s: %w", srcPath, err)
	}
	source, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("verify %s: %w", srcPath, err)
	}
	defer source.Close()
	srcInfo, err := source.Stat()
	if err != nil {
		return fmt.Errorf("verify %s: %w", srcPath, err)
	}
	if srcInfo.Size() != desc.Size {
		return fmt.Errorf("verify %s: size %d, manifest records %d", srcPath, srcInfo.Size(), desc.Size)
	}
	if err := l.ensure(); err != nil {
		return err
	}
	final := l.blobPath(desc.Digest)
	if _, err := os.Stat(final); err == nil {
		if err := verifyOpenFileDescriptor(source, srcInfo, desc); err != nil {
			return fmt.Errorf("verify %s: %w", srcPath, err)
		}
		return l.checkBlob(desc)
	} else if !os.IsNotExist(err) {
		return err
	}

	var tempName string
	var linkErr error
	for range 8 {
		tempName, err = nextImportTempPath(l.blobDir())
		if err != nil {
			return err
		}
		linkErr = linkFn(srcPath, tempName)
		if !errors.Is(linkErr, os.ErrExist) {
			break
		}
	}
	if linkErr == nil {
		return l.commitLinkedVerifiedFile(srcPath, tempName, final, source, srcInfo, desc)
	}
	return l.copyAndCommitVerifiedFile(srcPath, final, source, desc)
}

func (l artifactLayout) commitLinkedVerifiedFile(srcPath, tempName, final string, source *os.File, srcInfo os.FileInfo, desc ocispec.Descriptor) error {
	defer os.Remove(tempName)
	if err := verifyOpenFileDescriptor(source, srcInfo, desc); err != nil {
		return fmt.Errorf("verify %s: %w", srcPath, err)
	}
	dstInfo, err := os.Lstat(tempName)
	if err != nil {
		return err
	}
	// Skip a second full-file hash when the hardlink still pins the verified inode.
	if !os.SameFile(srcInfo, dstInfo) {
		if err := checkFileDescriptor(tempName, desc); err != nil {
			return fmt.Errorf("verify imported blob: %w", err)
		}
	} else if dstInfo.Size() != desc.Size {
		return fmt.Errorf("verify imported blob: size %d, manifest records %d", dstInfo.Size(), desc.Size)
	}
	if err := os.Rename(tempName, final); err != nil {
		return fmt.Errorf("commit blob %s: %w", final, err)
	}
	return nil
}

func (l artifactLayout) copyAndCommitVerifiedFile(srcPath, final string, source *os.File, desc ocispec.Descriptor) error {
	temp, err := os.CreateTemp(l.blobDir(), ".import-*.tmp")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(0o640); err != nil {
		_ = temp.Close()
		return err
	}
	verifier := desc.Digest.Verifier()
	copied, err := io.CopyBuffer(temp, io.TeeReader(source, verifier), make([]byte, 1<<20))
	if err != nil {
		_ = temp.Close()
		return err
	}
	if copied != desc.Size {
		_ = temp.Close()
		return fmt.Errorf("verify %s: size %d, manifest records %d", srcPath, copied, desc.Size)
	}
	if !verifier.Verified() {
		_ = temp.Close()
		return fmt.Errorf("verify %s: content digest does not match %s", srcPath, desc.Digest)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempName, final); err != nil {
		return fmt.Errorf("commit blob %s: %w", final, err)
	}
	return nil
}

// minimalImageConfig renders the generated config blob shared by both output
// manifests. The manifests describe block-device layers, not filesystem
// changesets, so diff_ids is intentionally empty.
func minimalImageConfig() []byte {
	payload, err := json.Marshal(map[string]any{
		"architecture": runtime.GOARCH,
		"os":           "linux",
		"config":       map[string]any{},
		"rootfs": map[string]any{
			"type":     "layers",
			"diff_ids": []string{},
		},
	})
	if err != nil {
		panic(err)
	}
	return payload
}

// assembleManifest builds an OCI image manifest JSON around the given layers
// and returns the serialized bytes plus the manifest's own descriptor.
func assembleManifest(configDesc ocispec.Descriptor, layers []ocispec.Descriptor, annotations map[string]string) ([]byte, ocispec.Descriptor, error) {
	manifest := ocispec.Manifest{
		Versioned:   specs.Versioned{SchemaVersion: 2},
		MediaType:   ocispec.MediaTypeImageManifest,
		Config:      configDesc,
		Layers:      layers,
		Annotations: annotations,
	}
	payload, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, ocispec.Descriptor{}, fmt.Errorf("marshal manifest: %w", err)
	}
	sum := sha256.Sum256(payload)
	desc := ocispec.Descriptor{
		MediaType: ocispec.MediaTypeImageManifest,
		Digest:    digest.NewDigestFromEncoded(digest.SHA256, hex.EncodeToString(sum[:])),
		Size:      int64(len(payload)),
	}
	return payload, desc, nil
}

// layoutIndexEntry records one manifest of the build output.
type layoutIndexEntry struct {
	Name           string `json:"name"`
	ManifestFile   string `json:"manifest_file"`
	ManifestDigest string `json:"manifest_digest"`
}

// layoutIndex is manifest/index.json: the contract consumed by the future
// ORAS push step to locate manifests and their blobs.
type layoutIndex struct {
	SchemaVersion             int                `json:"schema_version"`
	SourceRef                 string             `json:"source_ref"`
	SourceManifest            layoutIndexEntry   `json:"source_manifest"`
	Images                    []layoutIndexEntry `json:"images"`
	SnapfilesVirtualSizeBytes int64              `json:"snapfiles_vsize_bytes,omitempty"`
}

const layoutIndexSchemaVersion = 1

// writeLayoutIndex serializes the layout index atomically.
func (l artifactLayout) writeLayoutIndex(index layoutIndex) error {
	index.SchemaVersion = layoutIndexSchemaVersion
	payload, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal layout index: %w", err)
	}
	target := filepath.Join(l.manifestDir(), layoutIndexName)
	temp, err := os.CreateTemp(l.manifestDir(), ".index-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp index: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if _, err := temp.Write(payload); err != nil {
		_ = temp.Close()
		return fmt.Errorf("write temp index: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close temp index: %w", err)
	}
	if err := os.Rename(tempName, target); err != nil {
		return fmt.Errorf("commit layout index %s: %w", target, err)
	}
	return nil
}

// validateLayout checks that every blob referenced by the given manifests
// (config + layers) exists locally with the recorded digest and size.
func (l artifactLayout) validateLayout(manifests ...[]byte) error {
	for _, raw := range manifests {
		var manifest ocispec.Manifest
		if err := json.Unmarshal(raw, &manifest); err != nil {
			return fmt.Errorf("parse generated manifest: %w", err)
		}
		descriptors := append([]ocispec.Descriptor{manifest.Config}, manifest.Layers...)
		for _, desc := range descriptors {
			if err := l.checkBlob(desc); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkBlob verifies one blob exists with the expected size and digest.
func (l artifactLayout) checkBlob(desc ocispec.Descriptor) error {
	if err := validateSHA256Descriptor(desc, "blob descriptor"); err != nil {
		return err
	}
	path := l.blobPath(desc.Digest)
	if err := checkFileDescriptor(path, desc); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("blob %s missing: %w", desc.Digest, err)
		}
		return fmt.Errorf("blob %s: %w", desc.Digest, err)
	}
	return nil
}
