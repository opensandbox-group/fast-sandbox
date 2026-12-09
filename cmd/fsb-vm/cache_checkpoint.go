package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/spf13/cobra"
	"oras.land/oras-go/v2/registry"

	"fast-sandbox/internal/ocitemplate"
)

// Cache immutable OCI checkpoint metadata and layer blobs. Without --pin-dir,
// this runs after remote publication and moves staging blobs into the cache.
// With --pin-dir, it runs before remote push on prepared metadata, hardlinking
// blobs and manifests (Nlink >= 2) so staging stays intact for upload and LRU
// eviction skips in-flight Publishing entries.
func newCacheCheckpointCommand() *cobra.Command {
	var published, authFile, artifacts, pinDir, namespace string
	cmd := &cobra.Command{Use: "cache-checkpoint", Short: "Cache or pin prepared/published OCI checkpoint metadata and blobs", Hidden: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			raw, err := os.ReadFile(published)
			if err != nil {
				return err
			}
			var result ocitemplate.PublishedCheckpoint
			if err := json.Unmarshal(raw, &result); err != nil {
				return err
			}
			raw, err = os.ReadFile(authFile)
			if err != nil {
				return err
			}
			config, err := parseDockerConfig(string(raw))
			if err != nil {
				return err
			}
			if pinDir != "" {
				pinDir, err = filepath.Abs(pinDir)
				if err != nil {
					return err
				}
				return cacheCheckpointWithPinNamespace(cmd.Context(), &result, config, artifacts, pinDir, namespace)
			}
			return cacheCheckpoint(cmd.Context(), &result, config, artifacts)
		}}
	cmd.Flags().StringVar(&published, "published", "", "published immutable metadata file")
	cmd.Flags().StringVar(&authFile, "docker-auth-file", "", "restore credential file")
	cmd.Flags().StringVar(&artifacts, "artifacts", "", "local packed artifact directory")
	cmd.Flags().StringVar(&pinDir, "pin-dir", "", "optional staging directory to hardlink-pin cached manifests and blobs during upload")
	cmd.Flags().StringVar(&namespace, "namespace", "", "optional Sandbox namespace for Pod-private credential-rotation-resilient local publication index")
	for _, flag := range []string{"published", "docker-auth-file", "artifacts"} {
		_ = cmd.MarkFlagRequired(flag)
	}
	return cmd
}

func cacheCheckpoint(ctx context.Context, result *ocitemplate.PublishedCheckpoint, config dockerConfig, artifacts string) error {
	return cacheCheckpointWithPinNamespace(ctx, result, config, artifacts, "", "")
}

func manifestPinPath(pinDir, cachePath string) string {
	if pinDir == "" || cachePath == "" {
		return ""
	}
	return filepath.Join(pinDir, "manifests", filepath.Base(filepath.Dir(cachePath))+"_"+filepath.Base(cachePath))
}

func pinPublishedImageManifests(pair *ocitemplate.Pair, result *ocitemplate.PublishedCheckpoint, config dockerConfig, pinDir, namespace string) ([]string, error) {
	var createdPins []string
	for _, reference := range pair.ImageRefs() {
		imageRef, _ := parseRegistryReference(reference)
		path, err := createManifestCachePath(imageRef, config)
		if err != nil {
			return createdPins, err
		}
		pinPath := manifestPinPath(pinDir, path)
		if err := cacheImageManifestPinned(path, imageRef.Reference, result.Manifests[reference], pinPath); err != nil {
			return createdPins, err
		}
		if pinPath != "" {
			createdPins = append(createdPins, pinPath)
			if err := registerPinnedPublication(namespace, imageRef, "", pinPath); err != nil {
				return createdPins, err
			}
		}
	}
	return createdPins, nil
}

func cacheCheckpointWithPinNamespace(ctx context.Context, result *ocitemplate.PublishedCheckpoint, config dockerConfig, artifacts, pinDir, namespace string) (retErr error) {
	ref, err := parseRegistryReference(strings.TrimPrefix(result.Reference, ocitemplate.Prefix))
	if err != nil {
		return err
	}
	pair, err := templatePair(result.Metadata, ref)
	if err != nil {
		return err
	}
	publicationRef := pair.Snapfiles
	if pair.Metadata != nil {
		publicationRef = pair.Rootfs
	}
	if publicationRef != strings.TrimPrefix(result.Reference, ocitemplate.Prefix) {
		return fmt.Errorf("published checkpoint pair mismatch")
	}
	// Validate all manifests before writing metadata or requesting blob imports.
	layers, err := collectPublishedCheckpointLayers(pair, result)
	if err != nil {
		return err
	}
	requiredLocal, err := parseRequiredLocalBlobs(result.RequiredLocalBlobs)
	if err != nil {
		return err
	}
	// Sync checkpoint repository read credentials into overlaybd's global
	// cred.json so subsequent incremental packs on a live VM whose snapfiles
	// parent advanced into a separate checkpoint repository can pull remote
	// layers without 401.
	if global.credFile != "" && len(config.Auths) > 0 {
		handoff, err := overlaybdCredentials(config, pair.ImageRefs()...)
		if err != nil {
			return err
		}
		if err := mergeCredentials(global.credFile, handoff); err != nil {
			return err
		}
	}
	var createdPins []string
	defer func() {
		if retErr == nil {
			return
		}
		for _, pin := range createdPins {
			_ = os.Remove(pin)
		}
	}()
	imagePins, err := pinPublishedImageManifests(pair, result, config, pinDir, namespace)
	createdPins = append(createdPins, imagePins...)
	if err != nil {
		return err
	}
	if pair.Metadata != nil {
		configPin, configRef, err := cacheRootfsConfigPinned(ref, config, artifacts, result.Manifests[pair.Rootfs], pinDir)
		if err != nil {
			return err
		}
		if configPin != "" {
			createdPins = append(createdPins, configPin)
			if err := registerPinnedPublication(namespace, configRef, "", configPin); err != nil {
				return err
			}
		}
		return retainCheckpointLayersMode(ctx, layers, artifacts, pinDir, requiredLocal)
	}
	path, err := createManifestCachePath(ref, config)
	if err != nil {
		return err
	}
	templatePin := manifestPinPath(pinDir, path+".template")
	if err := cacheManifestFilePinned(path+".template", result.Metadata, templatePin); err != nil {
		return err
	}
	if templatePin != "" {
		createdPins = append(createdPins, templatePin)
		if err := registerPinnedPublication(namespace, ref, ".template", templatePin); err != nil {
			return err
		}
	}
	return retainCheckpointLayersMode(ctx, layers, artifacts, pinDir, requiredLocal)
}

func retainCheckpointLayersMode(ctx context.Context, layers []oci.Descriptor, artifacts, pinDir string, requiredLocal map[digest.Digest]bool) error {
	if pinDir == "" {
		return retainCheckpointLayers(ctx, layers, artifacts)
	}
	return retainCheckpointLayersWithPin(ctx, layers, artifacts, pinDir, requiredLocal)
}

func parseRequiredLocalBlobs(raw []string) (map[digest.Digest]bool, error) {
	required := make(map[digest.Digest]bool, len(raw))
	for _, value := range raw {
		sum := digest.Digest(value)
		if sum.Validate() != nil || sum.Algorithm() != digest.SHA256 {
			return nil, fmt.Errorf("invalid required local blob digest %q", value)
		}
		required[sum] = true
	}
	return required, nil
}

func collectPublishedCheckpointLayers(pair *ocitemplate.Pair, result *ocitemplate.PublishedCheckpoint) ([]oci.Descriptor, error) {
	var layers []oci.Descriptor
	for _, reference := range pair.ImageRefs() {
		imageRef, err := parseRegistryReference(reference)
		if err != nil {
			return nil, err
		}
		raw := result.Manifests[reference]
		if digest.FromBytes(raw).String() != imageRef.Reference {
			return nil, fmt.Errorf("published manifest digest mismatch")
		}
		var manifest oci.Manifest
		if err := json.Unmarshal(raw, &manifest); err != nil {
			return nil, err
		}
		layers = append(layers, manifest.Layers...)
	}
	return layers, nil
}

func cacheRootfsConfigPinned(ref registry.Reference, config dockerConfig, artifacts string, manifestBytes []byte, pinDir string) (string, registry.Reference, error) {
	var manifest oci.Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return "", registry.Reference{}, err
	}
	configDigest := manifest.Config.Digest
	if configDigest.Validate() != nil || configDigest.Algorithm() != digest.SHA256 {
		return "", registry.Reference{}, fmt.Errorf("published RootfsOnly config requires a valid sha256 digest")
	}
	if manifest.Config.Size < 0 || manifest.Config.Size > ocitemplate.MaxRootfsConfigBytes {
		return "", registry.Reference{}, fmt.Errorf("published RootfsOnly config size mismatch")
	}
	configRef := ref
	configRef.Reference = configDigest.String()
	path, err := createManifestCachePath(configRef, config)
	if err != nil {
		return "", registry.Reference{}, err
	}
	// Config payloads are private staging files written by pack.
	blob := filepath.Join(artifacts, "blobs", "sha256", configDigest.Encoded())
	info, err := os.Lstat(blob)
	if err != nil {
		return "", registry.Reference{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != manifest.Config.Size {
		return "", registry.Reference{}, fmt.Errorf("published RootfsOnly config size or type mismatch")
	}
	file, err := os.Open(blob)
	if err != nil {
		return "", registry.Reference{}, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, ocitemplate.MaxRootfsConfigBytes+1))
	if err != nil {
		return "", registry.Reference{}, err
	}
	if int64(len(raw)) != manifest.Config.Size || digest.FromBytes(raw) != configDigest {
		return "", registry.Reference{}, fmt.Errorf("published RootfsOnly config digest or size mismatch")
	}
	pinPath := manifestPinPath(pinDir, path)
	if err := cacheImageManifestPinned(path, configRef.Reference, raw, pinPath); err != nil {
		return "", registry.Reference{}, err
	}
	return pinPath, configRef, nil
}

// The publisher has already verified these private staging files against their
// descriptors. Retain the same inode instead of copying and hashing it again.
// Missing inherited layers continue to use registry reads.
func retainCheckpointLayers(ctx context.Context, layers []oci.Descriptor, artifacts string) error {
	return retainCheckpointLayersWithPin(ctx, layers, artifacts, "", nil)
}

func retainCheckpointLayersWithPin(ctx context.Context, layers []oci.Descriptor, artifacts, pinDir string, requiredLocal map[digest.Digest]bool) (retErr error) {
	if global.blobCacheMaxBytes <= 0 {
		if pinDir != "" {
			return fmt.Errorf("cannot pin checkpoint blobs when local blob cache is disabled")
		}
		return nil
	}
	unlock, err := lockExclusive(ctx, blobCacheRoot(), "cache")
	if err != nil {
		return err
	}
	defer unlock()
	var blobPins []string
	defer func() {
		if retErr == nil {
			return
		}
		for _, pin := range blobPins {
			_ = os.Remove(pin)
		}
	}()
	seen := map[digest.Digest]int64{}
	for _, layer := range layers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if layer.Digest.Validate() != nil || layer.Digest.Algorithm() != digest.SHA256 || layer.Size <= 0 {
			return fmt.Errorf("invalid checkpoint layer")
		}
		if prevSize, ok := seen[layer.Digest]; ok {
			if prevSize != layer.Size {
				return fmt.Errorf("conflicting checkpoint layer size for %s: %d vs %d", layer.Digest, prevSize, layer.Size)
			}
			continue
		}
		seen[layer.Digest] = layer.Size
		pinPath, err := retainSingleCheckpointLayer(artifacts, layer, pinDir, requiredLocal[layer.Digest])
		if err != nil {
			return err
		}
		if pinPath != "" {
			blobPins = append(blobPins, pinPath)
		}
	}
	for sum := range requiredLocal {
		if _, ok := seen[sum]; !ok {
			return fmt.Errorf("required local checkpoint blob %s is not referenced by any layer", sum)
		}
	}
	return nil
}

func retainSingleCheckpointLayer(artifacts string, layer oci.Descriptor, pinDir string, requiredLocal bool) (string, error) {
	path, err := filepath.Abs(filepath.Join(artifacts, "blobs/sha256", layer.Digest.Encoded()))
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		if pinDir == "" {
			return "", nil // inherited layers already belong to the shared cache
		}
		return pinExistingBlobCacheEntry(layer, pinDir, requiredLocal)
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() != layer.Size {
		return "", fmt.Errorf("local checkpoint layer size or type mismatch")
	}
	if pinDir == "" {
		return "", retainBlob(path, layer.Digest, layer.Size)
	}
	if err := retainBlobLink(path, layer.Digest, layer.Size); err != nil {
		return "", err
	}
	return ensureBlobCacheLinkCount(info, layer.Digest, pinDir)
}

// pinExistingBlobCacheEntry pins an inherited layer that is absent from staging
// whenever a valid copy exists in the shared blob cache. When requiredLocal is
// true (the destination registry does not yet hold the blob), a missing cache
// entry fails closed so callers cannot expose LocalConsumable=true after an
// eviction race between PreparePublish and cache-checkpoint.
func pinExistingBlobCacheEntry(layer oci.Descriptor, pinDir string, requiredLocal bool) (string, error) {
	target := blobCachePath(layer.Digest)
	info, err := os.Lstat(target)
	if os.IsNotExist(err) {
		if requiredLocal {
			return "", fmt.Errorf("required local checkpoint blob %s is missing from local cache", layer.Digest)
		}
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() != layer.Size {
		return "", fmt.Errorf("conflicting local cache entry %s", layer.Digest)
	}
	pinPath := filepath.Join(pinDir, "blobs", layer.Digest.Encoded())
	if err := os.MkdirAll(filepath.Dir(pinPath), 0o700); err != nil {
		return "", err
	}
	if err := ensureHardlink(target, pinPath); err != nil {
		return "", err
	}
	now := time.Now()
	_ = os.Chtimes(target, now, now)
	targetInfo, err := os.Lstat(target)
	if err != nil {
		_ = os.Remove(pinPath)
		return "", err
	}
	if stat, ok := targetInfo.Sys().(*syscall.Stat_t); ok && stat.Nlink < 2 {
		_ = os.Remove(pinPath)
		return "", fmt.Errorf("pinned inherited checkpoint blob %s has link count %d", layer.Digest, stat.Nlink)
	}
	return pinPath, nil
}

// ensureBlobCacheLinkCount guarantees Nlink >= 2 on the blob cache entry. When
// the cache already held an earlier inode for this digest, link it into pinDir.
func ensureBlobCacheLinkCount(sourceInfo os.FileInfo, sum digest.Digest, pinDir string) (string, error) {
	target := blobCachePath(sum)
	targetInfo, err := os.Lstat(target)
	if err != nil {
		return "", err
	}
	pinPath := ""
	if !os.SameFile(sourceInfo, targetInfo) {
		pinPath = filepath.Join(pinDir, "blobs", sum.Encoded())
		if err := os.MkdirAll(filepath.Dir(pinPath), 0o700); err != nil {
			return "", err
		}
		if err := ensureHardlink(target, pinPath); err != nil {
			return "", err
		}
		targetInfo, err = os.Lstat(target)
		if err != nil {
			_ = os.Remove(pinPath)
			return "", err
		}
	}
	if stat, ok := targetInfo.Sys().(*syscall.Stat_t); ok && stat.Nlink < 2 {
		if pinPath != "" {
			_ = os.Remove(pinPath)
		}
		return "", fmt.Errorf("pinned checkpoint blob %s has link count %d", sum, stat.Nlink)
	}
	return pinPath, nil
}
