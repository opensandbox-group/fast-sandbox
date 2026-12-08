package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"

	"fast-sandbox/internal/overlaybdtemplate"
)

// errLocalArtifactUnavailable signals that a manifest or metadata blob required
// for --local-manifest-only resolution is absent from the local cache.
var errLocalArtifactUnavailable = errors.New("local artifact unavailable")

type localOnlyMetadataRepository struct{}

func (localOnlyMetadataRepository) Resolve(_ context.Context, reference string) (oci.Descriptor, error) {
	return oci.Descriptor{}, fmt.Errorf("%w: manifest %q not found in local cache", errLocalArtifactUnavailable, reference)
}

func (localOnlyMetadataRepository) Fetch(_ context.Context, desc oci.Descriptor) (io.ReadCloser, error) {
	return nil, fmt.Errorf("%w: metadata blob %s not found in local cache", errLocalArtifactUnavailable, desc.Digest)
}

// resolveTemplate keeps platform-envelope resolution inside the CLI, alongside
// layer-manifest resolution. Fastlet never needs its own registry/cache client.
// Existing explicit-pair CLI inputs continue to work without an envelope.
func resolveTemplate(ctx context.Context, template *templateFile, config dockerConfig) error {
	return manifestCachePolicy(nil).resolveTemplateWithOptions(ctx, template, config, false, "")
}

func resolveTemplateLocalOnlyInNamespace(ctx context.Context, template *templateFile, config dockerConfig, namespace string) error {
	return manifestCachePolicy(nil).resolveTemplateWithOptions(ctx, template, config, true, namespace)
}

func (cache manifestCachePolicy) resolveTemplate(ctx context.Context, template *templateFile, config dockerConfig) error {
	return cache.resolveTemplateWithOptions(ctx, template, config, false, "")
}

func (cache manifestCachePolicy) resolveTemplateWithOptions(ctx context.Context, template *templateFile, config dockerConfig, localOnly bool, namespace string) error {
	reference := template.Template.Reference
	named := reference == ""
	if named {
		if template.Template.Rootfs != "" || template.Template.Snapfiles != "" {
			return nil
		}
		reference = template.Template.Repo + ":" + template.Template.TemplateID
	}
	ref, err := parseRegistryReference(strings.TrimPrefix(reference, overlaybdtemplate.Prefix))
	if err != nil {
		return err
	}
	cachePath, err := createManifestCachePath(ref, config)
	if err != nil {
		return err
	}
	if localOnly && cachePath == "" {
		return fmt.Errorf("%w: template reference %q is not an immutable digest", errLocalArtifactUnavailable, reference)
	}
	payload, pair := cache.readCachedTemplatePair(cachePath, ref)
	if pair == nil && localOnly && namespace != "" {
		if pinnedPayload, ok := readPinnedPublication(namespace, ref, ".template", "", overlaybdtemplate.MaxMetadataBytes); ok {
			if pinnedPair, pairErr := templatePair(pinnedPayload, ref); pairErr == nil && pinnedPair.Metadata == nil {
				payload, pair = pinnedPayload, pinnedPair
			}
		}
	}
	if pair == nil {
		payload, pair, err = cache.resolveTemplateFromRepository(ctx, ref, cachePath, config, named, localOnly, namespace)
		if err != nil {
			return err
		}
	}
	template.Template.Rootfs, template.Template.Snapfiles = pair.Rootfs, pair.Snapfiles
	template.Metadata = payload
	template.RootfsMetadata = pair.Metadata
	return nil
}

func (cache manifestCachePolicy) readCachedTemplatePair(cachePath string, ref registry.Reference) ([]byte, *overlaybdtemplate.Pair) {
	if cachePath == "" {
		return nil, nil
	}
	cachedPayload, ok := cache.read(cachePath+".template", "", overlaybdtemplate.MaxMetadataBytes)
	if !ok {
		return nil, nil
	}
	cachedPair, err := templatePair(cachedPayload, ref)
	if err != nil || cachedPair.Metadata != nil {
		return nil, nil
	}
	cache.record(cachePath+".template", digest.FromBytes(cachedPayload).String(), len(cachedPayload))
	return cachedPayload, cachedPair
}

func (cache manifestCachePolicy) resolveTemplateFromRepository(ctx context.Context, ref registry.Reference, cachePath string, config dockerConfig, named, localOnly bool, namespace string) ([]byte, *overlaybdtemplate.Pair, error) {
	var upstream overlaybdtemplate.MetadataRepository
	if localOnly {
		upstream = localOnlyMetadataRepository{}
	} else {
		repository, err := newRemoteRepository(ref, config, global.plainHTTP)
		if err != nil {
			return nil, nil, err
		}
		upstream = repository
	}
	cached := &templateRepository{MetadataRepository: upstream, ref: ref, config: config, cache: cache, localOnly: localOnly, namespace: namespace}
	resolve := overlaybdtemplate.ResolveFrom
	if named {
		resolve = overlaybdtemplate.ResolveNamed
	}
	payload, err := resolve(ctx, ref, cached)
	if err != nil {
		if errors.Is(err, errLocalArtifactUnavailable) {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("resolve OverlayBD template: %w", err)
	}
	pair, err := templatePair(payload, ref)
	if err != nil {
		return nil, nil, err
	}
	if pair.Metadata == nil {
		if err := cache.storeTemplatePair(cachePath, pair.Snapfiles, payload, config); err != nil {
			return nil, nil, err
		}
	}
	return payload, pair, nil
}

func (cache manifestCachePolicy) storeTemplatePair(path, snapfiles string, payload []byte, config dockerConfig) error {
	if path == "" {
		if cache == nil {
			return nil
		}
		// Tags always resolve remotely. Seed the pair under its immutable publication digest.
		ref, err := parseRegistryReference(snapfiles)
		if err != nil {
			return err
		}
		path, err = createManifestCachePath(ref, config)
		if err != nil {
			return err
		}
	}
	path += ".template"
	var expected string
	if cache != nil {
		expected = digest.FromBytes(payload).String()
		if raw, ok := cache.read(path, expected, overlaybdtemplate.MaxMetadataBytes); ok {
			cache.record(path, expected, len(raw))
			return nil
		}
	}
	cache.store(path, expected, payload, "cache template metadata")
	return nil
}

func templatePair(payload []byte, ref registry.Reference) (*overlaybdtemplate.Pair, error) {
	pair, err := overlaybdtemplate.Decode(payload)
	if err != nil {
		return nil, err
	}
	if pair == nil {
		return nil, fmt.Errorf("OverlayBD template has no pair")
	}
	for _, reference := range pair.ImageRefs() {
		value, err := parseRegistryReference(reference)
		if err != nil || value.Registry != ref.Registry || value.Repository != ref.Repository {
			return nil, fmt.Errorf("template pair must stay in the template repository")
		}
	}
	if pair.Metadata != nil && strings.HasPrefix(ref.Reference, "sha256:") &&
		pair.Rootfs != ref.Registry+"/"+ref.Repository+"@"+ref.Reference {
		return nil, fmt.Errorf("RootfsOnly OverlayBD metadata references a different rootfs digest")
	}
	if pair.Metadata == nil && strings.HasPrefix(ref.Reference, "sha256:") {
		_, snapDigest, _ := strings.Cut(pair.Snapfiles, "@")
		if snapDigest != ref.Reference {
			return nil, fmt.Errorf("OverlayBD template pair references a different snapfiles digest")
		}
	}
	return pair, nil
}

// templateRepository shares the existing digest-verified raw-manifest cache with
// resolveImage. Cold envelope reads therefore also warm the snapfiles manifest.
type templateRepository struct {
	overlaybdtemplate.MetadataRepository
	ref       registry.Reference
	config    dockerConfig
	cache     manifestCachePolicy
	localOnly bool
	namespace string
}

func (r *templateRepository) cached(reference string, maxBytes int64) ([]byte, string, error) {
	ref := r.ref
	ref.Reference = reference
	path, err := createManifestCachePath(ref, r.config)
	if err != nil {
		return nil, "", err
	}
	raw, ok := r.cache.read(path, reference, maxBytes)
	if !ok && r.localOnly && r.namespace != "" {
		raw, _ = readPinnedPublication(r.namespace, ref, "", reference, maxBytes)
	}
	return raw, path, nil
}

func (r *templateRepository) Resolve(ctx context.Context, reference string) (oci.Descriptor, error) {
	raw, _, err := r.cached(reference, overlaybdtemplate.MaxMetadataBytes)
	if err != nil {
		return oci.Descriptor{}, err
	}
	if len(raw) != 0 {
		var manifest struct {
			MediaType string `json:"mediaType"`
		}
		if err := json.Unmarshal(raw, &manifest); err == nil && manifest.MediaType != "" {
			return oci.Descriptor{MediaType: manifest.MediaType, Digest: digest.Digest(reference), Size: int64(len(raw))}, nil
		}
	}
	desc, err := r.MetadataRepository.Resolve(ctx, reference)
	if err == nil && r.cache != nil {
		err = validateManifestSize(desc.Size, overlaybdtemplate.MaxMetadataBytes)
	}
	return desc, err
}

func (r *templateRepository) Fetch(ctx context.Context, desc oci.Descriptor) (io.ReadCloser, error) {
	limit := int64(overlaybdtemplate.MaxMetadataBytes)
	if desc.MediaType == oci.MediaTypeImageConfig {
		limit = overlaybdtemplate.MaxRootfsConfigBytes
	}
	if desc.Size < 0 || desc.Size > limit {
		return nil, fmt.Errorf("template metadata exceeds %d bytes", limit)
	}
	raw, path, err := r.cached(desc.Digest.String(), limit)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		raw, err = content.FetchAll(ctx, r.MetadataRepository, desc)
		if err != nil {
			return nil, err
		}
		if err := r.cache.storeImage(path, desc.Digest.String(), raw, "cache template metadata content"); err != nil {
			return nil, err
		}
	} else {
		r.cache.record(path, desc.Digest.String(), len(raw))
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}
