package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"

	"fast-sandbox/internal/ocitemplate"
)

// resolveTemplate keeps platform-envelope resolution inside the CLI, alongside
// layer-manifest resolution. Fastlet never needs its own registry/cache client.
// Existing explicit-pair CLI inputs continue to work without an envelope.
func resolveTemplate(ctx context.Context, template *templateFile, config dockerConfig) error {
	return manifestCachePolicy(nil).resolveTemplate(ctx, template, config)
}

func (cache manifestCachePolicy) resolveTemplate(ctx context.Context, template *templateFile, config dockerConfig) error {
	reference := template.Template.Reference
	named := reference == ""
	if named {
		if template.Template.Rootfs != "" || template.Template.Snapfiles != "" {
			return nil
		}
		reference = template.Template.Repo + ":" + template.Template.TemplateID
	}
	ref, err := parseRegistryReference(strings.TrimPrefix(reference, ocitemplate.Prefix))
	if err != nil {
		return err
	}
	cachePath, err := createManifestCachePath(ref, config)
	if err != nil {
		return err
	}
	var payload []byte
	var pair *ocitemplate.Pair
	if cachePath != "" {
		if cachedPayload, ok := cache.read(cachePath+".template", "", ocitemplate.MaxMetadataBytes); ok {
			if cachedPair, err := templatePair(cachedPayload, ref); err == nil && cachedPair.Metadata == nil {
				payload, pair = cachedPayload, cachedPair
				cache.record(cachePath+".template", digest.FromBytes(payload).String(), len(payload))
			}
		}
	}
	if pair == nil {
		repository, err := newRemoteRepository(ref, config, global.plainHTTP)
		if err != nil {
			return err
		}
		cached := &templateRepository{MetadataRepository: repository, ref: ref, config: config, cache: cache}
		resolve := ocitemplate.ResolveFrom
		if named {
			resolve = ocitemplate.ResolveNamed
		}
		payload, err = resolve(ctx, ref, cached)
		if err != nil {
			return fmt.Errorf("resolve OCI template: %w", err)
		}
		pair, err = templatePair(payload, ref)
		if err != nil {
			return err
		}
		if pair.Metadata == nil {
			if err := cache.storeTemplatePair(cachePath, pair.Snapfiles, payload, config); err != nil {
				return err
			}
		}
	}
	template.Template.Rootfs, template.Template.Snapfiles = pair.Rootfs, pair.Snapfiles
	template.Metadata = payload
	template.RootfsMetadata = pair.Metadata
	return nil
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
		if raw, ok := cache.read(path, expected, ocitemplate.MaxMetadataBytes); ok {
			cache.record(path, expected, len(raw))
			return nil
		}
	}
	cache.store(path, expected, payload, "cache template metadata")
	return nil
}

func templatePair(payload []byte, ref registry.Reference) (*ocitemplate.Pair, error) {
	pair, err := ocitemplate.Decode(payload)
	if err != nil {
		return nil, err
	}
	if pair == nil {
		return nil, fmt.Errorf("OCI template has no pair")
	}
	for _, reference := range pair.ImageRefs() {
		value, err := parseRegistryReference(reference)
		if err != nil || value.Registry != ref.Registry || value.Repository != ref.Repository {
			return nil, fmt.Errorf("template pair must stay in the template repository")
		}
	}
	if pair.Metadata != nil && strings.HasPrefix(ref.Reference, "sha256:") &&
		pair.Rootfs != ref.Registry+"/"+ref.Repository+"@"+ref.Reference {
		return nil, fmt.Errorf("RootfsOnly OCI metadata references a different rootfs digest")
	}
	if pair.Metadata == nil && strings.HasPrefix(ref.Reference, "sha256:") {
		_, snapDigest, _ := strings.Cut(pair.Snapfiles, "@")
		if snapDigest != ref.Reference {
			return nil, fmt.Errorf("OCI template pair references a different snapfiles digest")
		}
	}
	return pair, nil
}

// templateRepository shares the existing digest-verified raw-manifest cache with
// resolveImage. Cold envelope reads therefore also warm the snapfiles manifest.
type templateRepository struct {
	ocitemplate.MetadataRepository
	ref    registry.Reference
	config dockerConfig
	cache  manifestCachePolicy
}

func (r *templateRepository) cached(reference string, maxBytes int64) ([]byte, string, error) {
	ref := r.ref
	ref.Reference = reference
	path, err := createManifestCachePath(ref, r.config)
	if err != nil {
		return nil, "", err
	}
	raw, _ := r.cache.read(path, reference, maxBytes)
	return raw, path, nil
}

func (r *templateRepository) Resolve(ctx context.Context, reference string) (oci.Descriptor, error) {
	raw, _, err := r.cached(reference, ocitemplate.MaxMetadataBytes)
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
		err = validateManifestSize(desc.Size, ocitemplate.MaxMetadataBytes)
	}
	return desc, err
}

func (r *templateRepository) Fetch(ctx context.Context, desc oci.Descriptor) (io.ReadCloser, error) {
	limit := int64(ocitemplate.MaxMetadataBytes)
	if desc.MediaType == oci.MediaTypeImageConfig {
		limit = ocitemplate.MaxRootfsConfigBytes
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
