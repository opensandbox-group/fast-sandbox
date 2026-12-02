// Package ocitemplate publishes and resolves fsb-vm OCI artifacts. Only small
// metadata is fetched here; OverlayBD owns the remote layer reads.
package ocitemplate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"
	"oras.land/oras-go/v2/registry/remote/retry"

	"fast-sandbox/internal/observability"
)

const Prefix = "oci://"

type Pair struct {
	Rootfs    string          `json:"rootfs"`
	Snapfiles string          `json:"snapfiles,omitempty"`
	Metadata  *RootfsMetadata `json:"rootfsMetadata,omitempty"`
}

func (p Pair) ImageRefs() []string {
	if p.Metadata != nil {
		return []string{p.Rootfs}
	}
	return []string{p.Rootfs, p.Snapfiles}
}

// MetadataRepository is the small registry surface needed to resolve a template.
// A CLI may wrap it with its credential-scoped immutable manifest cache.
type MetadataRepository interface {
	Resolve(context.Context, string) (oci.Descriptor, error)
	Fetch(context.Context, oci.Descriptor) (io.ReadCloser, error)
}

// CredentialFunc resolves a full registry/repository reference, not just a host.
type CredentialFunc func(context.Context, string) (auth.Credential, error)

// RepositoryOption configures registry transport without changing HTTPS defaults.
type RepositoryOption func(*remote.Repository)

// WithPlainHTTP explicitly selects HTTP for registries without TLS.
func WithPlainHTTP(enabled bool) RepositoryOption {
	return func(repo *remote.Repository) { repo.PlainHTTP = enabled }
}

// ValidatePublishRepository requires a repository-only SandboxTemplate target.
// Explicit tags remain supported by the standalone Push API.
func ValidatePublishRepository(reference string) error {
	raw := strings.TrimPrefix(reference, Prefix)
	ref, err := registry.ParseReference(raw)
	if !strings.HasPrefix(reference, Prefix) || err != nil || ref.Reference != "" || raw != ref.Registry+"/"+ref.Repository {
		return fmt.Errorf("OCI publish target must be oci://registry/repository without a tag or digest")
	}
	return nil
}

func Repository(reference string, credentials CredentialFunc, options ...RepositoryOption) (*remote.Repository, registry.Reference, error) {
	ref, err := registry.ParseReference(strings.TrimPrefix(reference, Prefix))
	if err != nil {
		return nil, ref, err
	}
	if ref.Reference == "" {
		return nil, ref, fmt.Errorf("OCI template requires a tag or digest")
	}
	repo, err := remote.NewRepository(ref.Registry + "/" + ref.Repository)
	if err != nil {
		return nil, ref, err
	}
	for _, option := range options {
		option(repo)
	}
	client := &auth.Client{Client: retry.DefaultClient, Cache: auth.NewCache()}
	if credentials != nil {
		credentialHost := ref.Registry
		// ORAS sends Docker Hub requests to its distribution endpoint.
		if credentialHost == "docker.io" {
			credentialHost = "registry-1.docker.io"
		}
		client.Credential = func(ctx context.Context, host string) (auth.Credential, error) {
			if host != credentialHost {
				return auth.EmptyCredential, nil
			}
			return credentials(ctx, ref.String())
		}
	}
	repo.Client = client
	return repo, ref, nil
}

func Decode(payload []byte) (*Pair, error) {
	var document struct {
		OCI *Pair `json:"oci"`
	}
	if err := json.Unmarshal(payload, &document); err != nil {
		return nil, err
	}
	if document.OCI != nil {
		if document.OCI.Metadata != nil {
			if document.OCI.Snapfiles != "" {
				return nil, errors.New("RootfsOnly OCI metadata cannot also reference snapfiles")
			}
			if err := document.OCI.Metadata.validate(); err != nil {
				return nil, err
			}
		}
		for _, value := range document.OCI.ImageRefs() {
			ref, err := registry.ParseReference(value)
			if err != nil || !strings.HasPrefix(ref.Reference, "sha256:") {
				return nil, fmt.Errorf("template pair must use immutable sha256 references")
			}
			if err := digest.Digest(ref.Reference).Validate(); err != nil {
				return nil, err
			}
		}
	}
	return document.OCI, nil
}

// ResolveFrom resolves the platform envelope through the caller's registry/cache.
func ResolveFrom(ctx context.Context, ref registry.Reference, repo MetadataRepository) ([]byte, error) {
	return resolveArtifact(ctx, ref, repo, false)
}

// ResolveNamed resolves the conventional tags used by repo + template_id.
func ResolveNamed(ctx context.Context, ref registry.Reference, repo MetadataRepository) ([]byte, error) {
	if err := validatePairID(ref.Reference); err != nil {
		return nil, err
	}
	return resolveArtifact(ctx, ref, repo, true)
}

func resolvePublication(ctx context.Context, ref registry.Reference, repo MetadataRepository, named bool) (oci.Descriptor, string, error) {
	if !named {
		desc, err := repo.Resolve(ctx, ref.Reference)
		if !errors.Is(err, errdef.ErrNotFound) || strings.HasPrefix(ref.Reference, "sha256:") {
			return desc, ref.Reference, err
		}
	}
	desc, err := repo.Resolve(ctx, ref.Reference+"_snapfiles")
	if !errors.Is(err, errdef.ErrNotFound) {
		return desc, ref.Reference + "_snapfiles", err
	}
	desc, err = repo.Resolve(ctx, ref.Reference+"_rootfs")
	return desc, ref.Reference + "_rootfs", err
}

func resolveArtifact(ctx context.Context, ref registry.Reference, repo MetadataRepository, named bool) ([]byte, error) {
	desc, resolvedReference, err := resolvePublication(ctx, ref, repo, named)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(ref.Reference, "sha256:") && desc.Digest.String() != ref.Reference {
		return nil, errors.New("registry returned an unexpected OCI manifest digest")
	}
	if desc.MediaType != oci.MediaTypeImageManifest {
		return nil, fmt.Errorf("unexpected template manifest media type %q", desc.MediaType)
	}
	raw, err := fetchSmall(ctx, repo, desc)
	if err != nil {
		return nil, err
	}
	var manifest oci.Manifest
	if err = json.Unmarshal(raw, &manifest); err != nil {
		return nil, err
	}
	if manifest.Config.MediaType != oci.MediaTypeImageConfig {
		return nil, fmt.Errorf("unexpected template config media type %q; rebuild the template as a rootfs/snapfiles pair", manifest.Config.MediaType)
	}
	if version, marked := manifest.Annotations[AnnotationRootfsMetadata]; marked {
		if version != RootfsMetadataVersion || len(manifest.Layers) == 0 {
			return nil, fmt.Errorf("unsupported or incomplete RootfsOnly OCI manifest (metadata version %q)", version)
		}
		if manifest.Config.Digest.Validate() != nil || manifest.Config.Digest.Algorithm() != digest.SHA256 {
			return nil, errors.New("RootfsOnly config requires a valid sha256 digest")
		}
		if manifest.Config.Size < 0 || manifest.Config.Size > MaxRootfsConfigBytes {
			return nil, errors.New("RootfsOnly image config exceeds 8 MiB")
		}
		config, err := content.FetchAll(ctx, repo, manifest.Config)
		if err != nil {
			return nil, err
		}
		metadata, err := decodeRootfsConfig(config)
		if err != nil {
			return nil, err
		}
		return rootfsMetadataEnvelope(ref.Registry+"/"+ref.Repository+"@"+desc.Digest.String(), metadata)
	}
	if strings.HasSuffix(resolvedReference, "_rootfs") {
		return nil, errors.New("legacy OCI artifact is missing its snapfiles manifest")
	}
	if named {
		// The explicit name has always selected both tags by convention,
		// including direct CLI publications without a pairing annotation.
		if manifest.Annotations == nil {
			manifest.Annotations = make(map[string]string)
		}
		manifest.Annotations[AnnotationTemplateID] = ref.Reference
	}
	return resolvePair(ctx, repo, ref, desc, manifest)
}

func fetchSmall(ctx context.Context, repo MetadataRepository, desc oci.Descriptor) ([]byte, error) {
	if desc.Size < 0 || desc.Size > maxMetadataBytes {
		return nil, fmt.Errorf("template metadata exceeds 1 MiB")
	}
	return content.FetchAll(ctx, repo, desc)
}

// PublishedCheckpoint contains the exact immutable metadata that was published.
// It can seed the existing restore cache without another registry round trip.
type PublishedCheckpoint struct {
	Reference string                     `json:"reference"`
	Metadata  json.RawMessage            `json:"metadata"`
	Manifests map[string]json.RawMessage `json:"manifests"`
}

// Push publishes a RootfsOnly image or a pair with snapfiles as its publication point.
func Push(ctx context.Context, dir, destination string, metadata []byte, credentials CredentialFunc, options ...RepositoryOption) (string, string, error) {
	result, err := PushForCache(ctx, dir, destination, metadata, credentials, options...)
	if err != nil {
		return "", "", err
	}
	ref, err := registry.ParseReference(strings.TrimPrefix(result.Reference, Prefix))
	return result.Reference, strings.TrimPrefix(ref.Reference, "sha256:"), err
}

// PushForCache also returns the published immutable metadata for local cache population.
func PushForCache(ctx context.Context, dir, destination string, metadata []byte, credentials CredentialFunc, options ...RepositoryOption) (_ *PublishedCheckpoint, resultErr error) {
	repo, ref, err := Repository(destination, credentials, options...)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(ref.Reference, "sha256:") {
		return nil, fmt.Errorf("publish destination must have a tag")
	}
	ctx, span := observability.Start(ctx, "ocitemplate.push",
		attribute.String("fast_sandbox.oci_registry", ref.Registry),
		attribute.String("fast_sandbox.oci_repository", ref.Repository),
	)
	defer func() { observability.End(span, resultErr) }()
	var index struct {
		Images []localImage `json:"images"`
	}

	raw, err := os.ReadFile(filepath.Join(dir, "manifest/index.json"))
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(raw, &index); err != nil {
		return nil, err
	}
	if len(index.Images) != 1 && len(index.Images) != 2 {
		return nil, fmt.Errorf("expected a RootfsOnly image or a template pair")
	}
	span.SetAttributes(attribute.Int("fast_sandbox.oci_image_count", len(index.Images)))
	// Incremental exports carry descriptors for inherited remote layers, not
	// local copies. Keep those blobs reachable from the checkpoint repository.
	sources := map[string]string{}
	if rawSources, e := os.ReadFile(filepath.Join(dir, RemoteSourcesName)); e == nil {
		if e = json.Unmarshal(rawSources, &sources); e != nil {
			return nil, e
		}
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	annotations, err := pairAnnotations(ref.Reference, metadata)
	if err != nil {
		return nil, err
	}
	if len(index.Images) == 1 {
		root := index.Images[0]
		if !strings.HasSuffix(root.Name, "_rootfs") || annotations[AnnotationSandboxUID] != "" {
			return nil, errors.New("single-image OCI artifacts require an unowned RootfsOnly rootfs")
		}
		return pushRootfsMetadataImage(ctx, repo, ref, dir, root, sources, credentials)
	}
	var root, snap *localImage
	for i := range index.Images {
		image := &index.Images[i]
		switch {
		case strings.HasSuffix(image.Name, "_rootfs"):
			if root != nil {
				return nil, fmt.Errorf("duplicate rootfs image")
			}
			root = image
		case strings.HasSuffix(image.Name, "_snapfiles"):
			if snap != nil {
				return nil, fmt.Errorf("duplicate snapfiles image")
			}
			snap = image
		default:
			return nil, fmt.Errorf("unknown pair image %q", image.Name)
		}
	}
	if root == nil || snap == nil {
		return nil, fmt.Errorf("template requires rootfs and snapfiles")
	}
	rootRaw, rootRef, err := pushLocalImage(ctx, repo, dir, ref.Reference, *root, sources, credentials, map[string]string{AnnotationTemplateID: ref.Reference})
	if err != nil {
		return nil, err
	}
	snapRaw, immutable, err := pushLocalImage(ctx, repo, dir, ref.Reference, *snap, sources, credentials, annotations)
	if err != nil {
		return nil, err
	}
	snapDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, snapRaw)
	rootDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, rootRaw)
	var manifest oci.Manifest
	if err := json.Unmarshal(snapRaw, &manifest); err != nil {
		return nil, err
	}
	payload, err := pairMetadata(ref, snapDesc, rootDesc, manifest)
	if err != nil {
		return nil, err
	}
	return &PublishedCheckpoint{Reference: Prefix + immutable, Metadata: payload,
		Manifests: map[string]json.RawMessage{rootRef: rootRaw, immutable: snapRaw}}, nil
}

// ValidateDigestReference binds a checkpoint's immutable address to its durable
// status digest. Resume never accepts a mutable tag or a mismatched digest.
func ValidateDigestReference(reference, sum string) error {
	ref, err := registry.ParseReference(strings.TrimPrefix(reference, Prefix))
	if err != nil {
		return err
	}
	expected := digest.Digest("sha256:" + sum)
	if err = expected.Validate(); err != nil {
		return err
	}
	if ref.Reference != expected.String() {
		return fmt.Errorf("OCI checkpoint manifest digest does not match checkpoint status")
	}
	return nil
}

// inheritBlob avoids downloading the parent's rootfs to local checkpoint
// staging. Already present blobs need no transfer; registry mounts avoid the
// first cross-repository transfer when supported. ORAS streams on mount fallback,
// which is the only case that records a network transfer span.
func inheritBlob(ctx context.Context, destination *remote.Repository, desc oci.Descriptor, source, role string, credentials CredentialFunc) (streamed bool, resultErr error) {
	exists, err := destination.Blobs().Exists(ctx, desc)
	if err != nil || exists {
		return false, err
	}
	from, parsed, err := Repository(source+"@"+desc.Digest.String(), credentials, WithPlainHTTP(destination.PlainHTTP))
	if err != nil {
		return false, err
	}
	getContent := func() (io.ReadCloser, error) { return from.Blobs().Fetch(ctx, desc) }
	if parsed.Registry == destination.Reference.Registry {
		err = destination.Mount(ctx, desc, parsed.Repository, getContent)
		if err == nil {
			return false, nil
		}
		// A destination writer may lack source-read permission. Some registries
		// reject the mount instead of offering an upload; stream with the two
		// separate accounts in that case.
		var response *errcode.ErrorResponse
		if !errors.As(err, &response) || (response.StatusCode != http.StatusUnauthorized && response.StatusCode != http.StatusForbidden) {
			return false, err
		}
	}
	ctx, span := observability.StartClient(ctx, "ocitemplate.push.blob",
		attribute.String("fast_sandbox.oci_image_role", role),
		attribute.String("fast_sandbox.oci_blob_action", "streamed"),
		attribute.String("fast_sandbox.oci_media_type", desc.MediaType),
		attribute.Int64("fast_sandbox.blob_bytes", desc.Size),
		attribute.String("fast_sandbox.oci_blob_digest", desc.Digest.String()),
	)
	defer func() { observability.End(span, resultErr) }()
	stream, err := getContent()
	if err != nil {
		return false, err
	}
	defer stream.Close()
	if err := destination.Blobs().Push(ctx, desc, stream); err != nil {
		return false, err
	}
	return true, nil
}

type localImage struct {
	Name   string `json:"name"`
	File   string `json:"manifest_file"`
	Digest string `json:"manifest_digest"`
}

func pushLocalImage(ctx context.Context, repo *remote.Repository, dir, tag string, image localImage, sources map[string]string, credentials CredentialFunc, annotations map[string]string) (_ []byte, _ string, resultErr error) {
	if filepath.Base(image.File) != image.File {
		return nil, "", fmt.Errorf("invalid manifest file")
	}
	suffix := ""
	role := ""
	switch {
	case strings.HasSuffix(image.Name, "_rootfs"):
		suffix, role = "_rootfs", "rootfs"
	case strings.HasSuffix(image.Name, "_snapfiles"):
		suffix, role = "_snapfiles", "snapfiles"
	default:
		return nil, "", fmt.Errorf("unknown pair image %q", image.Name)
	}
	ctx, span := observability.Start(ctx, "ocitemplate.push.image",
		attribute.String("fast_sandbox.oci_image_role", role),
	)
	defer func() { observability.End(span, resultErr) }()
	raw, err := os.ReadFile(filepath.Join(dir, "manifest", image.File))
	if err != nil {
		return nil, "", err
	}
	if digest.FromBytes(raw).String() != image.Digest {
		return nil, "", fmt.Errorf("manifest digest mismatch")
	}
	var manifest oci.Manifest
	if err = json.Unmarshal(raw, &manifest); err != nil {
		return nil, "", err
	}
	span.SetAttributes(attribute.Int("fast_sandbox.oci_layer_count", len(manifest.Layers)))
	if len(annotations) != 0 {
		if manifest.Annotations == nil {
			manifest.Annotations = make(map[string]string)
		}
		for _, key := range []string{AnnotationSandboxUID, AnnotationNamespace, AnnotationCheckpointID, AnnotationTemplateID, annotationRootfsID} {
			delete(manifest.Annotations, key)
		}
		for key, value := range annotations {
			manifest.Annotations[key] = value
		}
		raw, err = json.Marshal(manifest)
		if err != nil {
			return nil, "", err
		}
		if len(raw) > 1<<20 {
			return nil, "", fmt.Errorf("OCI manifest exceeds 1 MiB metadata limit")
		}
	}
	var inheritedCount, reusedCount, uploadedCount int
	var uploadedBytes int64
	for _, desc := range append([]oci.Descriptor{manifest.Config}, manifest.Layers...) {
		outcome, pushErr := pushLocalBlob(ctx, repo, dir, desc, role, sources, credentials)
		if pushErr != nil {
			return nil, "", pushErr
		}
		switch outcome {
		case blobPushInherited:
			inheritedCount++
		case blobPushReused:
			reusedCount++
		case blobPushUploaded:
			uploadedCount++
			uploadedBytes += desc.Size
		}
	}
	span.SetAttributes(
		attribute.Int("fast_sandbox.inherited_blobs_count", inheritedCount),
		attribute.Int("fast_sandbox.reused_blobs_count", reusedCount),
		attribute.Int("fast_sandbox.uploaded_blobs_count", uploadedCount),
		attribute.Int64("fast_sandbox.uploaded_bytes", uploadedBytes),
	)

	desc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, raw)
	if err = pushImmutableManifest(ctx, repo, tag+suffix, desc, raw); err != nil {
		return nil, "", err
	}
	immutable := repo.Reference.Registry + "/" + repo.Reference.Repository + "@" + desc.Digest.String()
	return raw, immutable, nil
}

type blobPushOutcome uint8

const (
	blobPushInherited blobPushOutcome = iota + 1
	blobPushReused
	blobPushUploaded
)

func pushLocalBlob(ctx context.Context, repo *remote.Repository, dir string, desc oci.Descriptor, role string, sources map[string]string, credentials CredentialFunc) (blobPushOutcome, error) {
	if desc.Digest.Algorithm() != digest.SHA256 {
		return 0, fmt.Errorf("unsupported blob digest")
	}
	if err := desc.Digest.Validate(); err != nil {
		return 0, err
	}
	file, e := os.Open(filepath.Join(dir, "blobs/sha256", desc.Digest.Encoded()))
	if os.IsNotExist(e) && sources[desc.Digest.String()] != "" {
		streamed, inheritErr := inheritBlob(ctx, repo, desc, sources[desc.Digest.String()], role, credentials)
		if inheritErr != nil {
			return 0, inheritErr
		}
		if streamed {
			return blobPushUploaded, nil
		}
		return blobPushInherited, nil
	}
	if e != nil {
		return 0, e
	}
	defer file.Close()
	verifier := desc.Digest.Verifier()
	n, e := io.Copy(verifier, file)
	if e != nil || n != desc.Size || !verifier.Verified() {
		return 0, fmt.Errorf("blob digest/size mismatch: %s", desc.Digest)
	}
	if _, e = file.Seek(0, 0); e != nil {
		return 0, e
	}
	exists, e := repo.Blobs().Exists(ctx, desc)
	if e != nil {
		return 0, e
	}
	if exists {
		return blobPushReused, nil
	}
	pushCtx, span := observability.StartClient(ctx, "ocitemplate.push.blob",
		attribute.String("fast_sandbox.oci_image_role", role),
		attribute.String("fast_sandbox.oci_blob_action", "pushed"),
		attribute.String("fast_sandbox.oci_media_type", desc.MediaType),
		attribute.Int64("fast_sandbox.blob_bytes", desc.Size),
		attribute.String("fast_sandbox.oci_blob_digest", desc.Digest.String()),
	)
	e = repo.Blobs().Push(pushCtx, desc, file)
	observability.End(span, e)
	if e != nil {
		return 0, e
	}
	return blobPushUploaded, nil
}

// BasicCredential keeps OCI metadata and native OverlayBD reads on the same
// authentication contract. Identity tokens alone must not become anonymous reads.
func BasicCredential(username, password, identityToken string) (auth.Credential, error) {
	if username == "" && password == "" && identityToken != "" {
		return auth.EmptyCredential, fmt.Errorf("OCI identitytoken-only credentials are not supported; use anonymous or username/password authentication")
	}
	return auth.Credential{Username: username, Password: password}, nil
}
