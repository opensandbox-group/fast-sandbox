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
	"sync"
	"sync/atomic"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"
	"oras.land/oras-go/v2/registry/remote/retry"
)

const (
	Prefix                      = "oci://"
	ProvisionalCheckpointPrefix = "oci-provisional://"
)

// ProvisionalCheckpointRef builds the local-only provisional checkpoint URI
// returned while background fsb-vm pack and PreparePublish are still running.
// Embedding destination (<registry>/<repository>:<snapshotID>) lets the
// reconciler probe the remote OCI registry if the producing Pod is lost after
// PushPrepared commits but before Succeeded is observed.
func ProvisionalCheckpointRef(podUID, destination string) string {
	scope := strings.TrimSpace(podUID)
	if scope == "" {
		scope = "local"
	}
	return ProvisionalCheckpointPrefix + scope + "/" + strings.TrimPrefix(strings.TrimSpace(destination), Prefix)
}

func IsProvisionalCheckpointRef(ref string) bool {
	return strings.HasPrefix(ref, ProvisionalCheckpointPrefix)
}

// ParseProvisionalCheckpointRef parses a provisional checkpoint URI of the form
// oci-provisional://<podUID>/<registry>/<repository>:<snapshotID>.
func ParseProvisionalCheckpointRef(ref string) (podUID, destination, snapshotID string, ok bool) {
	if !IsProvisionalCheckpointRef(ref) {
		return "", "", "", false
	}
	rest := strings.TrimPrefix(ref, ProvisionalCheckpointPrefix)
	podUID, rawDest, found := strings.Cut(rest, "/")
	if !found || podUID == "" || rawDest == "" || strings.ContainsAny(podUID, " \t\r\n") {
		return "", "", "", false
	}
	parsed, err := registry.ParseReference(rawDest)
	if err != nil || parsed.Reference == "" || strings.HasPrefix(parsed.Reference, "sha256:") {
		return "", "", "", false
	}
	canonical := parsed.Registry + "/" + parsed.Repository + ":" + parsed.Reference
	if rawDest != canonical || validatePairID(parsed.Reference) != nil {
		return "", "", "", false
	}
	return podUID, canonical, parsed.Reference, true
}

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

// ProbeProvisionalCheckpoint checks whether a provisional checkpoint's
// destination (<registry>/<repository>:<snapshotID>) has already been committed
// to the remote registry for the expected owner, verifying both the snapfiles
// owner annotations and the paired rootfs manifest. Returns the immutable
// oci://...@sha256:... reference and encoded digest when found, or
// (found=false, err=nil) when absent or owned by another sandbox.
func ProbeProvisionalCheckpoint(
	ctx context.Context,
	destination, expectedSandboxUID, expectedNamespace, expectedSnapshotID string,
	credentials CredentialFunc,
	options ...RepositoryOption,
) (immutableRef, artifactDigest string, found bool, err error) {
	repo, ref, err := Repository(destination, credentials, options...)
	if err != nil {
		return "", "", false, err
	}
	return ProbeProvisionalCheckpointFrom(ctx, ref, repo, expectedSandboxUID, expectedNamespace, expectedSnapshotID)
}

// ProbeProvisionalCheckpointFrom probes a MetadataRepository for a published
// checkpoint pair matching expectedSandboxUID, expectedNamespace, and
// expectedSnapshotID.
func ProbeProvisionalCheckpointFrom(
	ctx context.Context,
	ref registry.Reference,
	repo MetadataRepository,
	expectedSandboxUID, expectedNamespace, expectedSnapshotID string,
) (immutableRef, artifactDigest string, found bool, err error) {
	if strings.TrimSpace(expectedSandboxUID) == "" || strings.TrimSpace(expectedNamespace) == "" {
		return "", "", false, nil
	}
	snapshotID := ref.Reference
	if snapshotID == "" || strings.HasPrefix(snapshotID, "sha256:") || validatePairID(snapshotID) != nil {
		return "", "", false, nil //nolint:nilerr // fail closed as absent on invalid snapshot tag
	}
	if expectedSnapshotID != "" && snapshotID != expectedSnapshotID {
		return "", "", false, nil
	}
	desc, err := repo.Resolve(ctx, snapshotID+"_snapfiles")
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return "", "", false, nil
		}
		return "", "", false, err
	}
	if desc.MediaType != oci.MediaTypeImageManifest || desc.Digest.Validate() != nil || desc.Digest.Algorithm() != digest.SHA256 {
		return "", "", false, nil //nolint:nilerr // fail closed as absent on unexpected remote descriptor
	}
	raw, err := fetchSmall(ctx, repo, desc)
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return "", "", false, nil
		}
		return "", "", false, err
	}
	var manifest oci.Manifest
	if unmarshalErr := json.Unmarshal(raw, &manifest); unmarshalErr != nil {
		return "", "", false, nil //nolint:nilerr // fail closed as absent on malformed remote manifest
	}
	if manifest.Config.MediaType != oci.MediaTypeImageConfig {
		return "", "", false, nil
	}
	if manifest.Annotations[AnnotationSandboxUID] != expectedSandboxUID ||
		manifest.Annotations[AnnotationNamespace] != expectedNamespace ||
		manifest.Annotations[AnnotationCheckpointID] != snapshotID ||
		manifest.Annotations[AnnotationTemplateID] != snapshotID {
		return "", "", false, nil
	}
	if _, err := resolvePair(ctx, repo, ref, desc, manifest); err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return "", "", false, nil
		}
		return "", "", false, err
	}
	return Prefix + ref.Registry + "/" + ref.Repository + "@" + desc.Digest.String(), desc.Digest.Encoded(), true, nil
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
	if desc.Size < 0 || desc.Size > MaxMetadataBytes {
		return nil, fmt.Errorf("template metadata exceeds 1 MiB")
	}
	return content.FetchAll(ctx, repo, desc)
}

// PublishedCheckpoint contains the exact immutable metadata that was published.
// It can seed the existing restore cache without another registry round trip.
type PublishedCheckpoint struct {
	Reference          string                     `json:"reference"`
	Metadata           json.RawMessage            `json:"metadata"`
	Manifests          map[string]json.RawMessage `json:"manifests"`
	RequiredLocalBlobs []string                   `json:"requiredLocalBlobs,omitempty"`
}

// PreparedPublish holds the final pre-encoded OCI manifests and metadata
// computed before remote upload starts, so PushPrepared publishes byte-identical
// manifests with the same immutable digest.
type PreparedPublish struct {
	Published       *PublishedCheckpoint
	ArtifactDigest  string
	LocalConsumable bool

	destination                string
	ref                        registry.Reference
	options                    []RepositoryOption
	localBlobCacheDir          string
	sources                    map[string]string
	images                     []preparedImage
	liveConfirmedBlobs         map[digest.Digest]struct{}
	preparedPlainHTTP          bool
	preparedCredFingerprint    [32]byte
	preparedHasCredFingerprint bool
	pushAttempts               atomic.Int32
}

type preparedImage struct {
	role      string
	tag       string
	raw       []byte
	desc      oci.Descriptor
	manifest  oci.Manifest
	immutable string
}

var errMountRequiresStream = errors.New("cross-repository mount requires blob streaming")

func refuseMountStream() (io.ReadCloser, error) {
	return nil, errMountRequiresStream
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
func PushForCache(ctx context.Context, dir, destination string, metadata []byte, credentials CredentialFunc, options ...RepositoryOption) (*PublishedCheckpoint, error) {
	// Skip prepare-stage local-consumability probing and blob pre-hashing:
	// PushForCache does not expose LocalConsumable before PushPrepared, which
	// already verifies each staging blob once and resolves inherited layers.
	prepared, err := preparePublish(ctx, dir, destination, metadata, credentials, "", false, false, options...)
	if err != nil {
		return nil, err
	}
	if err := PushPrepared(ctx, prepared, dir, credentials, options...); err != nil {
		return nil, err
	}
	return prepared.Published, nil
}

// PreparePublish validates the local packed layout, encodes the final annotated
// manifests once, verifies local blob integrity, and evaluates whether the
// artifact can be consumed locally before remote upload completes.
func PreparePublish(ctx context.Context, dir, destination string, metadata []byte, credentials CredentialFunc, localBlobCacheDir string, options ...RepositoryOption) (*PreparedPublish, error) {
	return preparePublish(ctx, dir, destination, metadata, credentials, localBlobCacheDir, true, true, options...)
}

// PreparePublishVerifiedStaging matches PreparePublish for private staging dirs
// freshly hashed by fsb-vm pack, checking regular-file type and size only for
// staging blobs and process-verified localBlobCacheDir inodes; unattested
// localBlobCacheDir files, PreparePublish, and PushPrepared uploads remain
// SHA-256 digest-verified.
func PreparePublishVerifiedStaging(ctx context.Context, dir, destination string, metadata []byte, credentials CredentialFunc, localBlobCacheDir string, options ...RepositoryOption) (*PreparedPublish, error) {
	return preparePublish(ctx, dir, destination, metadata, credentials, localBlobCacheDir, true, false, options...)
}

func preparePublish(ctx context.Context, dir, destination string, metadata []byte, credentials CredentialFunc, localBlobCacheDir string, evaluateLocal, verifyStagingDigest bool, options ...RepositoryOption) (*PreparedPublish, error) {
	repo, ref, err := Repository(destination, credentials, options...)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(ref.Reference, "sha256:") {
		return nil, fmt.Errorf("publish destination must have a tag")
	}
	var credFP [32]byte
	hasCredFP := false
	if evaluateLocal {
		credFP, hasCredFP = destinationCredFingerprint(ctx, ref, credentials)
	}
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
		return prepareRootfsMetadataImage(ctx, repo, ref, destination, dir, root, sources, localBlobCacheDir, evaluateLocal, verifyStagingDigest, credFP, hasCredFP, options)
	}
	root, snap, err := selectPairImages(index.Images)
	if err != nil {
		return nil, err
	}
	rootPrepared, err := prepareLocalImage(repo, dir, ref.Reference, *root, map[string]string{AnnotationTemplateID: ref.Reference})
	if err != nil {
		return nil, err
	}
	snapPrepared, err := prepareLocalImage(repo, dir, ref.Reference, *snap, annotations)
	if err != nil {
		return nil, err
	}
	images := []preparedImage{rootPrepared, snapPrepared}
	localConsumable, requiredLocalBlobs, liveConfirmed, err := preparePublishBlobs(ctx, repo, dir, images, sources, localBlobCacheDir, evaluateLocal, verifyStagingDigest, credFP, hasCredFP)
	if err != nil {
		return nil, err
	}
	payload, err := pairMetadata(ref, snapPrepared.desc, rootPrepared.desc, snapPrepared.manifest)
	if err != nil {
		return nil, err
	}
	return &PreparedPublish{
		Published: &PublishedCheckpoint{
			Reference: Prefix + snapPrepared.immutable,
			Metadata:  payload,
			Manifests: map[string]json.RawMessage{
				rootPrepared.immutable: rootPrepared.raw,
				snapPrepared.immutable: snapPrepared.raw,
			},
			RequiredLocalBlobs: requiredLocalBlobs,
		},
		ArtifactDigest:             snapPrepared.desc.Digest.Encoded(),
		LocalConsumable:            localConsumable,
		destination:                destination,
		ref:                        ref,
		options:                    append([]RepositoryOption(nil), options...),
		localBlobCacheDir:          localBlobCacheDir,
		sources:                    sources,
		images:                     images,
		liveConfirmedBlobs:         liveConfirmed,
		preparedPlainHTTP:          repo.PlainHTTP,
		preparedCredFingerprint:    credFP,
		preparedHasCredFingerprint: hasCredFP,
	}, nil
}

func shouldReuseLiveConfirmedBlobs(prepared *PreparedPublish, repo *remote.Repository, credFP [32]byte, hasCredFP bool, attempt int32) bool {
	return attempt == 1 &&
		len(prepared.liveConfirmedBlobs) > 0 &&
		prepared.preparedPlainHTTP == repo.PlainHTTP &&
		prepared.preparedHasCredFingerprint &&
		hasCredFP &&
		prepared.preparedCredFingerprint == credFP
}

// PushPrepared uploads the blobs and exact pre-encoded manifests produced by PreparePublish.
func PushPrepared(ctx context.Context, prepared *PreparedPublish, dir string, credentials CredentialFunc, options ...RepositoryOption) error {
	if prepared == nil || prepared.Published == nil || len(prepared.images) == 0 {
		return errors.New("prepared OCI publish is empty")
	}
	effectiveOptions := options
	if len(effectiveOptions) == 0 {
		effectiveOptions = prepared.options
	}
	repo, ref, err := Repository(prepared.destination, credentials, effectiveOptions...)
	if err != nil {
		return err
	}
	parentSpan := oteltrace.SpanFromContext(ctx)
	parentSpan.SetAttributes(
		attribute.String("fast_sandbox.oci_registry", ref.Registry),
		attribute.String("fast_sandbox.oci_repository", ref.Repository),
		attribute.Int("fast_sandbox.oci_image_count", len(prepared.images)),
	)
	attempt := prepared.pushAttempts.Add(1)
	credFP, hasCredFP := destinationCredFingerprint(ctx, ref, credentials)
	state := &pushBlobState{
		credFingerprint:    credFP,
		hasCredFingerprint: hasCredFP,
		confirmedExists:    make(map[digest.Digest]struct{}),
		confirmedMissing:   make(map[digest.Digest]struct{}),
	}
	var skippedExists []digest.Digest
	if shouldReuseLiveConfirmedBlobs(prepared, repo, credFP, hasCredFP, attempt) {
		for sum := range prepared.liveConfirmedBlobs {
			state.confirmedExists[sum] = struct{}{}
			skippedExists = append(skippedExists, sum)
		}
	}
	if attempt == 1 && hasCredFP {
		skippedExists = append(skippedExists, seedFreshConfirmedInheritedBlobs(repo, prepared.images, prepared.sources, state)...)
	}
	if err := revalidateInheritedBlobs(ctx, repo, dir, prepared.images, prepared.sources, state); err != nil {
		return err
	}
	invalidateRejected := func(pushErr error) {
		if len(skippedExists) > 0 && isBlobOrManifestRejected(pushErr) {
			for _, sum := range skippedExists {
				defaultConfirmedRemoteBlobCache.Delete(makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, credFP, sum))
			}
		}
	}
	var stats ociPushStats
	// Upload all config and layer blobs across every image before committing
	// any manifest tag so canceling mid-upload (e.g. during a large snapfiles
	// memory blob) never leaves an orphan <id>_rootfs tag behind.
	for _, image := range prepared.images {
		if err := pushPreparedImageBlobs(ctx, repo, dir, image, prepared.sources, credentials, prepared.localBlobCacheDir, state, &stats); err != nil {
			invalidateRejected(err)
			return err
		}
	}
	for _, image := range prepared.images {
		if err := pushImmutableManifest(ctx, repo, image.tag, image.desc, image.raw); err != nil {
			invalidateRejected(err)
			return err
		}
	}
	stats.recordOn(parentSpan)
	return nil
}

func seedFreshConfirmedInheritedBlobs(repo *remote.Repository, images []preparedImage, sources map[string]string, state *pushBlobState) []digest.Digest {
	if state == nil || !state.hasCredFingerprint || len(sources) == 0 || confirmedRemoteBlobRevalidateInterval <= 0 {
		return nil
	}
	var skipped []digest.Digest
	consider := func(desc oci.Descriptor) {
		if desc.Digest.Algorithm() != digest.SHA256 || desc.Digest.Validate() != nil {
			return
		}
		if _, ok := state.confirmedExists[desc.Digest]; ok || sources[desc.Digest.String()] == "" {
			return
		}
		key := makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, state.credFingerprint, desc.Digest)
		if defaultConfirmedRemoteBlobCache.HasFresh(key, confirmedRemoteBlobRevalidateInterval) {
			state.confirmedExists[desc.Digest] = struct{}{}
			skipped = append(skipped, desc.Digest)
		}
	}
	for _, image := range images {
		consider(image.manifest.Config)
		for _, layer := range image.manifest.Layers {
			consider(layer)
		}
	}
	return skipped
}

func isBlobOrManifestRejected(err error) bool {
	var response *errcode.ErrorResponse
	return errors.As(err, &response) && (response.StatusCode == http.StatusBadRequest || response.StatusCode == http.StatusNotFound)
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

const (
	slowBlobEventDuration = 50 * time.Millisecond
	largeBlobEventBytes   = 1 << 20
)

type ociPushStats struct {
	inherited int
	reused    int
	uploaded  int
	bytes     int64
}

func (s *ociPushStats) recordOn(span oteltrace.Span) {
	if s == nil {
		return
	}
	span.SetAttributes(
		attribute.Int("fast_sandbox.inherited_blobs_count", s.inherited),
		attribute.Int("fast_sandbox.reused_blobs_count", s.reused),
		attribute.Int("fast_sandbox.uploaded_blobs_count", s.uploaded),
		attribute.Int64("fast_sandbox.uploaded_bytes", s.bytes),
	)
}

func recordBlobTransferEvent(ctx context.Context, role, action string, desc oci.Descriptor, elapsed time.Duration) {
	if elapsed < slowBlobEventDuration && desc.Size < largeBlobEventBytes {
		return
	}
	oteltrace.SpanFromContext(ctx).AddEvent("ocitemplate.blob_uploaded", oteltrace.WithAttributes(
		attribute.String("fast_sandbox.oci_image_role", role),
		attribute.String("fast_sandbox.oci_blob_action", action),
		attribute.Int64("fast_sandbox.blob_bytes", desc.Size),
		attribute.Int64("fast_sandbox.duration_ms", elapsed.Milliseconds()),
	))
}

// inheritBlob ensures an inherited layer exists in destination without
// downloading it into local staging. Already-confirmed blobs skip network I/O;
// otherwise it checks Exists, attempts metadata-only cross-repo Mount before
// uploading from localBlobCacheDir, and falls back to streaming from source.
func inheritBlob(
	ctx context.Context,
	destination *remote.Repository,
	desc oci.Descriptor,
	source, role string,
	credentials CredentialFunc,
	localBlobCacheDir string,
	state *pushBlobState,
) (blobPushOutcome, error) {
	if state != nil {
		if _, ok := state.confirmedExists[desc.Digest]; ok {
			return blobPushInherited, nil
		}
	}
	if state == nil || !state.isConfirmedMissing(desc.Digest) {
		exists, err := destination.Blobs().Exists(ctx, desc)
		if err != nil {
			return 0, err
		}
		if exists {
			state.recordRemoteConfirmed(destination, desc.Digest)
			return blobPushInherited, nil
		}
		state.recordRemoteMissing(destination, desc.Digest)
	}
	parsed, err := registry.ParseReference(strings.TrimPrefix(source, Prefix) + "@" + desc.Digest.String())
	if err != nil {
		return 0, err
	}
	var mountErr error
	if parsed.Registry == destination.Reference.Registry && parsed.Repository != destination.Reference.Repository {
		// Attempt metadata-only cross-repo Mount before uploading from
		// localBlobCacheDir so locally cached base/parent layers do not
		// trigger unnecessary network uploads when the source repo has them.
		mountErr = destination.Mount(ctx, desc, parsed.Repository, refuseMountStream)
		if mountErr == nil {
			state.recordRemoteConfirmed(destination, desc.Digest)
			return blobPushInherited, nil
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
	}
	if localBlobCacheDir != "" {
		pushed, localErr := pushBlobFromLocalCache(ctx, destination, localBlobCacheDir, desc, role)
		if localErr != nil {
			return 0, localErr
		}
		if pushed {
			state.recordRemoteConfirmed(destination, desc.Digest)
			return blobPushUploaded, nil
		}
	}
	if mountErr != nil && !canFallbackFromMountError(mountErr) {
		return 0, mountErr
	}
	if err := streamInheritedBlob(ctx, destination, desc, source, role, credentials); err != nil {
		return 0, err
	}
	state.recordRemoteConfirmed(destination, desc.Digest)
	return blobPushUploaded, nil
}

func streamInheritedBlob(ctx context.Context, destination *remote.Repository, desc oci.Descriptor, source, role string, credentials CredentialFunc) error {
	from, _, err := Repository(source+"@"+desc.Digest.String(), credentials, WithPlainHTTP(destination.PlainHTTP))
	if err != nil {
		return err
	}
	started := time.Now()
	stream, err := from.Blobs().Fetch(ctx, desc)
	if err != nil {
		return err
	}
	defer stream.Close()
	if err := destination.Blobs().Push(ctx, desc, stream); err != nil {
		return err
	}
	recordBlobTransferEvent(ctx, role, "streamed", desc, time.Since(started))
	return nil
}

func canFallbackFromMountError(err error) bool {
	if errors.Is(err, errMountRequiresStream) {
		return true
	}
	// A destination writer may lack source-read permission. Some registries
	// reject the mount instead of offering an upload; stream with the two
	// separate accounts in that case.
	var response *errcode.ErrorResponse
	return errors.As(err, &response) && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden)
}

func selectPairImages(images []localImage) (*localImage, *localImage, error) {
	var root, snap *localImage
	for i := range images {
		image := &images[i]
		switch {
		case strings.HasSuffix(image.Name, "_rootfs"):
			if root != nil {
				return nil, nil, fmt.Errorf("duplicate rootfs image")
			}
			root = image
		case strings.HasSuffix(image.Name, "_snapfiles"):
			if snap != nil {
				return nil, nil, fmt.Errorf("duplicate snapfiles image")
			}
			snap = image
		default:
			return nil, nil, fmt.Errorf("unknown pair image %q", image.Name)
		}
	}
	if root == nil || snap == nil {
		return nil, nil, fmt.Errorf("template requires rootfs and snapfiles")
	}
	return root, snap, nil
}

type localImage struct {
	Name   string `json:"name"`
	File   string `json:"manifest_file"`
	Digest string `json:"manifest_digest"`
}

func prepareLocalImage(repo *remote.Repository, dir, tag string, image localImage, annotations map[string]string) (preparedImage, error) {
	if filepath.Base(image.File) != image.File {
		return preparedImage{}, fmt.Errorf("invalid manifest file")
	}
	suffix := ""
	role := ""
	switch {
	case strings.HasSuffix(image.Name, "_rootfs"):
		suffix, role = "_rootfs", "rootfs"
	case strings.HasSuffix(image.Name, "_snapfiles"):
		suffix, role = "_snapfiles", "snapfiles"
	default:
		return preparedImage{}, fmt.Errorf("unknown pair image %q", image.Name)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "manifest", image.File))
	if err != nil {
		return preparedImage{}, err
	}
	if digest.FromBytes(raw).String() != image.Digest {
		return preparedImage{}, fmt.Errorf("manifest digest mismatch")
	}
	var manifest oci.Manifest
	if err = json.Unmarshal(raw, &manifest); err != nil {
		return preparedImage{}, err
	}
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
			return preparedImage{}, err
		}
		if len(raw) > MaxMetadataBytes {
			return preparedImage{}, fmt.Errorf("OCI manifest exceeds 1 MiB metadata limit")
		}
	}
	desc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, raw)
	immutable := repo.Reference.Registry + "/" + repo.Reference.Repository + "@" + desc.Digest.String()
	return preparedImage{
		role:      role,
		tag:       tag + suffix,
		raw:       raw,
		desc:      desc,
		manifest:  manifest,
		immutable: immutable,
	}, nil
}

type publishBlobDescriptor struct {
	desc    oci.Descriptor
	isLayer bool
}

func collectUniquePublishDescriptors(images []preparedImage) ([]publishBlobDescriptor, error) {
	seen := make(map[digest.Digest]int)
	var descriptors []publishBlobDescriptor
	record := func(desc oci.Descriptor, isLayer bool) error {
		if desc.Digest.Algorithm() != digest.SHA256 {
			return fmt.Errorf("unsupported blob digest")
		}
		if err := desc.Digest.Validate(); err != nil {
			return err
		}
		if desc.Size < 0 {
			return fmt.Errorf("invalid negative blob size for %s", desc.Digest)
		}
		if idx, ok := seen[desc.Digest]; ok {
			if descriptors[idx].desc.Size != desc.Size {
				return fmt.Errorf("conflicting blob size for %s: %d vs %d", desc.Digest, descriptors[idx].desc.Size, desc.Size)
			}
			if isLayer {
				descriptors[idx].isLayer = true
			}
			return nil
		}
		seen[desc.Digest] = len(descriptors)
		descriptors = append(descriptors, publishBlobDescriptor{desc: desc, isLayer: isLayer})
		return nil
	}
	for _, image := range images {
		if err := record(image.manifest.Config, false); err != nil {
			return nil, err
		}
		for _, layer := range image.manifest.Layers {
			if err := record(layer, true); err != nil {
				return nil, err
			}
		}
	}
	return descriptors, nil
}

type blobProbeOutcome struct {
	consumable    bool
	requiresLocal bool
	liveConfirmed bool
}

type pendingBlobProbe struct {
	index  int
	item   publishBlobDescriptor
	source string
}

func preparePublishBlobs(
	ctx context.Context,
	repo *remote.Repository,
	dir string,
	images []preparedImage,
	sources map[string]string,
	localBlobCacheDir string,
	evaluateLocal, verifyStagingDigest bool,
	credFingerprint [32]byte,
	useRemoteCache bool,
) (bool, []string, map[digest.Digest]struct{}, error) {
	descriptors, err := collectUniquePublishDescriptors(images)
	if err != nil {
		return false, nil, nil, err
	}
	if !evaluateLocal {
		return false, nil, nil, nil
	}
	outcomes, pending, err := classifyPublishBlobs(repo, dir, descriptors, sources, localBlobCacheDir, verifyStagingDigest, credFingerprint, useRemoteCache)
	if err != nil {
		return false, nil, nil, err
	}
	if !probePendingBlobs(ctx, pending, outcomes, func(probeCtx context.Context, p pendingBlobProbe) blobProbeOutcome {
		consumable, requiresLocal, liveConfirmed := ensureInheritedBlobLocallyConsumable(
			probeCtx, repo, p.item.desc, p.source, localBlobCacheDir, p.item.isLayer && verifyStagingDigest,
		)
		if liveConfirmed && useRemoteCache {
			defaultConfirmedRemoteBlobCache.Put(makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, credFingerprint, p.item.desc.Digest))
		}
		return blobProbeOutcome{
			consumable:    consumable,
			requiresLocal: requiresLocal,
			liveConfirmed: liveConfirmed,
		}
	}) {
		return false, nil, nil, nil
	}
	consumable, requiredLocalBlobs, liveConfirmed := assembleProbeOutcomes(descriptors, outcomes)
	return consumable, requiredLocalBlobs, liveConfirmed, nil
}

func classifyPublishBlobs(
	repo *remote.Repository,
	dir string,
	descriptors []publishBlobDescriptor,
	sources map[string]string,
	localBlobCacheDir string,
	verifyStagingDigest bool,
	credFingerprint [32]byte,
	useRemoteCache bool,
) ([]blobProbeOutcome, []pendingBlobProbe, error) {
	outcomes := make([]blobProbeOutcome, len(descriptors))
	var pending []pendingBlobProbe
	for i, item := range descriptors {
		blobPath := filepath.Join(dir, "blobs/sha256", item.desc.Digest.Encoded())
		info, verifyErr := verifyStagingBlob(blobPath, item.desc, verifyStagingDigest)
		if verifyErr == nil {
			// Record staging blob inode provenance so chained snapshots that
			// later inherit this hard-linked layer from localBlobCacheDir avoid
			// re-hashing the same immutable file.
			defaultVerifiedLocalBlobCache.Record(info, item.desc)
			outcomes[i] = blobProbeOutcome{consumable: true}
			continue
		}
		if !os.IsNotExist(verifyErr) {
			return nil, nil, verifyErr
		}
		source := sources[item.desc.Digest.String()]
		if source == "" {
			return nil, nil, verifyErr
		}
		if useRemoteCache && defaultConfirmedRemoteBlobCache.Has(makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, credFingerprint, item.desc.Digest)) {
			outcomes[i] = blobProbeOutcome{consumable: true}
			continue
		}
		// Only layer descriptors are tracked and pinned in cache-checkpoint;
		// a non-layer (config) missing from staging cannot rely on localBlobCacheDir.
		if !verifyStagingDigest && item.isLayer && hasVerifiedLocalBlob(localBlobCacheDir, item.desc) {
			outcomes[i] = blobProbeOutcome{consumable: true, requiresLocal: true}
			continue
		}
		pending = append(pending, pendingBlobProbe{index: i, item: item, source: source})
	}
	return outcomes, pending, nil
}

func verifyStagingBlob(path string, desc oci.Descriptor, verifyDigest bool) (os.FileInfo, error) {
	if verifyDigest {
		return verifyLocalBlobFileInfo(path, desc)
	}
	return statLocalBlob(path, desc)
}

func probePendingBlobs(
	ctx context.Context,
	pending []pendingBlobProbe,
	outcomes []blobProbeOutcome,
	probeOne func(context.Context, pendingBlobProbe) blobProbeOutcome,
) bool {
	if len(pending) == 0 {
		return true
	}
	// Prime registry auth (pull and, on cold cross-repo targets, mount
	// pull,push+from scopes) on the first uncached descriptor before fanning
	// out so concurrent workers reuse repo's auth cache instead of
	// triggering an N-way Bearer token storm.
	first := probeOne(ctx, pending[0])
	outcomes[pending[0].index] = first
	if !first.consumable {
		return false
	}
	rest := pending[1:]
	if len(rest) == 0 {
		return true
	}
	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	workers := min(preparePublishProbeConcurrency, len(rest))
	var next atomic.Int64
	var failed atomic.Bool
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for !failed.Load() && probeCtx.Err() == nil {
				idx := int(next.Add(1) - 1)
				if idx >= len(rest) {
					return
				}
				res := probeOne(probeCtx, rest[idx])
				outcomes[rest[idx].index] = res
				if !res.consumable {
					failed.Store(true)
					cancelProbe()
					return
				}
			}
		}()
	}
	wg.Wait()
	return !failed.Load()
}

func assembleProbeOutcomes(descriptors []publishBlobDescriptor, outcomes []blobProbeOutcome) (bool, []string, map[digest.Digest]struct{}) {
	var requiredLocalBlobs []string
	var liveConfirmed map[digest.Digest]struct{}
	for i, item := range descriptors {
		if !outcomes[i].consumable {
			return false, nil, nil
		}
		if outcomes[i].requiresLocal {
			requiredLocalBlobs = append(requiredLocalBlobs, item.desc.Digest.String())
		}
		if outcomes[i].liveConfirmed {
			if liveConfirmed == nil {
				liveConfirmed = make(map[digest.Digest]struct{})
			}
			liveConfirmed[item.desc.Digest] = struct{}{}
		}
	}
	return true, requiredLocalBlobs, liveConfirmed
}

// ProbeRemoteBlobsExist performs live HEAD (Exists) checks against repository
// for each descriptor. It returns (true, nil) only when every descriptor exists
// remotely; a confirmed missing blob evicts any stale positive entry from the
// in-process confirmed-remote blob cache.
func ProbeRemoteBlobsExist(
	ctx context.Context,
	repository string,
	descriptors []oci.Descriptor,
	credentials CredentialFunc,
	options ...RepositoryOption,
) (bool, error) {
	if len(descriptors) == 0 {
		return true, nil
	}
	repoRef := strings.TrimPrefix(strings.TrimSpace(repository), Prefix)
	repo, ref, err := Repository(repoRef+":probe", credentials, options...)
	if err != nil {
		return false, err
	}
	credFP, hasCredFP := destinationCredFingerprint(ctx, ref, credentials)
	probeOne := func(probeCtx context.Context, desc oci.Descriptor) (bool, error) {
		exists, err := repo.Blobs().Exists(probeCtx, desc)
		if err != nil {
			return false, err
		}
		if hasCredFP {
			key := makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, credFP, desc.Digest)
			if exists {
				defaultConfirmedRemoteBlobCache.Put(key)
			} else {
				defaultConfirmedRemoteBlobCache.Delete(key)
			}
		}
		return exists, nil
	}
	ok, err := probeOne(ctx, descriptors[0])
	if err != nil || !ok {
		return ok, err
	}
	return probeRemainingRemoteBlobs(ctx, descriptors[1:], probeOne)
}

func probeRemainingRemoteBlobs(
	ctx context.Context,
	rest []oci.Descriptor,
	probeOne func(context.Context, oci.Descriptor) (bool, error),
) (bool, error) {
	if len(rest) == 0 {
		return true, nil
	}
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := min(preparePublishProbeConcurrency, len(rest))
	var (
		next      atomic.Int64
		completed atomic.Int64
		missing   atomic.Bool
		firstErr  error
		errOnce   sync.Once
		wg        sync.WaitGroup
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for !missing.Load() && probeCtx.Err() == nil {
				idx := int(next.Add(1) - 1)
				if idx >= len(rest) {
					return
				}
				exists, probeErr := probeOne(probeCtx, rest[idx])
				if probeErr != nil {
					errOnce.Do(func() { firstErr = probeErr })
					missing.Store(true)
					cancel()
					return
				}
				if !exists {
					missing.Store(true)
					cancel()
					return
				}
				completed.Add(1)
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return false, firstErr
	}
	if missing.Load() {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if completed.Load() != int64(len(rest)) {
		return false, context.Canceled
	}
	return true, nil
}

// ensureInheritedBlobLocallyConsumable verifies whether an inherited blob is
// reachable in the destination repository (via Exists or same-registry
// metadata-only Mount) or present in localBlobCacheDir. It never assumes a
// same-repository parent blob exists remotely because a chained snapshot can
// descend from an earlier Publishing parent whose upload failed or is still in
// flight; such cache-only parents return requiresLocal=true so cache-checkpoint
// fails closed if they vanish before pinning.
func ensureInheritedBlobLocallyConsumable(ctx context.Context, repo *remote.Repository, desc oci.Descriptor, source, localBlobCacheDir string, allowLocalCache bool) (consumable bool, requiresLocal bool, liveConfirmed bool) {
	parsed, err := registry.ParseReference(strings.TrimPrefix(source, Prefix) + "@" + desc.Digest.String())
	if err != nil {
		return false, false, false
	}
	exists, err := repo.Blobs().Exists(ctx, desc)
	if err == nil && exists {
		return true, false, true
	}
	if err == nil && parsed.Registry == repo.Reference.Registry && parsed.Repository != repo.Reference.Repository {
		if mountErr := repo.Mount(ctx, desc, parsed.Repository, refuseMountStream); mountErr == nil {
			return true, false, true
		}
	}
	if allowLocalCache && hasValidLocalBlob(localBlobCacheDir, desc) {
		return true, true, false
	}
	return false, false, false
}

func statLocalBlob(path string, desc oci.Descriptor) (os.FileInfo, error) {
	linfo, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !linfo.Mode().IsRegular() || linfo.Size() != desc.Size {
		return nil, fmt.Errorf("blob digest/size mismatch: %s", desc.Digest)
	}
	return linfo, nil
}

func verifyLocalBlobFileInfo(path string, desc oci.Descriptor) (os.FileInfo, error) {
	linfo, err := statLocalBlob(path, desc)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(linfo, info) || !info.Mode().IsRegular() || info.Size() != desc.Size {
		return nil, fmt.Errorf("blob digest/size mismatch: %s", desc.Digest)
	}
	verifier := desc.Digest.Verifier()
	n, err := io.Copy(verifier, file)
	if err != nil || n != desc.Size || !verifier.Verified() {
		return nil, fmt.Errorf("blob digest/size mismatch: %s", desc.Digest)
	}
	return info, nil
}

func hasVerifiedLocalBlob(localBlobCacheDir string, desc oci.Descriptor) bool {
	if localBlobCacheDir == "" {
		return false
	}
	path := filepath.Join(localBlobCacheDir, "sha256", desc.Digest.Encoded())
	linfo, err := statLocalBlob(path, desc)
	if err != nil {
		return false
	}
	if defaultVerifiedLocalBlobCache.Has(linfo, desc) {
		return true
	}
	info, err := verifyLocalBlobFileInfo(path, desc)
	if err != nil {
		return false
	}
	defaultVerifiedLocalBlobCache.Record(info, desc)
	return true
}

func hasValidLocalBlob(localBlobCacheDir string, desc oci.Descriptor) bool {
	if localBlobCacheDir == "" {
		return false
	}
	info, err := verifyLocalBlobFileInfo(filepath.Join(localBlobCacheDir, "sha256", desc.Digest.Encoded()), desc)
	if err != nil {
		return false
	}
	defaultVerifiedLocalBlobCache.Record(info, desc)
	return true
}

type pushBlobState struct {
	credFingerprint    [32]byte
	hasCredFingerprint bool
	confirmedExists    map[digest.Digest]struct{}
	confirmedMissing   map[digest.Digest]struct{}
}

func (s *pushBlobState) isConfirmedMissing(sum digest.Digest) bool {
	if s == nil {
		return false
	}
	_, ok := s.confirmedMissing[sum]
	return ok
}

func (s *pushBlobState) recordRemoteConfirmed(repo *remote.Repository, sum digest.Digest) {
	if s == nil {
		return
	}
	delete(s.confirmedMissing, sum)
	s.confirmedExists[sum] = struct{}{}
	if s.hasCredFingerprint {
		defaultConfirmedRemoteBlobCache.Put(makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, s.credFingerprint, sum))
	}
}

func (s *pushBlobState) recordRemoteMissing(repo *remote.Repository, sum digest.Digest) {
	if s == nil {
		return
	}
	s.confirmedMissing[sum] = struct{}{}
	if s.hasCredFingerprint {
		defaultConfirmedRemoteBlobCache.Delete(makeConfirmedRemoteBlobKey(repo.Reference, repo.PlainHTTP, s.credFingerprint, sum))
	}
}

type existsProbeState uint8

const (
	existsProbeUnprobed existsProbeState = iota
	existsProbePresent
	existsProbeMissing
)

func revalidateInheritedBlobs(ctx context.Context, repo *remote.Repository, dir string, images []preparedImage, sources map[string]string, state *pushBlobState) error {
	if state == nil || len(sources) == 0 {
		return nil
	}
	toCheck := collectInheritedBlobsToRevalidate(dir, images, sources, state)
	if len(toCheck) < 2 {
		return nil
	}
	results, err := probeExistsConcurrent(ctx, repo, toCheck)
	// Apply all definitively completed probes even if another sibling probe
	// failed or ctx was canceled, so confirmed misses are evicted immediately
	// while unprobed entries stay untouched.
	for i, desc := range toCheck {
		switch results[i] {
		case existsProbePresent:
			state.recordRemoteConfirmed(repo, desc.Digest)
		case existsProbeMissing:
			state.recordRemoteMissing(repo, desc.Digest)
		}
	}
	return err
}

func collectInheritedBlobsToRevalidate(dir string, images []preparedImage, sources map[string]string, state *pushBlobState) []oci.Descriptor {
	seen := make(map[digest.Digest]struct{})
	var toCheck []oci.Descriptor
	consider := func(desc oci.Descriptor) {
		if desc.Digest.Algorithm() != digest.SHA256 || desc.Digest.Validate() != nil {
			return
		}
		if _, dup := seen[desc.Digest]; dup {
			return
		}
		seen[desc.Digest] = struct{}{}
		if _, ok := state.confirmedExists[desc.Digest]; ok || sources[desc.Digest.String()] == "" {
			return
		}
		if _, err := os.Lstat(filepath.Join(dir, "blobs/sha256", desc.Digest.Encoded())); os.IsNotExist(err) {
			toCheck = append(toCheck, desc)
		}
	}
	for _, image := range images {
		consider(image.manifest.Config)
		for _, layer := range image.manifest.Layers {
			consider(layer)
		}
	}
	return toCheck
}

func probeExistsConcurrent(ctx context.Context, repo *remote.Repository, toCheck []oci.Descriptor) ([]existsProbeState, error) {
	results := make([]existsProbeState, len(toCheck))
	// Prime auth on the first descriptor before concurrent Exists revalidation.
	firstExists, err := repo.Blobs().Exists(ctx, toCheck[0])
	if err != nil {
		return results, err
	}
	results[0] = existsProbeOutcome(firstExists)
	rest := toCheck[1:]
	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	workers := min(preparePublishProbeConcurrency, len(rest))
	var next atomic.Int64
	var errOnce sync.Once
	var firstErr error
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for probeCtx.Err() == nil {
				idx := int(next.Add(1) - 1)
				if idx >= len(rest) {
					return
				}
				ok, existsErr := repo.Blobs().Exists(probeCtx, rest[idx])
				if existsErr != nil {
					errOnce.Do(func() {
						firstErr = existsErr
						cancelProbe()
					})
					return
				}
				results[idx+1] = existsProbeOutcome(ok)
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return results, firstErr
	}
	if err := ctx.Err(); err != nil {
		return results, err
	}
	return results, nil
}

func existsProbeOutcome(exists bool) existsProbeState {
	if exists {
		return existsProbePresent
	}
	return existsProbeMissing
}

func pushPreparedImageBlobs(ctx context.Context, repo *remote.Repository, dir string, image preparedImage, sources map[string]string, credentials CredentialFunc, localBlobCacheDir string, state *pushBlobState, stats *ociPushStats) error {
	for _, desc := range append([]oci.Descriptor{image.manifest.Config}, image.manifest.Layers...) {
		outcome, pushErr := pushLocalBlob(ctx, repo, dir, desc, image.role, sources, credentials, localBlobCacheDir, state)
		if pushErr != nil {
			return pushErr
		}
		if stats != nil {
			switch outcome {
			case blobPushInherited:
				stats.inherited++
			case blobPushReused:
				stats.reused++
			case blobPushUploaded:
				stats.uploaded++
				stats.bytes += desc.Size
			}
		}
	}
	return nil
}

type blobPushOutcome uint8

const (
	blobPushInherited blobPushOutcome = iota + 1
	blobPushReused
	blobPushUploaded
)

func pushLocalBlob(ctx context.Context, repo *remote.Repository, dir string, desc oci.Descriptor, role string, sources map[string]string, credentials CredentialFunc, localBlobCacheDir string, state *pushBlobState) (blobPushOutcome, error) {
	if desc.Digest.Algorithm() != digest.SHA256 {
		return 0, fmt.Errorf("unsupported blob digest")
	}
	if err := desc.Digest.Validate(); err != nil {
		return 0, err
	}
	file, e := os.Open(filepath.Join(dir, "blobs/sha256", desc.Digest.Encoded()))
	if os.IsNotExist(e) && sources[desc.Digest.String()] != "" {
		return inheritBlob(ctx, repo, desc, sources[desc.Digest.String()], role, credentials, localBlobCacheDir, state)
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
		state.recordRemoteConfirmed(repo, desc.Digest)
		return blobPushReused, nil
	}
	state.recordRemoteMissing(repo, desc.Digest)
	started := time.Now()
	if e = repo.Blobs().Push(ctx, desc, file); e != nil {
		return 0, e
	}
	state.recordRemoteConfirmed(repo, desc.Digest)
	recordBlobTransferEvent(ctx, role, "pushed", desc, time.Since(started))
	return blobPushUploaded, nil
}

// pushBlobFromLocalCache repairs chain-snapshot parent layers that were
// consumed during an earlier Publishing window whose upload later failed.
func pushBlobFromLocalCache(ctx context.Context, repo *remote.Repository, localBlobCacheDir string, desc oci.Descriptor, role string) (bool, error) {
	path := filepath.Join(localBlobCacheDir, "sha256", desc.Digest.Encoded())
	linfo, err := os.Lstat(path)
	if err != nil || !linfo.Mode().IsRegular() || linfo.Size() != desc.Size {
		return false, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return false, nil
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !os.SameFile(linfo, info) || !info.Mode().IsRegular() || info.Size() != desc.Size {
		return false, nil
	}
	verifier := desc.Digest.Verifier()
	n, err := io.Copy(verifier, file)
	if err != nil || n != desc.Size || !verifier.Verified() {
		return false, nil
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return false, nil
	}
	started := time.Now()
	if err := repo.Blobs().Push(ctx, desc, file); err != nil {
		return false, err
	}
	recordBlobTransferEvent(ctx, role, "pushed", desc, time.Since(started))
	return true, nil
}

// BasicCredential keeps OCI metadata and native OverlayBD reads on the same
// authentication contract. Identity tokens alone must not become anonymous reads.
func BasicCredential(username, password, identityToken string) (auth.Credential, error) {
	if username == "" && password == "" && identityToken != "" {
		return auth.EmptyCredential, fmt.Errorf("OCI identitytoken-only credentials are not supported; use anonymous or username/password authentication")
	}
	return auth.Credential{Username: username, Password: password}, nil
}
