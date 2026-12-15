package reconciler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/ocitemplate"
	"fast-sandbox/internal/registryconfig"
)

const (
	// SandboxImageIndex indexes Sandbox objects by spec.image for O(1) active
	// consumer checks before deleting published OCI snapshot manifests.
	SandboxImageIndex = "spec.image"
	// SnapshotSourceImageIndex indexes SandboxSnapshot objects by
	// assignment.AnnotationSnapshotSourceImage so detached Publishing child
	// snapshots keep protecting their parent OCI manifestRef after the source
	// Sandbox is deleted.
	SnapshotSourceImageIndex = "metadata.annotations.snapshotSourceImage"

	defaultMaxConcurrentDeletes = 8
	durableConsumerListPageSize = 500
)

var (
	// ErrSnapshotManifestInUse reports that an OCI snapshot manifest still has
	// active Sandboxes or non-terminal child/owner snapshots depending on it.
	ErrSnapshotManifestInUse = errors.New("snapshot manifest is in use")
	// ErrInvalidSnapshotManifestDelete reports a malformed manifest delete input.
	ErrInvalidSnapshotManifestDelete = errors.New("invalid snapshot manifest delete request")
)

// SnapshotManifestInUseError carries structured consumer counts when an OCI
// snapshot manifest deletion is deferred or rejected.
type SnapshotManifestInUseError struct {
	ManifestRef    string
	Sandboxes      int
	ChildSnapshots int
	ActiveOwners   int
}

func (e *SnapshotManifestInUseError) Error() string {
	return fmt.Sprintf("%s: %s still referenced by %d sandbox(es), %d in-flight child snapshot(s), %d in-flight snapshot task(s)",
		ErrSnapshotManifestInUse.Error(), e.ManifestRef, e.Sandboxes, e.ChildSnapshots, e.ActiveOwners)
}

func (e *SnapshotManifestInUseError) Unwrap() error {
	return ErrSnapshotManifestInUse
}

// DeleteSnapshotManifestInput describes one OCI snapshot manifest deletion.
type DeleteSnapshotManifestInput struct {
	Namespace           string
	PoolRef             string
	ManifestRef         string
	SnapshotID          string
	ArtifactDigest      string
	ExcludeSnapshotName string
}

// DeletePairFunc abstracts ocitemplate.DeletePair for unit tests.
type DeletePairFunc func(ctx context.Context, reference, id string, credentials ocitemplate.CredentialFunc, options ...ocitemplate.RepositoryOption) error

// SnapshotManifestDeleter safely deletes published OCI snapshot manifests
// after verifying SandboxPool registry Secret ownership, allowlist matching,
// and the absence of active Sandbox or in-flight snapshot consumers.
type SnapshotManifestDeleter struct {
	Client               client.Client
	DurableReader        client.Reader
	DeletePair           DeletePairFunc
	MaxConcurrentDeletes int

	semOnce sync.Once
	sem     chan struct{}
}

func (d *SnapshotManifestDeleter) acquireDeleteSlot(ctx context.Context) (func(), error) {
	d.semOnce.Do(func() {
		limit := d.MaxConcurrentDeletes
		if limit <= 0 {
			limit = defaultMaxConcurrentDeletes
		}
		d.sem = make(chan struct{}, limit)
	})
	select {
	case d.sem <- struct{}{}:
		return func() { <-d.sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// CanonicalOCIReference normalizes the registry hostname portion of an oci://
// reference to lowercase while leaving repository paths, digests, and non-OCI
// image strings untouched.
func CanonicalOCIReference(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, ocitemplate.Prefix) {
		return raw
	}
	bare := strings.TrimPrefix(trimmed, ocitemplate.Prefix)
	host, rest, ok := strings.Cut(bare, "/")
	if !ok || host == "" || rest == "" {
		return trimmed
	}
	return ocitemplate.Prefix + strings.ToLower(host) + "/" + rest
}

// matchExplicitOCICredential matches an explicit OCI reference using the exact
// ORAS reference parser used by ocitemplate.Repository, avoiding Docker Hub
// shorthand heuristics that treat single-label hosts as docker.io namespaces.
func matchExplicitOCICredential(compiled registryconfig.Compiled, rawRef string) (registryconfig.Credential, bool) {
	parsed, err := registry.ParseReference(strings.TrimPrefix(strings.TrimSpace(rawRef), ocitemplate.Prefix))
	if err != nil || parsed.Registry == "" || parsed.Repository == "" {
		return registryconfig.Credential{}, false
	}
	targetHost := registryconfig.NormalizeHost(parsed.Registry)
	repository := strings.Trim(parsed.Repository, "/")
	var selected registryconfig.Credential
	selectedLength := -1
	for _, credential := range compiled.Credentials {
		if registryconfig.NormalizeHost(credential.Host) != targetHost {
			continue
		}
		prefix := strings.Trim(credential.RepositoryPrefix, "/")
		if prefix != "" && repository != prefix && !strings.HasPrefix(repository, prefix+"/") {
			continue
		}
		if len(prefix) > selectedLength {
			selected = credential
			selectedLength = len(prefix)
		}
	}
	return selected, selectedLength >= 0
}

func sandboxConsumedReferences(sandbox *apiv1alpha2.Sandbox) []string {
	if sandbox == nil {
		return nil
	}
	var refs []string
	if sandbox.Spec.Image != "" {
		refs = append(refs, CanonicalOCIReference(sandbox.Spec.Image))
	}
	if sandbox.Status.Runtime.CheckpointActive() && sandbox.Status.Runtime.Checkpoint != nil {
		ckptRef := CanonicalOCIReference(sandbox.Status.Runtime.Checkpoint.ManifestRef)
		if ckptRef != "" && (len(refs) == 0 || refs[0] != ckptRef) {
			refs = append(refs, ckptRef)
		}
	}
	return refs
}

func sandboxConsumesManifest(sandbox *apiv1alpha2.Sandbox, canonicalManifestRef string) bool {
	for _, ref := range sandboxConsumedReferences(sandbox) {
		if ref == canonicalManifestRef {
			return true
		}
	}
	return false
}

// SandboxImageIndexValues extracts canonicalized Sandbox.Spec.Image and any
// active checkpoint manifestRef for SandboxImageIndex.
func SandboxImageIndexValues(object client.Object) []string {
	sandbox, ok := object.(*apiv1alpha2.Sandbox)
	if !ok {
		return nil
	}
	return sandboxConsumedReferences(sandbox)
}

// IndexSandboxImage registers SandboxImageIndex on indexer.
func IndexSandboxImage(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues)
}

// SnapshotSourceImageIndexValues extracts AnnotationSnapshotSourceImage for
// SnapshotSourceImageIndex.
func SnapshotSourceImageIndexValues(object client.Object) []string {
	snapshot, ok := object.(*apiv1alpha2.SandboxSnapshot)
	if !ok || snapshot.Annotations == nil {
		return nil
	}
	image := CanonicalOCIReference(snapshot.Annotations[assignment.AnnotationSnapshotSourceImage])
	if image == "" {
		return nil
	}
	return []string{image}
}

// IndexSnapshotSourceImage registers SnapshotSourceImageIndex on indexer.
func IndexSnapshotSourceImage(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues)
}

// ValidateDeleteSnapshotManifestInput validates and normalizes the request
// fields before any consumer lookup or registry call.
func ValidateDeleteSnapshotManifestInput(input DeleteSnapshotManifestInput) (DeleteSnapshotManifestInput, error) {
	input.Namespace = strings.TrimSpace(input.Namespace)
	input.PoolRef = strings.TrimSpace(input.PoolRef)
	input.ManifestRef = CanonicalOCIReference(strings.TrimSpace(input.ManifestRef))
	input.SnapshotID = strings.TrimSpace(input.SnapshotID)
	input.ArtifactDigest = strings.TrimSpace(input.ArtifactDigest)
	if input.Namespace == "" {
		return DeleteSnapshotManifestInput{}, fmt.Errorf("%w: namespace is required", ErrInvalidSnapshotManifestDelete)
	}
	if input.PoolRef == "" {
		return DeleteSnapshotManifestInput{}, fmt.Errorf("%w: pool_ref is required", ErrInvalidSnapshotManifestDelete)
	}
	if !strings.HasPrefix(input.ManifestRef, ocitemplate.Prefix) {
		return DeleteSnapshotManifestInput{}, fmt.Errorf("%w: manifest_ref must start with %s", ErrInvalidSnapshotManifestDelete, ocitemplate.Prefix)
	}
	if input.SnapshotID == "" {
		return DeleteSnapshotManifestInput{}, fmt.Errorf("%w: snapshot_id is required", ErrInvalidSnapshotManifestDelete)
	}
	if input.ArtifactDigest == "" {
		_, digest, ok := strings.Cut(input.ManifestRef, "@sha256:")
		if !ok || digest == "" {
			return DeleteSnapshotManifestInput{}, fmt.Errorf("%w: manifest_ref must be digest-pinned with @sha256:", ErrInvalidSnapshotManifestDelete)
		}
		input.ArtifactDigest = digest
	}
	if err := ocitemplate.ValidateDigestReference(input.ManifestRef, input.ArtifactDigest); err != nil {
		return DeleteSnapshotManifestInput{}, fmt.Errorf("%w: %w", ErrInvalidSnapshotManifestDelete, err)
	}
	return input, nil
}

// DeleteManifest verifies no active consumers depend on manifest_ref and then
// deletes the published OCI manifest (or pair) using the Pool's compiled
// registry Secret.
func (d *SnapshotManifestDeleter) DeleteManifest(ctx context.Context, raw DeleteSnapshotManifestInput) error {
	if d == nil || (d.Client == nil && d.DurableReader == nil) {
		return errors.New("snapshot manifest deleter is not configured")
	}
	input, err := ValidateDeleteSnapshotManifestInput(raw)
	if err != nil {
		return err
	}
	releaseSlot, err := d.acquireDeleteSlot(ctx)
	if err != nil {
		return err
	}
	defer releaseSlot()
	// Verify the target SandboxPool exists before reading <pool>-registry so
	// callers cannot probe arbitrary Secrets in namespaces without a matching
	// SandboxPool, then enforce the Pool's compiled registry allowlist before
	// consumer scans or any outbound network request.
	secretReader := d.DurableReader
	if secretReader == nil {
		secretReader = d.Client
	}
	pool, err := d.lookupPool(ctx, client.ObjectKey{Namespace: input.Namespace, Name: input.PoolRef})
	if err != nil {
		return err
	}
	var secret corev1.Secret
	if err := secretReader.Get(ctx, client.ObjectKey{Namespace: input.Namespace, Name: registrySecretName(input.PoolRef)}, &secret); err != nil {
		return err
	}
	if err := validatePoolRegistrySecret(pool, &secret); err != nil {
		return err
	}
	compiled, err := registryconfig.ParseCompiled(secret.Data[registryconfig.SecretKey])
	if err != nil {
		return err
	}
	matched, ok := matchExplicitOCICredential(compiled, input.ManifestRef)
	if !ok {
		return fmt.Errorf("%w: manifest_ref %q is not matched by Pool %q registry configuration", ErrInvalidSnapshotManifestDelete, input.ManifestRef, input.PoolRef)
	}
	if err := d.CheckActiveConsumers(ctx, input.Namespace, input.ManifestRef, input.ExcludeSnapshotName); err != nil {
		return err
	}
	credentials := func(_ context.Context, reference string) (auth.Credential, error) {
		value, found := matchExplicitOCICredential(compiled, reference)
		if !found {
			return auth.Credential{}, fmt.Errorf("%w: registry reference %q is not permitted by Pool %q registry configuration", ErrInvalidSnapshotManifestDelete, reference, input.PoolRef)
		}
		if value.WriteUsername != "" {
			value.Username, value.Password, value.IdentityToken = value.WriteUsername, value.WritePassword, ""
		}
		return ocitemplate.BasicCredential(value.Username, value.Password, value.IdentityToken)
	}
	var deleteOptions []ocitemplate.RepositoryOption
	if matched.PlainHTTP {
		deleteOptions = append(deleteOptions, ocitemplate.WithPlainHTTP(true))
	}
	deleteFn := d.DeletePair
	if deleteFn == nil {
		deleteFn = ocitemplate.DeletePair
	}
	return deleteFn(ctx, input.ManifestRef, input.SnapshotID, credentials, deleteOptions...)
}

func (d *SnapshotManifestDeleter) lookupPool(ctx context.Context, key client.ObjectKey) (*apiv1alpha2.SandboxPool, error) {
	if d.Client != nil {
		var cached apiv1alpha2.SandboxPool
		err := d.Client.Get(ctx, key, &cached)
		if err == nil {
			return &cached, nil
		}
		if !apierrors.IsNotFound(err) || d.DurableReader == nil {
			return nil, err
		}
	}
	var pool apiv1alpha2.SandboxPool
	if err := d.DurableReader.Get(ctx, key, &pool); err != nil {
		return nil, err
	}
	return &pool, nil
}

func validatePoolRegistrySecret(pool *apiv1alpha2.SandboxPool, secret *corev1.Secret) error {
	if poolLabel := secret.Labels[poolLabelKey]; poolLabel != "" && poolLabel != pool.Name {
		return fmt.Errorf("%w: registry Secret %q does not belong to SandboxPool %q", ErrInvalidSnapshotManifestDelete, secret.Name, pool.Name)
	}
	if len(secret.OwnerReferences) > 0 {
		ownedByPool := false
		for _, owner := range secret.OwnerReferences {
			if owner.Kind == "SandboxPool" && owner.Name == pool.Name && (pool.UID == "" || owner.UID == "" || owner.UID == pool.UID) {
				ownedByPool = true
				break
			}
		}
		if !ownedByPool {
			return fmt.Errorf("%w: registry Secret %q is not owned by SandboxPool %q", ErrInvalidSnapshotManifestDelete, secret.Name, pool.Name)
		}
	}
	return nil
}

// CheckActiveConsumers fails closed with SnapshotManifestInUseError if any
// existing Sandbox (including deleting Sandboxes until finalizer removal) or
// non-terminal SandboxSnapshot in the namespace still depends on manifestRef.
// It checks the indexed informer cache first and performs a linearizable
// DurableReader pass right before deletion when the cache reports zero
// consumers.
func (d *SnapshotManifestDeleter) CheckActiveConsumers(ctx context.Context, namespace, manifestRef, excludeSnapshotName string) error {
	manifestRef = CanonicalOCIReference(manifestRef)
	if !strings.HasPrefix(manifestRef, ocitemplate.Prefix) {
		return nil
	}
	if d.Client != nil {
		if err := d.checkCachedConsumers(ctx, namespace, manifestRef, excludeSnapshotName); err != nil {
			return err
		}
	}
	if d.DurableReader != nil {
		return d.checkDurableConsumers(ctx, d.DurableReader, namespace, manifestRef, excludeSnapshotName)
	}
	if d.Client != nil {
		// In unit tests without a separate DurableReader, still check legacy
		// snapshots lacking AnnotationSnapshotSourceImage via spec.sandboxRef.
		return d.checkDurableConsumers(ctx, d.Client, namespace, manifestRef, excludeSnapshotName)
	}
	return nil
}

func (d *SnapshotManifestDeleter) checkCachedConsumers(ctx context.Context, namespace, manifestRef, excludeSnapshotName string) error {
	var sandboxes apiv1alpha2.SandboxList
	if err := d.Client.List(ctx, &sandboxes, client.InNamespace(namespace), client.MatchingFields{SandboxImageIndex: manifestRef}); err != nil {
		sandboxes = apiv1alpha2.SandboxList{}
		if fallbackErr := d.Client.List(ctx, &sandboxes, client.InNamespace(namespace)); fallbackErr != nil {
			return fallbackErr
		}
	}
	sandboxCount := 0
	for index := range sandboxes.Items {
		if sandboxConsumesManifest(&sandboxes.Items[index], manifestRef) {
			sandboxCount++
		}
	}
	var childSnapshots apiv1alpha2.SandboxSnapshotList
	if err := d.Client.List(ctx, &childSnapshots, client.InNamespace(namespace), client.MatchingFields{SnapshotSourceImageIndex: manifestRef}); err != nil {
		childSnapshots = apiv1alpha2.SandboxSnapshotList{}
		if fallbackErr := d.Client.List(ctx, &childSnapshots, client.InNamespace(namespace)); fallbackErr != nil {
			return fallbackErr
		}
	}
	childCount := 0
	for index := range childSnapshots.Items {
		item := &childSnapshots.Items[index]
		if item.Name == excludeSnapshotName || item.Status.Phase.Terminal() {
			continue
		}
		if CanonicalOCIReference(item.Annotations[assignment.AnnotationSnapshotSourceImage]) == manifestRef {
			childCount++
		}
	}
	var ownerSnapshots apiv1alpha2.SandboxSnapshotList
	if err := d.Client.List(ctx, &ownerSnapshots, client.InNamespace(namespace), client.MatchingFields{SnapshotManifestRefIndex: manifestRef}); err != nil {
		ownerSnapshots = apiv1alpha2.SandboxSnapshotList{}
		if fallbackErr := d.Client.List(ctx, &ownerSnapshots, client.InNamespace(namespace)); fallbackErr != nil {
			return fallbackErr
		}
	}
	ownerCount := 0
	for index := range ownerSnapshots.Items {
		item := &ownerSnapshots.Items[index]
		if item.Name == excludeSnapshotName || item.Status.Phase.Terminal() {
			continue
		}
		if CanonicalOCIReference(item.Status.ManifestRef) == manifestRef {
			ownerCount++
		}
	}
	if sandboxCount > 0 || childCount > 0 || ownerCount > 0 {
		return &SnapshotManifestInUseError{
			ManifestRef:    manifestRef,
			Sandboxes:      sandboxCount,
			ChildSnapshots: childCount,
			ActiveOwners:   ownerCount,
		}
	}
	return nil
}

type sandboxImageEntry struct {
	uid   types.UID
	image string
}

func (d *SnapshotManifestDeleter) checkDurableConsumers(ctx context.Context, reader client.Reader, namespace, manifestRef, excludeSnapshotName string) error {
	sandboxCount, sandboxImages, err := d.countDurableSandboxes(ctx, reader, namespace, manifestRef)
	if err != nil {
		return err
	}
	childCount, ownerCount, err := d.countDurableSnapshots(ctx, reader, namespace, manifestRef, excludeSnapshotName, sandboxImages)
	if err != nil {
		return err
	}
	if sandboxCount > 0 || childCount > 0 || ownerCount > 0 {
		return &SnapshotManifestInUseError{
			ManifestRef:    manifestRef,
			Sandboxes:      sandboxCount,
			ChildSnapshots: childCount,
			ActiveOwners:   ownerCount,
		}
	}
	return nil
}

func (d *SnapshotManifestDeleter) countDurableSandboxes(ctx context.Context, reader client.Reader, namespace, manifestRef string) (int, map[string]sandboxImageEntry, error) {
	sandboxCount := 0
	sandboxImages := map[string]sandboxImageEntry{}
	continueToken := ""
	for {
		var sandboxes apiv1alpha2.SandboxList
		opts := []client.ListOption{client.InNamespace(namespace), client.Limit(durableConsumerListPageSize)}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := reader.List(ctx, &sandboxes, opts...); err != nil {
			return 0, nil, err
		}
		for index := range sandboxes.Items {
			sb := &sandboxes.Items[index]
			sandboxImages[sb.Name] = sandboxImageEntry{uid: sb.UID, image: CanonicalOCIReference(sb.Spec.Image)}
			if sandboxConsumesManifest(sb, manifestRef) {
				sandboxCount++
			}
		}
		if sandboxes.Continue == "" {
			return sandboxCount, sandboxImages, nil
		}
		continueToken = sandboxes.Continue
	}
}

func (d *SnapshotManifestDeleter) countDurableSnapshots(ctx context.Context, reader client.Reader, namespace, manifestRef, excludeSnapshotName string, sandboxImages map[string]sandboxImageEntry) (int, int, error) {
	childCount := 0
	ownerCount := 0
	continueToken := ""
	for {
		var snapshots apiv1alpha2.SandboxSnapshotList
		opts := []client.ListOption{client.InNamespace(namespace), client.Limit(durableConsumerListPageSize)}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := reader.List(ctx, &snapshots, opts...); err != nil {
			return 0, 0, err
		}
		for index := range snapshots.Items {
			item := &snapshots.Items[index]
			if item.Name == excludeSnapshotName || item.Status.Phase.Terminal() {
				continue
			}
			if CanonicalOCIReference(item.Status.ManifestRef) == manifestRef {
				ownerCount++
			}
			if matchesChildSnapshotSource(item, namespace, manifestRef, sandboxImages) {
				childCount++
			}
		}
		if snapshots.Continue == "" {
			return childCount, ownerCount, nil
		}
		continueToken = snapshots.Continue
	}
}

func matchesChildSnapshotSource(item *apiv1alpha2.SandboxSnapshot, namespace, manifestRef string, sandboxImages map[string]sandboxImageEntry) bool {
	if sourceImage := CanonicalOCIReference(item.Annotations[assignment.AnnotationSnapshotSourceImage]); sourceImage != "" {
		return sourceImage == manifestRef
	}
	// Upgrade fallback: non-terminal child snapshots created before
	// AnnotationSnapshotSourceImage existed can still resolve through a
	// live source Sandbox.
	refNS := item.Spec.SandboxRef.Namespace
	if refNS == "" {
		refNS = item.Namespace
	}
	if refNS != namespace {
		return false
	}
	entry, ok := sandboxImages[item.Spec.SandboxRef.Name]
	return ok && (item.Spec.SandboxRef.UID == "" || entry.uid == item.Spec.SandboxRef.UID) && entry.image == manifestRef
}
