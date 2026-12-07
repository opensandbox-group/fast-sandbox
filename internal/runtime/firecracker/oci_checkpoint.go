package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	ociSnapshotRepositoryEnv          = "FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY"
	defaultMaxPublishingTasks         = 8
	defaultMaxPublishingPinnedBytes   = 16 << 30
	defaultOCIPushRetryInitialBackoff = 2 * time.Second
	defaultOCIPushRetryMaxBackoff     = 30 * time.Second
)

func checkpointDestination(repository, id string) (string, error) {
	repository = strings.TrimPrefix(strings.TrimSpace(repository), ocitemplate.Prefix)
	ref, err := registry.ParseReference(repository)
	if err != nil || ref.Reference != "" {
		return "", fmt.Errorf("%w: %s must be a registry/repository without a tag or digest", ErrInvalidConfig, ociSnapshotRepositoryEnv)
	}
	return ref.Registry + "/" + ref.Repository + ":" + id, nil
}

func checkpointDestinationForSource(source, id string) (string, error) {
	repository := strings.TrimSpace(os.Getenv(ociSnapshotRepositoryEnv))
	if repository == "" {
		ref, err := registry.ParseReference(strings.TrimPrefix(source, ocitemplate.Prefix))
		if err != nil {
			return "", err
		}
		repository = ref.Registry + "/" + ref.Repository
	}
	return checkpointDestination(repository, id)
}
func checkpointCredential(reference string) (registryconfig.Credential, error) {
	path := os.Getenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH")
	if path == "" {
		path = registryconfig.MountPath
	}
	credential, found, err := registryconfig.NewFileProvider(path).Credentials(reference)
	if err != nil {
		return credential, err
	}
	if !found {
		return credential, fmt.Errorf("no registry credential configured for the checkpoint destination")
	}
	return credential, nil
}

// A repository may have separate read and write accounts. Only the destination
// receives its write credential; inherited parent blobs use their own read rule.
func checkpointCredentials(destination string) (ocitemplate.CredentialFunc, error) {
	credential, err := checkpointCredential(destination)
	if err != nil {
		return nil, err
	}
	if credential.WriteUsername != "" {
		credential.Username, credential.Password = credential.WriteUsername, credential.WritePassword
		credential.IdentityToken = ""
	}
	if _, err := ocitemplate.BasicCredential(credential.Username, credential.Password, credential.IdentityToken); err != nil {
		return nil, err
	}
	target, err := registry.ParseReference(destination)
	if err != nil {
		return nil, err
	}
	return func(_ context.Context, reference string) (auth.Credential, error) {
		ref, err := registry.ParseReference(reference)
		if err != nil {
			return auth.EmptyCredential, err
		}
		value := credential
		if ref.Registry != target.Registry || ref.Repository != target.Repository {
			path := os.Getenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH")
			if path == "" {
				path = registryconfig.MountPath
			}
			value, _, err = registryconfig.NewFileProvider(path).Credentials(reference)
		}
		if err != nil {
			return auth.EmptyCredential, err
		}
		return ocitemplate.BasicCredential(value.Username, value.Password, value.IdentityToken)
	}, nil
}

// Fix publication inputs while holding the source instance lock; packing and upload must not reread meta.json, which may be deleted or replaced.
type ociPublication struct {
	source      string
	destination string
}

func ociPlainHTTPForReference(reference string) (bool, error) {
	if ociPlainHTTP() {
		return true, nil
	}
	if strings.TrimSpace(reference) == "" {
		return false, nil
	}
	path := os.Getenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH")
	if path == "" {
		path = registryconfig.MountPath
	}
	credential, found, err := registryconfig.NewFileProvider(path).Credentials(strings.TrimPrefix(reference, ocitemplate.Prefix))
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	return credential.PlainHTTP, nil
}

func prepareOCIPublication(plan dumpPlan) (ociPublication, error) {
	state, err := loadState(plan.sandboxDir)
	if err != nil {
		return ociPublication{}, err
	}
	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return ociPublication{}, err
	}
	destination, err := checkpointDestinationForSource(sourceRef, plan.snapshotID)
	if err != nil {
		return ociPublication{}, err
	}
	if err := persistSnapshotOwner(plan.staging, state.Config.Identity); err != nil {
		return ociPublication{}, err
	}
	return ociPublication{source: sourceRef, destination: destination}, nil
}

func prepareCaptureStaging(staging string, owner fastletapi.SandboxIdentity) error {
	if err := os.MkdirAll(staging, 0700); err != nil {
		return err
	}
	return persistSnapshotOwner(staging, owner)
}

// Persist ownership before capture writes any upper bytes. The marker makes
// staging discoverable after Pod replacement; it does not transfer publication ownership.
func persistSnapshotOwner(staging string, owner fastletapi.SandboxIdentity) error {
	raw, err := json.Marshal(owner)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(staging, ".owner-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(raw); err != nil {
		file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), filepath.Join(staging, ".pack-owner.json")); err != nil {
		return err
	}
	if err = syncCaptureDirectory(staging); err != nil {
		return err
	}
	return syncCaptureDirectory(filepath.Dir(staging))
}

func (d *Driver) publishOCISnapshot(ctx context.Context, plan dumpPlan, sizeBytes int64, kind fastletapi.SnapshotKind, onPublishing func(runtimecontract.SnapshotPublishingInfo)) (result *runtimecontract.SnapshotResult, resultErr error) {
	// Preparation writes ownership metadata into staging before packing starts.
	// Keep cleanup ownership here until preparation succeeds; otherwise a
	// failed metadata write can orphan a full-snapshot staging directory.
	prepared := false
	defer func() {
		if prepared {
			return
		}
		resultErr = errors.Join(resultErr, d.cleanupSnapshotStaging(ctx, plan.staging))
	}()
	publication, err := prepareOCIPublication(plan)
	if err != nil {
		return nil, err
	}
	prepared = true
	return d.publishPreparedOCISnapshot(ctx, plan, sizeBytes, kind, publication, onPublishing)
}

func (d *Driver) publishingPinLimits() (int, int64) {
	maxTasks := d.maxPublishingTasks
	if maxTasks <= 0 {
		maxTasks = defaultMaxPublishingTasks
	}
	if d.maxPublishingPinBytes > 0 {
		return maxTasks, d.maxPublishingPinBytes
	}
	if raw := strings.TrimSpace(os.Getenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES")); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
			if parsed <= 0 {
				return maxTasks, 0
			}
			return maxTasks, parsed
		}
	}
	return maxTasks, defaultMaxPublishingPinnedBytes
}

func (d *Driver) reservePublishingPinBudget(pinBytes int64) (func(), bool) {
	if pinBytes < 0 {
		pinBytes = 0
	}
	d.publishingMu.Lock()
	defer d.publishingMu.Unlock()
	maxTasks, maxBytes := d.publishingPinLimits()
	if maxBytes <= 0 || d.publishingTasks >= maxTasks || d.publishingPinnedBytes+pinBytes > maxBytes {
		return nil, false
	}
	d.publishingTasks++
	d.publishingPinnedBytes += pinBytes
	released := false
	return func() {
		d.publishingMu.Lock()
		defer d.publishingMu.Unlock()
		if released {
			return
		}
		released = true
		d.publishingTasks--
		d.publishingPinnedBytes -= pinBytes
	}, true
}

func publishingPinBytes(artifactsDir string, fallbackBytes int64) int64 {
	entries, err := os.ReadDir(filepath.Join(artifactsDir, "blobs", "sha256"))
	if err != nil {
		if fallbackBytes > 0 {
			return fallbackBytes
		}
		return 0
	}
	var total int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if info, infoErr := entry.Info(); infoErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
	}
	if total == 0 && fallbackBytes > 0 {
		return fallbackBytes
	}
	return total
}

func (d *Driver) ociPushRetryBackoff() (time.Duration, time.Duration) {
	initial := d.ociPushRetryInitial
	if initial <= 0 {
		initial = defaultOCIPushRetryInitialBackoff
	}
	maxDelay := d.ociPushRetryMax
	if maxDelay <= 0 {
		maxDelay = defaultOCIPushRetryMaxBackoff
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	return initial, maxDelay
}

func snapshotResourceLimits(document artifacts.VMManifest) *fastletapi.SandboxResourceVector {
	if document.Platform == nil || document.Platform.ResourceLimits == nil {
		return nil
	}
	limits := document.Platform.ResourceLimits
	if limits.CPU == "" && limits.Memory == "" {
		return nil
	}
	return &fastletapi.SandboxResourceVector{CPU: limits.CPU, Memory: limits.Memory}
}

func (d *Driver) publishPreparedOCISnapshot(ctx context.Context, plan dumpPlan, sizeBytes int64, kind fastletapi.SnapshotKind, publication ociPublication, onPublishing func(runtimecontract.SnapshotPublishingInfo)) (*runtimecontract.SnapshotResult, error) {
	publishStarted := time.Now()
	var releasePinBudget func()
	defer func() {
		if _, err := os.Stat(filepath.Join(plan.staging, ".pack-resources-active")); err == nil {
			klog.ErrorS(fmt.Errorf("pack resources may still be active"), "checkpoint backing files retained for recovery", "staging", plan.staging)
		} else {
			_ = os.RemoveAll(plan.staging)
		}
		if releasePinBudget != nil {
			releasePinBudget()
		}
	}()
	credentials, err := checkpointCredentials(publication.destination)
	if err != nil {
		return nil, err
	}
	destPlainHTTP, err := ociPlainHTTPForReference(publication.destination)
	if err != nil {
		return nil, err
	}
	sourcePlainHTTP, err := ociPlainHTTPForReference(publication.source)
	if err != nil {
		return nil, err
	}
	if destPlainHTTP != sourcePlainHTTP {
		return nil, fmt.Errorf("%w: OCI snapshot source (%s, plainHTTP=%t) and destination (%s, plainHTTP=%t) must use the same protocol; mixing HTTP and HTTPS or promoting HTTP artifacts to HTTPS is not supported",
			ErrInvalidConfig, publication.source, sourcePlainHTTP, publication.destination, destPlainHTTP)
	}
	manifestPath := filepath.Join(plan.staging, snapshotManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, err
	}
	args := append(d.fsbArgsWithPlainHTTP(destPlainHTTP), "--build-work-dir", filepath.Join(plan.staging, "pack-work"), "--build-output-dir", filepath.Join(plan.staging, "artifacts"), "pack", "--bundle-dir", plan.staging, "--output", "snapshot:"+plan.snapshotID)
	document, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, err
	}
	// Report the artifact class from the manifest that was actually packed
	// and published: the produced mode, not the caller's request.
	producedMode := fastletapi.SnapshotModeFull
	if document.IsRootfsOnly() {
		producedMode = fastletapi.SnapshotModeRootfsOnly
		args = append(args, "--rootfs-only")
	}
	resourceLimits := snapshotResourceLimits(document)
	packCtx, finishPack := startStage(ctx, "snapshot.oci_pack")
	output, packErr := exec.CommandContext(packCtx, "fsb-vm", args...).CombinedOutput()
	finishPack(packErr)
	if packErr != nil {
		return nil, fmt.Errorf("package OCI snapshot: %w: %s", packErr, output)
	}
	artifactsDir := filepath.Join(plan.staging, "artifacts", "snapshot_"+plan.snapshotID)
	pushOptions := []ocitemplate.RepositoryOption{}
	if destPlainHTTP {
		pushOptions = append(pushOptions, ocitemplate.WithPlainHTTP(true))
	}
	prepared, localConsumable, release, err := d.prepareAndPinOCIPublish(ctx, plan, artifactsDir, sizeBytes, raw, publication, credentials, pushOptions)
	if err != nil {
		return nil, err
	}
	releasePinBudget = release
	if onPublishing != nil {
		var info runtimecontract.SnapshotPublishingInfo
		if localConsumable {
			info = runtimecontract.SnapshotPublishingInfo{
				ManifestRef:     prepared.Published.Reference,
				ArtifactDigest:  prepared.ArtifactDigest,
				SizeBytes:       sizeBytes,
				Mode:            producedMode,
				ResourceLimits:  resourceLimits,
				LocalConsumable: true,
			}
		}
		onPublishing(info)
	}
	snapshotType := artifacts.MemorySnapshotTypeFull
	if plan.diffMemory {
		snapshotType = artifacts.MemorySnapshotTypeDiff
	}
	pushCtx, pushSpan := observability.Start(ctx, "fastlet.firecracker.snapshot.oci_push",
		attribute.String("fast_sandbox.snapshot_mode", string(producedMode)),
		attribute.String("fast_sandbox.snapshot_type", snapshotType),
		attribute.Bool("fast_sandbox.diff_memory", plan.diffMemory),
		attribute.Bool("fast_sandbox.local_consumable", localConsumable),
		attribute.Int64("fast_sandbox.size_bytes", sizeBytes),
		attribute.Int64("fast_sandbox.memory_logical_bytes", plan.memoryLogicalBytes),
		attribute.Int64("fast_sandbox.memory_allocated_bytes", plan.memoryAllocatedBytes),
	)
	pushErr := d.pushPreparedOCIWithRetry(pushCtx, plan, prepared, artifactsDir, kind, localConsumable, credentials, pushOptions)
	observability.End(pushSpan, pushErr)
	if pushErr != nil {
		return nil, fmt.Errorf("publish OCI snapshot: %w", pushErr)
	}
	ref := prepared.Published.Reference
	if !localConsumable {
		// Cache population is best effort, but finishes before Paused/Succeeded is
		// reported. Publication remains authoritative if local cache admission fails.
		if cacheErr := d.cacheOCICheckpoint(ctx, plan.staging, plan.snapshotID, prepared.Published); cacheErr != nil {
			klog.ErrorS(cacheErr, "OCI checkpoint cache population skipped", "snapshotID", plan.snapshotID)
		}
	}
	klog.FromContext(ctx).Info("firecracker snapshot published",
		"snapshotId", plan.snapshotID, "backend", "oci", "mode", producedMode,
		"manifestRef", ref, "sizeBytes", sizeBytes, "localConsumable", localConsumable,
		"diffMemory", plan.diffMemory, "memoryLogicalBytes", plan.memoryLogicalBytes, "memoryAllocatedBytes", plan.memoryAllocatedBytes,
		"pauseWindow", plan.pauseWindow.String(), "publish", time.Since(publishStarted).String())
	return &runtimecontract.SnapshotResult{
		SnapshotID:     plan.snapshotID,
		ManifestRef:    ref,
		ArtifactDigest: prepared.ArtifactDigest,
		SizeBytes:      sizeBytes,
		Mode:           producedMode,
		ResourceLimits: resourceLimits,
	}, nil
}

func (d *Driver) prepareAndPinOCIPublish(
	ctx context.Context,
	plan dumpPlan,
	artifactsDir string,
	sizeBytes int64,
	raw []byte,
	publication ociPublication,
	credentials ocitemplate.CredentialFunc,
	pushOptions []ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, bool, func(), error) {
	pinBytes := publishingPinBytes(artifactsDir, sizeBytes)
	release, budgetOK := d.reservePublishingPinBudget(pinBytes)
	if !budgetOK {
		klog.V(1).InfoS("OCI pre-publish pin budget exhausted; degrading to LocalConsumable=false",
			"snapshotID", plan.snapshotID, "pinBytes", pinBytes)
	}
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	prepared, err := ocitemplate.PreparePublish(ctx, artifactsDir, publication.destination, raw, credentials, filepath.Join(stateRoot, "oci/blobs"), pushOptions...)
	if err != nil {
		if release != nil {
			release()
		}
		return nil, false, nil, fmt.Errorf("prepare OCI snapshot publish: %w", err)
	}
	localConsumable := false
	if budgetOK && prepared.LocalConsumable {
		pinDir := filepath.Join(plan.staging, ".cache-pins")
		if pinErr := d.cacheOCICheckpointWithPin(ctx, plan.staging, plan.snapshotID, prepared.Published, pinDir); pinErr != nil {
			klog.ErrorS(pinErr, "OCI pre-publish local pin failed; degrading to LocalConsumable=false",
				"snapshotID", plan.snapshotID, "manifestRef", prepared.Published.Reference)
			_ = os.RemoveAll(pinDir)
		} else {
			localConsumable = true
		}
	}
	if !localConsumable && release != nil {
		release()
		release = nil
	}
	return prepared, localConsumable, release, nil
}

// pushPreparedOCIWithRetry uploads a prepared OCI artifact. For locally
// consumable Checkpoints, the source VM can already be released during
// Publishing, so transient push errors retry in place with bounded exponential
// backoff while staging and hardlink pins stay intact.
func (d *Driver) pushPreparedOCIWithRetry(
	ctx context.Context,
	plan dumpPlan,
	prepared *ocitemplate.PreparedPublish,
	artifactsDir string,
	kind fastletapi.SnapshotKind,
	localConsumable bool,
	credentials ocitemplate.CredentialFunc,
	pushOptions []ocitemplate.RepositoryOption,
) error {
	shouldRetry := kind == fastletapi.SnapshotKindCheckpoint && localConsumable
	retryBackoff, maxBackoff := d.ociPushRetryBackoff()
	for attempt := 1; ; attempt++ {
		err := ocitemplate.PushPrepared(ctx, prepared, artifactsDir, credentials, pushOptions...)
		if err == nil {
			return nil
		}
		if !shouldRetry || ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		klog.ErrorS(err, "OCI checkpoint push failed while locally pinned; retrying with backoff",
			"snapshotID", plan.snapshotID, "manifestRef", prepared.Published.Reference,
			"attempt", attempt, "backoff", retryBackoff.String())
		timer := time.NewTimer(retryBackoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		retryBackoff = min(retryBackoff*2, maxBackoff)
	}
}

// Checkpoints are instance-private even though their bytes use an OCI envelope.
// They cannot be used as golden templates to boot a different sandbox.
func validateOCIResumeOwner(document ociRestoreMetadata, config *fastletapi.RuntimeSandboxConfig) error {
	var owner *artifacts.CheckpointOwner
	if document.Platform != nil {
		owner = document.Platform.Checkpoint
	}
	if config.Desired.Restore != nil && owner == nil {
		return fmt.Errorf("%w: OCI resume reference is not a checkpoint", ErrInvalidConfig)
	}
	if owner == nil {
		return nil
	}
	if config.Desired.Restore == nil || owner.SandboxUID != config.Identity.SandboxUID || owner.Namespace != config.Identity.Namespace {
		return fmt.Errorf("%w: OCI checkpoint belongs to a different sandbox", ErrInvalidConfig)
	}
	return nil
}

func prepareOCISnapshot(plan dumpPlan) (bool, error) {
	state, err := loadState(plan.sandboxDir)
	if err != nil {
		return false, err
	}
	source, err := restoreReference(state.Config.Desired)
	if err != nil {
		return false, err
	}
	if !strings.HasPrefix(source, ocitemplate.Prefix) {
		return false, nil
	}
	if err := validateOCISupport(source); err != nil {
		return false, err
	}
	_, err = checkpointDestinationForSource(source, plan.snapshotID)
	return true, err
}

// cleanupSnapshotStaging must release pack mounts and devices before deleting their backing files.
func (d *Driver) cleanupSnapshotStaging(ctx context.Context, staging string) error {
	if _, err := os.Stat(filepath.Join(staging, ".pack-resources-active")); err == nil {
		args := append(d.fsbArgs(), "--build-work-dir", filepath.Join(staging, "pack-work"), "cleanup-pack", "--bundle-dir", staging)
		if output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("recover checkpoint pack resources: %w: %s", err, output)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.RemoveAll(staging)
}

// Reclaim before capture, when old cache entries would otherwise prevent the
// staging files from being created. The final capacity probe remains authoritative.
func (d *Driver) reclaimCheckpointBlobs(ctx context.Context, minFree int64) error {
	if _, err := os.Stat(filepath.Join(d.config.StateRoot, "oci/blobs/sha256")); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	args := append(d.fsbArgs(), "trim-blob-cache", "--min-free-bytes", strconv.FormatInt(minFree, 10))
	if output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("reclaim checkpoint blobs: %w: %s", err, output)
	}
	return nil
}

func (d *Driver) cacheOCICheckpoint(ctx context.Context, staging, snapshotID string, published *ocitemplate.PublishedCheckpoint) error {
	return d.cacheOCICheckpointWithPin(ctx, staging, snapshotID, published, "")
}

func (d *Driver) cacheOCICheckpointWithPin(ctx context.Context, staging, snapshotID string, published *ocitemplate.PublishedCheckpoint, pinDir string) error {
	credential, err := checkpointCredential(strings.TrimPrefix(published.Reference, ocitemplate.Prefix))
	if err != nil {
		return err
	}
	if _, err := ocitemplate.BasicCredential(credential.Username, credential.Password, credential.IdentityToken); err != nil {
		return err
	}
	ref, err := registry.ParseReference(strings.TrimPrefix(published.Reference, ocitemplate.Prefix))
	if err != nil {
		return err
	}
	auth, err := json.Marshal(map[string]any{"auths": map[string]any{ref.Registry + "/" + ref.Repository: map[string]string{"username": credential.Username, "password": credential.Password}}})
	if err != nil {
		return err
	}
	raw, err := json.Marshal(published)
	if err != nil {
		return err
	}
	metadataFile, authFile := filepath.Join(staging, "cache-published.json"), filepath.Join(staging, "cache-auth.json")
	if err := os.WriteFile(metadataFile, raw, 0600); err != nil {
		return err
	}
	if err := os.WriteFile(authFile, auth, 0600); err != nil {
		return err
	}
	defer os.Remove(authFile)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	args := append(d.fsbArgsWithPlainHTTP(ociPlainHTTP() || credential.PlainHTTP), "cache-checkpoint", "--published", metadataFile, "--docker-auth-file", authFile,
		"--artifacts", filepath.Join(staging, "artifacts", "snapshot_"+snapshotID))
	if pinDir != "" {
		args = append(args, "--pin-dir", pinDir)
	}
	if output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("populate OCI checkpoint cache: %w: %s", err, output)
	}
	return nil
}
