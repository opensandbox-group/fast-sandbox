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
	"fast-sandbox/internal/runtime/firecracker/snapshotcapacity"
)

const ociSnapshotRepositoryEnv = "FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY"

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

func (d *Driver) publishOCISnapshot(ctx context.Context, plan dumpPlan, sizeBytes int64, kind fastletapi.SnapshotKind, onPublishing func()) (result *runtimecontract.SnapshotResult, resultErr error) {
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
	return d.publishPreparedOCISnapshot(ctx, plan, sizeBytes, publication, onPublishing)
}

func (d *Driver) publishPreparedOCISnapshot(ctx context.Context, plan dumpPlan, sizeBytes int64, publication ociPublication, onPublishing func()) (*runtimecontract.SnapshotResult, error) {
	publishStarted := time.Now()
	defer func() {
		if _, err := os.Lstat(filepath.Join(plan.staging, snapshotcapacity.PackActiveMarker)); !errors.Is(err, os.ErrNotExist) {
			klog.ErrorS(fmt.Errorf("pack resources may still be active"), "checkpoint backing files retained for recovery", "staging", plan.staging)
			return
		}
		_ = os.RemoveAll(plan.staging)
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
	packCtx, finishPack := startStage(ctx, "snapshot.oci_pack")
	if plan.capacity != nil {
		args = append(args, fmt.Sprintf("--max-rootfs-layers=%d", snapshotcapacity.PackLegacyLayerLimit))
	}
	pack := exec.CommandContext(packCtx, "fsb-vm", args...)
	if plan.capacity != nil {
		pack.Env = append(os.Environ(), snapshotcapacity.PackStateRootEnv+"="+plan.stateRoot)
		// Pack may keep writing after the Fastlet exits.
		pack.ExtraFiles = []*os.File{plan.capacity.File}
	}
	output, packErr := pack.CombinedOutput()
	finishPack(packErr)
	if packErr != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return nil, errors.Join(fmt.Errorf("package OCI snapshot: %w: %s", packErr, output), d.cleanupSnapshotStaging(cleanup, plan.staging))
	}
	if onPublishing != nil {
		onPublishing()
	}
	pushOptions := []ocitemplate.RepositoryOption{}
	if destPlainHTTP {
		pushOptions = append(pushOptions, ocitemplate.WithPlainHTTP(true))
	}
	pushCtx, pushSpan := observability.Start(ctx, "fastlet.firecracker.snapshot.oci_push",
		attribute.String("fast_sandbox.snapshot_mode", string(producedMode)),
		attribute.Int64("fast_sandbox.size_bytes", sizeBytes),
	)
	published, err := ocitemplate.PushForCache(pushCtx, filepath.Join(plan.staging, "artifacts", "snapshot_"+plan.snapshotID), publication.destination, raw, credentials, pushOptions...)
	observability.End(pushSpan, err)
	if err != nil {
		return nil, fmt.Errorf("publish OCI snapshot: %w", err)
	}
	ref := published.Reference
	// Cache population is best effort, but finishes before Paused is reported.
	// Publication remains authoritative if local cache admission fails.
	if cacheErr := d.cacheOCICheckpoint(ctx, plan, published); cacheErr != nil {
		klog.ErrorS(cacheErr, "OCI checkpoint cache population skipped", "snapshotID", plan.snapshotID)
	}
	parsed, err := registry.ParseReference(strings.TrimPrefix(ref, ocitemplate.Prefix))
	if err != nil {
		return nil, err
	}
	klog.FromContext(ctx).Info("firecracker snapshot published",
		"snapshotId", plan.snapshotID, "backend", "oci", "mode", producedMode,
		"manifestRef", ref, "sizeBytes", sizeBytes,
		"pauseWindow", plan.pauseWindow.String(), "publish", time.Since(publishStarted).String())
	return &runtimecontract.SnapshotResult{SnapshotID: plan.snapshotID, ManifestRef: ref, ArtifactDigest: strings.TrimPrefix(parsed.Reference, "sha256:"), SizeBytes: sizeBytes, Mode: producedMode}, nil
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
	if _, err := os.Lstat(filepath.Join(staging, snapshotcapacity.PackActiveMarker)); err == nil {
		if err := d.cleanupSnapshotPack(ctx, staging); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.RemoveAll(staging)
}

// The CLI holds the bundle lock while recovering its mount and device. The
// caller may own only a ledger record and leave bundle deletion to its owner.
func (d *Driver) cleanupSnapshotPack(ctx context.Context, staging string) error {
	args := append(d.fsbArgs(), "--build-work-dir", filepath.Join(staging, "pack-work"), "cleanup-pack", "--bundle-dir", staging)
	command := exec.CommandContext(ctx, "fsb-vm", args...)
	command.WaitDelay = 200 * time.Millisecond
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("recover checkpoint pack resources: %w: %s", err, output)
	}
	return nil
}

// Reclaim before capture, when old cache entries would otherwise prevent the
// staging files from being created. The final capacity probe remains authoritative.
func (d *Driver) reclaimCheckpointBlobs(ctx context.Context, need snapshotcapacity.Footprint, metadata bool) error {
	if _, err := os.Stat(filepath.Join(d.config.StateRoot, "oci/blobs/sha256")); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	args := append(d.fsbArgs(), "trim-blob-cache", "--min-free-bytes", strconv.FormatInt(need.Bytes, 10))
	if metadata {
		// Leave room for the reservation directory and admission lock on
		// a fresh StateRoot as well as the snapshot's staging footprint.
		args = append(args, "--reclaim-files", strconv.FormatInt(need.Inodes+2, 10))
	}
	if output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("reclaim checkpoint blobs: %w: %s", err, output)
	}
	return nil
}

func (d *Driver) cacheOCICheckpoint(ctx context.Context, plan dumpPlan, published *ocitemplate.PublishedCheckpoint) error {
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
	metadataFile, authFile := filepath.Join(plan.staging, "cache-published.json"), filepath.Join(plan.staging, "cache-auth.json")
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
		"--artifacts", filepath.Join(plan.staging, "artifacts", "snapshot_"+plan.snapshotID))
	cache := exec.CommandContext(ctx, "fsb-vm", args...)
	if plan.capacity != nil {
		// The cache writer can outlive Fastlet just as the pack writer can.
		cache.ExtraFiles = []*os.File{plan.capacity.File}
	}
	if output, err := cache.CombinedOutput(); err != nil {
		return fmt.Errorf("populate OCI checkpoint cache: %w: %s", err, output)
	}
	return nil
}
