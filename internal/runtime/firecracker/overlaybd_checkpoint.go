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
	oteltrace "go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/overlaybdenv"
	"fast-sandbox/internal/overlaybdtemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	overlaybdSnapshotRepositoryEnv    = "FAST_SANDBOX_OVERLAYBD_SNAPSHOT_REPOSITORY"
	defaultMaxPublishingTasks         = 8
	defaultMaxPublishingPinnedBytes   = 16 << 30
	defaultOCIPushRetryInitialBackoff = 2 * time.Second
	defaultOCIPushRetryMaxBackoff     = 30 * time.Second
	defaultDetachedPublishTimeout     = 6 * time.Hour
	defaultPostPublishPinTTL          = 10 * time.Minute
	publishTaskFileName               = ".publish-task.json"
	publishTaskRecordVersion          = 1
)

type retainedPublishingPin struct {
	staging string
	release func()
	timer   *time.Timer
}

type persistedPublishTask struct {
	Version           int                                    `json:"version"`
	Identity          fastletapi.SnapshotIdentity            `json:"identity"`
	SnapshotID        string                                 `json:"snapshotId"`
	Kind              fastletapi.SnapshotKind                `json:"kind"`
	Mode              fastletapi.SnapshotMode                `json:"mode"`
	TemplateName      string                                 `json:"templateName,omitempty"`
	ProducerPodUID    string                                 `json:"producerPodUid,omitempty"`
	Destination       string                                 `json:"destination"`
	Source            string                                 `json:"source,omitempty"`
	PlainHTTP         bool                                   `json:"plainHttp,omitempty"`
	SizeBytes         int64                                  `json:"sizeBytes"`
	PinBytes          int64                                  `json:"pinBytes"`
	ArtifactDigest    string                                 `json:"artifactDigest"`
	ResourceLimits    *fastletapi.SandboxResourceVector      `json:"resourceLimits,omitempty"`
	Published         *overlaybdtemplate.PublishedCheckpoint `json:"published"`
	PublishedRemotely bool                                   `json:"publishedRemotely,omitempty"`
}

type recoveredOverlayBDPublish struct {
	staging string
	record  persistedPublishTask
	release func()
}

func checkpointDestination(repository, id string) (string, error) {
	repository = strings.TrimPrefix(strings.TrimSpace(repository), overlaybdtemplate.Prefix)
	ref, err := registry.ParseReference(repository)
	if err != nil || ref.Reference != "" {
		return "", fmt.Errorf("%w: %s must be a registry/repository without a tag or digest", ErrInvalidConfig, overlaybdSnapshotRepositoryEnv)
	}
	return ref.Registry + "/" + ref.Repository + ":" + id, nil
}

func checkpointDestinationForSource(source, id string) (string, error) {
	repository := strings.TrimSpace(overlaybdenv.Get(overlaybdSnapshotRepositoryEnv, ""))
	if repository == "" {
		ref, err := registry.ParseReference(strings.TrimPrefix(source, overlaybdtemplate.Prefix))
		if err != nil {
			return "", err
		}
		repository = ref.Registry + "/" + ref.Repository
	}
	return checkpointDestination(repository, id)
}
func checkpointCredential(reference string) (registryconfig.Credential, error) {
	return checkpointCredentialWithProvider(reference, nil)
}

func checkpointCredentialWithProvider(reference string, provider registryconfig.Provider) (registryconfig.Credential, error) {
	if provider == nil {
		provider = defaultRegistryProvider()
	}
	credential, found, err := provider.Credentials(reference)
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
func checkpointCredentials(destination string) (overlaybdtemplate.CredentialFunc, error) {
	return checkpointCredentialsWithProvider(destination, nil)
}

func checkpointCredentialsWithProvider(destination string, provider registryconfig.Provider) (overlaybdtemplate.CredentialFunc, error) {
	credential, err := checkpointCredentialWithProvider(destination, provider)
	if err != nil {
		return nil, err
	}
	if credential.WriteUsername != "" {
		credential.Username, credential.Password = credential.WriteUsername, credential.WritePassword
		credential.IdentityToken = ""
	}
	if _, err := overlaybdtemplate.BasicCredential(credential.Username, credential.Password, credential.IdentityToken); err != nil {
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
			p := provider
			if p == nil {
				p = defaultRegistryProvider()
			}
			value, _, err = p.Credentials(reference)
		}
		if err != nil {
			return auth.EmptyCredential, err
		}
		return overlaybdtemplate.BasicCredential(value.Username, value.Password, value.IdentityToken)
	}, nil
}

// Fix publication inputs while holding the source instance lock; packing and upload must not reread meta.json, which may be deleted or replaced.
type overlaybdPublication struct {
	source      string
	destination string
}

func overlaybdPlainHTTPForReference(reference string) (bool, error) {
	return overlaybdPlainHTTPForReferenceWithProvider(reference, nil)
}

func overlaybdPlainHTTPForReferenceWithProvider(reference string, provider registryconfig.Provider) (bool, error) {
	if overlaybdPlainHTTP() {
		return true, nil
	}
	if strings.TrimSpace(reference) == "" {
		return false, nil
	}
	if provider == nil {
		provider = defaultRegistryProvider()
	}
	credential, found, err := provider.Credentials(strings.TrimPrefix(reference, overlaybdtemplate.Prefix))
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	return credential.PlainHTTP, nil
}

func prepareOverlayBDPublication(plan dumpPlan) (overlaybdPublication, error) {
	state, err := loadState(plan.sandboxDir)
	if err != nil {
		return overlaybdPublication{}, err
	}
	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return overlaybdPublication{}, err
	}
	destination, err := checkpointDestinationForSource(sourceRef, plan.snapshotID)
	if err != nil {
		return overlaybdPublication{}, err
	}
	if err := persistSnapshotOwner(plan.staging, state.Config.Identity); err != nil {
		return overlaybdPublication{}, err
	}
	return overlaybdPublication{source: sourceRef, destination: destination}, nil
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

func (d *Driver) publishOverlayBDSnapshot(ctx context.Context, plan dumpPlan, sizeBytes int64, kind fastletapi.SnapshotKind, onPublishing func(runtimecontract.SnapshotPublishingInfo)) (result *runtimecontract.SnapshotResult, resultErr error) {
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
	publication, err := prepareOverlayBDPublication(plan)
	if err != nil {
		return nil, err
	}
	prepared = true
	return d.publishPreparedOverlayBDSnapshot(ctx, plan, sizeBytes, kind, publication, onPublishing)
}

func (d *Driver) publishingPinLimits() (int, int64) {
	maxTasks := d.maxPublishingTasks
	if maxTasks <= 0 {
		maxTasks = defaultMaxPublishingTasks
	}
	if d.maxPublishingPinBytes > 0 {
		return maxTasks, d.maxPublishingPinBytes
	}
	if raw := strings.TrimSpace(overlaybdenv.Get("FAST_SANDBOX_OVERLAYBD_BLOB_CACHE_SIZE_BYTES", "")); raw != "" {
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

func (d *Driver) overlaybdPushRetryBackoff() (time.Duration, time.Duration) {
	initial := d.overlaybdPushRetryInitial
	if initial <= 0 {
		initial = defaultOCIPushRetryInitialBackoff
	}
	maxDelay := d.overlaybdPushRetryMax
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

func (d *Driver) postPublishPinExpiry() time.Duration {
	if d.postPublishPinTTL > 0 {
		return d.postPublishPinTTL
	}
	return defaultPostPublishPinTTL
}

func (d *Driver) detachedPublishCeiling() time.Duration {
	if d.overlaybdPublishMaxDuration > 0 {
		return d.overlaybdPublishMaxDuration
	}
	return defaultDetachedPublishTimeout
}

// HasRetainedPublishingPin reports whether post-publish local cache pins for
// snapshotID are still held on disk (neither acknowledged nor TTL-expired).
func (d *Driver) HasRetainedPublishingPin(snapshotID string) bool {
	d.publishingMu.Lock()
	defer d.publishingMu.Unlock()
	_, ok := d.retainedPins[snapshotID]
	return ok
}

func (d *Driver) protectStaging(staging string) {
	if staging == "" {
		return
	}
	d.publishingMu.Lock()
	if d.protectedStaging == nil {
		d.protectedStaging = make(map[string]struct{})
	}
	d.protectedStaging[staging] = struct{}{}
	d.publishingMu.Unlock()
}

func (d *Driver) unprotectStaging(staging string) {
	if staging == "" {
		return
	}
	d.publishingMu.Lock()
	delete(d.protectedStaging, staging)
	d.publishingMu.Unlock()
}

func (d *Driver) isStagingProtected(staging string) bool {
	d.publishingMu.Lock()
	_, ok := d.protectedStaging[staging]
	d.publishingMu.Unlock()
	return ok
}

// retainPublishingPin keeps .cache-pins and the pin budget reserved after
// PushPrepared completes until control-plane acknowledgment calls DeleteSnapshot
// (or a generous safety TTL expires if the CR was orphaned).
func (d *Driver) retainPublishingPin(snapshotID, staging string, release func()) {
	ttl := d.postPublishPinExpiry()
	d.publishingMu.Lock()
	if d.retainedPins == nil {
		d.retainedPins = make(map[string]retainedPublishingPin)
	}
	if prev, exists := d.retainedPins[snapshotID]; exists {
		if prev.timer != nil {
			prev.timer.Stop()
		}
		if prev.release != nil {
			d.publishingMu.Unlock()
			prev.release()
			d.publishingMu.Lock()
		}
	}
	var timer *time.Timer
	if ttl > 0 {
		timer = time.AfterFunc(ttl, func() {
			d.expireRetainedPin(snapshotID, staging)
		})
	}
	d.retainedPins[snapshotID] = retainedPublishingPin{
		staging: staging,
		release: release,
		timer:   timer,
	}
	if d.protectedStaging == nil {
		d.protectedStaging = make(map[string]struct{})
	}
	d.protectedStaging[staging] = struct{}{}
	d.publishingMu.Unlock()
}

// finalizePostPublishPin persists PublishedRemotely, prunes bulky staging
// artifacts only when that write succeeds (preserving restart recovery), and
// hands off .cache-pins to the post-publish safety TTL until DeleteSnapshot.
func (d *Driver) finalizePostPublishPin(snapshotID, staging string, record persistedPublishTask, release func()) {
	record.PublishedRemotely = true
	if writeErr := writePublishTaskAtomic(staging, record); writeErr != nil {
		klog.ErrorS(writeErr, "failed to persist PublishedRemotely state; skipping staging prune to preserve restart recovery",
			"snapshotID", snapshotID, "staging", staging)
	} else {
		prunePostPublishStaging(staging)
	}
	d.retainPublishingPin(snapshotID, staging, release)
}

func (d *Driver) expireRetainedPin(snapshotID, staging string) {
	d.publishingMu.Lock()
	entry, ok := d.retainedPins[snapshotID]
	if !ok || entry.staging != staging {
		d.publishingMu.Unlock()
		return
	}
	delete(d.retainedPins, snapshotID)
	delete(d.protectedStaging, staging)
	d.publishingMu.Unlock()
	if staging != "" {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := d.cleanupSnapshotStaging(cleanupCtx, staging); err != nil {
			klog.ErrorS(err, "expired publishing pin staging cleanup failed", "snapshotID", snapshotID, "staging", staging)
		}
	}
	if entry.release != nil {
		entry.release()
	}
}

func (d *Driver) releaseRetainedPin(snapshotID string) {
	d.publishingMu.Lock()
	entry, ok := d.retainedPins[snapshotID]
	if ok {
		delete(d.retainedPins, snapshotID)
		delete(d.protectedStaging, entry.staging)
	}
	rec, hasRec := d.recoveredPublishes[snapshotID]
	if hasRec {
		delete(d.recoveredPublishes, snapshotID)
		delete(d.protectedStaging, rec.staging)
	}
	d.publishingMu.Unlock()
	if ok {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		if entry.release != nil {
			entry.release()
		}
	}
	if hasRec && rec.release != nil {
		rec.release()
	}
}

func writePublishTaskAtomic(staging string, record persistedPublishTask) error {
	record.Version = publishTaskRecordVersion
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(staging, ".publish-task-*.tmp")
	if err != nil {
		return err
	}
	tempName := file.Name()
	defer os.Remove(tempName)
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempName, filepath.Join(staging, publishTaskFileName)); err != nil {
		return err
	}
	return syncCaptureDirectory(staging)
}

// prunePostPublishStaging removes bulky staging data once remote publication
// succeeds while preserving .cache-pins and .publish-task.json until the
// control plane acknowledges via DeleteSnapshot.
func prunePostPublishStaging(staging string) {
	entries, err := os.ReadDir(staging)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == ".cache-pins" || name == publishTaskFileName || name == ".pack-resources-active" {
			continue
		}
		_ = os.RemoveAll(filepath.Join(staging, name))
	}
}

func (d *Driver) persistPrePublishTask(
	plan dumpPlan,
	kind fastletapi.SnapshotKind,
	producedMode fastletapi.SnapshotMode,
	publication overlaybdPublication,
	destPlainHTTP bool,
	sizeBytes, pinBytes int64,
	resourceLimits *fastletapi.SandboxResourceVector,
	prepared *overlaybdtemplate.PreparedPublish,
) (persistedPublishTask, bool) {
	d.mu.RLock()
	podUID := d.podUID
	d.mu.RUnlock()
	var snapIdentity fastletapi.SnapshotIdentity
	if plan.snapshotIdentity != nil {
		snapIdentity = *plan.snapshotIdentity
	} else if plan.identity != nil {
		snapIdentity.Sandbox = *plan.identity
	}
	record := persistedPublishTask{
		Identity:       snapIdentity,
		SnapshotID:     plan.snapshotID,
		Kind:           kind,
		Mode:           producedMode,
		TemplateName:   plan.templateName,
		ProducerPodUID: podUID,
		Destination:    publication.destination,
		Source:         publication.source,
		PlainHTTP:      destPlainHTTP,
		SizeBytes:      sizeBytes,
		PinBytes:       pinBytes,
		ArtifactDigest: prepared.ArtifactDigest,
		ResourceLimits: resourceLimits,
		Published:      prepared.Published,
	}
	if err := writePublishTaskAtomic(plan.staging, record); err != nil {
		klog.ErrorS(err, "persist .publish-task.json failed; degrading to LocalConsumable=false",
			"snapshotID", plan.snapshotID, "staging", plan.staging)
		_ = os.RemoveAll(filepath.Join(plan.staging, ".cache-pins"))
		return persistedPublishTask{}, false
	}
	return record, true
}

func emitOnPublishing(onPublishing func(runtimecontract.SnapshotPublishingInfo), prepared *overlaybdtemplate.PreparedPublish, sizeBytes int64, producedMode fastletapi.SnapshotMode, resourceLimits *fastletapi.SandboxResourceVector, localConsumable bool) {
	if onPublishing == nil {
		return
	}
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

type overlaybdPackResult struct {
	raw            []byte
	producedMode   fastletapi.SnapshotMode
	resourceLimits *fastletapi.SandboxResourceVector
	artifactsDir   string
	spillDirect    bool
	duration       time.Duration
	timings        overlaybdPackTiming
	hasTimings     bool
}

func (d *Driver) packOCISnapshot(ctx context.Context, plan *dumpPlan, destPlainHTTP bool) (overlaybdPackResult, error) {
	manifestPath := filepath.Join(plan.staging, snapshotManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return overlaybdPackResult{}, err
	}
	args := append(d.fsbArgsWithPlainHTTP(destPlainHTTP), "--build-work-dir", filepath.Join(plan.staging, "pack-work"), "--build-output-dir", filepath.Join(plan.staging, "artifacts"), "pack", "--bundle-dir", plan.staging, "--output", "snapshot:"+plan.snapshotID)
	document, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return overlaybdPackResult{}, err
	}
	// Report the artifact class from the manifest that was actually packed
	// and published: the produced mode, not the caller's request.
	producedMode := fastletapi.SnapshotModeFull
	if document.IsRootfsOnly() {
		producedMode = fastletapi.SnapshotModeRootfsOnly
		args = append(args, "--rootfs-only")
	} else if plan.spillDirect() {
		args = append(args, "--vmstate-file", plan.vmstateFilePath(), "--memory-file", plan.memoryFilePath())
	}
	resourceLimits := snapshotResourceLimits(document)
	spillDirect := plan.spillDirect()
	packStarted := time.Now()
	packCtx, finishPack := startStage(ctx, "snapshot.overlaybd_pack")
	packSpan := oteltrace.SpanFromContext(packCtx)
	packSpan.SetAttributes(attribute.Bool("fast_sandbox.spill_direct", spillDirect))
	output, packErr := exec.CommandContext(packCtx, "fsb-vm", args...).CombinedOutput()
	plan.cleanupSpill()
	packDuration := time.Since(packStarted)
	packTimings, hasPackTimings := parseOCIPackTiming(output)
	if hasPackTimings {
		packSpan.SetAttributes(
			attribute.Int64("fast_sandbox.pack_rootfs_ms", packTimings.rootfsMs),
			attribute.Int64("fast_sandbox.pack_snapfiles_capture_ms", packTimings.snapCaptureMs),
			attribute.Int64("fast_sandbox.pack_snapfiles_seal_ms", packTimings.snapSealMs),
		)
	}
	finishPack(packErr)
	if packErr != nil {
		return overlaybdPackResult{}, fmt.Errorf("package OverlayBD snapshot: %w: %s", packErr, output)
	}
	return overlaybdPackResult{
		raw:            raw,
		producedMode:   producedMode,
		resourceLimits: resourceLimits,
		artifactsDir:   filepath.Join(plan.staging, "artifacts", "snapshot_"+plan.snapshotID),
		spillDirect:    spillDirect,
		duration:       packDuration,
		timings:        packTimings,
		hasTimings:     hasPackTimings,
	}, nil
}

func resolveOCIPublicationProtocol(publication overlaybdPublication) (overlaybdtemplate.CredentialFunc, bool, error) {
	return resolveOCIPublicationProtocolWithProvider(publication, nil)
}

func resolveOCIPublicationProtocolWithProvider(publication overlaybdPublication, provider registryconfig.Provider) (overlaybdtemplate.CredentialFunc, bool, error) {
	credentials, err := checkpointCredentialsWithProvider(publication.destination, provider)
	if err != nil {
		return nil, false, err
	}
	plainHTTP := overlaybdPlainHTTPForReference
	if provider != nil {
		plainHTTP = func(ref string) (bool, error) {
			return overlaybdPlainHTTPForReferenceWithProvider(ref, provider)
		}
	}
	destPlainHTTP, err := plainHTTP(publication.destination)
	if err != nil {
		return nil, false, err
	}
	sourcePlainHTTP, err := plainHTTP(publication.source)
	if err != nil {
		return nil, false, err
	}
	if destPlainHTTP != sourcePlainHTTP {
		return nil, false, fmt.Errorf("%w: OverlayBD snapshot source (%s, plainHTTP=%t) and destination (%s, plainHTTP=%t) must use the same protocol; mixing HTTP and HTTPS or promoting HTTP artifacts to HTTPS is not supported",
			ErrInvalidConfig, publication.source, sourcePlainHTTP, publication.destination, destPlainHTTP)
	}
	return credentials, destPlainHTTP, nil
}

func (d *Driver) publishPreparedOverlayBDSnapshot(ctx context.Context, plan dumpPlan, sizeBytes int64, kind fastletapi.SnapshotKind, publication overlaybdPublication, onPublishing func(runtimecontract.SnapshotPublishingInfo)) (*runtimecontract.SnapshotResult, error) {
	publishStarted := time.Now()
	var releasePinBudget func()
	preserveStaging := false
	defer func() {
		plan.cleanupSpill()
		if preserveStaging {
			return
		}
		if _, err := os.Stat(filepath.Join(plan.staging, ".pack-resources-active")); err == nil {
			klog.ErrorS(fmt.Errorf("pack resources may still be active"), "checkpoint backing files retained for recovery", "staging", plan.staging)
		} else {
			_ = os.RemoveAll(plan.staging)
		}
		if releasePinBudget != nil {
			releasePinBudget()
		}
	}()
	credentials, destPlainHTTP, err := resolveOCIPublicationProtocol(publication)
	if err != nil {
		return nil, err
	}
	packed, err := d.packOCISnapshot(ctx, &plan, destPlainHTTP)
	if err != nil {
		return nil, err
	}
	raw, producedMode, resourceLimits, artifactsDir := packed.raw, packed.producedMode, packed.resourceLimits, packed.artifactsDir
	pushOptions := []overlaybdtemplate.RepositoryOption{}
	if destPlainHTTP {
		pushOptions = append(pushOptions, overlaybdtemplate.WithPlainHTTP(true))
	}
	prepared, localConsumable, pinBytes, release, prepTimings, err := d.prepareAndPinOCIPublish(ctx, plan, artifactsDir, sizeBytes, raw, publication, credentials, pushOptions)
	if err != nil {
		return nil, err
	}
	releasePinBudget = release
	var taskRecord persistedPublishTask
	if localConsumable {
		var ok bool
		taskRecord, ok = d.persistPrePublishTask(plan, kind, producedMode, publication, destPlainHTTP, sizeBytes, pinBytes, resourceLimits, prepared)
		if !ok {
			localConsumable = false
			if releasePinBudget != nil {
				releasePinBudget()
				releasePinBudget = nil
			}
		}
	}
	emitOnPublishing(onPublishing, prepared, sizeBytes, producedMode, resourceLimits, localConsumable)
	snapshotType := artifacts.MemorySnapshotTypeFull
	if plan.diffMemory {
		snapshotType = artifacts.MemorySnapshotTypeDiff
	}
	pushCtx, pushSpan := observability.Start(ctx, "fastlet.firecracker.snapshot.overlaybd_push",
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
		if localConsumable && errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			// Preserve staging, .cache-pins, and .publish-task.json across
			// graceful shutdown / drain timeout so same-Pod restart recovers.
			preserveStaging = true
			if releasePinBudget != nil {
				releasePinBudget()
				releasePinBudget = nil
			}
		}
		return nil, fmt.Errorf("publish OverlayBD snapshot: %w", pushErr)
	}
	ref := prepared.Published.Reference
	if !localConsumable {
		// Cache population is best effort, but finishes before Paused/Succeeded is
		// reported. Publication remains authoritative if local cache admission fails.
		if cacheErr := d.cacheOCICheckpoint(ctx, plan.staging, plan.snapshotID, prepared.Published); cacheErr != nil {
			klog.ErrorS(cacheErr, "OverlayBD checkpoint cache population skipped", "snapshotID", plan.snapshotID)
		}
	} else {
		// Retain .cache-pins and pin budget until control-plane ack invokes
		// DeleteSnapshot, so concurrent LocalOnly creates never race with LRU
		// eviction before Succeeded/Published is observed.
		d.finalizePostPublishPin(plan.snapshotID, plan.staging, taskRecord, releasePinBudget)
		releasePinBudget = nil
		preserveStaging = true
	}
	logFields := []any{
		"snapshotId", plan.snapshotID, "backend", "oci", "mode", producedMode,
		"manifestRef", ref, "sizeBytes", sizeBytes, "localConsumable", localConsumable,
		"diffMemory", plan.diffMemory, "spillDirect", packed.spillDirect,
		"memoryLogicalBytes", plan.memoryLogicalBytes, "memoryAllocatedBytes", plan.memoryAllocatedBytes,
		"pauseWindow", plan.pauseWindow.String(),
		"pack", packed.duration.String(),
		"preparePublish", prepTimings.prepareDuration.String(),
		"cachePin", prepTimings.pinDuration.String(),
		"publish", time.Since(publishStarted).String(),
	}
	if packed.hasTimings {
		logFields = append(logFields,
			"packRootfsMs", packed.timings.rootfsMs,
			"packSnapCaptureMs", packed.timings.snapCaptureMs,
			"packSnapSealMs", packed.timings.snapSealMs,
		)
	}
	klog.FromContext(ctx).Info("firecracker snapshot published", logFields...)
	return &runtimecontract.SnapshotResult{
		SnapshotID:     plan.snapshotID,
		ManifestRef:    ref,
		ArtifactDigest: prepared.ArtifactDigest,
		SizeBytes:      sizeBytes,
		Mode:           producedMode,
		ResourceLimits: resourceLimits,
	}, nil
}

type overlaybdPackTiming struct {
	rootfsMs      int64
	snapCaptureMs int64
	snapSealMs    int64
}

func parseOCIPackTiming(output []byte) (overlaybdPackTiming, bool) {
	const prefix = "fsb-vm pack timing:"
	var timing overlaybdPackTiming
	found := false
	for _, line := range strings.Split(string(output), "\n") {
		idx := strings.Index(line, prefix)
		if idx < 0 {
			continue
		}
		for _, field := range strings.Fields(line[idx+len(prefix):]) {
			key, raw, ok := strings.Cut(field, "=")
			if !ok {
				continue
			}
			val, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				continue
			}
			switch key {
			case "rootfs_ms":
				timing.rootfsMs = val
				found = true
			case "snap_capture_ms":
				timing.snapCaptureMs = val
				found = true
			case "snap_seal_ms":
				timing.snapSealMs = val
				found = true
			}
		}
	}
	return timing, found
}

type overlaybdPrepareTimings struct {
	prepareDuration time.Duration
	pinDuration     time.Duration
}

func (d *Driver) prepareAndPinOCIPublish(
	ctx context.Context,
	plan dumpPlan,
	artifactsDir string,
	sizeBytes int64,
	raw []byte,
	publication overlaybdPublication,
	credentials overlaybdtemplate.CredentialFunc,
	pushOptions []overlaybdtemplate.RepositoryOption,
) (*overlaybdtemplate.PreparedPublish, bool, int64, func(), overlaybdPrepareTimings, error) {
	var timings overlaybdPrepareTimings
	prepCtx, finishPrep := startStage(ctx, "snapshot.overlaybd_prepare_publish")
	prepSpan := oteltrace.SpanFromContext(prepCtx)
	var prepErr error
	defer func() {
		prepSpan.SetAttributes(
			attribute.Int64("fast_sandbox.prepare_ms", timings.prepareDuration.Milliseconds()),
			attribute.Int64("fast_sandbox.cache_pin_ms", timings.pinDuration.Milliseconds()),
		)
		finishPrep(prepErr)
	}()

	pinBytes := publishingPinBytes(artifactsDir, sizeBytes)
	release, budgetOK := d.reservePublishingPinBudget(pinBytes)
	if !budgetOK {
		klog.V(1).InfoS("OCI pre-publish pin budget exhausted; degrading to LocalConsumable=false",
			"snapshotID", plan.snapshotID, "pinBytes", pinBytes)
	}
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	prepareStarted := time.Now()
	prepared, err := overlaybdtemplate.PreparePublishVerifiedStaging(prepCtx, artifactsDir, publication.destination, raw, credentials, filepath.Join(stateRoot, "oci/blobs"), pushOptions...)
	timings.prepareDuration = time.Since(prepareStarted)
	if err != nil {
		if release != nil {
			release()
		}
		prepErr = fmt.Errorf("prepare OverlayBD snapshot publish: %w", err)
		return nil, false, 0, nil, timings, prepErr
	}
	localConsumable := false
	if budgetOK && prepared.LocalConsumable {
		pinStarted := time.Now()
		pinDir := filepath.Join(plan.staging, ".cache-pins")
		namespace := ""
		if plan.snapshotIdentity != nil {
			namespace = plan.snapshotIdentity.Namespace
		} else if plan.identity != nil {
			namespace = plan.identity.Namespace
		}
		if pinErr := d.cacheOCICheckpointWithPin(prepCtx, plan.staging, plan.snapshotID, prepared.Published, pinDir, namespace); pinErr != nil {
			klog.ErrorS(pinErr, "OCI pre-publish local pin failed; degrading to LocalConsumable=false",
				"snapshotID", plan.snapshotID, "manifestRef", prepared.Published.Reference)
			_ = os.RemoveAll(pinDir)
		} else {
			localConsumable = true
		}
		timings.pinDuration = time.Since(pinStarted)
	}
	prepSpan.SetAttributes(attribute.Bool("fast_sandbox.local_consumable", localConsumable))
	if !localConsumable && release != nil {
		release()
		release = nil
	}
	return prepared, localConsumable, pinBytes, release, timings, nil
}

// pushPreparedOCIWithRetry uploads a prepared OCI artifact. For locally
// consumable Checkpoints, the source VM can already be released during
// Publishing, so transient push errors retry in place with bounded exponential
// backoff while staging and hardlink pins stay intact.
func (d *Driver) pushPreparedOCIWithRetry(
	ctx context.Context,
	plan dumpPlan,
	prepared *overlaybdtemplate.PreparedPublish,
	artifactsDir string,
	kind fastletapi.SnapshotKind,
	localConsumable bool,
	credentials overlaybdtemplate.CredentialFunc,
	pushOptions []overlaybdtemplate.RepositoryOption,
) error {
	shouldRetry := kind == fastletapi.SnapshotKindCheckpoint && localConsumable
	retryBackoff, maxBackoff := d.overlaybdPushRetryBackoff()
	ceiling := d.detachedPublishCeiling()
	var deadline time.Time
	if shouldRetry && ceiling > 0 {
		deadline = time.Now().Add(ceiling)
	}
	for attempt := 1; ; attempt++ {
		attemptCtx := ctx
		var cancelAttempt context.CancelFunc
		if !deadline.IsZero() {
			attemptCtx, cancelAttempt = context.WithDeadline(ctx, deadline)
		}
		err := overlaybdtemplate.PushPrepared(attemptCtx, prepared, artifactsDir, credentials, pushOptions...)
		if cancelAttempt != nil {
			cancelAttempt()
		}
		if err == nil {
			return nil
		}
		if !shouldRetry || ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return err
		}
		if !deadline.IsZero() && (time.Now().After(deadline) || errors.Is(attemptCtx.Err(), context.DeadlineExceeded)) {
			return fmt.Errorf("checkpoint background publish exceeded %s ceiling: %w", ceiling, err)
		}
		klog.ErrorS(err, "OverlayBD checkpoint push failed while locally pinned; retrying with backoff",
			"snapshotID", plan.snapshotID, "manifestRef", prepared.Published.Reference,
			"attempt", attempt, "backoff", retryBackoff.String())
		sleep := retryBackoff
		if !deadline.IsZero() {
			if remaining := time.Until(deadline); remaining <= 0 {
				return fmt.Errorf("checkpoint background publish exceeded %s ceiling: %w", ceiling, err)
			} else if sleep > remaining {
				sleep = remaining
			}
		}
		timer := time.NewTimer(sleep)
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
func validateOverlayBDResumeOwner(document overlaybdRestoreMetadata, config *fastletapi.RuntimeSandboxConfig) error {
	var owner *artifacts.CheckpointOwner
	if document.Platform != nil {
		owner = document.Platform.Checkpoint
	}
	if config.Desired.Restore != nil && owner == nil {
		return fmt.Errorf("%w: OverlayBD resume reference is not a checkpoint", ErrInvalidConfig)
	}
	if owner == nil {
		return nil
	}
	if config.Desired.Restore == nil || owner.SandboxUID != config.Identity.SandboxUID || owner.Namespace != config.Identity.Namespace {
		return fmt.Errorf("%w: OverlayBD checkpoint belongs to a different sandbox", ErrInvalidConfig)
	}
	return nil
}

func prepareOverlayBDSnapshot(plan dumpPlan) (bool, error) {
	state, err := loadState(plan.sandboxDir)
	if err != nil {
		return false, err
	}
	source, err := restoreReference(state.Config.Desired)
	if err != nil {
		return false, err
	}
	if !strings.HasPrefix(source, overlaybdtemplate.Prefix) {
		return false, nil
	}
	if err := validateOverlayBDSupport(source); err != nil {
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

func (d *Driver) cacheOCICheckpoint(ctx context.Context, staging, snapshotID string, published *overlaybdtemplate.PublishedCheckpoint) error {
	return d.cacheOCICheckpointWithPin(ctx, staging, snapshotID, published, "", "")
}

func (d *Driver) cacheOCICheckpointWithPin(ctx context.Context, staging, snapshotID string, published *overlaybdtemplate.PublishedCheckpoint, pinDir, namespace string) error {
	credential, err := checkpointCredential(strings.TrimPrefix(published.Reference, overlaybdtemplate.Prefix))
	if err != nil {
		return err
	}
	if _, err := overlaybdtemplate.BasicCredential(credential.Username, credential.Password, credential.IdentityToken); err != nil {
		return err
	}
	ref, err := registry.ParseReference(strings.TrimPrefix(published.Reference, overlaybdtemplate.Prefix))
	if err != nil {
		return err
	}
	auth, err := marshalRegistryDockerAuth(ref.Registry+"/"+ref.Repository, credential.Username, credential.Password)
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
	args := append(d.fsbArgsWithPlainHTTP(overlaybdPlainHTTP() || credential.PlainHTTP), "cache-checkpoint", "--published", metadataFile, "--docker-auth-file", authFile,
		"--artifacts", filepath.Join(staging, "artifacts", "snapshot_"+snapshotID))
	if pinDir != "" {
		args = append(args, "--pin-dir", pinDir)
		if namespace != "" {
			args = append(args, "--namespace", namespace)
		}
	}
	if output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("populate OverlayBD checkpoint cache: %w: %s", err, output)
	}
	return nil
}

// RecoverPublishingTasks scans this Pod's snapshot staging directory before
// orphan cleanup runs, reconstructing locally pinned Publishing tasks from
// durable .publish-task.json records so unexpected same-Pod restarts preserve
// cache pins and resume background uploads.
func (d *Driver) RecoverPublishingTasks(ctx context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
	d.publishingMu.Lock()
	d.deferStagingOrphanCleanup = false
	d.publishingMu.Unlock()
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	podUID := d.podUID
	d.mu.RUnlock()
	if stateRoot == "" {
		return nil, nil
	}
	stagingRoot := filepath.Join(stateRoot, snapshotStagingDir)
	if podUID != "" {
		stagingRoot = filepath.Join(stagingRoot, podUID)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		d.publishingMu.Lock()
		d.deferStagingOrphanCleanup = true
		d.publishingMu.Unlock()
		return nil, err
	}
	var recovered []runtimecontract.RecoveredPublishingTask
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		staging := filepath.Join(stagingRoot, entry.Name())
		taskPath := filepath.Join(staging, publishTaskFileName)
		raw, readErr := os.ReadFile(taskPath)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue // interrupted pre-Publishing capture/pack; orphan cleanup reclaims it
			}
			// Transient I/O error: defer cleanup rather than dropping live pins.
			d.protectStaging(staging)
			klog.ErrorS(readErr, "deferring snapshot staging cleanup after transient .publish-task.json read error", "staging", staging)
			continue
		}
		var record persistedPublishTask
		if unmarshalErr := json.Unmarshal(raw, &record); unmarshalErr != nil || record.SnapshotID == "" || record.Published == nil {
			klog.ErrorS(unmarshalErr, "invalid .publish-task.json record; cleaning broken staging", "staging", staging)
			_ = d.cleanupSnapshotStaging(ctx, staging)
			continue
		}
		if podUID != "" && record.ProducerPodUID != "" && record.ProducerPodUID != podUID {
			// Belongs to another Pod; never disturb it here.
			d.protectStaging(staging)
			continue
		}
		baseResult := runtimecontract.SnapshotResult{
			SnapshotID:     record.SnapshotID,
			ManifestRef:    record.Published.Reference,
			ArtifactDigest: record.ArtifactDigest,
			SizeBytes:      record.SizeBytes,
			Mode:           record.Mode,
			ResourceLimits: record.ResourceLimits,
		}
		if record.PublishedRemotely {
			d.protectStaging(staging)
			release, _ := d.reservePublishingPinBudget(record.PinBytes)
			d.retainPublishingPin(record.SnapshotID, staging, release)
			recovered = append(recovered, runtimecontract.RecoveredPublishingTask{
				Identity:         record.Identity,
				SnapshotID:       record.SnapshotID,
				Kind:             record.Kind,
				Mode:             record.Mode,
				TemplateName:     record.TemplateName,
				Result:           baseResult,
				LocalConsumable:  true,
				AlreadyPublished: true,
			})
			continue
		}
		missingReason, transientErr := verifyRecoveredPublishStaging(stateRoot, staging, &record)
		if transientErr != nil {
			d.protectStaging(staging)
			klog.ErrorS(transientErr, "deferring snapshot staging cleanup after transient verification error", "staging", staging)
			continue
		}
		if missingReason != "" {
			klog.ErrorS(errors.New(missingReason), "recovered publishing task missing required local artifacts; invalidating LocalConsumable",
				"snapshotID", record.SnapshotID, "staging", staging)
			_ = d.cleanupSnapshotStaging(ctx, staging)
			recovered = append(recovered, runtimecontract.RecoveredPublishingTask{
				Identity:        record.Identity,
				SnapshotID:      record.SnapshotID,
				Kind:            record.Kind,
				Mode:            record.Mode,
				TemplateName:    record.TemplateName,
				Result:          baseResult,
				LocalConsumable: false,
				FailedReason:    "PublishingArtifactCorrupted",
				FailedMessage:   missingReason,
			})
			continue
		}
		d.protectStaging(staging)
		release, _ := d.reservePublishingPinBudget(record.PinBytes)
		d.publishingMu.Lock()
		if d.recoveredPublishes == nil {
			d.recoveredPublishes = make(map[string]*recoveredOverlayBDPublish)
		}
		d.recoveredPublishes[record.SnapshotID] = &recoveredOverlayBDPublish{
			staging: staging,
			record:  record,
			release: release,
		}
		d.publishingMu.Unlock()
		recovered = append(recovered, runtimecontract.RecoveredPublishingTask{
			Identity:        record.Identity,
			SnapshotID:      record.SnapshotID,
			Kind:            record.Kind,
			Mode:            record.Mode,
			TemplateName:    record.TemplateName,
			Result:          baseResult,
			LocalConsumable: true,
		})
	}
	return recovered, nil
}

func verifyRecoveredPublishStaging(stateRoot, staging string, record *persistedPublishTask) (missingReason string, transientErr error) {
	artifactsDir := filepath.Join(staging, "artifacts", "snapshot_"+record.SnapshotID)
	requiredFiles := []string{
		filepath.Join(staging, snapshotManifestName),
		filepath.Join(artifactsDir, "manifest", "index.json"),
	}
	for _, path := range requiredFiles {
		info, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Sprintf("missing staged publishing file %s", filepath.Base(path)), nil
		}
		if err != nil {
			return "", err
		}
		if !info.Mode().IsRegular() {
			return fmt.Sprintf("staged publishing file %s is not a regular file", filepath.Base(path)), nil
		}
	}
	pinEntries, err := os.ReadDir(filepath.Join(staging, ".cache-pins"))
	if errors.Is(err, os.ErrNotExist) {
		return "missing .cache-pins directory in staging", nil
	}
	if err != nil {
		return "", err
	}
	if len(pinEntries) == 0 {
		return "empty .cache-pins directory in staging", nil
	}
	for _, rawDigest := range record.Published.RequiredLocalBlobs {
		hexDigest := strings.TrimPrefix(rawDigest, "sha256:")
		cacheBlob := filepath.Join(stateRoot, "oci", "blobs", "sha256", hexDigest)
		if _, err := os.Stat(cacheBlob); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		stagedBlob := filepath.Join(artifactsDir, "blobs", "sha256", hexDigest)
		if _, err := os.Stat(stagedBlob); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		return fmt.Sprintf("required local blob %s is missing from local cache and staging", rawDigest), nil
	}
	return "", nil
}

// ResumePublishingTask finishes pushing a Publishing task reconstructed by
// RecoverPublishingTasks after an unexpected same-Pod Fastlet restart.
func (d *Driver) ResumePublishingTask(ctx context.Context, snapshotID string) (*runtimecontract.SnapshotResult, error) {
	d.publishingMu.Lock()
	rec, ok := d.recoveredPublishes[snapshotID]
	if ok {
		delete(d.recoveredPublishes, snapshotID)
	}
	d.publishingMu.Unlock()
	if !ok || rec == nil {
		return nil, fmt.Errorf("recovered publishing task %q is not registered", snapshotID)
	}
	releasePinBudget := rec.release
	preserveStaging := false
	defer func() {
		if preserveStaging {
			return
		}
		d.unprotectStaging(rec.staging)
		if _, err := os.Stat(filepath.Join(rec.staging, ".pack-resources-active")); err == nil {
			klog.ErrorS(fmt.Errorf("pack resources may still be active"), "checkpoint backing files retained for recovery", "staging", rec.staging)
		} else {
			_ = os.RemoveAll(rec.staging)
		}
		if releasePinBudget != nil {
			releasePinBudget()
		}
	}()
	credentials, err := checkpointCredentials(rec.record.Destination)
	if err != nil {
		return nil, err
	}
	pushOptions := []overlaybdtemplate.RepositoryOption{}
	if rec.record.PlainHTTP {
		pushOptions = append(pushOptions, overlaybdtemplate.WithPlainHTTP(true))
	}
	raw, err := os.ReadFile(filepath.Join(rec.staging, snapshotManifestName))
	if err != nil {
		return nil, err
	}
	artifactsDir := filepath.Join(rec.staging, "artifacts", "snapshot_"+rec.record.SnapshotID)
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	prepared, err := overlaybdtemplate.PreparePublish(ctx, artifactsDir, rec.record.Destination, raw, credentials, filepath.Join(stateRoot, "oci/blobs"), pushOptions...)
	if err != nil {
		return nil, fmt.Errorf("re-prepare recovered OverlayBD publish: %w", err)
	}
	if prepared.ArtifactDigest != rec.record.ArtifactDigest || prepared.Published.Reference != rec.record.Published.Reference {
		return nil, fmt.Errorf("recovered OverlayBD publish digest mismatch: want %s, got %s", rec.record.ArtifactDigest, prepared.ArtifactDigest)
	}
	plan := dumpPlan{staging: rec.staging, snapshotID: rec.record.SnapshotID}
	if pushErr := d.pushPreparedOCIWithRetry(ctx, plan, prepared, artifactsDir, rec.record.Kind, true, credentials, pushOptions); pushErr != nil {
		if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			preserveStaging = true
			if releasePinBudget != nil {
				releasePinBudget()
				releasePinBudget = nil
			}
		}
		return nil, fmt.Errorf("resume OverlayBD snapshot publish: %w", pushErr)
	}
	d.finalizePostPublishPin(rec.record.SnapshotID, rec.staging, rec.record, releasePinBudget)
	releasePinBudget = nil
	preserveStaging = true
	return &runtimecontract.SnapshotResult{
		SnapshotID:     rec.record.SnapshotID,
		ManifestRef:    prepared.Published.Reference,
		ArtifactDigest: prepared.ArtifactDigest,
		SizeBytes:      rec.record.SizeBytes,
		Mode:           rec.record.Mode,
		ResourceLimits: rec.record.ResourceLimits,
	}, nil
}
