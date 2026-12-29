package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
)

const (
	ociSnapshotRepositoryEnv          = "FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY"
	ociMaxConcurrentUploadsEnv        = "FAST_SANDBOX_OCI_MAX_CONCURRENT_UPLOADS"
	ociProvisionalCheckpointEnv       = "FAST_SANDBOX_OCI_PROVISIONAL_CHECKPOINT"
	ociMaxConcurrentPacksEnv          = "FAST_SANDBOX_OCI_MAX_CONCURRENT_PACKS"
	ociCheckpointUploadDelayEnv       = "FAST_SANDBOX_OCI_CHECKPOINT_UPLOAD_DELAY"
	defaultMaxPublishingTasks         = 8
	defaultMaxConcurrentOCIUploads    = 2
	defaultMaxPublishingPinnedBytes   = 16 << 30
	defaultMaxConcurrentPacks         = 2
	defaultDelayedUploadSoftWatermark = 60
	defaultMaxConcurrentDeletes       = 32
	minDeleteExecRemaining            = 2 * time.Second
	defaultFSBVMMaxProcs              = 4
	defaultOCIPushRetryInitialBackoff = 2 * time.Second
	defaultOCIPushRetryMaxBackoff     = 30 * time.Second
	defaultDetachedPublishTimeout     = 6 * time.Hour
	defaultPostPublishPinTTL          = 10 * time.Minute
	// defaultNativePublishRetry*Backoff bound the upload retry of locally
	// pinned native tasks; overridable per store for tests.
	defaultNativePublishRetryInitialBackoff = 2 * time.Second
	defaultNativePublishRetryMaxBackoff     = 30 * time.Second
	publishTaskFileName                     = ".publish-task.json"
	publishTaskRecordVersion                = 1
	publishTaskStageProvisionalStaged       = "provisional_staged"
	publishTaskStagePackedPinned            = "packed_pinned"
	parentRootfsPinsDirName                 = ".parent-rootfs-pins"
	publishingArtifactCorruptedReason       = "PublishingArtifactCorrupted"
)

type retainedPublishingPin struct {
	staging string
	release func()
	timer   *time.Timer
}

type retainedPublishedHandle struct {
	staging string
	timer   *time.Timer
}

type persistedPublishTask struct {
	Version                   int                               `json:"version"`
	Provider                  string                            `json:"provider,omitempty"`
	Stage                     string                            `json:"stage,omitempty"`
	Identity                  fastletapi.SnapshotIdentity       `json:"identity"`
	SnapshotID                string                            `json:"snapshotId"`
	Kind                      fastletapi.SnapshotKind           `json:"kind"`
	Mode                      fastletapi.SnapshotMode           `json:"mode"`
	TemplateName              string                            `json:"templateName,omitempty"`
	Optimize                  *bool                             `json:"optimize,omitempty"`
	ProducerPodUID            string                            `json:"producerPodUid,omitempty"`
	Destination               string                            `json:"destination"`
	Source                    string                            `json:"source,omitempty"`
	PlainHTTP                 bool                              `json:"plainHttp,omitempty"`
	SizeBytes                 int64                             `json:"sizeBytes"`
	PinBytes                  int64                             `json:"pinBytes"`
	ArtifactDigest            string                            `json:"artifactDigest"`
	ProvisionalRef            string                            `json:"provisionalRef,omitempty"`
	ProvisionalDigest         string                            `json:"provisionalDigest,omitempty"`
	ProvisionalWaitPush       bool                              `json:"provisionalWaitPush,omitempty"`
	VMStatePath               string                            `json:"vmstatePath,omitempty"`
	MemoryPath                string                            `json:"memoryPath,omitempty"`
	ResourceLimits            *fastletapi.SandboxResourceVector `json:"resourceLimits,omitempty"`
	ManifestRef               string                            `json:"manifestRef,omitempty"`
	NonLocal                  bool                              `json:"nonLocal,omitempty"`
	Published                 *ocitemplate.PublishedCheckpoint  `json:"published,omitempty"`
	PublishedRemotely         bool                              `json:"publishedRemotely,omitempty"`
	FailedReason              string                            `json:"failedReason,omitempty"`
	FailedMessage             string                            `json:"failedMessage,omitempty"`
	DirtyCapture              *dirtyCaptureMeta                 `json:"dirtyCapture,omitempty"`
	SnapfilesVirtualSizeBytes int64                             `json:"snapfilesVsizeBytes,omitempty"`
}

func boolPtr(v bool) *bool {
	return &v
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func isValidPersistedPublishTask(record *persistedPublishTask) bool {
	if record == nil || record.SnapshotID == "" {
		return false
	}
	if record.Provider == ArtifactProviderNative {
		return true
	}
	if record.isProvisionalStaged() {
		return true
	}
	if record.Published != nil {
		return true
	}
	if record.FailedMessage != "" {
		return true
	}
	return record.PublishedRemotely && record.ManifestRef != ""
}

func persistedPublishManifestRef(record *persistedPublishTask) string {
	if record == nil {
		return ""
	}
	if record.ManifestRef != "" {
		return record.ManifestRef
	}
	if record.Published != nil {
		return record.Published.Reference
	}
	return ""
}

func checkpointHandleMatchesID(record *persistedPublishTask, checkpointID string) bool {
	if record == nil || checkpointID == "" {
		return false
	}
	if record.Identity.SnapshotUID != "" {
		return record.Identity.SnapshotUID == checkpointID
	}
	return record.SnapshotID == checkpointID
}

func checkpointHandleMatchesSandbox(recordIdentity, target fastletapi.SandboxIdentity) bool {
	if recordIdentity.SandboxUID == "" || recordIdentity.SandboxUID != target.SandboxUID {
		return false
	}
	if recordIdentity.Namespace != "" && target.Namespace != "" && recordIdentity.Namespace != target.Namespace {
		return false
	}
	if recordIdentity.Name != "" && target.Name != "" && recordIdentity.Name != target.Name {
		return false
	}
	if recordIdentity.InstanceGeneration != 0 && target.InstanceGeneration != 0 && recordIdentity.InstanceGeneration != target.InstanceGeneration {
		return false
	}
	if recordIdentity.RuntimeInstanceID != "" && target.RuntimeInstanceID != "" && recordIdentity.RuntimeInstanceID != target.RuntimeInstanceID {
		return false
	}
	if recordIdentity.AssignmentAttempt != 0 && target.AssignmentAttempt != 0 && recordIdentity.AssignmentAttempt != target.AssignmentAttempt {
		return false
	}
	if recordIdentity.FastletPodUID != "" && target.FastletPodUID != "" && recordIdentity.FastletPodUID != target.FastletPodUID {
		return false
	}
	return true
}

func (r persistedPublishTask) isProvisionalStaged() bool {
	return r.Stage == publishTaskStageProvisionalStaged
}

func provisionalCheckpointEnabled() bool {
	raw := strings.TrimSpace(os.Getenv(ociProvisionalCheckpointEnv))
	if raw == "" {
		return true
	}
	return !strings.EqualFold(raw, "false") && raw != "0"
}

func provisionalCheckpointRef(podUID, destination string) string {
	return ocitemplate.ProvisionalCheckpointRef(podUID, destination)
}

func isProvisionalOCICheckpointRef(ref string) bool {
	return ocitemplate.IsProvisionalCheckpointRef(ref)
}

func isOCICheckpointOrTemplateRef(ref string) bool {
	return strings.HasPrefix(ref, ocitemplate.Prefix) || isProvisionalOCICheckpointRef(ref)
}

func parseProvisionalOCICheckpointRef(ref string) (podUID, snapshotID string, ok bool) {
	podUID, _, snapshotID, ok = ocitemplate.ParseProvisionalCheckpointRef(ref)
	if !ok || validateSandboxID(snapshotID) != nil {
		return "", "", false
	}
	return podUID, snapshotID, true
}

func validateProvisionalOCICheckpointRef(ref, sum string) error {
	if _, _, ok := parseProvisionalOCICheckpointRef(ref); !ok {
		return fmt.Errorf("invalid provisional OCI checkpoint reference %q", ref)
	}
	expected := digest.Digest("sha256:" + normalizeSHA256Hex(sum))
	if err := expected.Validate(); err != nil {
		return fmt.Errorf("invalid provisional OCI checkpoint digest: %w", err)
	}
	return nil
}

type recoveredOCIPublish struct {
	staging          string
	record           persistedPublishTask
	budget           *pinBudgetReservation
	provisionalEntry *provisionalPackEntry
}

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
func checkpointCredentialsWithProvider(destination string, provider registryconfig.Provider) (ocitemplate.CredentialFunc, error) {
	credential, err := checkpointCredentialWithProvider(destination, provider)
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
			p := provider
			if p == nil {
				p = defaultRegistryProvider()
			}
			value, _, err = p.Credentials(reference)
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
	return ociPlainHTTPForReferenceWithProvider(reference, nil)
}

func ociPlainHTTPForReferenceWithProvider(reference string, provider registryconfig.Provider) (bool, error) {
	if ociPlainHTTP() {
		return true, nil
	}
	if strings.TrimSpace(reference) == "" {
		return false, nil
	}
	if provider == nil {
		provider = defaultRegistryProvider()
	}
	credential, found, err := provider.Credentials(strings.TrimPrefix(reference, ocitemplate.Prefix))
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	return credential.PlainHTTP, nil
}

func prepareCaptureStaging(staging string, owner fastletapi.SandboxIdentity) error {
	if err := os.MkdirAll(staging, 0o700); err != nil {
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

func resolveOCIPublicationProtocolWithProvider(publication ociPublication, provider registryconfig.Provider) (ocitemplate.CredentialFunc, bool, error) {
	credentials, err := checkpointCredentialsWithProvider(publication.destination, provider)
	if err != nil {
		return nil, false, err
	}
	plainHTTP := ociPlainHTTPForReference
	if provider != nil {
		plainHTTP = func(ref string) (bool, error) {
			return ociPlainHTTPForReferenceWithProvider(ref, provider)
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
		return nil, false, fmt.Errorf("%w: OCI snapshot source (%s, plainHTTP=%t) and destination (%s, plainHTTP=%t) must use the same protocol; mixing HTTP and HTTPS or promoting HTTP artifacts to HTTPS is not supported",
			ErrInvalidConfig, publication.source, sourcePlainHTTP, publication.destination, destPlainHTTP)
	}
	return credentials, destPlainHTTP, nil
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

func reclaimCheckpointBlobsWith(
	ctx context.Context,
	stateRoot, ociRoot, vmmDir, binaryPath string,
	minFree int64,
	runFSBVM FSBVMCommandRunner,
) error {
	if _, err := os.Stat(filepath.Join(stateRoot, "oci/blobs/sha256")); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	args := append(buildFSBArgs(stateRoot, ociRoot, vmmDir, binaryPath, ociPlainHTTP()), "trim-blob-cache", "--min-free-bytes", strconv.FormatInt(minFree, 10))
	var (
		output []byte
		err    error
	)
	if runFSBVM != nil {
		output, err = runFSBVM(ctx, args, nil)
	} else {
		output, err = newFSBVMCommand(ctx, args).CombinedOutput()
	}
	if err != nil {
		return fmt.Errorf("reclaim checkpoint blobs: %w: %s", err, output)
	}
	return nil
}

func verifyRecoveredPublishStaging(stateRoot, staging string, record *persistedPublishTask) (missingReason string, transientErr error) {
	if record == nil || record.Published == nil {
		return "missing published metadata in persisted publish task", nil
	}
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

func verifyRecoveredProvisionalStaging(staging string, record *persistedPublishTask) (missingReason string, transientErr error) {
	vmstatePath := record.VMStatePath
	if vmstatePath == "" {
		vmstatePath = filepath.Join(staging, vmstateSnapshotName)
	}
	memoryPath := record.MemoryPath
	if memoryPath == "" {
		memoryPath = filepath.Join(staging, memorySnapshotName)
	}
	requiredFiles := []struct {
		label string
		path  string
	}{
		{label: snapshotManifestName, path: filepath.Join(staging, snapshotManifestName)},
		{label: ocitemplate.RootfsUpperName, path: filepath.Join(staging, ocitemplate.RootfsUpperName)},
		{label: ocitemplate.UpperDataName, path: filepath.Join(staging, ocitemplate.UpperDataName)},
		{label: ocitemplate.UpperIndexName, path: filepath.Join(staging, ocitemplate.UpperIndexName)},
		{label: vmstateSnapshotName, path: vmstatePath},
		{label: memorySnapshotName, path: memoryPath},
	}
	for _, entry := range requiredFiles {
		info, err := os.Stat(entry.path)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Sprintf("missing staged provisional file %s", entry.label), nil
		}
		if err != nil {
			return "", err
		}
		if !info.Mode().IsRegular() {
			return fmt.Sprintf("staged provisional file %s is not a regular file", entry.label), nil
		}
	}
	snapParentPath := filepath.Join(staging, ocitemplate.SnapfilesParentName)
	if info, err := os.Stat(snapParentPath); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Sprintf("staged provisional file %s is not a regular file", ocitemplate.SnapfilesParentName), nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return "", nil
}
