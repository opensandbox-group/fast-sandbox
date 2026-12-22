package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
)

const (
	// ArtifactProviderNative identifies host-cached native Firecracker artifacts.
	ArtifactProviderNative = "native"
	// ArtifactProviderOCI identifies OCI/OverlayBD jointly attached artifacts.
	ArtifactProviderOCI = "oci"
)

// Engine metadata keys recorded on directvm.BootParameters.EngineMetadata so
// the Firecracker VMM adapter and CheckSnapshot share verified VMM and backing
// state across same-Pod restarts independently of the Fastlet lifecycle layer.
const (
	EngineMetadataVMMVersion        = "firecracker.vmm.version"
	EngineMetadataVMMBinaryPath     = "firecracker.vmm.binaryPath"
	EngineMetadataVMMJailerPath     = "firecracker.vmm.jailerPath"
	EngineMetadataPCIEnabled        = "firecracker.pciEnabled"
	EngineMetadataDirtyPagesTracked = "firecracker.dirtyPagesTracked"
	EngineMetadataOCIHome           = "firecracker.oci.home"
	EngineMetadataSourceRef         = "firecracker.sourceRef"
	EngineMetadataHelperVersion     = "firecracker.guestControl.helperVersion"
	EngineMetadataMemorySnapshot    = "firecracker.memorySnapshot"
)

// Compile-time checks that Firecracker's ArtifactStore satisfies DirectVM's
// artifact, joint-cutter, snapshot-eligibility, publishing-metadata, and
// staging-cleanup contracts.
var (
	_ directvm.ArtifactStore                   = (*ArtifactStore)(nil)
	_ directvm.JointRootfsCutterResolver       = (*ArtifactStore)(nil)
	_ directvm.SnapshotEligibilityChecker      = (*ArtifactStore)(nil)
	_ directvm.PublishingMetadataRecorder      = (*ArtifactStore)(nil)
	_ directvm.SnapshotStagingCleaner          = (*ArtifactStore)(nil)
	_ runtimecontract.SnapshotPublishRecoverer = (*ArtifactStore)(nil)
	_ runtimecontract.SnapshotPinObserver      = (*ArtifactStore)(nil)
)

// FSBVMCommandRunner executes one fsb-vm subcommand with optional stdin data.
type FSBVMCommandRunner func(ctx context.Context, args []string, stdin []byte) ([]byte, error)

// OCIPublishClient abstracts OCI manifest preparation and registry upload so
// unit tests can exercise RecordPublishing and Publish* without a live registry.
type OCIPublishClient interface {
	PreparePublish(
		ctx context.Context,
		artifactsDir, destination string,
		manifest []byte,
		creds ocitemplate.CredentialFunc,
		blobCacheDir string,
		opts ...ocitemplate.RepositoryOption,
	) (*ocitemplate.PreparedPublish, error)
	PushPrepared(
		ctx context.Context,
		prepared *ocitemplate.PreparedPublish,
		artifactsDir string,
		creds ocitemplate.CredentialFunc,
		opts ...ocitemplate.RepositoryOption,
	) error
}

// OCIPublishVerifier is optionally implemented by OCIPublishClient to verify
// staged blob digests on disk when resuming crash-recovered publishing tasks.
type OCIPublishVerifier interface {
	PreparePublishVerifyDigest(
		ctx context.Context,
		artifactsDir, destination string,
		manifest []byte,
		creds ocitemplate.CredentialFunc,
		blobCacheDir string,
		opts ...ocitemplate.RepositoryOption,
	) (*ocitemplate.PreparedPublish, error)
}

type defaultOCIPublishClient struct{}

func (defaultOCIPublishClient) PreparePublish(
	ctx context.Context,
	artifactsDir, destination string,
	manifest []byte,
	creds ocitemplate.CredentialFunc,
	blobCacheDir string,
	opts ...ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, error) {
	return ocitemplate.PreparePublishVerifiedStaging(ctx, artifactsDir, destination, manifest, creds, blobCacheDir, opts...)
}

func (defaultOCIPublishClient) PreparePublishVerifyDigest(
	ctx context.Context,
	artifactsDir, destination string,
	manifest []byte,
	creds ocitemplate.CredentialFunc,
	blobCacheDir string,
	opts ...ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, error) {
	return ocitemplate.PreparePublish(ctx, artifactsDir, destination, manifest, creds, blobCacheDir, opts...)
}

func (defaultOCIPublishClient) PushPrepared(
	ctx context.Context,
	prepared *ocitemplate.PreparedPublish,
	artifactsDir string,
	creds ocitemplate.CredentialFunc,
	opts ...ocitemplate.RepositoryOption,
) error {
	return ocitemplate.PushPrepared(ctx, prepared, artifactsDir, creds, opts...)
}

// ArtifactStoreConfig injects configuration and testable hooks for ArtifactStore.
type ArtifactStoreConfig struct {
	Config  runtimecatalog.FirecrackerConfig
	OCIRoot string
	PodUID  string
	// StagingRoot optionally mirrors DirectVM's Config.StagingRoot so
	// DeleteSnapshotStaging cleans custom staging roots even after restart.
	StagingRoot   string
	InstanceStore *FileInstanceStore

	// RequireCommittedNativeManifest enforces manifest.json presence in the
	// local native cache (true in runtime-agent mode; false for hand-seeded
	// local caches).
	RequireCommittedNativeManifest bool

	// EnableAgentDeviceLeases opts into node-agent LeaseDevices tracking on the
	// native path. Keep false until a Pod-fenced NodeJanitor backend reclaims
	// native agent leases after Fastlet Pod loss.
	EnableAgentDeviceLeases bool

	RegistryProvider registryconfig.Provider
	AgentClient      AgentClient
	AgentClientFunc  func() (AgentClient, error)

	RunFSBVM     FSBVMCommandRunner
	OCIPublisher OCIPublishClient

	HostCPUIdentity         func() artifacts.CPUIdentity
	HostKernelRelease       func() string
	SelectVMM               func(ctx context.Context, version string) (*firecrackervmm.Selection, error)
	FixedFirecrackerVersion func() string
	ResolveRootfsKernel     func(manifest artifacts.VMManifest) (string, error)
	CutOCIUpper             func(ctx context.Context, ociRoot, sandboxID, stagingDir string, policy upperCopyPolicy) error

	ReflinkQualified bool
	UpperCopyPolicy  *upperCopyPolicy

	OnTouchImage    func(image string)
	OnImageNotReady func(ctx context.Context, reference string, restore *fastletapi.RestoreSpec)
	OnSpillFreed    func()

	MaxPublishingTasks                   int
	MaxConcurrentOCIUploads              int
	MaxConcurrentPacks                   int
	MaxConcurrentDeletes                 int
	MaxPublishingPinBytes                int64
	OCICheckpointUploadDelay             time.Duration
	OCIDelayedUploadSoftWatermarkPercent int
	OCIPushRetryInitial                  time.Duration
	OCIPushRetryMax                      time.Duration
	OCIPublishMaxDuration                time.Duration
	PostPublishPinTTL                    time.Duration
	NativePublishRetryInitial            time.Duration
	NativePublishRetryMax                time.Duration
	NativePublishMaxDuration             time.Duration
}

// ArtifactStore unifies Firecracker's native host-cached artifacts and
// OCI/OverlayBD joint attachments behind directvm.ArtifactStore and its
// optional snapshot/recovery extensions.
type ArtifactStore struct {
	cfg     ArtifactStoreConfig
	ociRoot string

	native *nativeArtifactProvider
	oci    *ociArtifactProvider

	fcMu           sync.RWMutex
	fcVersion      string
	hostKernelOnce sync.Once
	hostKernel     string
}

// NewArtifactStore constructs an ArtifactStore from explicit configuration and hooks.
func NewArtifactStore(cfg ArtifactStoreConfig) *ArtifactStore {
	ociRoot := cfg.OCIRoot
	if ociRoot == "" {
		ociRoot = ociRootForPod(cfg.Config.StateRoot, cfg.PodUID)
	}
	store := &ArtifactStore{
		cfg:     cfg,
		ociRoot: ociRoot,
	}
	store.native = newNativeArtifactProvider(store)
	store.oci = newOCIArtifactProvider(store)
	return store
}

// ResolveBoot validates and resolves a boot source without side effects.
func (s *ArtifactStore) ResolveBoot(ctx context.Context, config fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return directvm.ArtifactRef{}, err
		}
	}
	ref, err := resolveBootReference(config.Desired)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	if isOCICheckpointOrTemplateRef(ref) {
		return s.oci.resolve(ctx, ref, config)
	}
	return s.native.resolve(ctx, ref, config)
}

// PrepareBoot materializes verified local boot inputs (and any jointly attached
// OverlayBD root disk) after DirectVM has committed Preparing ownership.
func (s *ArtifactStore) PrepareBoot(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	config fastletapi.RuntimeSandboxConfig,
) (directvm.PreparedBoot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return directvm.PreparedBoot{}, err
	}
	if err := validateSandboxID(attempt.Identity.SandboxUID); err != nil {
		return directvm.PreparedBoot{}, err
	}
	ref, provider, err := resolveSourceProvider(source, config.Desired)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}
	if config.Desired.RootfsBootDigest != "" && config.Desired.Restore != nil {
		return directvm.PreparedBoot{}, fmt.Errorf("%w: RootfsOnly cannot resume a checkpoint", ErrInvalidConfig)
	}
	switch provider {
	case ArtifactProviderOCI:
		return s.oci.prepare(ctx, attempt, source, ref, config)
	case ArtifactProviderNative:
		return s.native.prepare(ctx, attempt, source, ref, config)
	default:
		return directvm.PreparedBoot{}, fmt.Errorf("%w: unsupported artifact provider %q", ErrInvalidConfig, provider)
	}
}

// RecoverBoot reconciles durable attachments and restores cache protection.
// It accepts prepared == nil so a crash after PrepareBoot attached joint
// OverlayBD devices (before PreparedBoot was persisted) still recovers device
// ownership from durable fsb-vm state.
func (s *ArtifactStore) RecoverBoot(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	prepared *directvm.PreparedBoot,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateSandboxID(attempt.Identity.SandboxUID); err != nil {
		return err
	}
	provider, err := providerForRecovery(source, prepared)
	if err != nil {
		return err
	}
	switch provider {
	case ArtifactProviderOCI:
		return s.oci.recover(ctx, attempt, source, prepared)
	case ArtifactProviderNative:
		return s.native.recover(ctx, attempt, source, prepared)
	default:
		return fmt.Errorf("%w: unsupported artifact provider %q", ErrInvalidConfig, provider)
	}
}

// ReleaseBoot idempotently releases attempt-scoped boot resources across both
// providers without failing on already-released attempts.
func (s *ArtifactStore) ReleaseBoot(ctx context.Context, attempt directvm.VMRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateSandboxID(attempt.Identity.SandboxUID); err != nil {
		return err
	}
	return errors.Join(
		s.oci.release(ctx, attempt),
		s.native.release(ctx, attempt),
	)
}

// RootfsCutterForBoot reconstructs the joint OverlayBD RootfsCutter from durable
// attachment state after JSON deserialization or same-Pod Fastlet restart.
// Non-joint (native) attachments return (nil, nil).
func (s *ArtifactStore) RootfsCutterForBoot(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	disk directvm.DiskAttachment,
) (directvm.RootfsCutter, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if err := validateSandboxID(attempt.Identity.SandboxUID); err != nil {
		return nil, err
	}
	if !isOCIJointDisk(source, disk) {
		return nil, nil //nolint:nilnil // Non-joint attachments use InstanceStorage's RootfsCutter.
	}
	return s.oci.cutterForBoot(ctx, attempt, source, disk)
}

// RecordPublishing persists FSEP-0007 publishing task metadata and local
// cache pins before DirectVM signals OnPublishing. The OCI provider packs and
// pins the OCI layout; the native provider derives the artifact identity via
// the runtime-agent prepare protocol and hardlinks the staged set into the
// image cache. Both degrade to LocalConsumable=false when local pinning
// cannot be established.
func (s *ArtifactStore) RecordPublishing(ctx context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return directvm.BootArtifact{}, err
	}
	provider, err := resolveBootArtifactProvider(artifact)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	if provider == ArtifactProviderOCI {
		return s.oci.recordPublishing(ctx, artifact)
	}
	return s.native.recordPublishing(ctx, artifact)
}

// PublishTemplate publishes a reusable template artifact under templateName.
func (s *ArtifactStore) PublishTemplate(
	ctx context.Context,
	templateName string,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return directvm.ArtifactRef{}, err
	}
	provider, err := resolveBootArtifactProvider(artifact)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	switch provider {
	case ArtifactProviderOCI:
		return s.oci.publishTemplate(ctx, templateName, artifact)
	case ArtifactProviderNative:
		return s.native.publishTemplate(ctx, templateName, artifact)
	default:
		return directvm.ArtifactRef{}, fmt.Errorf("%w: unsupported artifact provider %q", ErrInvalidConfig, provider)
	}
}

// PublishCheckpoint publishes an instance-private checkpoint owned by owner
// without writing any template name index.
func (s *ArtifactStore) PublishCheckpoint(
	ctx context.Context,
	owner artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(owner.SandboxUID) == "" || strings.TrimSpace(owner.Namespace) == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: checkpoint owner sandboxUID and namespace are required", ErrInvalidConfig)
	}
	if artifact.TemplateName != "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: checkpoint snapshots publish no template index; templateName must be empty", ErrInvalidConfig)
	}
	provider, err := resolveBootArtifactProvider(artifact)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	switch provider {
	case ArtifactProviderOCI:
		// Let ociArtifactProvider handle pre-canceled contexts so pending
		// provisional tasks wake waiters, clean spill/staging (or preserve on
		// shutdown), and release pin budgets cleanly.
		return s.oci.publishCheckpoint(ctx, owner, artifact)
	case ArtifactProviderNative:
		if err := ctx.Err(); err != nil {
			return directvm.ArtifactRef{}, err
		}
		return s.native.publishCheckpoint(ctx, owner, artifact)
	default:
		return directvm.ArtifactRef{}, fmt.Errorf("%w: unsupported artifact provider %q", ErrInvalidConfig, provider)
	}
}

// CheckSnapshot validates a snapshot request against the instance's artifact
// backing (OCI vs Native), VMM release eligibility, and node topology without
// pausing the VM or mutating any state.
func (s *ArtifactStore) CheckSnapshot(_ context.Context, record directvm.InstanceRecord, input *runtimecontract.SnapshotInput) error {
	mode, kind, err := validateSnapshotInput(input, false)
	if err != nil {
		return err
	}
	sourceRef, provider, err := resolveRecordSnapshotBacking(record)
	if err != nil {
		return err
	}
	vmmSelection := vmmSelectionFromPrepared(record.Prepared)

	if provider == ArtifactProviderOCI {
		if err := validateOCISupport(sourceRef); err != nil {
			return err
		}
		if _, err := checkpointDestinationForSource(sourceRef, "admission"); err != nil {
			return err
		}
		if mode == fastletapi.SnapshotModeRootfsOnly {
			return checkRootfsVMMSelectionEligibility(vmmSelection, s.cfg.Config.VMMDir)
		}
		return nil
	}

	if mode == fastletapi.SnapshotModeRootfsOnly {
		if !supportsNativeRootfsOnlyTopology(s.cfg.Config.VMMDir, s.cfg.Config.StateRoot) {
			return fmt.Errorf("%w: native RootfsOnly capture is not qualified on this node", runtimecontract.ErrSnapshotUnsupported)
		}
		if err := checkRootfsVMMSelectionEligibility(vmmSelection, s.cfg.Config.VMMDir); err != nil {
			return err
		}
	}
	if kind == fastletapi.SnapshotKindTemplate && input.TemplateName == "" {
		return fmt.Errorf("%w: templateName is required for a native template snapshot", ErrInvalidConfig)
	}
	return nil
}

// DeleteSnapshotStaging releases retained local publishing pins and removes
// node-local staging directories for snapshotID (including any custom staging
// directory recorded during RecordPublishing/Publish) without unpublishing objects.
func (s *ArtifactStore) DeleteSnapshotStaging(ctx context.Context, snapshotID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateSandboxID(snapshotID); err != nil {
		return fmt.Errorf("%w: invalid snapshot id %q", ErrInvalidConfig, snapshotID)
	}
	if cleanupSnapshotSpillForID(snapshotID) && s.cfg.OnSpillFreed != nil {
		s.cfg.OnSpillFreed()
	}
	candidates := s.oci.releaseRetainedPin(snapshotID)
	if staging := s.native.dropRecoveredPublishingTask(snapshotID); staging != "" {
		candidates = append(candidates, staging)
	}
	if s.cfg.StagingRoot != "" {
		candidates = append(candidates, filepath.Join(s.cfg.StagingRoot, snapshotID))
	}
	if s.cfg.Config.StateRoot != "" {
		candidates = append(candidates, filepath.Join(s.cfg.Config.StateRoot, snapshotStagingDir, snapshotID))
		if s.cfg.PodUID != "" {
			candidates = append(candidates, snapshotStagingPath(s.cfg.Config.StateRoot, s.cfg.PodUID, snapshotID, true))
		}
	}

	seen := make(map[string]struct{}, len(candidates))
	var errs []error
	for _, dir := range candidates {
		if dir == "" {
			continue
		}
		cleaned := filepath.Clean(dir)
		if _, dup := seen[cleaned]; dup {
			continue
		}
		seen[cleaned] = struct{}{}
		if err := s.oci.cleanupSnapshotStaging(ctx, cleaned); err != nil {
			errs = append(errs, fmt.Errorf("remove snapshot staging %s: %w", cleaned, err))
		}
	}
	return errors.Join(errs...)
}

// HasRetainedPublishingPin reports whether post-publish local cache pins for
// snapshotID are still held on disk.
func (s *ArtifactStore) HasRetainedPublishingPin(snapshotID string) bool {
	return s.oci.hasRetainedPin(snapshotID)
}

// SetPublishingDraining updates the Fastlet drain state for delayed OCI
// checkpoint uploads. Entering draining immediately flushes any checkpoints
// waiting in the upload grace window and bypasses the window for new pauses.
func (s *ArtifactStore) SetPublishingDraining(draining bool) {
	s.oci.setDraining(draining)
}

// RecoverPublishingTasks scans this Pod's snapshot staging directory and
// reconstructs locally pinned Publishing tasks and published checkpoint
// recovery handles from durable .publish-task.json records so same-Pod restarts
// preserve cache pins, resume background uploads, and keep checkpoint handoffs
// observable or cancelable.
func (s *ArtifactStore) RecoverPublishingTasks(ctx context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
	return s.oci.recoverPublishingTasks(ctx)
}

// HasCheckpointRecoveryHandle reports whether a durable, generation-fenced
// .publish-task.json recovery handle exists for checkpointID on this Pod.
func (s *ArtifactStore) HasCheckpointRecoveryHandle(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	checkpointID string,
) (bool, error) {
	return s.oci.hasCheckpointRecoveryHandle(ctx, identity, checkpointID)
}

// ResumePublishingTask finishes pushing a Publishing task reconstructed by
// RecoverPublishingTasks after an unexpected same-Pod Fastlet restart.
func (s *ArtifactStore) ResumePublishingTask(ctx context.Context, snapshotID string) (*runtimecontract.SnapshotResult, error) {
	if s.native.hasRecoveredPublishingTask(snapshotID) {
		return s.native.resumePublishingTask(ctx, snapshotID)
	}
	return s.oci.resumePublishingTask(ctx, snapshotID)
}

// CheckProvisionalCheckpoint reports whether a provisional OCI checkpoint is
// still packing in the background (ImageDelivering), packed and ready for
// local attach (ImageDelivered), or unavailable (ErrLocalArtifactUnavailable).
func (s *ArtifactStore) CheckProvisionalCheckpoint(manifestRef, artifactDigest string) (runtimecontract.ImageDeliveryStatus, error) {
	return s.oci.checkProvisionalCheckpoint(manifestRef, artifactDigest)
}

func (s *ArtifactStore) agentClient() (AgentClient, error) {
	if s.cfg.AgentClientFunc != nil {
		return s.cfg.AgentClientFunc()
	}
	return s.cfg.AgentClient, nil
}

func (s *ArtifactStore) hostCPUIdentity() artifacts.CPUIdentity {
	if s.cfg.HostCPUIdentity != nil {
		return s.cfg.HostCPUIdentity()
	}
	return artifacts.HostCPUIdentity()
}

func (s *ArtifactStore) hostKernelRelease() string {
	if s.cfg.HostKernelRelease != nil {
		return s.cfg.HostKernelRelease()
	}
	s.hostKernelOnce.Do(func() {
		s.hostKernel = artifacts.HostKernelRelease()
	})
	return s.hostKernel
}

// bootCompatibility records the running host's CPU, kernel, and Firecracker
// provenance for RootfsOnly cold boots so subsequent Full or Checkpoint
// snapshots reflect the actual runtime host rather than the template builder.
func (s *ArtifactStore) bootCompatibility(selected *firecrackervmm.Selection) artifacts.SnapshotCompatibility {
	cpu := s.hostCPUIdentity()
	return artifacts.SnapshotCompatibility{
		CPUArch:            artifacts.HostCPUArch(),
		Vendor:             cpu.Vendor,
		CPUFamily:          cpu.Family,
		CPUModel:           cpu.Model,
		CPUStepping:        cpu.Stepping,
		CPUModelName:       cpu.ModelName,
		CPUTemplate:        artifacts.CPUTemplateNone,
		FirecrackerVersion: s.selectionVersion(selected),
		HostKernel:         s.hostKernelRelease(),
	}
}

func (s *ArtifactStore) selectVMM(ctx context.Context, version string) (*firecrackervmm.Selection, error) {
	if s.cfg.SelectVMM != nil {
		return s.cfg.SelectVMM(ctx, version)
	}
	return resolveVMMSelection(ctx, s.cfg.Config.VMMDir, s.cfg.Config.JailerPath != "", version)
}

func (s *ArtifactStore) fixedFirecrackerVersion() string {
	if s.cfg.FixedFirecrackerVersion != nil {
		return s.cfg.FixedFirecrackerVersion()
	}
	s.fcMu.RLock()
	cached := s.fcVersion
	s.fcMu.RUnlock()
	if artifacts.KnownFirecrackerVersion(cached) {
		return cached
	}
	resolved := artifacts.FirecrackerVersion(s.cfg.Config.BinaryPath)
	if artifacts.KnownFirecrackerVersion(resolved) {
		s.fcMu.Lock()
		s.fcVersion = resolved
		s.fcMu.Unlock()
	}
	return resolved
}

func (s *ArtifactStore) selectionVersion(selected *firecrackervmm.Selection) string {
	if selected != nil {
		return selected.Version
	}
	return s.fixedFirecrackerVersion()
}

func (s *ArtifactStore) resolveRootfsKernel(manifest artifacts.VMManifest) (string, string, error) {
	var kernelPath string
	var err error
	if s.cfg.ResolveRootfsKernel != nil {
		kernelPath, err = s.cfg.ResolveRootfsKernel(manifest)
	} else {
		kernelPath, err = resolveRootfsKernelPath(s.cfg.Config, manifest)
	}
	if err != nil {
		return "", "", err
	}
	sha := manifest.Kernel.SHA256
	if info, statErr := os.Stat(kernelPath); statErr == nil && info.Mode().IsRegular() {
		sum, hashErr := captureFileHash(kernelPath)
		if hashErr != nil {
			return "", "", fmt.Errorf("hash resolved boot kernel %q: %w", kernelPath, hashErr)
		}
		sha = sum
	}
	return kernelPath, sha, nil
}

func (s *ArtifactStore) touchImage(image string) {
	if s.cfg.OnTouchImage != nil && image != "" {
		s.cfg.OnTouchImage(image)
	}
}

func resolveBootReference(spec fastletapi.SandboxDesiredSpec) (string, error) {
	if spec.RootfsBootDigest != "" && spec.Restore != nil {
		return "", fmt.Errorf("%w: RootfsOnly cannot resume a checkpoint", ErrInvalidConfig)
	}
	ref, err := restoreReference(spec)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(ref) == "" {
		return "", fmt.Errorf("%w: image reference is required", ErrInvalidConfig)
	}
	return ref, nil
}

func resolveSourceProvider(source directvm.ArtifactRef, desired fastletapi.SandboxDesiredSpec) (string, string, error) {
	ref := source.Ref
	if ref == "" {
		resolved, err := resolveBootReference(desired)
		if err != nil {
			return "", "", err
		}
		ref = resolved
	}
	provider := source.Provider
	if provider == "" {
		if isOCICheckpointOrTemplateRef(ref) {
			provider = ArtifactProviderOCI
		} else {
			provider = ArtifactProviderNative
		}
	}
	switch provider {
	case ArtifactProviderOCI, ArtifactProviderNative:
		return ref, provider, nil
	default:
		return "", "", fmt.Errorf("%w: unsupported artifact provider %q", ErrInvalidConfig, provider)
	}
}

func providerForRecovery(source directvm.ArtifactRef, prepared *directvm.PreparedBoot) (string, error) {
	if source.Provider != "" {
		return source.Provider, nil
	}
	if isOCICheckpointOrTemplateRef(source.Ref) {
		return ArtifactProviderOCI, nil
	}
	if prepared != nil {
		if prepared.Source.Provider != "" {
			return prepared.Source.Provider, nil
		}
		if isOCICheckpointOrTemplateRef(prepared.Source.Ref) {
			return ArtifactProviderOCI, nil
		}
		if prepared.AttachedRootDisk != nil && prepared.AttachedRootDisk.Ref.Provider == ArtifactProviderOCI {
			return ArtifactProviderOCI, nil
		}
	}
	if source.Ref != "" {
		return ArtifactProviderNative, nil
	}
	return "", fmt.Errorf("%w: cannot determine artifact provider for recovery", ErrInvalidConfig)
}

func isOCIJointDisk(source directvm.ArtifactRef, disk directvm.DiskAttachment) bool {
	return source.Provider == ArtifactProviderOCI ||
		disk.Ref.Provider == ArtifactProviderOCI ||
		isOCICheckpointOrTemplateRef(source.Ref)
}

func resolveRecordSnapshotBacking(record directvm.InstanceRecord) (string, string, error) {
	ref := record.Source.Ref
	if (ref == "" || isProvisionalOCICheckpointRef(ref)) && record.Prepared != nil && strings.HasPrefix(record.Prepared.Source.Ref, ocitemplate.Prefix) {
		ref = record.Prepared.Source.Ref
	}
	if ref == "" {
		resolved, err := restoreReference(record.Config.Desired)
		if err != nil {
			return "", "", err
		}
		ref = resolved
	}
	provider := record.Source.Provider
	if provider == "" {
		if isOCICheckpointOrTemplateRef(ref) {
			provider = ArtifactProviderOCI
		} else {
			provider = ArtifactProviderNative
		}
	}
	return ref, provider, nil
}

func resolveBootArtifactProvider(artifact directvm.BootArtifact) (string, error) {
	if artifact.Rootfs.Provider != "" {
		switch artifact.Rootfs.Provider {
		case ArtifactProviderOCI, ArtifactProviderNative:
			return artifact.Rootfs.Provider, nil
		default:
			return "", fmt.Errorf("%w: unsupported artifact provider %q", ErrInvalidConfig, artifact.Rootfs.Provider)
		}
	}
	if isOCICheckpointOrTemplateRef(artifact.Rootfs.Ref) || isOCICheckpointOrTemplateRef(artifact.ManifestRef) {
		return ArtifactProviderOCI, nil
	}
	if artifact.StagingDir != "" {
		if _, err := os.Stat(filepath.Join(artifact.StagingDir, ocitemplate.RootfsUpperName)); err == nil {
			return ArtifactProviderOCI, nil
		}
		if _, err := os.Stat(filepath.Join(artifact.StagingDir, publishedRootfsName)); err == nil {
			return ArtifactProviderNative, nil
		}
		if raw, err := os.ReadFile(filepath.Join(artifact.StagingDir, snapshotManifestName)); err == nil {
			if doc, decErr := artifacts.DecodeVMManifest(raw); decErr == nil && len(doc.Files) > 0 {
				return ArtifactProviderNative, nil
			}
		}
	}
	return ArtifactProviderNative, nil
}

func vmmSelectionFromPrepared(prepared *directvm.PreparedBoot) *firecrackervmm.Selection {
	if prepared == nil || len(prepared.Boot.EngineMetadata) == 0 {
		return nil
	}
	meta := prepared.Boot.EngineMetadata
	version := meta[EngineMetadataVMMVersion]
	binaryPath := meta[EngineMetadataVMMBinaryPath]
	if version == "" && binaryPath == "" {
		return nil
	}
	return &firecrackervmm.Selection{
		Version:    version,
		BinaryPath: binaryPath,
		JailerPath: meta[EngineMetadataVMMJailerPath],
	}
}

func admittedResourceLimits(limits fastletapi.SandboxRuntimeLimits) *fastletapi.SandboxResourceVector {
	if limits.CPU == "" && limits.Memory == "" {
		return nil
	}
	return &fastletapi.SandboxResourceVector{
		CPU:    limits.CPU,
		Memory: limits.Memory,
	}
}

func buildBootParameters(
	kind directvm.BootKind,
	manifest artifacts.VMManifest,
	hasManifest bool,
	admittedLimits fastletapi.SandboxRuntimeLimits,
	rootfsDrivePath string,
	kernelPath, kernelSHA256 string,
	selectedVMM *firecrackervmm.Selection,
	fixedVersion string,
	sourceRef, ociHome string,
	dirtyPagesTracked bool,
	bootCompat *artifacts.SnapshotCompatibility,
) directvm.BootParameters {
	boot := directvm.BootParameters{
		Kind:            kind,
		VCPUCount:       manifest.Machine.VCPUCount,
		MemoryMiB:       manifest.Machine.MemoryMiB,
		RootfsSizeMiB:   manifest.Machine.RootfsSizeMiB,
		RootfsDriveID:   manifest.Machine.RootfsDriveID,
		RootfsDrivePath: rootfsDrivePath,
		KernelPath:      kernelPath,
		KernelSHA256:    kernelSHA256,
		KernelCmdline:   manifest.Kernel.Cmdline,
		KernelVersion:   manifest.Kernel.Version,
		GuestNetwork:    convertGuestNetwork(manifest.GuestNetwork),
		ResourceLimits:  admittedResourceLimits(admittedLimits),
		EngineMetadata:  make(map[string]string),
	}
	if manifest.Machine.PCIEnabled {
		boot.EngineMetadata[EngineMetadataPCIEnabled] = engineMetaBoolTrue
	}
	if hasManifest && manifest.Machine.RootfsDrivePath != "" && rootfsDrivePath == "" {
		boot.RootfsDrivePath = manifest.Machine.RootfsDrivePath
	}
	if sourceRef != "" {
		boot.EngineMetadata[EngineMetadataSourceRef] = sourceRef
	}
	if ociHome != "" {
		boot.EngineMetadata[EngineMetadataOCIHome] = ociHome
	}
	if selectedVMM != nil {
		boot.EngineMetadata[EngineMetadataVMMVersion] = selectedVMM.Version
		boot.EngineMetadata[EngineMetadataVMMBinaryPath] = selectedVMM.BinaryPath
		if selectedVMM.JailerPath != "" {
			boot.EngineMetadata[EngineMetadataVMMJailerPath] = selectedVMM.JailerPath
		}
	} else if fixedVersion != "" {
		boot.EngineMetadata[EngineMetadataVMMVersion] = fixedVersion
	}
	if dirtyPagesTracked {
		boot.EngineMetadata[EngineMetadataDirtyPagesTracked] = strconv.FormatBool(true)
	}
	if manifest.GuestControl != nil && manifest.GuestControl.HelperVersion != "" {
		boot.EngineMetadata[EngineMetadataHelperVersion] = manifest.GuestControl.HelperVersion
	}
	if manifest.MemorySnapshot != nil && manifest.MemorySnapshot.Type != "" {
		boot.EngineMetadata[EngineMetadataMemorySnapshot] = manifest.MemorySnapshot.Type
	}
	if bootCompat != nil {
		if raw, err := json.Marshal(bootCompat); err == nil {
			boot.EngineMetadata[engineMetaBootCompatibility] = string(raw)
		}
	}
	return boot
}

func convertGuestNetwork(net *artifacts.VMGuestNetwork) *directvm.GuestNetworkSpec {
	if net == nil {
		return nil
	}
	return &directvm.GuestNetworkSpec{
		Iface:   net.Iface,
		MAC:     net.MAC,
		IP:      net.IP,
		Gateway: net.Gateway,
		Netmask: net.Netmask,
		MTU:     net.MTU,
	}
}

func discoverPlatformStateFiles(dir string) (map[runtimecontract.StateKind]string, error) {
	var found map[runtimecontract.StateKind]string
	if dir == "" {
		return found, nil
	}
	entries := []struct {
		kind runtimecontract.StateKind
		name string
	}{
		{kind: runtimecontract.StateKindVault, name: vaultBundleName},
		{kind: runtimecontract.StateKindPolicy, name: policyBundleName},
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.name)
		info, err := os.Stat(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat platform state file %q: %w", path, err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: platform state file %q is not a regular file", ErrInvalidConfig, path)
		}
		if found == nil {
			found = make(map[runtimecontract.StateKind]string, 2)
		}
		found[entry.kind] = path
	}
	found = appendManifestListedStateFiles(dir, found)
	return found, nil
}

// appendManifestListedStateFiles surfaces manifest-authorized but missing
// state files so import verification reports degradation loudly instead of
// silently skipping partial cache loss.
func appendManifestListedStateFiles(dir string, found map[runtimecontract.StateKind]string) map[runtimecontract.StateKind]string {
	raw, err := os.ReadFile(filepath.Join(dir, snapshotManifestName))
	if err != nil {
		return found
	}
	doc, err := artifacts.DecodeVMManifest(raw)
	if err != nil || doc.Platform == nil {
		return found
	}
	for _, entry := range []struct {
		kind runtimecontract.StateKind
		name string
	}{
		{kind: runtimecontract.StateKindVault, name: vaultBundleName},
		{kind: runtimecontract.StateKindPolicy, name: policyBundleName},
	} {
		if _, listed := doc.Platform.StateFiles[entry.name]; !listed {
			continue
		}
		if _, present := found[entry.kind]; present {
			continue
		}
		if found == nil {
			found = make(map[runtimecontract.StateKind]string, 2)
		}
		found[entry.kind] = filepath.Join(dir, entry.name)
	}
	return found
}

func normalizeSHA256Hex(sum string) string {
	return strings.TrimPrefix(strings.TrimSpace(sum), "sha256:")
}

// ensureCheckpointOwnerInManifest validates or stamps platform.checkpoint on
// the staged manifest.json so checkpoints always carry durable instance
// ownership and never collide with another sandbox.
func ensureCheckpointOwnerInManifest(stagingDir string, owner artifacts.CheckpointOwner) ([]byte, artifacts.VMManifest, bool, error) {
	manifestPath := filepath.Join(stagingDir, snapshotManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("read staged checkpoint manifest: %w", err)
	}
	doc, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if doc.IsRootfsOnly() {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: RootfsOnly snapshots support templates only", ErrInvalidConfig)
	}
	if doc.Platform != nil && doc.Platform.Checkpoint != nil {
		if *doc.Platform.Checkpoint != owner {
			return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: staged checkpoint owner %+v disagrees with %+v",
				ErrInvalidConfig, *doc.Platform.Checkpoint, owner)
		}
		return raw, doc, false, nil
	}

	envelope, platform, err := decodeManifestPlatformEnvelope(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	ownerRaw, err := json.Marshal(owner)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	platform["checkpoint"] = ownerRaw
	updated, decoded, err := writeManifestPlatformEnvelope(stagingDir, envelope, platform)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	return updated, decoded, true, nil
}

func ensureTemplateManifestNoCheckpointOwner(stagingDir string) ([]byte, artifacts.VMManifest, error) {
	manifestPath := filepath.Join(stagingDir, snapshotManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, artifacts.VMManifest{}, fmt.Errorf("read staged template manifest: %w", err)
	}
	doc, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if doc.Platform != nil && doc.Platform.Checkpoint != nil {
		return nil, artifacts.VMManifest{}, fmt.Errorf("%w: template manifest must not carry checkpoint ownership", ErrInvalidConfig)
	}
	if doc.Platform != nil && len(doc.Platform.PausedVolumes) > 0 {
		return nil, artifacts.VMManifest{}, fmt.Errorf("%w: template manifest must not carry pausedVolumes", ErrInvalidConfig)
	}
	return raw, doc, nil
}

func pausedVolumeHandlesFromManifest(manifest artifacts.VMManifest) []volumecontract.PausedVolumeHandle {
	if manifest.Platform == nil || len(manifest.Platform.PausedVolumes) == 0 {
		return nil
	}
	out := make([]volumecontract.PausedVolumeHandle, len(manifest.Platform.PausedVolumes))
	for i, h := range manifest.Platform.PausedVolumes {
		out[i] = volumecontract.PausedVolumeHandle{
			ClaimName:   h.ClaimName,
			FSUUID:      h.FSUUID,
			ReadOnly:    h.ReadOnly,
			CacheType:   h.CacheType,
			VolumeEpoch: h.VolumeEpoch,
		}
	}
	return out
}

func manifestPausedVolumeHandles(handles []volumecontract.PausedVolumeHandle) []artifacts.PausedVolumeHandle {
	if len(handles) == 0 {
		return nil
	}
	out := make([]artifacts.PausedVolumeHandle, len(handles))
	for i, h := range handles {
		out[i] = artifacts.PausedVolumeHandle{
			ClaimName:   h.ClaimName,
			FSUUID:      h.FSUUID,
			ReadOnly:    h.ReadOnly,
			CacheType:   h.CacheType,
			VolumeEpoch: h.VolumeEpoch,
		}
	}
	return out
}

// ensurePausedVolumesInManifest validates or stamps platform.pausedVolumes on
// the staged checkpoint manifest.json. When handles is empty, any already
// stamped pausedVolumes are preserved so restart-recovered publish tasks retain
// the handles recorded before the restart.
func ensurePausedVolumesInManifest(stagingDir string, handles []volumecontract.PausedVolumeHandle) ([]byte, artifacts.VMManifest, bool, error) {
	manifestPath := filepath.Join(stagingDir, snapshotManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("read staged checkpoint manifest: %w", err)
	}
	doc, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	want := manifestPausedVolumeHandles(handles)
	var existing []artifacts.PausedVolumeHandle
	if doc.Platform != nil {
		existing = doc.Platform.PausedVolumes
	}
	if len(want) == 0 {
		return raw, doc, false, nil
	}
	if slices.Equal(existing, want) {
		return raw, doc, false, nil
	}
	if len(existing) > 0 {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: staged checkpoint pausedVolumes %+v disagree with %+v",
			ErrInvalidConfig, existing, want)
	}
	envelope, platform, err := decodeManifestPlatformEnvelope(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	volsRaw, err := json.Marshal(want)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	platform["pausedVolumes"] = volsRaw
	updated, decoded, err := writeManifestPlatformEnvelope(stagingDir, envelope, platform)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	return updated, decoded, true, nil
}

// syncCarriedStateFilesInManifest reconciles platform.stateFiles in the staged
// manifest.json against the actual vault.json/policy.json files present in
// stagingDir (which DirectVM exports after VMMState.Capture returns). When
// descriptors change, manifest.json (and SHA256SUMS for native manifests) is
// rewritten atomically and modified reports true so OCI callers can invalidate
// stale packed snapfiles.
func syncCarriedStateFilesInManifest(stagingDir string) ([]byte, artifacts.VMManifest, bool, error) {
	manifestPath := filepath.Join(stagingDir, snapshotManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("read staged manifest: %w", err)
	}
	doc, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	actual := make(map[string]artifacts.ManifestFile, 2)
	hashCache := make(map[string]string, len(doc.Files)+2)
	for _, name := range []string{vaultBundleName, policyBundleName} {
		path := filepath.Join(stagingDir, name)
		info, statErr := os.Stat(path)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return nil, artifacts.VMManifest{}, false, fmt.Errorf("stat staged state file %q: %w", path, statErr)
		}
		if !info.Mode().IsRegular() {
			return nil, artifacts.VMManifest{}, false, fmt.Errorf("%w: staged state file %q is not a regular file", ErrInvalidConfig, path)
		}
		sum, hashErr := captureFileHash(path)
		if hashErr != nil {
			return nil, artifacts.VMManifest{}, false, fmt.Errorf("hash staged state file %q: %w", path, hashErr)
		}
		actual[name] = artifacts.ManifestFile{SHA256: sum, SizeBytes: info.Size()}
		hashCache[path] = sum
	}

	var existing map[string]artifacts.ManifestFile
	if doc.Platform != nil {
		existing = doc.Platform.StateFiles
	}
	if maps.Equal(actual, existing) {
		return raw, doc, false, nil
	}

	updated, decoded, err := rewriteManifestStateFiles(stagingDir, raw, actual)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	if len(decoded.Files) > 0 {
		if err := refreshStagedSHA256SUMS(stagingDir, decoded.Files, actual, hashCache); err != nil {
			return nil, artifacts.VMManifest{}, false, err
		}
	}
	return updated, decoded, true, nil
}

func decodeManifestPlatformEnvelope(raw []byte) (map[string]json.RawMessage, map[string]json.RawMessage, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, nil, fmt.Errorf("%w: decode manifest envelope: %w", ErrInvalidConfig, err)
	}
	platform := map[string]json.RawMessage{}
	if existing := envelope["platform"]; len(existing) > 0 && string(existing) != "null" {
		if err := json.Unmarshal(existing, &platform); err != nil {
			return nil, nil, fmt.Errorf("%w: decode manifest platform: %w", ErrInvalidConfig, err)
		}
	}
	return envelope, platform, nil
}

func writeManifestPlatformEnvelope(stagingDir string, envelope, platform map[string]json.RawMessage) ([]byte, artifacts.VMManifest, error) {
	platformRaw, err := json.Marshal(platform)
	if err != nil {
		return nil, artifacts.VMManifest{}, err
	}
	envelope["platform"] = platformRaw
	updated, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return nil, artifacts.VMManifest{}, err
	}
	if err := writeFileAtomicInDir(stagingDir, snapshotManifestName, updated, 0o600); err != nil {
		return nil, artifacts.VMManifest{}, err
	}
	decoded, err := artifacts.DecodeVMManifest(updated)
	if err != nil {
		return nil, artifacts.VMManifest{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	return updated, decoded, nil
}

func rewriteManifestStateFiles(stagingDir string, raw []byte, stateFiles map[string]artifacts.ManifestFile) ([]byte, artifacts.VMManifest, error) {
	envelope, platform, err := decodeManifestPlatformEnvelope(raw)
	if err != nil {
		return nil, artifacts.VMManifest{}, err
	}
	if len(stateFiles) == 0 {
		delete(platform, "stateFiles")
	} else {
		sfRaw, err := json.Marshal(stateFiles)
		if err != nil {
			return nil, artifacts.VMManifest{}, err
		}
		platform["stateFiles"] = sfRaw
	}
	return writeManifestPlatformEnvelope(stagingDir, envelope, platform)
}

func refreshStagedSHA256SUMS(
	stagingDir string,
	files, stateFiles map[string]artifacts.ManifestFile,
	hashCache map[string]string,
) error {
	names := make([]string, 0, len(files)+len(stateFiles))
	for name, entry := range files {
		names = append(names, name)
		if entry.SHA256 != "" {
			hashCache[filepath.Join(stagingDir, name)] = entry.SHA256
		}
	}
	sort.Strings(names)
	for _, name := range []string{vaultBundleName, policyBundleName} {
		if _, ok := stateFiles[name]; ok {
			names = append(names, name)
		}
	}
	return artifacts.WriteSHA256SUMS(stagingDir, names, hashCache)
}

func writeFileAtomicInDir(dir, name string, data []byte, perm os.FileMode) error {
	tmp, err := os.CreateTemp(dir, "."+name+"-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, filepath.Join(dir, name))
}
