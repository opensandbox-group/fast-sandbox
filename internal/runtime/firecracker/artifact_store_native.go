package firecracker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type nativeProtection struct {
	identity       fastletapi.SandboxIdentity
	leaseID        string
	leaseRequestID string
	image          string
}

// nativeAttemptFence is durably persisted under <StateRoot>/native-attempts/
// so same-Pod restart recovery and ReleaseBoot verify exact SandboxIdentity
// and each new acquisition lifetime uses a fresh LeaseDevices request ID.
type nativeAttemptFence struct {
	Identity       fastletapi.SandboxIdentity `json:"identity"`
	Image          string                     `json:"image,omitempty"`
	LeaseID        string                     `json:"leaseId,omitempty"`
	LeaseRequestID string                     `json:"leaseRequestId,omitempty"`
}

type nativeArtifactProvider struct {
	parent *ArtifactStore

	mu          sync.Mutex
	protections map[string]nativeProtection

	// recoveredMu guards the publishing tasks reconstructed from durable
	// .publish-task.json records during same-Pod startup recovery; their
	// staging directories survive until ResumePublishingTask completes the
	// (idempotent) upload.
	recoveredMu sync.Mutex
	recovered   map[string]nativeRecoveredPublish
}

// nativeRecoveredPublish is one restart-recovered native Publishing task.
type nativeRecoveredPublish struct {
	staging string
	record  persistedPublishTask
}

func newNativeArtifactProvider(parent *ArtifactStore) *nativeArtifactProvider {
	return &nativeArtifactProvider{
		parent:      parent,
		protections: make(map[string]nativeProtection),
		recovered:   make(map[string]nativeRecoveredPublish),
	}
}

// resolve validates local native cache availability and digest constraints
// without mutating disk state.
func (p *nativeArtifactProvider) resolve(
	ctx context.Context,
	ref string,
	config fastletapi.RuntimeSandboxConfig,
) (directvm.ArtifactRef, error) {
	stateRoot := p.parent.cfg.Config.StateRoot
	if err := verifyDeliveredImage(stateRoot, ref, p.parent.cfg.RequireCommittedNativeManifest); err != nil {
		// LocalOnly creates (hard-affinity Publishing consumption) must fail
		// deterministically instead of falling through to a confusing remote
		// 404 while the upload is still in flight.
		if config.Desired.LocalOnly {
			return directvm.ArtifactRef{}, fmt.Errorf("%w: %q is not in the node-local image cache", runtimecontract.ErrLocalArtifactUnavailable, ref)
		}
		if errors.Is(err, ErrImageNotReady) && p.parent.cfg.OnImageNotReady != nil {
			p.parent.cfg.OnImageNotReady(ctx, ref, config.Desired.Restore)
		}
		return directvm.ArtifactRef{}, err
	}

	loaded, err := loadAndValidateNativeManifest(stateRoot, ref, config, false)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	digest := loaded.digest
	mode := fastletapi.SnapshotModeFull
	var limits *fastletapi.SandboxResourceVector
	if loaded.present {
		if loaded.manifest.IsRootfsOnly() {
			mode = fastletapi.SnapshotModeRootfsOnly
		}
		limits = snapshotResourceLimits(loaded.manifest)
	} else if config.Desired.Restore != nil {
		digest = normalizeSHA256Hex(config.Desired.Restore.ArtifactDigest)
	}

	return directvm.ArtifactRef{
		Ref:            ref,
		Digest:         digest,
		Provider:       ArtifactProviderNative,
		Mode:           mode,
		ResourceLimits: limits,
	}, nil
}

type loadedNativeManifest struct {
	manifest artifacts.VMManifest
	digest   string
	present  bool
}

func loadAndValidateNativeManifest(
	stateRoot, ref string,
	config fastletapi.RuntimeSandboxConfig,
	requireCommitted bool,
) (loadedNativeManifest, error) {
	payload, err := os.ReadFile(cachedManifestPath(stateRoot, ref))
	if errors.Is(err, os.ErrNotExist) {
		if requireCommitted {
			return loadedNativeManifest{}, fmt.Errorf("%w: %q has no committed manifest yet", ErrImageNotReady, ref)
		}
		if config.Desired.RootfsBootDigest != "" {
			return loadedNativeManifest{}, fmt.Errorf("%w: expected a RootfsOnly template", ErrInvalidConfig)
		}
		return loadedNativeManifest{}, nil
	}
	if err != nil {
		return loadedNativeManifest{}, err
	}

	manifest, err := artifacts.DecodeVMManifest(payload)
	if err != nil {
		return loadedNativeManifest{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	manifestDigest := artifacts.SHA256Of(payload)
	if err := validateNativeManifestConstraints(manifest, manifestDigest, config); err != nil {
		return loadedNativeManifest{}, err
	}
	return loadedNativeManifest{manifest: manifest, digest: manifestDigest, present: true}, nil
}

func validateNativeManifestConstraints(manifest artifacts.VMManifest, manifestDigest string, config fastletapi.RuntimeSandboxConfig) error {
	desired := config.Desired
	if sum := desired.RootfsBootDigest; sum != "" {
		if manifestDigest != normalizeSHA256Hex(sum) {
			return fmt.Errorf("%w: native rootfs manifest digest mismatch", ErrInvalidConfig)
		}
		if !manifest.IsRootfsOnly() {
			return fmt.Errorf("%w: expected a RootfsOnly template", ErrInvalidConfig)
		}
	}
	if manifest.IsRootfsOnly() && desired.Restore != nil {
		return fmt.Errorf("%w: RootfsOnly cannot resume a checkpoint", ErrInvalidConfig)
	}
	if desired.Restore != nil && desired.Restore.ArtifactDigest != "" &&
		manifestDigest != normalizeSHA256Hex(desired.Restore.ArtifactDigest) {
		return fmt.Errorf("%w: native checkpoint manifest digest mismatch", ErrInvalidConfig)
	}
	if err := validateNativeResumeOwner(manifest, config); err != nil {
		return err
	}
	return nil
}

// Checkpoints are instance-private and cannot be booted as golden templates or
// resumed by a different sandbox (aligned with validateOCIResumeOwner).
func validateNativeResumeOwner(manifest artifacts.VMManifest, config fastletapi.RuntimeSandboxConfig) error {
	var owner *artifacts.CheckpointOwner
	if manifest.Platform != nil {
		owner = manifest.Platform.Checkpoint
	}
	if config.Desired.Restore != nil && owner == nil {
		return fmt.Errorf("%w: native resume reference is not a checkpoint", ErrInvalidConfig)
	}
	if owner == nil {
		return nil
	}
	if config.Desired.Restore == nil || owner.SandboxUID != config.Identity.SandboxUID || owner.Namespace != config.Identity.Namespace {
		return fmt.Errorf("%w: native checkpoint belongs to a different sandbox", ErrInvalidConfig)
	}
	return nil
}

func (p *nativeArtifactProvider) prepare(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	ref string,
	config fastletapi.RuntimeSandboxConfig,
) (directvm.PreparedBoot, error) {
	stateRoot := p.parent.cfg.Config.StateRoot
	rootfsSourcePath, err := resolveRootfsImage(stateRoot, ref)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}

	loaded, err := loadAndValidateNativeManifest(stateRoot, ref, config, p.parent.cfg.RequireCommittedNativeManifest)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}
	if loaded.present && loaded.manifest.GuestNetwork != nil {
		if err := requireStaticGuestNetwork(loaded.manifest.GuestNetwork); err != nil {
			return directvm.PreparedBoot{}, err
		}
	}

	manifest := loaded.manifest
	if err := p.applyNativeMachineConfig(&manifest, loaded.present, config); err != nil {
		return directvm.PreparedBoot{}, err
	}
	selectedVMM, err := p.validateNativeVMMAndCompat(ctx, ref, manifest, loaded.present)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}

	assets, err := p.resolveNativeBootAssets(stateRoot, ref, rootfsSourcePath, manifest, loaded.present, config.Desired.Restore != nil)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}

	if err := p.protectCache(ctx, attempt, ref, &config); err != nil {
		return directvm.PreparedBoot{}, err
	}

	manifestDigest := loaded.digest
	if manifestDigest == "" {
		manifestDigest = source.Digest
	}
	var bootCompat *artifacts.SnapshotCompatibility
	if assets.bootKind == directvm.BootKindRootfsOnly {
		compat := p.parent.bootCompatibility(selectedVMM)
		bootCompat = &compat
	}
	boot := buildBootParameters(
		assets.bootKind,
		manifest,
		loaded.present,
		config.Limits,
		rootfsImageName,
		assets.kernelPath,
		assets.kernelSHA256,
		selectedVMM,
		p.parent.fixedFirecrackerVersion(),
		ref,
		"",
		false,
		bootCompat,
	)

	sourceLimits := snapshotResourceLimits(manifest)
	resolvedSource := directvm.ArtifactRef{
		Ref:            ref,
		Digest:         manifestDigest,
		Provider:       ArtifactProviderNative,
		Mode:           assets.mode,
		ResourceLimits: sourceLimits,
	}
	rootfsSource := directvm.ArtifactRef{
		Ref:            rootfsSourcePath,
		Digest:         manifestDigest,
		Provider:       ArtifactProviderNative,
		Mode:           assets.mode,
		ResourceLimits: sourceLimits,
	}

	return directvm.PreparedBoot{
		Source:        resolvedSource,
		Boot:          boot,
		RootfsSource:  rootfsSource,
		StateFiles:    assets.stateFiles,
		PlatformState: assets.platformState,
		PausedVolumes: pausedVolumeHandlesFromManifest(manifest),
	}, nil
}

func (p *nativeArtifactProvider) applyNativeMachineConfig(
	manifest *artifacts.VMManifest,
	hasManifest bool,
	config fastletapi.RuntimeSandboxConfig,
) error {
	fcCfg := p.parent.cfg.Config
	if config.Desired.RootfsBootDigest != "" {
		machine, err := resolveMachineConfig(config.Limits, fcCfg)
		if err != nil {
			return err
		}
		manifest.Machine.VCPUCount = machine.VCPUs
		manifest.Machine.MemoryMiB = int64(machine.MemSizeMiB)
		return nil
	}
	hasMachine := hasManifest && manifest.Machine.VCPUCount > 0 && manifest.Machine.MemoryMiB > 0
	if err := validateRestoreMachine(config.Limits, fcCfg, manifest.Machine, hasMachine); err != nil {
		return err
	}
	if !hasMachine {
		machine, err := resolveMachineConfig(config.Limits, fcCfg)
		if err != nil {
			return err
		}
		manifest.Machine.VCPUCount = machine.VCPUs
		manifest.Machine.MemoryMiB = int64(machine.MemSizeMiB)
	}
	return nil
}

func (p *nativeArtifactProvider) validateNativeVMMAndCompat(
	ctx context.Context,
	ref string,
	manifest artifacts.VMManifest,
	hasManifest bool,
) (*firecrackervmm.Selection, error) {
	var selectedVMM *firecrackervmm.Selection
	if p.parent.cfg.Config.VMMDir != "" || p.parent.cfg.SelectVMM != nil {
		if p.parent.cfg.Config.VMMDir != "" && !hasManifest {
			return nil, fmt.Errorf("%w: %q has no committed manifest yet", ErrImageNotReady, ref)
		}
		var err error
		selectedVMM, err = p.parent.selectVMM(ctx, manifest.Compatibility.FirecrackerVersion)
		if err != nil {
			return nil, err
		}
	}
	if !hasManifest {
		return selectedVMM, nil
	}
	if manifest.IsRootfsOnly() {
		if err := checkRootfsBootCompatibility(manifest, p.parent.selectionVersion(selectedVMM)); err != nil {
			return nil, err
		}
		return selectedVMM, nil
	}
	if err := checkRestoreCompatibility(manifest.Compatibility, p.parent.hostCPUIdentity(), p.parent.selectionVersion(selectedVMM), ref); err != nil {
		return nil, err
	}
	return selectedVMM, nil
}

type nativeBootAssets struct {
	bootKind      directvm.BootKind
	mode          fastletapi.SnapshotMode
	kernelPath    string
	kernelSHA256  string
	stateFiles    *directvm.VMStateFiles
	platformState map[runtimecontract.StateKind]string
}

func (p *nativeArtifactProvider) resolveNativeBootAssets(
	stateRoot, ref, rootfsSourcePath string,
	manifest artifacts.VMManifest,
	hasManifest, isCheckpoint bool,
) (nativeBootAssets, error) {
	platformState, err := discoverPlatformStateFiles(filepath.Dir(rootfsSourcePath))
	if err != nil {
		return nativeBootAssets{}, err
	}
	if hasManifest && manifest.IsRootfsOnly() {
		kernelPath, kernelSHA256, err := p.parent.resolveRootfsKernel(manifest)
		if err != nil {
			return nativeBootAssets{}, err
		}
		return nativeBootAssets{
			bootKind:      directvm.BootKindRootfsOnly,
			mode:          fastletapi.SnapshotModeRootfsOnly,
			kernelPath:    kernelPath,
			kernelSHA256:  kernelSHA256,
			platformState: platformState,
		}, nil
	}
	vmstatePath, memoryPath, err := resolveRestoreSnapshotFiles(stateRoot, ref)
	if err != nil {
		return nativeBootAssets{}, err
	}
	bootKind := directvm.BootKindFull
	if isCheckpoint {
		bootKind = directvm.BootKindCheckpoint
	}
	return nativeBootAssets{
		bootKind:     bootKind,
		mode:         fastletapi.SnapshotModeFull,
		kernelSHA256: manifest.Kernel.SHA256,
		stateFiles: &directvm.VMStateFiles{
			StatePath:     vmstatePath,
			MemoryPath:    memoryPath,
			PlatformState: platformState,
		},
		platformState: platformState,
	}, nil
}

func (p *nativeArtifactProvider) attemptFenceDir() string {
	dir := filepath.Join(p.parent.cfg.Config.StateRoot, "native-attempts")
	if p.parent.cfg.PodUID != "" {
		dir = filepath.Join(dir, p.parent.cfg.PodUID)
	}
	return dir
}

func (p *nativeArtifactProvider) attemptFencePath(sandboxID string) string {
	return filepath.Join(p.attemptFenceDir(), sandboxID+".json")
}

func (p *nativeArtifactProvider) writeAttemptFence(fence nativeAttemptFence) error {
	if err := os.MkdirAll(p.attemptFenceDir(), 0o700); err != nil {
		return fmt.Errorf("create native attempt fence directory: %w", err)
	}
	raw, err := json.Marshal(fence)
	if err != nil {
		return err
	}
	return writeFileAtomicInDir(p.attemptFenceDir(), fence.Identity.SandboxUID+".json", raw, 0o600)
}

func (p *nativeArtifactProvider) readAttemptFence(sandboxID string) (nativeAttemptFence, bool, error) {
	path := p.attemptFencePath(sandboxID)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nativeAttemptFence{}, false, nil
	}
	if err != nil {
		return nativeAttemptFence{}, false, fmt.Errorf("read native attempt fence %q: %w", path, err)
	}
	var fence nativeAttemptFence
	if err := json.Unmarshal(raw, &fence); err != nil {
		return nativeAttemptFence{}, false, fmt.Errorf("parse native attempt fence %q: %w", path, err)
	}
	if fence.Identity.SandboxUID == "" || fence.Identity.SandboxUID != sandboxID {
		return nativeAttemptFence{}, false, fmt.Errorf("native attempt fence %q belongs to sandbox %q, want %q", path, fence.Identity.SandboxUID, sandboxID)
	}
	return fence, true, nil
}

func (p *nativeArtifactProvider) removeAttemptFence(identity fastletapi.SandboxIdentity) error {
	recorded, exists, err := p.readAttemptFence(identity.SandboxUID)
	if err != nil || !exists {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(recorded.Identity, identity) {
		return nil
	}
	if err := os.Remove(p.attemptFencePath(identity.SandboxUID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (p *nativeArtifactProvider) protectCache(
	ctx context.Context,
	attempt directvm.VMRef,
	imageRef string,
	config *fastletapi.RuntimeSandboxConfig,
) error {
	uid := attempt.Identity.SandboxUID
	recorded, hasFence, err := p.readAttemptFence(uid)
	if err != nil {
		return err
	}
	if hasFence && !runtimecontract.SameRuntimeIdentity(recorded.Identity, attempt.Identity) {
		return fmt.Errorf("%w: native cache protection for %s belongs to a different runtime attempt", directvm.ErrIdentityMismatch, uid)
	}

	p.parent.touchImage(imageRef)

	fence := nativeAttemptFence{
		Identity:       attempt.Identity,
		Image:          imageRef,
		LeaseID:        recorded.LeaseID,
		LeaseRequestID: recorded.LeaseRequestID,
	}
	if p.parent.cfg.EnableAgentDeviceLeases {
		// Reuse the persisted request ID only within the same un-released
		// acquisition lifetime; after rollback/release removes the fence, a retry
		// generates a fresh key so the agent creates a new active lease instead of
		// replaying a completed-and-released journal entry.
		if fence.LeaseRequestID == "" {
			fence.LeaseRequestID = newNativeLeaseRequestID(attempt.Identity)
		}
		if err := p.writeAttemptFence(fence); err != nil {
			return err
		}
		client, err := p.parent.agentClient()
		if err != nil {
			return err
		}
		if client != nil {
			leaseCfg := *config
			leaseCfg.Desired.Image = imageRef
			lease, leaseErr := client.LeaseDevices(ctx, fence.LeaseRequestID, &leaseCfg)
			if leaseErr != nil {
				if !errorsIsAgentUnreachable(leaseErr) {
					_ = p.removeAttemptFence(attempt.Identity)
					return fmt.Errorf("lease native cache devices for %s: %w", uid, leaseErr)
				}
				klog.FromContext(ctx).V(2).Info("runtime-agent unreachable during native prepare; continuing with local cache",
					"sandboxUID", uid, "provider", ArtifactProviderNative, "sourceRef", imageRef, "err", leaseErr)
			} else {
				fence.LeaseID = lease.LeaseID
				if err := p.writeAttemptFence(fence); err != nil {
					return err
				}
			}
		}
	} else if err := p.writeAttemptFence(fence); err != nil {
		return err
	}

	p.mu.Lock()
	p.protections[uid] = nativeProtection{
		identity:       attempt.Identity,
		leaseID:        fence.LeaseID,
		leaseRequestID: fence.LeaseRequestID,
		image:          imageRef,
	}
	p.mu.Unlock()
	return nil
}

func (p *nativeArtifactProvider) findAgentLease(ctx context.Context, client AgentClient, sandboxUID string) (Lease, bool, error) {
	leases, err := client.ListLeases(ctx)
	if err != nil {
		if errorsIsAgentUnreachable(err) {
			return Lease{}, false, nil
		}
		return Lease{}, false, err
	}
	for _, lease := range leases {
		if lease.SandboxID == sandboxUID && (p.parent.cfg.PodUID == "" || lease.PodUID == "" || lease.PodUID == p.parent.cfg.PodUID) {
			return lease, true, nil
		}
	}
	return Lease{}, false, nil
}

func (p *nativeArtifactProvider) recover(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	prepared *directvm.PreparedBoot,
) error {
	uid := attempt.Identity.SandboxUID
	recorded, hasFence, err := p.readAttemptFence(uid)
	if err != nil {
		return fmt.Errorf("recover native cache protection for %s: %w", uid, err)
	}
	if hasFence && !runtimecontract.SameRuntimeIdentity(recorded.Identity, attempt.Identity) {
		return fmt.Errorf("%w: native cache protection for %s belongs to a different runtime attempt", directvm.ErrIdentityMismatch, uid)
	}

	ref := source.Ref
	if ref == "" && prepared != nil {
		ref = prepared.Source.Ref
	}
	if ref == "" {
		ref = recorded.Image
	}
	if ref != "" {
		p.parent.touchImage(ref)
	}

	fence := nativeAttemptFence{
		Identity:       attempt.Identity,
		Image:          ref,
		LeaseID:        recorded.LeaseID,
		LeaseRequestID: recorded.LeaseRequestID,
	}
	if err := p.reconcileRecoveredAgentLease(ctx, attempt.Identity, &fence); err != nil {
		return err
	}
	if err := p.writeAttemptFence(fence); err != nil {
		return err
	}

	p.mu.Lock()
	p.protections[uid] = nativeProtection{
		identity:       attempt.Identity,
		leaseID:        fence.LeaseID,
		leaseRequestID: fence.LeaseRequestID,
		image:          fence.Image,
	}
	p.mu.Unlock()
	return nil
}

func (p *nativeArtifactProvider) reconcileRecoveredAgentLease(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	fence *nativeAttemptFence,
) error {
	if !p.parent.cfg.EnableAgentDeviceLeases {
		return nil
	}
	client, err := p.parent.agentClient()
	if err != nil || client == nil {
		return err
	}
	lease, found, listErr := p.findAgentLease(ctx, client, identity.SandboxUID)
	if listErr != nil {
		return fmt.Errorf("list runtime-agent leases for %s recovery: %w", identity.SandboxUID, listErr)
	}
	if found {
		fence.LeaseID = lease.LeaseID
		if fence.Image == "" {
			fence.Image = lease.Image
		}
		return nil
	}
	if fence.Image == "" {
		return nil
	}
	// The agent has no active lease for this sandbox; acquire a fresh one with
	// a new request ID so a previously released journal entry is never replayed.
	fence.LeaseID = ""
	fence.LeaseRequestID = newNativeLeaseRequestID(identity)
	if err := p.writeAttemptFence(*fence); err != nil {
		return err
	}
	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: identity,
		Desired:  fastletapi.SandboxDesiredSpec{Image: fence.Image},
	}
	reacquired, leaseErr := client.LeaseDevices(ctx, fence.LeaseRequestID, &cfg)
	if leaseErr != nil && !errorsIsAgentUnreachable(leaseErr) {
		return fmt.Errorf("re-acquire runtime-agent lease for %s recovery: %w", identity.SandboxUID, leaseErr)
	}
	if leaseErr == nil {
		fence.LeaseID = reacquired.LeaseID
	}
	return nil
}

func (p *nativeArtifactProvider) release(ctx context.Context, attempt directvm.VMRef) error {
	uid := attempt.Identity.SandboxUID
	p.mu.Lock()
	entry, tracked := p.protections[uid]
	p.mu.Unlock()
	if tracked && !runtimecontract.SameRuntimeIdentity(entry.identity, attempt.Identity) {
		return nil
	}

	recorded, hasFence, fenceErr := p.readAttemptFence(uid)
	if fenceErr != nil {
		return fenceErr
	}
	if hasFence && !runtimecontract.SameRuntimeIdentity(recorded.Identity, attempt.Identity) {
		return nil
	}
	if hasFence {
		if entry.leaseID == "" {
			entry.leaseID = recorded.LeaseID
		}
		if entry.image == "" {
			entry.image = recorded.Image
		}
	}

	client, err := p.parent.agentClient()
	if err != nil {
		return err
	}
	if client == nil {
		if hasFence {
			if err := p.removeAttemptFence(attempt.Identity); err != nil {
				return err
			}
		}
		p.forgetProtection(uid, attempt.Identity)
		return nil
	}

	if err := p.releaseAgentProtection(ctx, client, uid, entry, tracked || hasFence); err != nil {
		return err
	}
	if hasFence {
		if err := p.removeAttemptFence(attempt.Identity); err != nil {
			return err
		}
	}
	p.forgetProtection(uid, attempt.Identity)
	return nil
}

func (p *nativeArtifactProvider) releaseAgentProtection(
	ctx context.Context,
	client AgentClient,
	uid string,
	entry nativeProtection,
	verifiedOwner bool,
) error {
	if !verifiedOwner {
		if !p.parent.cfg.EnableAgentDeviceLeases {
			return nil
		}
		// Never release an active agent lease after restart without a verified
		// attempt fence proving it belongs to this exact SandboxIdentity.
		lease, found, listErr := p.findAgentLease(ctx, client, uid)
		if listErr != nil {
			return listErr
		}
		if found {
			return fmt.Errorf("%w: native lease %s for sandbox %s has no durable attempt owner",
				directvm.ErrIdentityMismatch, lease.LeaseID, uid)
		}
		return nil
	}

	if entry.leaseID == "" && p.parent.cfg.EnableAgentDeviceLeases {
		if lease, found, listErr := p.findAgentLease(ctx, client, uid); listErr == nil && found {
			entry.leaseID = lease.LeaseID
			if entry.image == "" {
				entry.image = lease.Image
			}
		}
	}

	var releaseErrs []error
	if entry.leaseID != "" {
		if err := client.ReleaseDevices(ctx, "release-"+entry.leaseID, entry.leaseID); err != nil && !errorsIsAgentUnreachable(err) {
			releaseErrs = append(releaseErrs, fmt.Errorf("release runtime-agent lease %s: %w", entry.leaseID, err))
		}
	}
	if entry.image != "" {
		if err := client.UnpinImage(ctx, p.unpinRequestID(uid, entry.image), entry.image); err != nil && !errorsIsAgentUnreachable(err) {
			releaseErrs = append(releaseErrs, fmt.Errorf("unpin native image %q: %w", entry.image, err))
		}
	}
	return errors.Join(releaseErrs...)
}

// unpinRequestID includes the Fastlet Pod UID because the agent binds a
// completed request ID to the Pod that sent it, and a Sandbox can be released
// again by another Pod on the same node after it moves there.
func (p *nativeArtifactProvider) unpinRequestID(uid, image string) string {
	if p.parent.cfg.PodUID == "" {
		return "unpin-" + uid + "-" + imageKey(image)
	}
	return "unpin-" + p.parent.cfg.PodUID + "-" + uid + "-" + imageKey(image)
}

func (p *nativeArtifactProvider) forgetProtection(sandboxUID string, identity fastletapi.SandboxIdentity) {
	p.mu.Lock()
	if current, exists := p.protections[sandboxUID]; exists && runtimecontract.SameRuntimeIdentity(current.identity, identity) {
		delete(p.protections, sandboxUID)
	}
	p.mu.Unlock()
}

func (p *nativeArtifactProvider) publishTemplate(
	ctx context.Context,
	templateName string,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if strings.TrimSpace(templateName) == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: templateName is required for a native template snapshot", ErrInvalidConfig)
	}
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	if _, _, err := ensureTemplateManifestNoCheckpointOwner(artifact.StagingDir); err != nil {
		return directvm.ArtifactRef{}, err
	}
	_, doc, _, err := syncCarriedStateFilesInManifest(artifact.StagingDir)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	return p.publish(ctx, fastletapi.SnapshotKindTemplate, templateName, nil, artifact, doc)
}

func (p *nativeArtifactProvider) publishCheckpoint(
	ctx context.Context,
	owner artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	if _, _, _, err := ensureCheckpointOwnerInManifest(artifact.StagingDir, owner); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if _, _, _, err := ensurePausedVolumesInManifest(artifact.StagingDir, artifact.PausedVolumes); err != nil {
		return directvm.ArtifactRef{}, err
	}
	_, doc, _, err := syncCarriedStateFilesInManifest(artifact.StagingDir)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	return p.publish(ctx, fastletapi.SnapshotKindCheckpoint, "", &owner, artifact, doc)
}

// agentPublishPreparer is the optional AgentClient extension backing the
// pre-publish identity RPC. Clients without it (older agents, test fakes)
// keep native Publishing on today's wait-for-Succeeded path.
type agentPublishPreparer interface {
	PreparePublishImage(ctx context.Context, requestID, kind, key, dir string) (PublishOutcome, error)
}

// recordPublishing finalizes the staged native artifact set and pins it
// locally BEFORE the remote upload runs: it stamps the manifest (kind/owner/
// carried state, idempotent with the subsequent publish), derives the
// deterministic ManifestRef/ArtifactDigest via the runtime-agent's
// no-upload prepare RPC, hardlinks the staged set into the node-local image
// cache, and persists the durable publishing task for same-Pod restart
// recovery. Any failure degrades the artifact to LocalConsumable=false so
// Publishing falls back to today's wait-for-Succeeded semantics; only
// invalid inputs fail the snapshot outright.
func (p *nativeArtifactProvider) recordPublishing(ctx context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.BootArtifact{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	kind := normalizeNativeSnapshotKind(artifact.Kind)
	if kind == fastletapi.SnapshotKindCheckpoint && artifact.SnapshotIdentity == nil {
		// Without the checkpoint identity the owner stamp cannot be applied
		// before the prepare RPC, so the prepared identity would drift from
		// the published manifest; keep the legacy wait-for-Succeeded path.
		p.logPublishingDegraded(ctx, artifact, "checkpoint snapshots require SnapshotIdentity")
		return artifact, nil
	}

	// Stamp the manifest exactly as publish would, so the prepared identity
	// covers the bytes that are finally uploaded.
	if kind == fastletapi.SnapshotKindTemplate {
		if _, _, err := ensureTemplateManifestNoCheckpointOwner(artifact.StagingDir); err != nil {
			return directvm.BootArtifact{}, err
		}
	} else {
		owner := artifacts.CheckpointOwner{
			SandboxUID: artifact.SnapshotIdentity.Sandbox.SandboxUID,
			Namespace:  artifact.SnapshotIdentity.Namespace,
		}
		if _, _, _, err := ensureCheckpointOwnerInManifest(artifact.StagingDir, owner); err != nil {
			return directvm.BootArtifact{}, err
		}
		if _, _, _, err := ensurePausedVolumesInManifest(artifact.StagingDir, artifact.PausedVolumes); err != nil {
			return directvm.BootArtifact{}, err
		}
	}
	if _, _, _, err := syncCarriedStateFilesInManifest(artifact.StagingDir); err != nil {
		return directvm.BootArtifact{}, err
	}

	client, err := p.parent.agentClient()
	if err != nil || client == nil {
		return p.degradePublishing(ctx, artifact, "runtime-agent unavailable")
	}
	preparer, ok := client.(agentPublishPreparer)
	if !ok {
		return p.degradePublishing(ctx, artifact, "runtime-agent does not serve the prepare protocol")
	}
	producedMode := fastletapi.NormalizeSnapshotMode(artifact.Mode)
	templateName := artifact.TemplateName
	key := templateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		key = ""
	}
	prepared, err := preparer.PreparePublishImage(ctx, "snapshot-"+artifact.SnapshotID, publishKind(kind), key, artifact.StagingDir)
	if err != nil {
		return p.degradePublishing(ctx, artifact, "prepare failed: "+err.Error())
	}

	cacheRef := templateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		cacheRef = artifacts.CheckpointReference(prepared.ArtifactDigest)
	}
	// The staged set is pinned into the image cache via hardlinks; staging
	// stays intact for the upload and the shared inodes keep the entry
	// pinned against image-cache GC until staging is removed post-publish.
	// A copy fallback yields nlink-1 entries the GC cannot pin, so an
	// unpinned commit degrades the task instead of advertising it.
	pinned, err := commitSnapshotCacheFiles(
		p.parent.cfg.Config.StateRoot,
		cacheRef,
		prepared.ArtifactDigest,
		artifact.StagingDir,
		producedMode != fastletapi.SnapshotModeRootfsOnly,
		nil,
		p.parent.touchImage,
	)
	if err != nil {
		return p.degradePublishing(ctx, artifact, "local cache commit failed: "+err.Error())
	}
	if !pinned {
		return p.degradePublishing(ctx, artifact, "local cache commit fell back to a copy and is not GC-pinned")
	}

	var snapIdentity fastletapi.SnapshotIdentity
	if artifact.SnapshotIdentity != nil {
		snapIdentity = *artifact.SnapshotIdentity
	}
	taskRecord := persistedPublishTask{
		Provider:       ArtifactProviderNative,
		Identity:       snapIdentity,
		SnapshotID:     artifact.SnapshotID,
		Kind:           kind,
		Mode:           producedMode,
		TemplateName:   templateName,
		Optimize:       boolPtr(artifact.Optimize),
		ProducerPodUID: p.parent.cfg.PodUID,
		Destination:    prepared.ManifestRef,
		SizeBytes:      artifact.SizeBytes,
		ArtifactDigest: prepared.ArtifactDigest,
		ManifestRef:    prepared.ManifestRef,
		ResourceLimits: artifact.ResourceLimits,
	}
	if err := writePublishTaskAtomic(artifact.StagingDir, taskRecord); err != nil {
		return p.degradePublishing(ctx, artifact, "persist .publish-task.json failed: "+err.Error())
	}

	artifact.Kind = kind
	artifact.Mode = producedMode
	artifact.TemplateName = templateName
	artifact.ManifestRef = prepared.ManifestRef
	artifact.ArtifactDigest = prepared.ArtifactDigest
	artifact.LocalConsumable = true
	klog.FromContext(ctx).Info("firecracker native artifact pinned for local consumption",
		"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode,
		"sourceRef", prepared.ManifestRef, "digest", prepared.ArtifactDigest)
	return artifact, nil
}

// normalizeNativeSnapshotKind maps an empty snapshot kind onto the template
// default (mirrors the directvm and fastlet layers).
func normalizeNativeSnapshotKind(kind fastletapi.SnapshotKind) fastletapi.SnapshotKind {
	if kind == "" {
		return fastletapi.SnapshotKindTemplate
	}
	return kind
}

func (p *nativeArtifactProvider) degradePublishing(ctx context.Context, artifact directvm.BootArtifact, reason string) (directvm.BootArtifact, error) {
	p.logPublishingDegraded(ctx, artifact, reason)
	return artifact, nil
}

func (p *nativeArtifactProvider) logPublishingDegraded(ctx context.Context, artifact directvm.BootArtifact, reason string) {
	klog.FromContext(ctx).Info("firecracker native Publishing local consumption degraded; waiting for Succeeded",
		"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "reason", reason)
}

// nativeCacheRef maps a recovered publishing task onto its node-local image
// cache reference: templates by name, checkpoints by content digest.
func nativeCacheRef(kind fastletapi.SnapshotKind, templateName, artifactDigest string) string {
	if normalizeNativeSnapshotKind(kind) == fastletapi.SnapshotKindCheckpoint {
		if artifactDigest == "" {
			return ""
		}
		return artifacts.CheckpointReference(artifactDigest)
	}
	return templateName
}

// recoverOnePublishingEntry reconstructs one native Publishing task from its
// durable record. The staged set plus the pre-publish image-cache entry keep
// the artifact locally consumable across the restart; the upload itself is
// idempotent (deterministic S3 keys), so recovery simply re-runs it.
func (p *nativeArtifactProvider) recoverOnePublishingEntry(
	ctx context.Context,
	stateRoot, podUID, staging, entryName string,
	record persistedPublishTask,
) (task *runtimecontract.RecoveredPublishingTask, isOrphan bool, transientErr error) {
	if podUID != "" && record.ProducerPodUID != "" && record.ProducerPodUID != podUID {
		return nil, false, nil
	}
	kind := normalizeNativeSnapshotKind(record.Kind)
	baseResult := runtimecontract.SnapshotResult{
		SnapshotID:     record.SnapshotID,
		ManifestRef:    record.ManifestRef,
		ArtifactDigest: record.ArtifactDigest,
		SizeBytes:      record.SizeBytes,
		Mode:           record.Mode,
		ResourceLimits: record.ResourceLimits,
	}
	if record.PublishedRemotely {
		// The upload finished before the restart; the record and its pins
		// survive until the control plane acknowledges via DeleteSnapshot
		// or the shared post-publish TTL expires.
		if record.NonLocal {
			if kind == fastletapi.SnapshotKindCheckpoint && !p.parent.oci.sourceStillPausedForCheckpoint(&record) {
				_ = os.RemoveAll(staging)
				return nil, false, nil
			}
			p.parent.oci.retainPublishedHandle(record.SnapshotID, staging)
		} else {
			budget, _ := p.parent.oci.reservePublishingPinBudget(0)
			p.parent.oci.retainPublishingPin(record.SnapshotID, staging, budgetReleaseFunc(budget))
		}
		return &runtimecontract.RecoveredPublishingTask{
			Identity:         record.Identity,
			SnapshotID:       record.SnapshotID,
			Kind:             kind,
			Mode:             record.Mode,
			TemplateName:     record.TemplateName,
			Optimize:         cloneBoolPtr(record.Optimize),
			Result:           baseResult,
			LocalConsumable:  !record.NonLocal,
			AlreadyPublished: true,
		}, false, nil
	}
	// The upload re-reads every member listed by the manifest; without it
	// the task is unrecoverable and its staging is reclaimed. The image
	// cache entry (if committed pre-publish) survives independently, so the
	// cached set stays consumable even while the record is torn down.
	if _, err := os.Stat(filepath.Join(staging, snapshotManifestName)); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			klog.FromContext(ctx).Error(err, "deferring native snapshot staging cleanup after transient verification error", "staging", staging)
			return nil, false, err
		}
		klog.FromContext(ctx).Error(os.ErrNotExist, "recovered native publishing task lost its staged manifest; invalidating LocalConsumable",
			"snapshotID", record.SnapshotID, "staging", staging)
		_ = os.RemoveAll(staging)
		return &runtimecontract.RecoveredPublishingTask{
			Identity:        record.Identity,
			SnapshotID:      record.SnapshotID,
			Kind:            kind,
			Mode:            record.Mode,
			TemplateName:    record.TemplateName,
			Optimize:        cloneBoolPtr(record.Optimize),
			Result:          baseResult,
			LocalConsumable: false,
			FailedReason:    publishingArtifactCorruptedReason,
			FailedMessage:   "staged manifest missing from the publishing task staging",
		}, false, nil
	}
	localConsumable := alreadyCommittedSnapshotCache(stateRoot, nativeCacheRef(kind, record.TemplateName, record.ArtifactDigest), record.ArtifactDigest)
	p.recoveredMu.Lock()
	p.recovered[record.SnapshotID] = nativeRecoveredPublish{staging: staging, record: record}
	p.recoveredMu.Unlock()
	return &runtimecontract.RecoveredPublishingTask{
		Identity:        record.Identity,
		SnapshotID:      record.SnapshotID,
		Kind:            kind,
		Mode:            record.Mode,
		TemplateName:    record.TemplateName,
		Optimize:        cloneBoolPtr(record.Optimize),
		Result:          baseResult,
		LocalConsumable: localConsumable,
	}, false, nil
}

// hasRecoveredPublishingTask reports whether snapshotID is a restart-recovered
// native Publishing task.
func (p *nativeArtifactProvider) hasRecoveredPublishingTask(snapshotID string) bool {
	p.recoveredMu.Lock()
	defer p.recoveredMu.Unlock()
	_, ok := p.recovered[snapshotID]
	return ok
}

// dropRecoveredPublishingTask removes snapshotID from the recovered task table
// and returns its staging path so DeleteSnapshotStaging can reclaim it.
func (p *nativeArtifactProvider) dropRecoveredPublishingTask(snapshotID string) string {
	p.recoveredMu.Lock()
	defer p.recoveredMu.Unlock()
	rec, ok := p.recovered[snapshotID]
	if !ok {
		return ""
	}
	delete(p.recovered, snapshotID)
	return rec.staging
}

// resumePublishingTask finishes the upload of a restart-recovered native
// task. The upload is idempotent (identical bytes under deterministic keys),
// so replays after a mid-resume crash are safe; on success the durable
// record flips to PublishedRemotely and staging enters the shared
// PostPublishPinTTL retention lifecycle (mirroring live publish and OCI
// resume). Non-shutdown terminal failures reclaim staging so pinned bytes
// cannot leak.
func (p *nativeArtifactProvider) resumePublishingTask(ctx context.Context, snapshotID string) (*runtimecontract.SnapshotResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.recoveredMu.Lock()
	recovered, ok := p.recovered[snapshotID]
	if ok {
		delete(p.recovered, snapshotID)
	}
	p.recoveredMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: no recovered native publishing task %q", runtimecontract.ErrInvalidConfig, snapshotID)
	}
	preserveStaging := false
	defer func() {
		if !preserveStaging {
			_ = os.RemoveAll(recovered.staging)
		}
	}()
	record := recovered.record
	client, err := p.parent.agentClient()
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, fmt.Errorf("%w: resuming native publishing requires the firecracker runtime-agent", ErrInvalidConfig)
	}
	kind := normalizeNativeSnapshotKind(record.Kind)
	key := record.TemplateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		key = ""
	}
	outcome, err := p.publishImageWithRetry(ctx, client, "snapshot-"+record.SnapshotID, publishKind(kind), key, recovered.staging, true)
	if err != nil {
		if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) || errors.Is(err, runtimecontract.ErrFastletShutdown) {
			preserveStaging = true
		}
		return nil, fmt.Errorf("publish snapshot artifacts: %w", err)
	}
	if outcome.ManifestRef != record.ManifestRef || outcome.ArtifactDigest != record.ArtifactDigest {
		return nil, fmt.Errorf("recovered native upload %q produced ref %q digest %q, want %q/%q",
			record.SnapshotID, outcome.ManifestRef, outcome.ArtifactDigest, record.ManifestRef, record.ArtifactDigest)
	}
	markNativePublishRecordPublished(recovered.staging, record)
	budget, _ := p.parent.oci.reservePublishingPinBudget(0)
	p.parent.oci.retainPublishingPin(record.SnapshotID, recovered.staging, budgetReleaseFunc(budget))
	preserveStaging = true
	return &runtimecontract.SnapshotResult{
		SnapshotID:     record.SnapshotID,
		ManifestRef:    record.ManifestRef,
		ArtifactDigest: record.ArtifactDigest,
		SizeBytes:      record.SizeBytes,
		Mode:           record.Mode,
		ResourceLimits: record.ResourceLimits,
	}, nil
}

func (p *nativeArtifactProvider) publish(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	templateName string,
	owner *artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
	doc artifacts.VMManifest,
) (directvm.ArtifactRef, error) {
	preserveRecoveryHandle := false
	defer func() {
		if preserveRecoveryHandle {
			return
		}
		_ = os.RemoveAll(artifact.StagingDir)
	}()

	client, err := p.parent.agentClient()
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	if client == nil {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: live snapshots require the firecracker runtime-agent for artifact publication", ErrInvalidConfig)
	}

	producedMode := fastletapi.SnapshotModeFull
	if doc.IsRootfsOnly() {
		producedMode = fastletapi.SnapshotModeRootfsOnly
	}
	limits := artifact.ResourceLimits
	if limits == nil {
		limits = snapshotResourceLimits(doc)
	}

	localConsumable := artifact.LocalConsumable
	key := templateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		key = ""
	}
	outcome, uploadErr := p.publishImageWithRetry(ctx, client, "snapshot-"+artifact.SnapshotID, publishKind(kind), key, artifact.StagingDir, localConsumable)
	if uploadErr != nil {
		if localConsumable && errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			// A graceful Fastlet restart must not tear down the staged set:
			// .publish-task.json and the hardlink pins are what startup
			// recovery needs to resume the upload, and the source VM may
			// already be released.
			preserveRecoveryHandle = true
			klog.FromContext(ctx).Error(uploadErr, "firecracker native artifact upload interrupted by Fastlet shutdown; preserving staging for restart recovery",
				"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode)
			return directvm.ArtifactRef{}, fmt.Errorf("publish snapshot artifacts: %w", uploadErr)
		}
		klog.FromContext(ctx).Error(uploadErr, "firecracker native artifact publish failed",
			"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode)
		return directvm.ArtifactRef{}, fmt.Errorf("publish snapshot artifacts: %w", uploadErr)
	}

	if localConsumable && (artifact.ManifestRef != outcome.ManifestRef || artifact.ArtifactDigest != outcome.ArtifactDigest) {
		// The staged manifest must not change between prepare and upload;
		// on drift fall back to the post-upload identity so the advertised
		// reference never disagrees with the published artifact.
		klog.FromContext(ctx).Error(errors.New("prepared artifact identity drifted from the uploaded manifest"),
			"firecracker native local pin identity mismatch; degrading to LocalConsumable=false",
			"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID,
			"preparedRef", artifact.ManifestRef, "uploadedRef", outcome.ManifestRef)
		localConsumable = false
	}
	if !localConsumable {
		preserved, finishErr := p.finishDegradedPublish(ctx, kind, templateName, owner, artifact, producedMode, outcome, limits)
		if finishErr != nil {
			return directvm.ArtifactRef{}, finishErr
		}
		preserveRecoveryHandle = preserved
	} else {
		// Locally pinned tasks retain staging (zero extra disk: the files
		// are hardlinks into the image cache) with PublishedRemotely
		// recorded, so a Fastlet restart inside the control-plane
		// acknowledgment window reconstructs an AlreadyPublished task
		// instead of stranding a Publishing checkpoint. The shared
		// retained-pin lifecycle releases staging on the DeleteSnapshot
		// ack or the post-publish TTL, whichever comes first, so a lost
		// acknowledgment cannot pin multi-GiB artifacts forever.
		p.markNativePublishPublished(artifact.StagingDir)
		budget, _ := p.parent.oci.reservePublishingPinBudget(0)
		p.parent.oci.retainPublishingPin(artifact.SnapshotID, artifact.StagingDir, budgetReleaseFunc(budget))
		preserveRecoveryHandle = true
	}

	klog.FromContext(ctx).Info("firecracker artifact published",
		"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode,
		"sourceRef", outcome.ManifestRef, "digest", outcome.ArtifactDigest, "sizeBytes", artifact.SizeBytes)

	return directvm.ArtifactRef{
		Ref:             outcome.ManifestRef,
		Digest:          outcome.ArtifactDigest,
		Provider:        ArtifactProviderNative,
		Mode:            producedMode,
		SizeBytes:       artifact.SizeBytes,
		ResourceLimits:  limits,
		LocalConsumable: localConsumable,
	}, nil
}

func (p *nativeArtifactProvider) finishDegradedPublish(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	templateName string,
	owner *artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
	producedMode fastletapi.SnapshotMode,
	outcome PublishOutcome,
	limits *fastletapi.SandboxResourceVector,
) (bool, error) {
	// Degraded tasks keep today's post-upload cache commit so the
	// producing Fastlet still serves the set once publication succeeds.
	cacheRef := templateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		if outcome.ArtifactDigest != "" {
			cacheRef = artifacts.CheckpointReference(outcome.ArtifactDigest)
		} else {
			cacheRef = ""
		}
	}
	if cacheRef != "" {
		if _, cacheErr := commitSnapshotCacheFiles(
			p.parent.cfg.Config.StateRoot,
			cacheRef,
			outcome.ArtifactDigest,
			artifact.StagingDir,
			producedMode != fastletapi.SnapshotModeRootfsOnly,
			nil,
			p.parent.touchImage,
		); cacheErr != nil {
			klog.FromContext(ctx).Error(cacheErr, "firecracker native local cache commit skipped",
				"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode, "sourceRef", cacheRef)
		}
	}
	if kind == fastletapi.SnapshotKindCheckpoint && outcome.ManifestRef != "" {
		if err := p.parent.oci.persistPublishedNonLocalCheckpoint(
			artifact,
			owner,
			artifact.StagingDir,
			producedMode,
			outcome.ManifestRef,
			outcome.ArtifactDigest,
			limits,
		); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (p *nativeArtifactProvider) detachedPublishCeiling() time.Duration {
	if p.parent.cfg.NativePublishMaxDuration > 0 {
		return p.parent.cfg.NativePublishMaxDuration
	}
	return defaultDetachedPublishTimeout
}

// publishImageWithRetry runs the upload with bounded exponential backoff and a
// detached publication ceiling for locally pinned tasks: once the source VM
// has been released at the consumable point, Fastlet stops snapshotWorkerTimeout
// and the agent PUT client has no per-request HTTP timeout, so this ceiling
// guarantees a stalled S3 upload cannot hold Publishing and multi-GiB staging
// pins indefinitely. The upload is idempotent (deterministic keys, identical
// bytes), so retries are safe. Degraded tasks keep the single-attempt behavior.
func (p *nativeArtifactProvider) publishImageWithRetry(
	ctx context.Context,
	client AgentClient,
	requestID, kind, key, dir string,
	retry bool,
) (PublishOutcome, error) {
	if !retry {
		return client.PublishImage(ctx, requestID, kind, key, dir)
	}
	ceiling := p.detachedPublishCeiling()
	uploadCtx := ctx
	var cancelUpload context.CancelFunc
	if ceiling > 0 {
		uploadCtx, cancelUpload = context.WithTimeout(ctx, ceiling)
		defer cancelUpload()
	}
	outcome, err := client.PublishImage(uploadCtx, requestID, kind, key, dir)
	if err == nil {
		return outcome, nil
	}
	if ctx.Err() != nil {
		return outcome, err
	}
	if uploadCtx.Err() != nil {
		return outcome, fmt.Errorf("native background publish exceeded %s ceiling: %w", ceiling, err)
	}
	initial, maxDelay := p.parent.cfg.NativePublishRetryInitial, p.parent.cfg.NativePublishRetryMax
	if initial <= 0 {
		initial = defaultNativePublishRetryInitialBackoff
	}
	if maxDelay <= 0 {
		maxDelay = defaultNativePublishRetryMaxBackoff
	}
	delay := initial
	for attempt := 1; attempt < maxNativePublishUploadAttempts; attempt++ {
		if ctx.Err() != nil {
			return outcome, err
		}
		if uploadCtx.Err() != nil {
			return outcome, fmt.Errorf("native background publish exceeded %s ceiling: %w", ceiling, err)
		}
		klog.FromContext(ctx).Info("retrying native artifact upload after transient failure",
			"provider", ArtifactProviderNative, "requestID", requestID, "attempt", attempt, "delay", delay.String(), "err", err.Error())
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return outcome, err
		case <-uploadCtx.Done():
			timer.Stop()
			return outcome, fmt.Errorf("native background publish exceeded %s ceiling: %w", ceiling, err)
		case <-timer.C:
		}
		outcome, err = client.PublishImage(uploadCtx, requestID, kind, key, dir)
		if err == nil {
			return outcome, nil
		}
		if ctx.Err() != nil {
			return outcome, err
		}
		if uploadCtx.Err() != nil {
			return outcome, fmt.Errorf("native background publish exceeded %s ceiling: %w", ceiling, err)
		}
		if delay < maxDelay {
			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}
	return outcome, err
}

// maxNativePublishUploadAttempts bounds the retry loop of a pinned upload.
// Five attempts with the 2s-to-30s exponential backoff cover roughly two
// minutes of transient agent or store unavailability before treating the
// upload as a terminal failure.
const maxNativePublishUploadAttempts = 5

// markNativePublishPublished flips the durable task record to
// PublishedRemotely so a restart inside the acknowledgment window recovers
// an AlreadyPublished task. Best-effort: a failed write leaves the record
// resumable (the upload is idempotent).
func (p *nativeArtifactProvider) markNativePublishPublished(staging string) {
	raw, err := os.ReadFile(filepath.Join(staging, publishTaskFileName))
	if err != nil {
		return
	}
	var record persistedPublishTask
	if err := json.Unmarshal(raw, &record); err != nil || record.SnapshotID == "" {
		return
	}
	markNativePublishRecordPublished(staging, record)
}

// markNativePublishRecordPublished persists the PublishedRemotely flag of an
// already-read task record.
func markNativePublishRecordPublished(staging string, record persistedPublishTask) {
	if record.PublishedRemotely {
		return
	}
	record.PublishedRemotely = true
	_ = writePublishTaskAtomic(staging, record)
}

func newNativeLeaseRequestID(id fastletapi.SandboxIdentity) string {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	return fmt.Sprintf("lease-%s-%d-%d-%s", id.SandboxUID, id.InstanceGeneration, id.AssignmentAttempt, hex.EncodeToString(nonce[:]))
}
