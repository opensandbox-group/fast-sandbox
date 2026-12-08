package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type nativeProtection struct {
	identity fastletapi.SandboxIdentity
	leaseID  string
	image    string
}

type nativeArtifactProvider struct {
	parent *ArtifactStore

	mu          sync.Mutex
	protections map[string]nativeProtection
}

func newNativeArtifactProvider(parent *ArtifactStore) *nativeArtifactProvider {
	return &nativeArtifactProvider{
		parent:      parent,
		protections: make(map[string]nativeProtection),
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
	if err := validateNativeManifestConstraints(manifest, manifestDigest, config.Desired); err != nil {
		return loadedNativeManifest{}, err
	}
	return loadedNativeManifest{manifest: manifest, digest: manifestDigest, present: true}, nil
}

func validateNativeManifestConstraints(manifest artifacts.VMManifest, manifestDigest string, desired fastletapi.SandboxDesiredSpec) error {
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

func (p *nativeArtifactProvider) protectCache(
	ctx context.Context,
	attempt directvm.VMRef,
	imageRef string,
	config *fastletapi.RuntimeSandboxConfig,
) error {
	p.parent.touchImage(imageRef)

	entry := nativeProtection{
		identity: attempt.Identity,
		image:    imageRef,
	}
	client, err := p.parent.agentClient()
	if err != nil {
		return err
	}
	if client != nil {
		leaseCfg := *config
		leaseCfg.Desired.Image = imageRef
		lease, leaseErr := client.LeaseDevices(ctx, nativeLeaseRequestID(attempt.Identity), &leaseCfg)
		if leaseErr != nil {
			if !errorsIsAgentUnreachable(leaseErr) {
				return fmt.Errorf("lease native cache devices for %s: %w", attempt.Identity.SandboxUID, leaseErr)
			}
			klog.FromContext(ctx).V(2).Info("runtime-agent unreachable during native prepare; continuing with local cache",
				"sandboxUID", attempt.Identity.SandboxUID, "provider", ArtifactProviderNative, "sourceRef", imageRef, "err", leaseErr)
		} else {
			entry.leaseID = lease.LeaseID
		}
	}

	p.mu.Lock()
	p.protections[attempt.Identity.SandboxUID] = entry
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
	ref := source.Ref
	if ref == "" && prepared != nil {
		ref = prepared.Source.Ref
	}
	if ref != "" {
		p.parent.touchImage(ref)
	}

	entry := nativeProtection{identity: attempt.Identity, image: ref}
	client, err := p.parent.agentClient()
	if err != nil {
		return err
	}
	if client != nil {
		lease, found, listErr := p.findAgentLease(ctx, client, attempt.Identity.SandboxUID)
		if listErr != nil {
			return fmt.Errorf("list runtime-agent leases for %s recovery: %w", attempt.Identity.SandboxUID, listErr)
		}
		if found {
			entry.leaseID = lease.LeaseID
			if entry.image == "" {
				entry.image = lease.Image
			}
		} else if ref != "" {
			cfg := fastletapi.RuntimeSandboxConfig{
				Identity: attempt.Identity,
				Desired:  fastletapi.SandboxDesiredSpec{Image: ref},
			}
			reacquired, leaseErr := client.LeaseDevices(ctx, nativeLeaseRequestID(attempt.Identity), &cfg)
			if leaseErr != nil && !errorsIsAgentUnreachable(leaseErr) {
				return fmt.Errorf("re-acquire runtime-agent lease for %s recovery: %w", attempt.Identity.SandboxUID, leaseErr)
			}
			if leaseErr == nil {
				entry.leaseID = reacquired.LeaseID
			}
		}
	}

	p.mu.Lock()
	p.protections[attempt.Identity.SandboxUID] = entry
	p.mu.Unlock()
	return nil
}

func (p *nativeArtifactProvider) release(ctx context.Context, attempt directvm.VMRef) error {
	uid := attempt.Identity.SandboxUID
	p.mu.Lock()
	entry, tracked := p.protections[uid]
	if tracked && !runtimecontract.SameRuntimeIdentity(entry.identity, attempt.Identity) {
		p.mu.Unlock()
		return nil
	}
	if tracked {
		delete(p.protections, uid)
	}
	p.mu.Unlock()

	client, err := p.parent.agentClient()
	if err != nil {
		return err
	}
	if client == nil {
		return nil
	}

	if entry.leaseID == "" && !tracked {
		// Post-restart release without prior RecoverBoot: inspect node leases
		// for this sandbox owned by this Pod so no lease is stranded.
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
		if err := client.UnpinImage(ctx, "unpin-"+uid+"-"+imageKey(entry.image), entry.image); err != nil && !errorsIsAgentUnreachable(err) {
			releaseErrs = append(releaseErrs, fmt.Errorf("unpin native image %q: %w", entry.image, err))
		}
	}
	return errors.Join(releaseErrs...)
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
	_, doc, err := ensureTemplateManifestNoCheckpointOwner(artifact.StagingDir)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	return p.publish(ctx, fastletapi.SnapshotKindTemplate, templateName, artifact, doc)
}

func (p *nativeArtifactProvider) publishCheckpoint(
	ctx context.Context,
	owner artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	_, doc, _, err := ensureCheckpointOwnerInManifest(artifact.StagingDir, owner)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	return p.publish(ctx, fastletapi.SnapshotKindCheckpoint, "", artifact, doc)
}

func (p *nativeArtifactProvider) publish(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	templateName string,
	artifact directvm.BootArtifact,
	doc artifacts.VMManifest,
) (directvm.ArtifactRef, error) {
	defer func() {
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

	key := templateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		key = ""
	}
	outcome, err := client.PublishImage(ctx, "snapshot-"+artifact.SnapshotID, publishKind(kind), key, artifact.StagingDir)
	if err != nil {
		klog.FromContext(ctx).Error(err, "firecracker native artifact publish failed",
			"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode)
		return directvm.ArtifactRef{}, fmt.Errorf("publish snapshot artifacts: %w", err)
	}

	cacheRef := templateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		if outcome.ArtifactDigest != "" {
			cacheRef = artifacts.CheckpointReference(outcome.ArtifactDigest)
		} else {
			cacheRef = ""
		}
	}
	if cacheRef != "" {
		if cacheErr := commitSnapshotCacheFiles(
			p.parent.cfg.Config.StateRoot,
			cacheRef,
			outcome.ArtifactDigest,
			artifact.StagingDir,
			producedMode == fastletapi.SnapshotModeFull,
			nil,
			p.parent.touchImage,
		); cacheErr != nil {
			klog.FromContext(ctx).Error(cacheErr, "firecracker native local cache commit skipped",
				"provider", ArtifactProviderNative, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", producedMode, "sourceRef", cacheRef)
		}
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
		LocalConsumable: false,
	}, nil
}

func nativeLeaseRequestID(id fastletapi.SandboxIdentity) string {
	return fmt.Sprintf("lease-%s-%d-%d", id.SandboxUID, id.InstanceGeneration, id.AssignmentAttempt)
}
