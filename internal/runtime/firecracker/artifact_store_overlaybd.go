package firecracker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/overlaybdenv"
	"fast-sandbox/internal/overlaybdtemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type fsbVMDeviceRecord struct {
	Config   string `json:"config"`
	DevID    int    `json:"dev_id"`
	DevPath  string `json:"dev_path,omitempty"`
	Acquired bool   `json:"acquired,omitempty"`
}

// fsbVMSandboxState mirrors the durable fields persisted by fsb-vm in
// <overlaybdRoot>/sandboxes/<sandboxUID>/state.json.
type fsbVMSandboxState struct {
	FormatVersion        int                       `json:"format_version,omitempty"`
	SandboxID            string                    `json:"sandbox_id,omitempty"`
	Phase                string                    `json:"phase,omitempty"`
	RootfsRef            string                    `json:"rootfs_ref,omitempty"`
	SnapfilesRef         string                    `json:"snapfiles_ref,omitempty"`
	TemplateMetadata     json.RawMessage           `json:"template_metadata,omitempty"`
	RootfsMetadataSHA256 string                    `json:"rootfs_metadata_sha256,omitempty"`
	Rootfs               *fsbVMDeviceRecord        `json:"rootfs_device,omitempty"`
	Snapfiles            *fsbVMDeviceRecord        `json:"snapfiles_device,omitempty"`
	SharedSnapfiles      string                    `json:"shared_snapfiles,omitempty"`
	MountPoint           string                    `json:"mount_point,omitempty"`
	VMM                  *firecrackervmm.Selection `json:"vmm,omitempty"`
}

type overlaybdTrackedAttachment struct {
	identity   fastletapi.SandboxIdentity
	sourceRef  string
	home       string
	rootfsPath string
	rootfsCfg  string
}

type pendingOverlayBDPublish struct {
	staging         string
	snapshotID      string
	artifactsDir    string
	publication     overlaybdPublication
	destPlainHTTP   bool
	credentials     overlaybdtemplate.CredentialFunc
	pushOptions     []overlaybdtemplate.RepositoryOption
	prepared        *overlaybdtemplate.PreparedPublish
	taskRecord      persistedPublishTask
	localConsumable bool
	releaseBudget   func()
	producedMode    fastletapi.SnapshotMode
	resourceLimits  *fastletapi.SandboxResourceVector
}

type overlaybdArtifactProvider struct {
	parent *ArtifactStore

	mu          sync.Mutex
	attachments map[string]overlaybdTrackedAttachment

	publishingMu          sync.Mutex
	publishingTasks       int
	publishingPinnedBytes int64
	pendingPublishes      map[string]*pendingOverlayBDPublish
	retainedPins          map[string]retainedPublishingPin
}

func newOverlayBDArtifactProvider(parent *ArtifactStore) *overlaybdArtifactProvider {
	return &overlaybdArtifactProvider{
		parent:           parent,
		attachments:      make(map[string]overlaybdTrackedAttachment),
		pendingPublishes: make(map[string]*pendingOverlayBDPublish),
		retainedPins:     make(map[string]retainedPublishingPin),
	}
}

func (p *overlaybdArtifactProvider) runFSBVM(ctx context.Context, args []string, stdin []byte) ([]byte, error) {
	if p.parent.cfg.RunFSBVM != nil {
		return p.parent.cfg.RunFSBVM(ctx, args, stdin)
	}
	cmd := exec.CommandContext(ctx, "fsb-vm", args...)
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	return cmd.CombinedOutput()
}

func (p *overlaybdArtifactProvider) publisher() OverlayBDPublishClient {
	if p.parent.cfg.OverlayBDPublisher != nil {
		return p.parent.cfg.OverlayBDPublisher
	}
	return defaultOverlayBDPublishClient{}
}

func (p *overlaybdArtifactProvider) fsbArgs(plainHTTP bool) []string {
	cfg := p.parent.cfg.Config
	return buildFSBArgs(cfg.StateRoot, p.parent.overlaybdRoot, cfg.VMMDir, cfg.BinaryPath, plainHTTP)
}

func (p *overlaybdArtifactProvider) upperPolicy() upperCopyPolicy {
	if p.parent.cfg.UpperCopyPolicy != nil {
		return *p.parent.cfg.UpperCopyPolicy
	}
	return resolveUpperCopyPolicy(p.parent.cfg.ReflinkQualified)
}

func (p *overlaybdArtifactProvider) sandboxHome(sandboxID string) string {
	return filepath.Join(p.parent.overlaybdRoot, "sandboxes", sandboxID)
}

func (p *overlaybdArtifactProvider) attemptFenceDir() string {
	return filepath.Join(p.parent.overlaybdRoot, "attempts")
}

func (p *overlaybdArtifactProvider) attemptFencePath(sandboxID string) string {
	return filepath.Join(p.attemptFenceDir(), sandboxID+".json")
}

func (p *overlaybdArtifactProvider) writeAttemptFence(identity fastletapi.SandboxIdentity) error {
	if err := os.MkdirAll(p.attemptFenceDir(), 0o700); err != nil {
		return fmt.Errorf("create OverlayBD attempt fence directory: %w", err)
	}
	raw, err := json.Marshal(identity)
	if err != nil {
		return err
	}
	return writeFileAtomicInDir(p.attemptFenceDir(), identity.SandboxUID+".json", raw, 0o600)
}

func (p *overlaybdArtifactProvider) readAttemptFence(sandboxID string) (fastletapi.SandboxIdentity, bool, error) {
	path := p.attemptFencePath(sandboxID)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fastletapi.SandboxIdentity{}, false, nil
	}
	if err != nil {
		return fastletapi.SandboxIdentity{}, false, fmt.Errorf("read OverlayBD attempt fence %q: %w", path, err)
	}
	var identity fastletapi.SandboxIdentity
	if err := json.Unmarshal(raw, &identity); err != nil {
		return fastletapi.SandboxIdentity{}, false, fmt.Errorf("parse OverlayBD attempt fence %q: %w", path, err)
	}
	if identity.SandboxUID == "" || identity.SandboxUID != sandboxID {
		return fastletapi.SandboxIdentity{}, false, fmt.Errorf("OverlayBD attempt fence %q belongs to sandbox %q, want %q", path, identity.SandboxUID, sandboxID)
	}
	return identity, true, nil
}

func (p *overlaybdArtifactProvider) removeAttemptFence(identity fastletapi.SandboxIdentity) error {
	recorded, exists, err := p.readAttemptFence(identity.SandboxUID)
	if err != nil || !exists {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(recorded, identity) {
		return nil
	}
	if err := os.Remove(p.attemptFencePath(identity.SandboxUID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// resolve validates OCI configuration, reference format, and digest/mode
// constraints without creating directories or invoking fsb-vm.
func (p *overlaybdArtifactProvider) resolve(
	_ context.Context,
	ref string,
	config fastletapi.RuntimeSandboxConfig,
) (directvm.ArtifactRef, error) {
	if err := validateOverlayBDSupport(ref); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if err := validateOverlayBDReference(ref); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if sum := config.Desired.RootfsBootDigest; sum != "" {
		if err := overlaybdtemplate.ValidateDigestReference(ref, sum); err != nil {
			return directvm.ArtifactRef{}, fmt.Errorf("%w: OverlayBD rootfs digest mismatch: %w", ErrInvalidConfig, err)
		}
	}

	var digest string
	var mode fastletapi.SnapshotMode
	switch {
	case config.Desired.Restore != nil:
		digest = normalizeSHA256Hex(config.Desired.Restore.ArtifactDigest)
		mode = fastletapi.SnapshotModeFull
	case config.Desired.RootfsBootDigest != "":
		digest = normalizeSHA256Hex(config.Desired.RootfsBootDigest)
		mode = fastletapi.SnapshotModeRootfsOnly
	default:
		if parsed, err := registry.ParseReference(strings.TrimPrefix(ref, overlaybdtemplate.Prefix)); err == nil && strings.HasPrefix(parsed.Reference, "sha256:") {
			digest = normalizeSHA256Hex(parsed.Reference)
		}
	}

	return directvm.ArtifactRef{
		Ref:      ref,
		Digest:   digest,
		Provider: ArtifactProviderOCI,
		Mode:     mode,
	}, nil
}

func (p *overlaybdArtifactProvider) attach(
	ctx context.Context,
	sandboxID, image string,
	localOnly bool,
	namespace string,
) (rootfs, vmstate, memory string, cred registryconfig.Credential, resultErr error) {
	cfg := p.parent.cfg.Config
	invocation, err := buildOverlayBDTemplateInput(
		cfg.StateRoot,
		p.parent.overlaybdRoot,
		cfg.VMMDir,
		cfg.BinaryPath,
		image,
		sandboxID,
		p.parent.cfg.RegistryProvider,
	)
	if err != nil {
		return "", "", "", registryconfig.Credential{}, err
	}
	cred = invocation.credential

	inputsDir := filepath.Join(p.parent.overlaybdRoot, "inputs")
	if err := os.MkdirAll(inputsDir, 0o700); err != nil {
		return "", "", "", cred, err
	}
	inputFile := filepath.Join(inputsDir, sandboxID+".json")
	if err := os.WriteFile(inputFile, invocation.input, 0o600); err != nil {
		return "", "", "", cred, err
	}
	defer os.Remove(inputFile)

	home := p.sandboxHome(sandboxID)
	if _, err := os.Stat(home); !errors.Is(err, os.ErrNotExist) {
		return "", "", "", cred, fmt.Errorf("OverlayBD sandbox home already exists or is inaccessible: %s", home)
	}

	// Roll back any partial attachment if fsb-vm retained resources on error or
	// if reading state.json fails after create returns.
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, p.releaseUnchecked(context.Background(), sandboxID))
		}
	}()

	args := append(invocation.args, "create", "--prepare-only")
	if localOnly {
		args = append(args, "--local-manifest-only")
		if namespace != "" {
			args = append(args, "--namespace", namespace)
		}
	}
	args = append(args, "-f", inputFile)

	output, err := p.runFSBVM(ctx, args, nil)
	if err != nil {
		detail := redactOverlayBDRegistryCredential(strings.TrimSpace(string(output)), cred)
		if localOnly && strings.Contains(string(output), fsbLocalArtifactUnavailableMarker) {
			return "", "", "", cred, fmt.Errorf("%w: %w: %s", runtimecontract.ErrLocalArtifactUnavailable, err, detail)
		}
		if detail != "" {
			return "", "", "", cred, fmt.Errorf("attach OverlayBD template: %w: %s", err, detail)
		}
		return "", "", "", cred, fmt.Errorf("attach OverlayBD template: %w", err)
	}

	state, err := readFSBVMState(home)
	if err != nil {
		return "", "", "", cred, err
	}
	if state.Rootfs == nil || state.Rootfs.DevPath == "" {
		return "", "", "", cred, fmt.Errorf("OverlayBD attachment state has no rootfs device")
	}
	return state.Rootfs.DevPath, filepath.Join(home, "mnt", "vmstate.bin"), filepath.Join(home, "mnt", "memfile"), cred, nil
}

// prepare attaches the joint OverlayBD rootfs+snapfiles pair after DirectVM
// has committed Preparing ownership, validates manifest/owner/VMM/compatibility
// constraints, and rolls back via releaseOverlayBD on any validation failure.
func (p *overlaybdArtifactProvider) prepare(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	ref string,
	config fastletapi.RuntimeSandboxConfig,
) (_ directvm.PreparedBoot, resultErr error) {
	if err := validateOverlayBDSupport(ref); err != nil {
		return directvm.PreparedBoot{}, err
	}
	if err := validateOverlayBDReference(ref); err != nil {
		return directvm.PreparedBoot{}, err
	}

	id := attempt.Identity.SandboxUID
	if recorded, exists, fenceErr := p.readAttemptFence(id); fenceErr != nil {
		return directvm.PreparedBoot{}, fenceErr
	} else if exists && !runtimecontract.SameRuntimeIdentity(recorded, attempt.Identity) {
		if _, statErr := os.Stat(p.sandboxHome(id)); statErr == nil {
			return directvm.PreparedBoot{}, fmt.Errorf("%w: OverlayBD attachment %s is owned by a different runtime attempt", directvm.ErrIdentityMismatch, id)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return directvm.PreparedBoot{}, statErr
		}
	}
	if _, err := os.Stat(p.sandboxHome(id)); !errors.Is(err, os.ErrNotExist) {
		return directvm.PreparedBoot{}, fmt.Errorf("OverlayBD sandbox home already exists or is inaccessible: %s", p.sandboxHome(id))
	}
	// Persist the attempt fence before fsb-vm create so a crash or same-Pod
	// restart cannot lose ownership or allow a stale attempt to delete a newer VM's devices.
	if err := p.writeAttemptFence(attempt.Identity); err != nil {
		return directvm.PreparedBoot{}, err
	}

	rootfs, vmstate, memory, cred, err := p.attach(ctx, id, ref, config.Desired.LocalOnly, config.Identity.Namespace)
	if err != nil {
		if _, statErr := os.Stat(p.sandboxHome(id)); errors.Is(statErr, os.ErrNotExist) {
			_ = p.removeAttemptFence(attempt.Identity)
		}
		return directvm.PreparedBoot{}, err
	}

	defer func() {
		if resultErr == nil {
			return
		}
		releaseErr := p.releaseUnchecked(context.Background(), id)
		if releaseErr == nil {
			releaseErr = p.removeAttemptFence(attempt.Identity)
		}
		redactedErr := redactOverlayBDRegistryCredential(resultErr.Error(), cred)
		klog.FromContext(ctx).Error(releaseErr, "OverlayBD joint prepare failed; rolled back attachment",
			"sandboxUID", id, "provider", ArtifactProviderOCI, "sourceRef", ref, "digest", source.Digest,
			"prepareErr", redactedErr)
		resultErr = errors.Join(resultErr, releaseErr)
	}()

	metadata, selectedVMM, err := p.validatePreparedAttachment(ctx, id, ref, config)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}

	home := p.sandboxHome(id)
	platformState, err := discoverPlatformStateFiles(filepath.Join(home, "mnt"))
	if err != nil {
		return directvm.PreparedBoot{}, err
	}

	var (
		bootKind     directvm.BootKind
		mode         fastletapi.SnapshotMode
		kernelPath   string
		kernelSHA256 string
		stateFiles   *directvm.VMStateFiles
	)

	if metadata.IsRootfsOnly() {
		bootKind = directvm.BootKindRootfsOnly
		mode = fastletapi.SnapshotModeRootfsOnly
		kernelPath, kernelSHA256, err = p.parent.resolveRootfsKernel(metadata)
		if err != nil {
			return directvm.PreparedBoot{}, err
		}
	} else {
		mode = fastletapi.SnapshotModeFull
		bootKind = directvm.BootKindFull
		if config.Desired.Restore != nil {
			bootKind = directvm.BootKindCheckpoint
		}
		kernelSHA256 = metadata.Kernel.SHA256
		stateFiles = &directvm.VMStateFiles{
			StatePath:     vmstate,
			MemoryPath:    memory,
			PlatformState: platformState,
		}
	}

	dirtyPagesTracked := !metadata.IsRootfsOnly() && diffMemorySnapshotEnabled()
	boot := buildBootParameters(
		bootKind,
		metadata,
		true,
		config.Limits,
		rootfsDeviceName,
		kernelPath,
		kernelSHA256,
		selectedVMM,
		p.parent.fixedFirecrackerVersion(),
		ref,
		home,
		dirtyPagesTracked,
	)

	resolvedSource := buildResolvedOverlayBDSource(ref, source.Digest, mode, snapshotResourceLimits(metadata))
	cutter := p.newJointCutter(attempt, resolvedSource)
	attachedDisk := &directvm.DiskAttachment{
		Ref: directvm.DiskRef{
			Identity: attempt.Identity,
			Path:     rootfs,
			Device:   rootfs,
			Provider: ArtifactProviderOCI,
		},
		Path:   rootfs,
		Cutter: cutter,
	}

	p.mu.Lock()
	p.attachments[id] = overlaybdTrackedAttachment{
		identity:   attempt.Identity,
		sourceRef:  ref,
		home:       home,
		rootfsPath: rootfs,
	}
	p.mu.Unlock()

	return directvm.PreparedBoot{
		Source:           resolvedSource,
		Boot:             boot,
		AttachedRootDisk: attachedDisk,
		RootfsCutter:     cutter,
		StateFiles:       stateFiles,
		PlatformState:    platformState,
	}, nil
}

func (p *overlaybdArtifactProvider) validatePreparedAttachment(
	ctx context.Context,
	id, ref string,
	config fastletapi.RuntimeSandboxConfig,
) (artifacts.VMManifest, *firecrackervmm.Selection, error) {
	metadata, err := readPreparedOverlayBDMetadata(p.parent.overlaybdRoot, id)
	if err != nil {
		return artifacts.VMManifest{}, nil, err
	}
	selectedVMM, err := p.parent.selectVMM(ctx, metadata.Compatibility.FirecrackerVersion)
	if err != nil {
		return artifacts.VMManifest{}, nil, err
	}
	if err := verifyPreparedOverlayBDVMM(p.parent.overlaybdRoot, id, selectedVMM); err != nil {
		return artifacts.VMManifest{}, nil, err
	}
	if err := validateOverlayBDResumeOwner(metadata, &config); err != nil {
		return artifacts.VMManifest{}, nil, err
	}

	fcCfg := p.parent.cfg.Config
	if sum := config.Desired.RootfsBootDigest; sum != "" {
		if !metadata.IsRootfsOnly() || config.Desired.Restore != nil {
			return artifacts.VMManifest{}, nil, fmt.Errorf("%w: expected a RootfsOnly template", ErrInvalidConfig)
		}
		if err := overlaybdtemplate.ValidateDigestReference(ref, sum); err != nil {
			return artifacts.VMManifest{}, nil, fmt.Errorf("%w: OverlayBD rootfs digest mismatch: %w", ErrInvalidConfig, err)
		}
		machine, err := resolveMachineConfig(config.Limits, fcCfg)
		if err != nil {
			return artifacts.VMManifest{}, nil, err
		}
		metadata.Machine.VCPUCount = machine.VCPUs
		metadata.Machine.MemoryMiB = int64(machine.MemSizeMiB)
	} else {
		hasMachine := metadata.Machine.VCPUCount > 0 && metadata.Machine.MemoryMiB > 0
		if err := validateRestoreMachine(config.Limits, fcCfg, metadata.Machine, hasMachine); err != nil {
			return artifacts.VMManifest{}, nil, err
		}
	}

	if metadata.IsRootfsOnly() {
		if err := checkRootfsBootCompatibility(metadata, p.parent.selectionVersion(selectedVMM)); err != nil {
			return artifacts.VMManifest{}, nil, err
		}
	} else {
		if err := checkRestoreCompatibility(metadata.Compatibility, p.parent.hostCPUIdentity(), p.parent.selectionVersion(selectedVMM), ref); err != nil {
			return artifacts.VMManifest{}, nil, err
		}
	}
	return metadata, selectedVMM, nil
}

func buildResolvedOverlayBDSource(ref, digest string, mode fastletapi.SnapshotMode, limits *fastletapi.SandboxResourceVector) directvm.ArtifactRef {
	if digest == "" {
		if parsed, err := registry.ParseReference(strings.TrimPrefix(ref, overlaybdtemplate.Prefix)); err == nil && strings.HasPrefix(parsed.Reference, "sha256:") {
			digest = normalizeSHA256Hex(parsed.Reference)
		}
	}
	return directvm.ArtifactRef{
		Ref:            ref,
		Digest:         digest,
		Provider:       ArtifactProviderOCI,
		Mode:           mode,
		ResourceLimits: limits,
	}
}

// recover reconciles durable fsb-vm attachment records. When prepared == nil
// (crash between fsb-vm attach and InstanceStore persisting PreparedBoot, or
// process-local addOutcomeUnknown), recover rediscovers the original device
// record under <overlaybdRoot>/sandboxes/<sandboxUID>/state.json and fails closed on
// corrupt state so teardown releases every attached device cleanly.
func (p *overlaybdArtifactProvider) recover(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	prepared *directvm.PreparedBoot,
) error {
	id := attempt.Identity.SandboxUID
	recordedFence, hasFence, fenceErr := p.readAttemptFence(id)
	if fenceErr != nil {
		return fmt.Errorf("recover OverlayBD attachment for %s: %w", id, fenceErr)
	}
	if hasFence && !runtimecontract.SameRuntimeIdentity(recordedFence, attempt.Identity) {
		return fmt.Errorf("%w: OverlayBD attachment %s belongs to a different runtime attempt", directvm.ErrIdentityMismatch, id)
	}
	if prepared == nil {
		return p.recoverUnpersisted(ctx, attempt, source, hasFence)
	}
	return p.recoverPrepared(attempt, source, prepared, hasFence)
}

func (p *overlaybdArtifactProvider) recoverUnpersisted(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	hasFence bool,
) error {
	id := attempt.Identity.SandboxUID
	home := p.sandboxHome(id)
	info, err := os.Stat(home)
	if errors.Is(err, os.ErrNotExist) {
		if hasFence {
			return p.removeAttemptFence(attempt.Identity)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat OverlayBD sandbox home %q during recovery: %w", home, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("OverlayBD sandbox home %q is not a directory", home)
	}

	state, err := readFSBVMState(home)
	if err != nil {
		return fmt.Errorf("recover unpersisted OverlayBD attachment for %s: %w", id, err)
	}
	if err := validateFSBVMStateForSandbox(state, id); err != nil {
		return fmt.Errorf("recover unpersisted OverlayBD attachment for %s: %w", id, err)
	}

	hasRootfs := state.Rootfs != nil && (state.Rootfs.DevPath != "" || state.Rootfs.Config != "")
	hasSnapfiles := (state.Snapfiles != nil && (state.Snapfiles.DevPath != "" || state.Snapfiles.Config != "")) || state.SharedSnapfiles != ""
	if !hasRootfs && !hasSnapfiles && state.Phase == "" {
		return fmt.Errorf("recover unpersisted OverlayBD attachment for %s: state.json has no device or phase record", id)
	}
	if !hasFence {
		if err := p.writeAttemptFence(attempt.Identity); err != nil {
			return err
		}
	}

	rootfsPath, rootfsCfg := "", ""
	if state.Rootfs != nil {
		rootfsPath = state.Rootfs.DevPath
		rootfsCfg = state.Rootfs.Config
	}
	p.recordTrackedAttachment(id, overlaybdTrackedAttachment{
		identity:   attempt.Identity,
		sourceRef:  source.Ref,
		home:       home,
		rootfsPath: rootfsPath,
		rootfsCfg:  rootfsCfg,
	})

	klog.FromContext(ctx).Info("recovered unpersisted OverlayBD joint attachment from durable fsb-vm state",
		"sandboxUID", id, "provider", ArtifactProviderOCI, "sourceRef", source.Ref, "digest", source.Digest,
		"rootfsDevice", rootfsPath, "rootfsConfig", rootfsCfg, "phase", state.Phase)
	return nil
}

func (p *overlaybdArtifactProvider) recoverPrepared(
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	prepared *directvm.PreparedBoot,
	hasFence bool,
) error {
	id := attempt.Identity.SandboxUID
	home := p.sandboxHome(id)
	if prepared.AttachedRootDisk == nil || prepared.AttachedRootDisk.Path == "" {
		return fmt.Errorf("%w: prepared OverlayBD boot for %s has no attached root disk", ErrInvalidConfig, id)
	}
	state, err := readFSBVMState(home)
	if err != nil {
		return fmt.Errorf("verify prepared OverlayBD attachment for %s: %w", id, err)
	}
	if err := validateFSBVMStateForSandbox(state, id); err != nil {
		return fmt.Errorf("verify prepared OverlayBD attachment for %s: %w", id, err)
	}
	if state.Rootfs == nil || state.Rootfs.DevPath == "" {
		return fmt.Errorf("verify prepared OverlayBD attachment for %s: durable state has no rootfs device", id)
	}
	if state.Rootfs.DevPath != prepared.AttachedRootDisk.Path {
		return fmt.Errorf("verify prepared OverlayBD attachment for %s: durable rootfs device %q disagrees with prepared %q",
			id, state.Rootfs.DevPath, prepared.AttachedRootDisk.Path)
	}
	if !hasFence {
		if err := p.writeAttemptFence(attempt.Identity); err != nil {
			return err
		}
	}

	sourceRef := source.Ref
	if sourceRef == "" {
		sourceRef = prepared.Source.Ref
	}
	p.recordTrackedAttachment(id, overlaybdTrackedAttachment{
		identity:   attempt.Identity,
		sourceRef:  sourceRef,
		home:       home,
		rootfsPath: state.Rootfs.DevPath,
		rootfsCfg:  state.Rootfs.Config,
	})
	return nil
}

func (p *overlaybdArtifactProvider) recordTrackedAttachment(sandboxID string, attachment overlaybdTrackedAttachment) {
	p.mu.Lock()
	p.attachments[sandboxID] = attachment
	p.mu.Unlock()
}

func (p *overlaybdArtifactProvider) release(ctx context.Context, attempt directvm.VMRef) error {
	id := attempt.Identity.SandboxUID
	p.mu.Lock()
	tracked, ok := p.attachments[id]
	p.mu.Unlock()
	if ok && !runtimecontract.SameRuntimeIdentity(tracked.identity, attempt.Identity) {
		return nil
	}

	recordedFence, hasFence, fenceErr := p.readAttemptFence(id)
	if fenceErr != nil {
		return fenceErr
	}
	if hasFence && !runtimecontract.SameRuntimeIdentity(recordedFence, attempt.Identity) {
		return nil
	}

	home := p.sandboxHome(id)
	_, statErr := os.Stat(home)
	if errors.Is(statErr, os.ErrNotExist) {
		if hasFence {
			if err := p.removeAttemptFence(attempt.Identity); err != nil {
				return err
			}
		}
		p.forgetTrackedAttachment(id, attempt.Identity)
		return nil
	}
	if statErr != nil {
		return fmt.Errorf("stat OverlayBD sandbox home %q: %w", home, statErr)
	}
	// Never run fsb-vm delete on an untracked sandbox directory whose durable
	// attempt ownership has not been verified via PrepareBoot or RecoverBoot.
	if !ok && !hasFence {
		return fmt.Errorf("%w: OverlayBD attachment %s has no durable attempt owner", directvm.ErrIdentityMismatch, id)
	}

	if err := p.releaseUnchecked(ctx, id); err != nil {
		return err
	}
	if err := p.removeAttemptFence(attempt.Identity); err != nil {
		return err
	}
	p.forgetTrackedAttachment(id, attempt.Identity)
	return nil
}

func (p *overlaybdArtifactProvider) forgetTrackedAttachment(sandboxID string, identity fastletapi.SandboxIdentity) {
	p.mu.Lock()
	if current, exists := p.attachments[sandboxID]; exists && runtimecontract.SameRuntimeIdentity(current.identity, identity) {
		delete(p.attachments, sandboxID)
	}
	p.mu.Unlock()
}

func (p *overlaybdArtifactProvider) releaseUnchecked(ctx context.Context, sandboxID string) error {
	home := p.sandboxHome(sandboxID)
	if _, err := os.Stat(home); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("stat OverlayBD sandbox home %q: %w", home, err)
	}
	args := append(p.fsbArgs(overlaybdPlainHTTP()), "delete", sandboxID)
	output, err := p.runFSBVM(ctx, args, nil)
	if err != nil {
		return fmt.Errorf("release OverlayBD template devices: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

func (p *overlaybdArtifactProvider) cutterForBoot(
	_ context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	disk directvm.DiskAttachment,
) (directvm.RootfsCutter, error) {
	id := attempt.Identity.SandboxUID
	home := p.sandboxHome(id)
	state, err := readFSBVMState(home)
	if err != nil {
		return nil, fmt.Errorf("resolve OverlayBD joint rootfs cutter for %s: %w", id, err)
	}
	if err := validateFSBVMStateForSandbox(state, id); err != nil {
		return nil, fmt.Errorf("resolve OverlayBD joint rootfs cutter for %s: %w", id, err)
	}
	if state.Rootfs == nil || state.Rootfs.DevPath == "" {
		return nil, fmt.Errorf("resolve OverlayBD joint rootfs cutter for %s: durable state has no rootfs device", id)
	}
	if disk.Path != "" && state.Rootfs.DevPath != disk.Path {
		return nil, fmt.Errorf("resolve OverlayBD joint rootfs cutter for %s: durable device %q disagrees with disk %q",
			id, state.Rootfs.DevPath, disk.Path)
	}
	return p.newJointCutter(attempt, source), nil
}

func (p *overlaybdArtifactProvider) newJointCutter(attempt directvm.VMRef, source directvm.ArtifactRef) directvm.RootfsCutter {
	return &overlaybdJointRootfsCutter{
		provider: p,
		attempt:  attempt,
		source:   source,
	}
}

type overlaybdJointRootfsCutter struct {
	provider *overlaybdArtifactProvider
	attempt  directvm.VMRef
	source   directvm.ArtifactRef
}

func (c *overlaybdJointRootfsCutter) CutRootFS(ctx context.Context, disk directvm.DiskRef, stagingDir string) (directvm.ArtifactRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return directvm.ArtifactRef{}, err
	}
	sandboxID := c.attempt.Identity.SandboxUID
	if disk.Identity.SandboxUID != "" && disk.Identity.SandboxUID != sandboxID {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: disk owner %q does not match joint attachment %q",
			ErrInvalidConfig, disk.Identity.SandboxUID, sandboxID)
	}
	if strings.TrimSpace(stagingDir) == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: staging directory is required for OverlayBD rootfs cut", ErrInvalidConfig)
	}
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		return directvm.ArtifactRef{}, fmt.Errorf("create OverlayBD rootfs cut staging %q: %w", stagingDir, err)
	}

	cutFn := captureOverlayBDUpper
	if c.provider.parent.cfg.CutOverlayBDUpper != nil {
		cutFn = c.provider.parent.cfg.CutOverlayBDUpper
	}
	if err := cutFn(context.WithoutCancel(ctx), c.provider.parent.overlaybdRoot, sandboxID, stagingDir, c.provider.upperPolicy()); err != nil {
		return directvm.ArtifactRef{}, fmt.Errorf("cut OverlayBD joint rootfs upper for %s: %w", sandboxID, err)
	}

	upperMetaPath := filepath.Join(stagingDir, overlaybdtemplate.RootfsUpperName)
	digest, err := captureFileHash(upperMetaPath)
	if err != nil {
		return directvm.ArtifactRef{}, fmt.Errorf("hash OverlayBD rootfs upper metadata %q: %w", upperMetaPath, err)
	}
	var sizeBytes int64
	for _, name := range []string{overlaybdtemplate.UpperDataName, overlaybdtemplate.UpperIndexName} {
		if _, allocated, statErr := artifacts.AllocatedFileBytes(filepath.Join(stagingDir, name)); statErr == nil {
			sizeBytes += allocated
		}
	}

	return directvm.ArtifactRef{
		Ref:       upperMetaPath,
		Digest:    digest,
		Provider:  ArtifactProviderOCI,
		Mode:      fastletapi.SnapshotModeRootfsOnly,
		SizeBytes: sizeBytes,
	}, nil
}

func (p *overlaybdArtifactProvider) recordPublishing(ctx context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.BootArtifact{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	pending, err := p.preparePublish(ctx, artifact, artifact.Kind, nil)
	if err != nil {
		return directvm.BootArtifact{}, err
	}

	var prevRelease func()
	p.publishingMu.Lock()
	if prev, exists := p.pendingPublishes[artifact.SnapshotID]; exists {
		prevRelease = prev.releaseBudget
	}
	p.pendingPublishes[artifact.SnapshotID] = pending
	p.publishingMu.Unlock()
	if prevRelease != nil {
		prevRelease()
	}

	artifact.Mode = pending.producedMode
	artifact.ResourceLimits = pending.resourceLimits
	artifact.ManifestRef = pending.prepared.Published.Reference
	artifact.ArtifactDigest = pending.prepared.ArtifactDigest
	artifact.LocalConsumable = pending.localConsumable
	return artifact, nil
}

func (p *overlaybdArtifactProvider) publishTemplate(
	ctx context.Context,
	templateName string,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	if _, _, err := ensureTemplateManifestNoCheckpointOwner(artifact.StagingDir); err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	}
	if _, _, stateModified, err := syncCarriedStateFilesInManifest(artifact.StagingDir); err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	} else if stateModified {
		p.discardPending(artifact.SnapshotID)
		if err := invalidateStagedOCIPack(artifact.StagingDir, artifact.SnapshotID); err != nil {
			return directvm.ArtifactRef{}, err
		}
	}
	artifact.Kind = fastletapi.SnapshotKindTemplate
	if templateName != "" {
		artifact.TemplateName = templateName
	}
	return p.finishPublish(ctx, fastletapi.SnapshotKindTemplate, nil, artifact)
}

func (p *overlaybdArtifactProvider) publishCheckpoint(
	ctx context.Context,
	owner artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	_, _, ownerModified, err := ensureCheckpointOwnerInManifest(artifact.StagingDir, owner)
	if err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	}
	_, _, stateModified, err := syncCarriedStateFilesInManifest(artifact.StagingDir)
	if err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	}
	if ownerModified || stateModified {
		p.discardPending(artifact.SnapshotID)
		// Stamping platform.checkpoint or refreshing platform.stateFiles mutates
		// manifest.json; drop any packed snapfiles/pins built from the earlier manifest.
		if err := invalidateStagedOCIPack(artifact.StagingDir, artifact.SnapshotID); err != nil {
			return directvm.ArtifactRef{}, err
		}
	}
	artifact.Kind = fastletapi.SnapshotKindCheckpoint
	return p.finishPublish(ctx, fastletapi.SnapshotKindCheckpoint, &owner, artifact)
}

func invalidateStagedOCIPack(stagingDir, snapshotID string) error {
	paths := []string{
		filepath.Join(stagingDir, "artifacts", "snapshot_"+snapshotID),
		filepath.Join(stagingDir, ".cache-pins"),
		filepath.Join(stagingDir, publishTaskFileName),
	}
	for _, target := range paths {
		if err := os.RemoveAll(target); err != nil {
			return fmt.Errorf("invalidate stale OverlayBD pack artifact %q: %w", target, err)
		}
	}
	return nil
}

func (p *overlaybdArtifactProvider) preparePublish(
	ctx context.Context,
	artifact directvm.BootArtifact,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
) (*pendingOverlayBDPublish, error) {
	if kind == "" {
		kind = fastletapi.SnapshotKindTemplate
	}
	raw, doc, manifestModified, err := loadOCIPublishManifest(artifact, kind, owner)
	if err != nil {
		return nil, err
	}
	if manifestModified {
		if err := invalidateStagedOCIPack(artifact.StagingDir, artifact.SnapshotID); err != nil {
			return nil, err
		}
	}

	publication, credentials, destPlainHTTP, err := p.resolveOCIPublication(artifact, doc)
	if err != nil {
		return nil, err
	}

	producedMode := fastletapi.SnapshotModeFull
	if doc.IsRootfsOnly() {
		producedMode = fastletapi.SnapshotModeRootfsOnly
	}
	resourceLimits := artifact.ResourceLimits
	if resourceLimits == nil {
		resourceLimits = snapshotResourceLimits(doc)
	}

	if err := ensureOCIPackOwner(artifact.StagingDir, p.parent.cfg.PodUID, artifact, owner); err != nil {
		return nil, err
	}
	artifactsDir := filepath.Join(artifact.StagingDir, "artifacts", "snapshot_"+artifact.SnapshotID)
	if err := p.ensurePackedSnapshot(ctx, artifact, doc, artifactsDir, destPlainHTTP); err != nil {
		return nil, err
	}

	var pushOptions []overlaybdtemplate.RepositoryOption
	if destPlainHTTP {
		pushOptions = append(pushOptions, overlaybdtemplate.WithPlainHTTP(true))
	}

	pinBytes := publishingPinBytes(artifactsDir, artifact.SizeBytes)
	releaseBudget, budgetOK := p.reservePublishingPinBudget(pinBytes)

	prepared, err := p.publisher().PreparePublish(
		ctx,
		artifactsDir,
		publication.destination,
		raw,
		credentials,
		filepath.Join(p.parent.cfg.Config.StateRoot, "oci/blobs"),
		pushOptions...,
	)
	if err != nil {
		if releaseBudget != nil {
			releaseBudget()
		}
		return nil, fmt.Errorf("prepare OverlayBD snapshot publish: %w", err)
	}

	localConsumable, taskRecord := p.pinAndPersistPublishTask(
		ctx, artifact, kind, owner, producedMode, publication, destPlainHTTP, pinBytes, resourceLimits, prepared, budgetOK,
	)
	if !localConsumable && releaseBudget != nil {
		releaseBudget()
		releaseBudget = nil
	}

	return &pendingOverlayBDPublish{
		staging:         artifact.StagingDir,
		snapshotID:      artifact.SnapshotID,
		artifactsDir:    artifactsDir,
		publication:     publication,
		destPlainHTTP:   destPlainHTTP,
		credentials:     credentials,
		pushOptions:     pushOptions,
		prepared:        prepared,
		taskRecord:      taskRecord,
		localConsumable: localConsumable,
		releaseBudget:   releaseBudget,
		producedMode:    producedMode,
		resourceLimits:  resourceLimits,
	}, nil
}

func loadOCIPublishManifest(
	artifact directvm.BootArtifact,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
) ([]byte, artifacts.VMManifest, bool, error) {
	modified := false
	if kind != fastletapi.SnapshotKindCheckpoint {
		if _, _, err := ensureTemplateManifestNoCheckpointOwner(artifact.StagingDir); err != nil {
			return nil, artifacts.VMManifest{}, false, err
		}
	} else {
		resolvedOwner := owner
		if resolvedOwner == nil && artifact.SnapshotIdentity != nil &&
			artifact.SnapshotIdentity.Sandbox.SandboxUID != "" && artifact.SnapshotIdentity.Sandbox.Namespace != "" {
			resolvedOwner = &artifacts.CheckpointOwner{
				SandboxUID: artifact.SnapshotIdentity.Sandbox.SandboxUID,
				Namespace:  artifact.SnapshotIdentity.Sandbox.Namespace,
			}
		}
		if resolvedOwner != nil {
			var err error
			_, _, modified, err = ensureCheckpointOwnerInManifest(artifact.StagingDir, *resolvedOwner)
			if err != nil {
				return nil, artifacts.VMManifest{}, false, err
			}
		}
	}
	raw, doc, stateModified, err := syncCarriedStateFilesInManifest(artifact.StagingDir)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	return raw, doc, modified || stateModified, nil
}

func (p *overlaybdArtifactProvider) resolveOCIPublication(
	artifact directvm.BootArtifact,
	doc artifacts.VMManifest,
) (overlaybdPublication, overlaybdtemplate.CredentialFunc, bool, error) {
	sourceRef := p.resolvePublicationSource(artifact, doc)
	destination, err := checkpointDestinationForSource(sourceRef, artifact.SnapshotID)
	if err != nil {
		return overlaybdPublication{}, nil, false, err
	}
	if sourceRef == "" {
		sourceRef = overlaybdtemplate.Prefix + strings.TrimPrefix(destination, overlaybdtemplate.Prefix)
	}
	publication := overlaybdPublication{source: sourceRef, destination: destination}
	credentials, destPlainHTTP, err := resolveOCIPublicationProtocolWithProvider(publication, p.parent.cfg.RegistryProvider)
	if err != nil {
		return overlaybdPublication{}, nil, false, err
	}
	return publication, credentials, destPlainHTTP, nil
}

// ensureOCIPackOwner validates an existing .pack-owner.json or atomically
// persists one before fsb-vm pack allocates devices/mounts, so NodeJanitor's
// OCI backend (scanning snapshots/*/*/.pack-owner.json) can reclaim orphan
// pack resources if the Fastlet Pod disappears mid-pack.
func ensureOCIPackOwner(
	stagingDir, podUID string,
	artifact directvm.BootArtifact,
	owner *artifacts.CheckpointOwner,
) error {
	ownerPath := filepath.Join(stagingDir, ".pack-owner.json")
	raw, err := os.ReadFile(ownerPath)
	if err == nil {
		var recorded fastletapi.SandboxIdentity
		if unmarshalErr := json.Unmarshal(raw, &recorded); unmarshalErr != nil {
			return fmt.Errorf("%w: parse %s: %w", ErrInvalidConfig, ownerPath, unmarshalErr)
		}
		if recorded.FastletPodUID == "" {
			return fmt.Errorf("%w: %s has empty fastletPodUID", ErrInvalidConfig, ownerPath)
		}
		if podUID != "" && recorded.FastletPodUID != podUID {
			return fmt.Errorf("%w: %s belongs to pod %q, want %q", directvm.ErrIdentityMismatch, ownerPath, recorded.FastletPodUID, podUID)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s: %w", ownerPath, err)
	}

	var packOwner fastletapi.SandboxIdentity
	if artifact.SnapshotIdentity != nil {
		packOwner = artifact.SnapshotIdentity.Sandbox
		if packOwner.Namespace == "" {
			packOwner.Namespace = artifact.SnapshotIdentity.Namespace
		}
	}
	if owner != nil {
		if packOwner.SandboxUID == "" {
			packOwner.SandboxUID = owner.SandboxUID
		}
		if packOwner.Namespace == "" {
			packOwner.Namespace = owner.Namespace
		}
	}
	if packOwner.FastletPodUID == "" {
		packOwner.FastletPodUID = podUID
	}
	if packOwner.FastletPodUID == "" {
		return fmt.Errorf("%w: OverlayBD pack requires fastletPodUID for NodeJanitor orphan reclamation", ErrInvalidConfig)
	}
	if podUID != "" && packOwner.FastletPodUID != podUID {
		return fmt.Errorf("%w: OverlayBD pack owner pod %q does not match pod %q", directvm.ErrIdentityMismatch, packOwner.FastletPodUID, podUID)
	}
	return persistSnapshotOwner(stagingDir, packOwner)
}

func (p *overlaybdArtifactProvider) ensurePackedSnapshot(
	ctx context.Context,
	artifact directvm.BootArtifact,
	doc artifacts.VMManifest,
	artifactsDir string,
	destPlainHTTP bool,
) error {
	_, err := os.Stat(filepath.Join(artifactsDir, "manifest", "index.json"))
	if errors.Is(err, os.ErrNotExist) {
		return p.packSnapshot(ctx, artifact, doc, destPlainHTTP)
	}
	if err != nil {
		return fmt.Errorf("stat packed OCI artifacts %q: %w", artifactsDir, err)
	}
	return nil
}

func (p *overlaybdArtifactProvider) pinAndPersistPublishTask(
	ctx context.Context,
	artifact directvm.BootArtifact,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
	producedMode fastletapi.SnapshotMode,
	publication overlaybdPublication,
	destPlainHTTP bool,
	pinBytes int64,
	resourceLimits *fastletapi.SandboxResourceVector,
	prepared *overlaybdtemplate.PreparedPublish,
	budgetOK bool,
) (bool, persistedPublishTask) {
	if !budgetOK || !prepared.LocalConsumable {
		return false, persistedPublishTask{}
	}
	pinDir := filepath.Join(artifact.StagingDir, ".cache-pins")
	namespace := ""
	if artifact.SnapshotIdentity != nil {
		namespace = artifact.SnapshotIdentity.Namespace
	} else if owner != nil {
		namespace = owner.Namespace
	}
	if pinErr := p.cacheCheckpointWithPin(ctx, artifact.StagingDir, artifact.SnapshotID, prepared.Published, pinDir, namespace); pinErr != nil {
		klog.FromContext(ctx).Error(pinErr, "OCI pre-publish local pin failed; degrading to LocalConsumable=false",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "sourceRef", prepared.Published.Reference)
		_ = os.RemoveAll(pinDir)
		return false, persistedPublishTask{}
	}

	var snapIdentity fastletapi.SnapshotIdentity
	if artifact.SnapshotIdentity != nil {
		snapIdentity = *artifact.SnapshotIdentity
	}
	taskRecord := persistedPublishTask{
		Identity:       snapIdentity,
		SnapshotID:     artifact.SnapshotID,
		Kind:           kind,
		Mode:           producedMode,
		TemplateName:   artifact.TemplateName,
		ProducerPodUID: p.parent.cfg.PodUID,
		Destination:    publication.destination,
		Source:         publication.source,
		PlainHTTP:      destPlainHTTP,
		SizeBytes:      artifact.SizeBytes,
		PinBytes:       pinBytes,
		ArtifactDigest: prepared.ArtifactDigest,
		ResourceLimits: resourceLimits,
		Published:      prepared.Published,
	}
	if writeErr := writePublishTaskAtomic(artifact.StagingDir, taskRecord); writeErr != nil {
		klog.FromContext(ctx).Error(writeErr, "persist .publish-task.json failed; degrading to LocalConsumable=false",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "staging", artifact.StagingDir)
		_ = os.RemoveAll(pinDir)
		return false, persistedPublishTask{}
	}
	return true, taskRecord
}

func (p *overlaybdArtifactProvider) finishPublish(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	pending := p.popPending(artifact.SnapshotID)
	if pending != nil && pending.staging != artifact.StagingDir {
		if pending.releaseBudget != nil {
			pending.releaseBudget()
		}
		pending = nil
	}
	if pending == nil {
		var err error
		pending, err = p.preparePublish(ctx, artifact, kind, owner)
		if err != nil {
			return directvm.ArtifactRef{}, err
		}
	}

	releasePinBudget := pending.releaseBudget
	preserveStaging := false
	defer func() {
		if preserveStaging {
			return
		}
		if _, err := os.Stat(filepath.Join(pending.staging, ".pack-resources-active")); err == nil {
			klog.FromContext(ctx).Error(fmt.Errorf("pack resources may still be active"), "OCI staging retained for recovery",
				"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "staging", pending.staging)
		} else {
			_ = os.RemoveAll(pending.staging)
		}
		if releasePinBudget != nil {
			releasePinBudget()
		}
	}()

	pushErr := p.pushPreparedWithRetry(ctx, pending, kind)
	if pushErr != nil {
		if pending.localConsumable && errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			preserveStaging = true
			if releasePinBudget != nil {
				releasePinBudget()
				releasePinBudget = nil
			}
		}
		klog.FromContext(ctx).Error(pushErr, "firecracker OCI artifact publish failed",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", pending.producedMode,
			"sourceRef", pending.prepared.Published.Reference, "digest", pending.prepared.ArtifactDigest)
		return directvm.ArtifactRef{}, fmt.Errorf("publish OverlayBD snapshot: %w", pushErr)
	}

	if !pending.localConsumable {
		if cacheErr := p.cacheCheckpointWithPin(ctx, pending.staging, artifact.SnapshotID, pending.prepared.Published, "", ""); cacheErr != nil {
			klog.FromContext(ctx).Error(cacheErr, "OverlayBD checkpoint cache population skipped",
				"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "sourceRef", pending.prepared.Published.Reference)
		}
	} else {
		p.finalizePostPublishPin(ctx, artifact.SnapshotID, pending.staging, pending.taskRecord, releasePinBudget)
		releasePinBudget = nil
		preserveStaging = true
	}

	klog.FromContext(ctx).Info("firecracker artifact published",
		"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", pending.producedMode,
		"sourceRef", pending.prepared.Published.Reference, "digest", pending.prepared.ArtifactDigest,
		"sizeBytes", artifact.SizeBytes, "localConsumable", pending.localConsumable)

	return directvm.ArtifactRef{
		Ref:             pending.prepared.Published.Reference,
		Digest:          pending.prepared.ArtifactDigest,
		Provider:        ArtifactProviderOCI,
		Mode:            pending.producedMode,
		SizeBytes:       artifact.SizeBytes,
		ResourceLimits:  pending.resourceLimits,
		LocalConsumable: pending.localConsumable,
	}, nil
}

func (p *overlaybdArtifactProvider) packSnapshot(ctx context.Context, artifact directvm.BootArtifact, doc artifacts.VMManifest, destPlainHTTP bool) error {
	args := append(
		p.fsbArgs(destPlainHTTP),
		"--build-work-dir", filepath.Join(artifact.StagingDir, "pack-work"),
		"--build-output-dir", filepath.Join(artifact.StagingDir, "artifacts"),
		"pack",
		"--bundle-dir", artifact.StagingDir,
		"--output", "snapshot:"+artifact.SnapshotID,
	)
	if doc.IsRootfsOnly() {
		args = append(args, "--rootfs-only")
	} else if artifact.StateFiles != nil && artifact.StateFiles.StatePath != "" && artifact.StateFiles.MemoryPath != "" {
		args = append(args, "--vmstate-file", artifact.StateFiles.StatePath, "--memory-file", artifact.StateFiles.MemoryPath)
	}
	output, err := p.runFSBVM(ctx, args, nil)
	if err != nil {
		return fmt.Errorf("package OverlayBD snapshot: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

func (p *overlaybdArtifactProvider) pushPreparedWithRetry(ctx context.Context, pending *pendingOverlayBDPublish, kind fastletapi.SnapshotKind) error {
	shouldRetry := kind == fastletapi.SnapshotKindCheckpoint && pending.localConsumable
	retryBackoff, maxBackoff := p.overlaybdPushRetryBackoff()
	ceiling := p.detachedPublishCeiling()
	var deadline time.Time
	if shouldRetry && ceiling > 0 {
		deadline = time.Now().Add(ceiling)
	}
	for {
		attemptCtx := ctx
		var cancelAttempt context.CancelFunc
		if !deadline.IsZero() {
			attemptCtx, cancelAttempt = context.WithDeadline(ctx, deadline)
		}
		err := p.publisher().PushPrepared(attemptCtx, pending.prepared, pending.artifactsDir, pending.credentials, pending.pushOptions...)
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

func (p *overlaybdArtifactProvider) cacheCheckpointWithPin(
	ctx context.Context,
	staging, snapshotID string,
	published *overlaybdtemplate.PublishedCheckpoint,
	pinDir, namespace string,
) error {
	credential, err := checkpointCredentialWithProvider(strings.TrimPrefix(published.Reference, overlaybdtemplate.Prefix), p.parent.cfg.RegistryProvider)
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
	authDoc, err := marshalRegistryDockerAuth(ref.Registry+"/"+ref.Repository, credential.Username, credential.Password)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(published)
	if err != nil {
		return err
	}
	metadataFile := filepath.Join(staging, "cache-published.json")
	authFile := filepath.Join(staging, "cache-auth.json")
	if err := os.WriteFile(metadataFile, raw, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(authFile, authDoc, 0o600); err != nil {
		return err
	}
	defer os.Remove(authFile)

	pinCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	args := append(
		p.fsbArgs(overlaybdPlainHTTP() || credential.PlainHTTP),
		"cache-checkpoint",
		"--published", metadataFile,
		"--docker-auth-file", authFile,
		"--artifacts", filepath.Join(staging, "artifacts", "snapshot_"+snapshotID),
	)
	if pinDir != "" {
		args = append(args, "--pin-dir", pinDir)
		if namespace != "" {
			args = append(args, "--namespace", namespace)
		}
	}
	if output, err := p.runFSBVM(pinCtx, args, nil); err != nil {
		detail := redactOverlayBDRegistryCredential(strings.TrimSpace(string(output)), credential)
		return fmt.Errorf("populate OverlayBD checkpoint cache: %w: %s", err, detail)
	}
	return nil
}

func (p *overlaybdArtifactProvider) resolvePublicationSource(artifact directvm.BootArtifact, doc artifacts.VMManifest) string {
	if strings.HasPrefix(artifact.Rootfs.Ref, overlaybdtemplate.Prefix) {
		return artifact.Rootfs.Ref
	}
	if strings.HasPrefix(artifact.ManifestRef, overlaybdtemplate.Prefix) {
		return artifact.ManifestRef
	}
	if artifact.SnapshotIdentity != nil && artifact.SnapshotIdentity.Sandbox.SandboxUID != "" {
		p.mu.Lock()
		tracked, ok := p.attachments[artifact.SnapshotIdentity.Sandbox.SandboxUID]
		p.mu.Unlock()
		if ok && tracked.sourceRef != "" {
			return tracked.sourceRef
		}
		if state, err := readFSBVMState(p.sandboxHome(artifact.SnapshotIdentity.Sandbox.SandboxUID)); err == nil && state.RootfsRef != "" {
			return overlaybdtemplate.Prefix + strings.TrimPrefix(state.RootfsRef, overlaybdtemplate.Prefix)
		}
	}
	if doc.Lineage != nil && strings.HasPrefix(doc.Lineage.Image, overlaybdtemplate.Prefix) {
		return doc.Lineage.Image
	}
	if raw, err := os.ReadFile(filepath.Join(artifact.StagingDir, overlaybdtemplate.RootfsUpperName)); err == nil {
		var upper overlaybdtemplate.RootfsUpper
		if json.Unmarshal(raw, &upper) == nil && upper.Repository != "" {
			return overlaybdtemplate.Prefix + upper.Repository + ":base"
		}
	}
	return ""
}

func (p *overlaybdArtifactProvider) popPending(snapshotID string) *pendingOverlayBDPublish {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	pending, ok := p.pendingPublishes[snapshotID]
	if ok {
		delete(p.pendingPublishes, snapshotID)
	}
	return pending
}

func (p *overlaybdArtifactProvider) discardPending(snapshotID string) {
	if pending := p.popPending(snapshotID); pending != nil && pending.releaseBudget != nil {
		pending.releaseBudget()
	}
}

func (p *overlaybdArtifactProvider) publishingPinLimits() (int, int64) {
	maxTasks := p.parent.cfg.MaxPublishingTasks
	if maxTasks <= 0 {
		maxTasks = defaultMaxPublishingTasks
	}
	if p.parent.cfg.MaxPublishingPinBytes > 0 {
		return maxTasks, p.parent.cfg.MaxPublishingPinBytes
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

func (p *overlaybdArtifactProvider) reservePublishingPinBudget(pinBytes int64) (func(), bool) {
	if pinBytes < 0 {
		pinBytes = 0
	}
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	maxTasks, maxBytes := p.publishingPinLimits()
	if maxBytes <= 0 || p.publishingTasks >= maxTasks || p.publishingPinnedBytes+pinBytes > maxBytes {
		return nil, false
	}
	p.publishingTasks++
	p.publishingPinnedBytes += pinBytes
	released := false
	return func() {
		p.publishingMu.Lock()
		defer p.publishingMu.Unlock()
		if released {
			return
		}
		released = true
		p.publishingTasks--
		p.publishingPinnedBytes -= pinBytes
	}, true
}

func (p *overlaybdArtifactProvider) overlaybdPushRetryBackoff() (time.Duration, time.Duration) {
	initial := p.parent.cfg.OverlayBDPushRetryInitial
	if initial <= 0 {
		initial = defaultOCIPushRetryInitialBackoff
	}
	maxDelay := p.parent.cfg.OverlayBDPushRetryMax
	if maxDelay <= 0 {
		maxDelay = defaultOCIPushRetryMaxBackoff
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	return initial, maxDelay
}

func (p *overlaybdArtifactProvider) detachedPublishCeiling() time.Duration {
	if p.parent.cfg.OverlayBDPublishMaxDuration > 0 {
		return p.parent.cfg.OverlayBDPublishMaxDuration
	}
	return defaultDetachedPublishTimeout
}

func (p *overlaybdArtifactProvider) postPublishPinExpiry() time.Duration {
	if p.parent.cfg.PostPublishPinTTL > 0 {
		return p.parent.cfg.PostPublishPinTTL
	}
	return defaultPostPublishPinTTL
}

func (p *overlaybdArtifactProvider) finalizePostPublishPin(ctx context.Context, snapshotID, staging string, record persistedPublishTask, release func()) {
	record.PublishedRemotely = true
	if writeErr := writePublishTaskAtomic(staging, record); writeErr != nil {
		klog.FromContext(ctx).Error(writeErr, "failed to persist PublishedRemotely state; skipping staging prune",
			"provider", ArtifactProviderOCI, "snapshotID", snapshotID, "staging", staging)
	} else {
		prunePostPublishStaging(staging)
	}
	p.retainPublishingPin(snapshotID, staging, release)
}

func (p *overlaybdArtifactProvider) retainPublishingPin(snapshotID, staging string, release func()) {
	ttl := p.postPublishPinExpiry()
	p.publishingMu.Lock()
	if prev, exists := p.retainedPins[snapshotID]; exists {
		if prev.timer != nil {
			prev.timer.Stop()
		}
		if prev.release != nil {
			p.publishingMu.Unlock()
			prev.release()
			p.publishingMu.Lock()
		}
	}
	var timer *time.Timer
	if ttl > 0 {
		timer = time.AfterFunc(ttl, func() {
			p.expireRetainedPin(snapshotID, staging)
		})
	}
	p.retainedPins[snapshotID] = retainedPublishingPin{
		staging: staging,
		release: release,
		timer:   timer,
	}
	p.publishingMu.Unlock()
}

func (p *overlaybdArtifactProvider) expireRetainedPin(snapshotID, staging string) {
	p.publishingMu.Lock()
	entry, ok := p.retainedPins[snapshotID]
	if !ok || entry.staging != staging {
		p.publishingMu.Unlock()
		return
	}
	delete(p.retainedPins, snapshotID)
	p.publishingMu.Unlock()
	if staging != "" {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := p.cleanupSnapshotStaging(cleanupCtx, staging); err != nil {
			klog.ErrorS(err, "expired OverlayBD publishing pin staging cleanup failed", "snapshotID", snapshotID, "staging", staging)
		}
	}
	if entry.release != nil {
		entry.release()
	}
}

func (p *overlaybdArtifactProvider) releaseRetainedPin(snapshotID string) []string {
	p.publishingMu.Lock()
	entry, ok := p.retainedPins[snapshotID]
	if ok {
		delete(p.retainedPins, snapshotID)
	}
	pending, hasPending := p.pendingPublishes[snapshotID]
	if hasPending {
		delete(p.pendingPublishes, snapshotID)
	}
	p.publishingMu.Unlock()
	var stagings []string
	if ok {
		if entry.staging != "" {
			stagings = append(stagings, entry.staging)
		}
		if entry.timer != nil {
			entry.timer.Stop()
		}
		if entry.release != nil {
			entry.release()
		}
	}
	if hasPending {
		if pending.staging != "" {
			stagings = append(stagings, pending.staging)
		}
		if pending.releaseBudget != nil {
			pending.releaseBudget()
		}
	}
	return stagings
}

func (p *overlaybdArtifactProvider) hasRetainedPin(snapshotID string) bool {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	_, ok := p.retainedPins[snapshotID]
	return ok
}

func (p *overlaybdArtifactProvider) cleanupSnapshotStaging(ctx context.Context, staging string) error {
	if _, err := os.Stat(filepath.Join(staging, ".pack-resources-active")); err == nil {
		args := append(p.fsbArgs(overlaybdPlainHTTP()), "--build-work-dir", filepath.Join(staging, "pack-work"), "cleanup-pack", "--bundle-dir", staging)
		if output, err := p.runFSBVM(ctx, args, nil); err != nil {
			return fmt.Errorf("recover checkpoint pack resources: %w: %s", err, strings.TrimSpace(string(output)))
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(staging)
}

func readFSBVMState(home string) (fsbVMSandboxState, error) {
	statePath := filepath.Join(home, "state.json")
	raw, err := os.ReadFile(statePath)
	if err != nil {
		return fsbVMSandboxState{}, err
	}
	var state fsbVMSandboxState
	if err := json.Unmarshal(raw, &state); err != nil {
		return fsbVMSandboxState{}, fmt.Errorf("parse fsb-vm state %q: %w", statePath, err)
	}
	return state, nil
}

func validateFSBVMStateForSandbox(state fsbVMSandboxState, sandboxID string) error {
	if state.SandboxID != "" && state.SandboxID != sandboxID {
		return fmt.Errorf("fsb-vm state belongs to sandbox %q, want %q", state.SandboxID, sandboxID)
	}
	return nil
}
