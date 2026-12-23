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
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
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
// <ociRoot>/sandboxes/<sandboxUID>/state.json.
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

type ociTrackedAttachment struct {
	identity   fastletapi.SandboxIdentity
	sourceRef  string
	home       string
	rootfsPath string
	rootfsCfg  string
}

type provisionalPackState int

const (
	provisionalPackInProgress provisionalPackState = iota
	provisionalPackReady
	provisionalPackFailed
)

type provisionalPackEntry struct {
	snapshotID        string
	provisionalRef    string
	provisionalDigest string
	state             provisionalPackState
	packedRef         string
	packedDigest      string
	err               error
	readyCh           chan struct{}
}

type pinBudgetReservation struct {
	provider *ociArtifactProvider
	bytes    int64
	released bool
}

func (r *pinBudgetReservation) Adjust(newBytes int64) {
	if r == nil || r.provider == nil {
		return
	}
	if newBytes < 0 {
		newBytes = 0
	}
	p := r.provider
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	if r.released {
		return
	}
	p.publishingPinnedBytes += newBytes - r.bytes
	if p.publishingPinnedBytes < 0 {
		p.publishingPinnedBytes = 0
	}
	r.bytes = newBytes
}

func (r *pinBudgetReservation) Release() {
	if r == nil || r.provider == nil {
		return
	}
	p := r.provider
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	if r.released {
		return
	}
	r.released = true
	p.publishingTasks--
	p.publishingPinnedBytes -= r.bytes
	if p.publishingPinnedBytes < 0 {
		p.publishingPinnedBytes = 0
	}
}

type pendingOCIPublish struct {
	staging             string
	snapshotID          string
	artifactsDir        string
	publication         ociPublication
	destPlainHTTP       bool
	credentials         ocitemplate.CredentialFunc
	pushOptions         []ocitemplate.RepositoryOption
	prepared            *ocitemplate.PreparedPublish
	taskRecord          persistedPublishTask
	localConsumable     bool
	provisional         bool
	provisionalWaitPush bool
	provisionalEntry    *provisionalPackEntry
	rawManifest         []byte
	doc                 artifacts.VMManifest
	artifact            directvm.BootArtifact
	budget              *pinBudgetReservation
	producedMode        fastletapi.SnapshotMode
	resourceLimits      *fastletapi.SandboxResourceVector
	dirtyCapture        *dirtyCaptureMeta
	snapVsizeBytes      int64
}

type ociArtifactProvider struct {
	parent *ArtifactStore

	mu          sync.Mutex
	attachments map[string]ociTrackedAttachment

	// cachePinSem serializes local fsb-vm cache-checkpoint calls within this
	// Fastlet so concurrent pauses do not spawn overlapping cache-checkpoint
	// processes against the node blob-cache lock.
	cachePinSem chan struct{}

	// uploadSem bounds active background OCI PushPrepared uploads within this
	// Fastlet so bursty pauses do not starve foreground fsb-vm pack disk I/O or
	// saturate the registry while MaxPublishingTasks still admits queued pins.
	uploadSem chan struct{}

	// packSem bounds concurrent background fsb-vm pack executions so bursts of
	// provisional PauseSandbox calls do not thrash CPU/IO or exhaust StateRoot.
	packSem chan struct{}

	// deleteSem bounds concurrent fsb-vm delete executions so burst sandbox
	// teardowns cannot flood the Fastlet container cgroup with short-lived Go
	// subprocesses or overwhelm overlaybd-ublkd.
	deleteSem chan struct{}

	publishingMu          sync.Mutex
	publishingTasks       int
	publishingPinnedBytes int64
	flushingDelayedTasks  int
	flushingDelayedBytes  int64
	draining              bool
	delayedUploads        []*delayedOCIUpload
	pendingPublishes      map[string]*pendingOCIPublish
	recoveredPublishes    map[string]*recoveredOCIPublish
	retainedPins          map[string]retainedPublishingPin
	retainedHandles       map[string]retainedPublishedHandle
	provisionalPacks      map[string]*provisionalPackEntry
}

type delayedOCIUpload struct {
	snapshotID        string
	pinBytes          int64
	flushCh           chan struct{}
	flushOnce         sync.Once
	reason            string
	accountedFlushing bool
}

func (d *delayedOCIUpload) flush(reason string) bool {
	flushed := false
	d.flushOnce.Do(func() {
		d.reason = reason
		close(d.flushCh)
		flushed = true
	})
	return flushed
}

func resolveMaxConcurrentOCIUploads(configured int) int {
	if configured > 0 {
		return configured
	}
	raw := strings.TrimSpace(os.Getenv(ociMaxConcurrentUploadsEnv))
	if raw == "" {
		return defaultMaxConcurrentOCIUploads
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultMaxConcurrentOCIUploads
	}
	return n
}

func newOCIArtifactProvider(parent *ArtifactStore) *ociArtifactProvider {
	var configuredUploads int
	if parent != nil {
		configuredUploads = parent.cfg.MaxConcurrentOCIUploads
	}
	maxPacks := resolveMaxConcurrentPacks(parent)
	maxDeletes := resolveMaxConcurrentDeletes(parent)
	return &ociArtifactProvider{
		parent:             parent,
		attachments:        make(map[string]ociTrackedAttachment),
		cachePinSem:        make(chan struct{}, 1),
		uploadSem:          make(chan struct{}, resolveMaxConcurrentOCIUploads(configuredUploads)),
		packSem:            make(chan struct{}, maxPacks),
		deleteSem:          make(chan struct{}, maxDeletes),
		pendingPublishes:   make(map[string]*pendingOCIPublish),
		recoveredPublishes: make(map[string]*recoveredOCIPublish),
		retainedPins:       make(map[string]retainedPublishingPin),
		retainedHandles:    make(map[string]retainedPublishedHandle),
		provisionalPacks:   make(map[string]*provisionalPackEntry),
	}
}

func resolveMaxConcurrentPacks(parent *ArtifactStore) int {
	if parent != nil && parent.cfg.MaxConcurrentPacks > 0 {
		return parent.cfg.MaxConcurrentPacks
	}
	if raw := strings.TrimSpace(os.Getenv(ociMaxConcurrentPacksEnv)); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			return parsed
		}
	}
	return defaultMaxConcurrentPacks
}

func resolveMaxConcurrentDeletes(parent *ArtifactStore) int {
	if parent != nil && parent.cfg.MaxConcurrentDeletes > 0 {
		return parent.cfg.MaxConcurrentDeletes
	}
	return defaultMaxConcurrentDeletes
}

func withEnvOverride(base []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(base)+1)
	for _, entry := range base {
		if strings.HasPrefix(entry, prefix) {
			continue
		}
		out = append(out, entry)
	}
	return append(out, prefix+value)
}

func fsbVMMaxProcs(current int) int {
	return max(1, min(current, defaultFSBVMMaxProcs))
}

// newFSBVMCommand pins GOMAXPROCS in the child environment before exec so Go's
// runtime.schedinit never sizes fsb-vm to the Fastlet container's full host CPU
// envelope on high-core ResourceAware nodes.
func newFSBVMCommand(ctx context.Context, args []string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "fsb-vm", args...)
	cmd.Env = withEnvOverride(os.Environ(), "GOMAXPROCS", strconv.Itoa(fsbVMMaxProcs(runtime.GOMAXPROCS(0))))
	return cmd
}

func (p *ociArtifactProvider) runFSBVM(ctx context.Context, args []string, stdin []byte) ([]byte, error) {
	return p.execFSBVM(ctx, args, stdin, nil)
}

// runFSBVMPrivateMounts is only for subcommands whose mounts never outlive the
// fsb-vm process (pack). Mounts Firecracker reads after fsb-vm exits, such as
// the shared read-only snapfiles mount made by create, must stay in the shared
// Fastlet mount namespace.
func (p *ociArtifactProvider) runFSBVMPrivateMounts(ctx context.Context, args []string) ([]byte, error) {
	return p.execFSBVM(ctx, args, nil, isolateMountNamespace)
}

func (p *ociArtifactProvider) execFSBVM(ctx context.Context, args []string, stdin []byte, prepare func(*exec.Cmd)) ([]byte, error) {
	if p.parent.cfg.RunFSBVM != nil {
		return p.parent.cfg.RunFSBVM(ctx, args, stdin)
	}
	cmd := newFSBVMCommand(ctx, args)
	if prepare != nil {
		prepare(cmd)
	}
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	return cmd.CombinedOutput()
}

func (p *ociArtifactProvider) publisher() OCIPublishClient {
	if p.parent.cfg.OCIPublisher != nil {
		return p.parent.cfg.OCIPublisher
	}
	return defaultOCIPublishClient{}
}

func (p *ociArtifactProvider) fsbArgs(plainHTTP bool) []string {
	cfg := p.parent.cfg.Config
	return buildFSBArgs(cfg.StateRoot, p.parent.ociRoot, cfg.VMMDir, cfg.BinaryPath, plainHTTP)
}

func (p *ociArtifactProvider) upperPolicy() upperCopyPolicy {
	if p.parent.cfg.UpperCopyPolicy != nil {
		return *p.parent.cfg.UpperCopyPolicy
	}
	return resolveUpperCopyPolicy(p.parent.cfg.ReflinkQualified)
}

func (p *ociArtifactProvider) sandboxHome(sandboxID string) string {
	return filepath.Join(p.parent.ociRoot, "sandboxes", sandboxID)
}

func (p *ociArtifactProvider) attemptFenceDir() string {
	return filepath.Join(p.parent.ociRoot, "attempts")
}

func (p *ociArtifactProvider) attemptFencePath(sandboxID string) string {
	return filepath.Join(p.attemptFenceDir(), sandboxID+".json")
}

func (p *ociArtifactProvider) writeAttemptFence(identity fastletapi.SandboxIdentity) error {
	if err := os.MkdirAll(p.attemptFenceDir(), 0o700); err != nil {
		return fmt.Errorf("create OCI attempt fence directory: %w", err)
	}
	raw, err := json.Marshal(identity)
	if err != nil {
		return err
	}
	return writeFileAtomicInDir(p.attemptFenceDir(), identity.SandboxUID+".json", raw, 0o600)
}

func (p *ociArtifactProvider) readAttemptFence(sandboxID string) (fastletapi.SandboxIdentity, bool, error) {
	path := p.attemptFencePath(sandboxID)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fastletapi.SandboxIdentity{}, false, nil
	}
	if err != nil {
		return fastletapi.SandboxIdentity{}, false, fmt.Errorf("read OCI attempt fence %q: %w", path, err)
	}
	var identity fastletapi.SandboxIdentity
	if err := json.Unmarshal(raw, &identity); err != nil {
		return fastletapi.SandboxIdentity{}, false, fmt.Errorf("parse OCI attempt fence %q: %w", path, err)
	}
	if identity.SandboxUID == "" || identity.SandboxUID != sandboxID {
		return fastletapi.SandboxIdentity{}, false, fmt.Errorf("OCI attempt fence %q belongs to sandbox %q, want %q", path, identity.SandboxUID, sandboxID)
	}
	return identity, true, nil
}

func (p *ociArtifactProvider) removeAttemptFence(identity fastletapi.SandboxIdentity) error {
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
func (p *ociArtifactProvider) resolve(
	_ context.Context,
	ref string,
	config fastletapi.RuntimeSandboxConfig,
) (directvm.ArtifactRef, error) {
	if err := validateOCISupport(ref); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if isProvisionalOCICheckpointRef(ref) {
		if config.Desired.Restore == nil {
			return directvm.ArtifactRef{}, fmt.Errorf("%w: provisional OCI checkpoint requires restore spec", ErrInvalidConfig)
		}
		if err := validateProvisionalOCICheckpointRef(ref, config.Desired.Restore.ArtifactDigest); err != nil {
			return directvm.ArtifactRef{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return p.resolveProvisionalBoot(ref, config.Desired.Restore.ArtifactDigest)
	}
	if err := validateOCIReference(ref); err != nil {
		return directvm.ArtifactRef{}, err
	}
	if sum := config.Desired.RootfsBootDigest; sum != "" {
		if err := ocitemplate.ValidateDigestReference(ref, sum); err != nil {
			return directvm.ArtifactRef{}, fmt.Errorf("%w: OCI rootfs digest mismatch: %w", ErrInvalidConfig, err)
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
		if parsed, err := registry.ParseReference(strings.TrimPrefix(ref, ocitemplate.Prefix)); err == nil && strings.HasPrefix(parsed.Reference, "sha256:") {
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

func (p *ociArtifactProvider) attach(
	ctx context.Context,
	sandboxID, image string,
	localOnly bool,
	namespace string,
) (rootfs, vmstate, memory string, cred registryconfig.Credential, resultErr error) {
	cfg := p.parent.cfg.Config
	invocation, err := buildOCITemplateInput(
		cfg.StateRoot,
		p.parent.ociRoot,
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

	inputsDir := filepath.Join(p.parent.ociRoot, "inputs")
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
		return "", "", "", cred, fmt.Errorf("OCI sandbox home already exists or is inaccessible: %s", home)
	}

	// Roll back any partial attachment if fsb-vm retained resources on error or
	// if reading state.json fails after create returns.
	defer func() {
		if resultErr != nil {
			rollbackCtx, cancel := context.WithTimeout(context.Background(), ociRollbackTimeout)
			resultErr = errors.Join(resultErr, p.releaseUncheckedRollback(rollbackCtx, sandboxID))
			cancel()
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
		detail := redactOCIRegistryCredential(strings.TrimSpace(string(output)), cred)
		if localOnly && strings.Contains(string(output), fsbLocalArtifactUnavailableMarker) {
			return "", "", "", cred, fmt.Errorf("%w: %w: %s", runtimecontract.ErrLocalArtifactUnavailable, err, detail)
		}
		if detail != "" {
			return "", "", "", cred, fmt.Errorf("attach OCI template: %w: %s", err, detail)
		}
		return "", "", "", cred, fmt.Errorf("attach OCI template: %w", err)
	}

	state, err := readFSBVMState(home)
	if err != nil {
		return "", "", "", cred, err
	}
	if state.Rootfs == nil || state.Rootfs.DevPath == "" {
		return "", "", "", cred, fmt.Errorf("OCI attachment state has no rootfs device")
	}
	return state.Rootfs.DevPath, filepath.Join(home, "mnt", "vmstate.bin"), filepath.Join(home, "mnt", "memfile"), cred, nil
}

// prepare attaches the joint OverlayBD rootfs+snapfiles pair after DirectVM
// has committed Preparing ownership, validates manifest/owner/VMM/compatibility
// constraints, and rolls back via releaseOCI on any validation failure.
func (p *ociArtifactProvider) prepare(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	ref string,
	config fastletapi.RuntimeSandboxConfig,
) (_ directvm.PreparedBoot, resultErr error) {
	if err := validateOCISupport(ref); err != nil {
		return directvm.PreparedBoot{}, err
	}
	var err error
	ref, source, err = p.resolveProvisionalForPrepare(ctx, ref, source, config)
	if err != nil {
		return directvm.PreparedBoot{}, err
	}
	if err := validateOCIReference(ref); err != nil {
		return directvm.PreparedBoot{}, err
	}

	id := attempt.Identity.SandboxUID
	if recorded, exists, fenceErr := p.readAttemptFence(id); fenceErr != nil {
		return directvm.PreparedBoot{}, fenceErr
	} else if exists && !runtimecontract.SameRuntimeIdentity(recorded, attempt.Identity) {
		if _, statErr := os.Stat(p.sandboxHome(id)); statErr == nil {
			return directvm.PreparedBoot{}, fmt.Errorf("%w: OCI attachment %s is owned by a different runtime attempt", directvm.ErrIdentityMismatch, id)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return directvm.PreparedBoot{}, statErr
		}
	}
	if _, err := os.Stat(p.sandboxHome(id)); !errors.Is(err, os.ErrNotExist) {
		return directvm.PreparedBoot{}, fmt.Errorf("OCI sandbox home already exists or is inaccessible: %s", p.sandboxHome(id))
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
		rollbackCtx, cancel := context.WithTimeout(context.Background(), ociRollbackTimeout)
		releaseErr := p.releaseUncheckedRollback(rollbackCtx, id)
		cancel()
		if releaseErr == nil {
			releaseErr = p.removeAttemptFence(attempt.Identity)
		}
		redactedErr := redactOCIRegistryCredential(resultErr.Error(), cred)
		klog.FromContext(ctx).Error(releaseErr, "OCI joint prepare failed; rolled back attachment",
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

	var bootCompat *artifacts.SnapshotCompatibility
	if bootKind == directvm.BootKindRootfsOnly {
		compat := p.parent.bootCompatibility(selectedVMM)
		bootCompat = &compat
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
		bootCompat,
	)

	resolvedSource := buildResolvedOCISource(ref, source.Digest, mode, snapshotResourceLimits(metadata))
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
	p.attachments[id] = ociTrackedAttachment{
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
		PausedVolumes:    pausedVolumeHandlesFromManifest(metadata),
	}, nil
}

func (p *ociArtifactProvider) validatePreparedAttachment(
	ctx context.Context,
	id, ref string,
	config fastletapi.RuntimeSandboxConfig,
) (artifacts.VMManifest, *firecrackervmm.Selection, error) {
	metadata, err := readPreparedOCIMetadata(p.parent.ociRoot, id)
	if err != nil {
		return artifacts.VMManifest{}, nil, err
	}
	selectedVMM, err := p.parent.selectVMM(ctx, metadata.Compatibility.FirecrackerVersion)
	if err != nil {
		return artifacts.VMManifest{}, nil, err
	}
	if err := verifyPreparedOCIVMM(p.parent.ociRoot, id, selectedVMM); err != nil {
		return artifacts.VMManifest{}, nil, err
	}
	if err := validateOCIResumeOwner(metadata, &config); err != nil {
		return artifacts.VMManifest{}, nil, err
	}

	fcCfg := p.parent.cfg.Config
	if sum := config.Desired.RootfsBootDigest; sum != "" {
		if !metadata.IsRootfsOnly() || config.Desired.Restore != nil {
			return artifacts.VMManifest{}, nil, fmt.Errorf("%w: expected a RootfsOnly template", ErrInvalidConfig)
		}
		if err := ocitemplate.ValidateDigestReference(ref, sum); err != nil {
			return artifacts.VMManifest{}, nil, fmt.Errorf("%w: OCI rootfs digest mismatch: %w", ErrInvalidConfig, err)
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

func buildResolvedOCISource(ref, digest string, mode fastletapi.SnapshotMode, limits *fastletapi.SandboxResourceVector) directvm.ArtifactRef {
	if digest == "" {
		if parsed, err := registry.ParseReference(strings.TrimPrefix(ref, ocitemplate.Prefix)); err == nil && strings.HasPrefix(parsed.Reference, "sha256:") {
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
// record under <ociRoot>/sandboxes/<sandboxUID>/state.json and fails closed on
// corrupt state so teardown releases every attached device cleanly.
func (p *ociArtifactProvider) recover(
	ctx context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	prepared *directvm.PreparedBoot,
) error {
	id := attempt.Identity.SandboxUID
	recordedFence, hasFence, fenceErr := p.readAttemptFence(id)
	if fenceErr != nil {
		return fmt.Errorf("recover OCI attachment for %s: %w", id, fenceErr)
	}
	if hasFence && !runtimecontract.SameRuntimeIdentity(recordedFence, attempt.Identity) {
		return fmt.Errorf("%w: OCI attachment %s belongs to a different runtime attempt", directvm.ErrIdentityMismatch, id)
	}
	if prepared == nil {
		return p.recoverUnpersisted(ctx, attempt, source, hasFence)
	}
	return p.recoverPrepared(attempt, source, prepared, hasFence)
}

func (p *ociArtifactProvider) recoverUnpersisted(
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
		return fmt.Errorf("stat OCI sandbox home %q during recovery: %w", home, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("OCI sandbox home %q is not a directory", home)
	}

	state, err := readFSBVMState(home)
	if err != nil {
		return fmt.Errorf("recover unpersisted OCI attachment for %s: %w", id, err)
	}
	if err := validateFSBVMStateForSandbox(state, id); err != nil {
		return fmt.Errorf("recover unpersisted OCI attachment for %s: %w", id, err)
	}

	hasRootfs := state.Rootfs != nil && (state.Rootfs.DevPath != "" || state.Rootfs.Config != "")
	hasSnapfiles := (state.Snapfiles != nil && (state.Snapfiles.DevPath != "" || state.Snapfiles.Config != "")) || state.SharedSnapfiles != ""
	if !hasRootfs && !hasSnapfiles && state.Phase == "" {
		return fmt.Errorf("recover unpersisted OCI attachment for %s: state.json has no device or phase record", id)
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
	p.recordTrackedAttachment(id, ociTrackedAttachment{
		identity:   attempt.Identity,
		sourceRef:  source.Ref,
		home:       home,
		rootfsPath: rootfsPath,
		rootfsCfg:  rootfsCfg,
	})

	klog.FromContext(ctx).Info("recovered unpersisted OCI joint attachment from durable fsb-vm state",
		"sandboxUID", id, "provider", ArtifactProviderOCI, "sourceRef", source.Ref, "digest", source.Digest,
		"rootfsDevice", rootfsPath, "rootfsConfig", rootfsCfg, "phase", state.Phase)
	return nil
}

func (p *ociArtifactProvider) recoverPrepared(
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	prepared *directvm.PreparedBoot,
	hasFence bool,
) error {
	id := attempt.Identity.SandboxUID
	home := p.sandboxHome(id)
	if prepared.AttachedRootDisk == nil || prepared.AttachedRootDisk.Path == "" {
		return fmt.Errorf("%w: prepared OCI boot for %s has no attached root disk", ErrInvalidConfig, id)
	}
	state, err := readFSBVMState(home)
	if err != nil {
		return fmt.Errorf("verify prepared OCI attachment for %s: %w", id, err)
	}
	if err := validateFSBVMStateForSandbox(state, id); err != nil {
		return fmt.Errorf("verify prepared OCI attachment for %s: %w", id, err)
	}
	if state.Rootfs == nil || state.Rootfs.DevPath == "" {
		return fmt.Errorf("verify prepared OCI attachment for %s: durable state has no rootfs device", id)
	}
	if state.Rootfs.DevPath != prepared.AttachedRootDisk.Path {
		return fmt.Errorf("verify prepared OCI attachment for %s: durable rootfs device %q disagrees with prepared %q",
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
	p.recordTrackedAttachment(id, ociTrackedAttachment{
		identity:   attempt.Identity,
		sourceRef:  sourceRef,
		home:       home,
		rootfsPath: state.Rootfs.DevPath,
		rootfsCfg:  state.Rootfs.Config,
	})
	return nil
}

func (p *ociArtifactProvider) recordTrackedAttachment(sandboxID string, attachment ociTrackedAttachment) {
	p.mu.Lock()
	p.attachments[sandboxID] = attachment
	p.mu.Unlock()
}

func (p *ociArtifactProvider) release(ctx context.Context, attempt directvm.VMRef) error {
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
		return fmt.Errorf("stat OCI sandbox home %q: %w", home, statErr)
	}
	// Never run fsb-vm delete on an untracked sandbox directory whose durable
	// attempt ownership has not been verified via PrepareBoot or RecoverBoot.
	if !ok && !hasFence {
		return fmt.Errorf("%w: OCI attachment %s has no durable attempt owner", directvm.ErrIdentityMismatch, id)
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

func (p *ociArtifactProvider) forgetTrackedAttachment(sandboxID string, identity fastletapi.SandboxIdentity) {
	p.mu.Lock()
	if current, exists := p.attachments[sandboxID]; exists && runtimecontract.SameRuntimeIdentity(current.identity, identity) {
		delete(p.attachments, sandboxID)
	}
	p.mu.Unlock()
}

// ociRollbackTimeout bounds best-effort rollback releaseUnchecked calls so a
// failed create cannot compound multiple 90s ublkd dial retry budgets.
const ociRollbackTimeout = 30 * time.Second

func (p *ociArtifactProvider) acquireDeleteSlot(ctx context.Context) error {
	if p.deleteSem == nil {
		return nil
	}
	select {
	case p.deleteSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *ociArtifactProvider) releaseDeleteSlot() {
	if p.deleteSem == nil {
		return
	}
	<-p.deleteSem
}

func (p *ociArtifactProvider) releaseUnchecked(ctx context.Context, sandboxID string) error {
	return p.releaseUncheckedMode(ctx, sandboxID, true)
}

// releaseUncheckedRollback bypasses deleteSem so a create-failure rollback
// under ociRollbackTimeout cannot be starved behind a burst teardown queue.
func (p *ociArtifactProvider) releaseUncheckedRollback(ctx context.Context, sandboxID string) error {
	return p.releaseUncheckedMode(ctx, sandboxID, false)
}

func (p *ociArtifactProvider) releaseUncheckedMode(ctx context.Context, sandboxID string, throttle bool) error {
	home := p.sandboxHome(sandboxID)
	if _, err := os.Stat(home); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("stat OCI sandbox home %q: %w", home, err)
	}
	if throttle {
		if err := p.acquireDeleteSlot(ctx); err != nil {
			return fmt.Errorf("wait for OCI template delete slot: %w", err)
		}
		defer p.releaseDeleteSlot()
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < minDeleteExecRemaining {
			return fmt.Errorf("insufficient remaining budget before fsb-vm delete: %w", context.DeadlineExceeded)
		}
	}
	args := append(p.fsbArgs(ociPlainHTTP()), "delete", sandboxID)
	output, err := p.runFSBVM(ctx, args, nil)
	if err != nil {
		return fmt.Errorf("release OCI template devices: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

func (p *ociArtifactProvider) cutterForBoot(
	_ context.Context,
	attempt directvm.VMRef,
	source directvm.ArtifactRef,
	disk directvm.DiskAttachment,
) (directvm.RootfsCutter, error) {
	id := attempt.Identity.SandboxUID
	home := p.sandboxHome(id)
	state, err := readFSBVMState(home)
	if err != nil {
		return nil, fmt.Errorf("resolve OCI joint rootfs cutter for %s: %w", id, err)
	}
	if err := validateFSBVMStateForSandbox(state, id); err != nil {
		return nil, fmt.Errorf("resolve OCI joint rootfs cutter for %s: %w", id, err)
	}
	if state.Rootfs == nil || state.Rootfs.DevPath == "" {
		return nil, fmt.Errorf("resolve OCI joint rootfs cutter for %s: durable state has no rootfs device", id)
	}
	if disk.Path != "" && state.Rootfs.DevPath != disk.Path {
		return nil, fmt.Errorf("resolve OCI joint rootfs cutter for %s: durable device %q disagrees with disk %q",
			id, state.Rootfs.DevPath, disk.Path)
	}
	return p.newJointCutter(attempt, source), nil
}

func (p *ociArtifactProvider) newJointCutter(attempt directvm.VMRef, source directvm.ArtifactRef) directvm.RootfsCutter {
	return &ociJointRootfsCutter{
		provider: p,
		attempt:  attempt,
		source:   source,
	}
}

type ociJointRootfsCutter struct {
	provider *ociArtifactProvider
	attempt  directvm.VMRef
	source   directvm.ArtifactRef
}

func (c *ociJointRootfsCutter) CutRootFS(ctx context.Context, disk directvm.DiskRef, stagingDir string) (directvm.ArtifactRef, error) {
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
		return directvm.ArtifactRef{}, fmt.Errorf("%w: staging directory is required for OCI rootfs cut", ErrInvalidConfig)
	}
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		return directvm.ArtifactRef{}, fmt.Errorf("create OCI rootfs cut staging %q: %w", stagingDir, err)
	}

	cutFn := captureOCIUpper
	if c.provider.parent.cfg.CutOCIUpper != nil {
		cutFn = c.provider.parent.cfg.CutOCIUpper
	}
	if err := cutFn(context.WithoutCancel(ctx), c.provider.parent.ociRoot, sandboxID, stagingDir, c.provider.upperPolicy()); err != nil {
		return directvm.ArtifactRef{}, fmt.Errorf("cut OCI joint rootfs upper for %s: %w", sandboxID, err)
	}

	upperMetaPath := filepath.Join(stagingDir, ocitemplate.RootfsUpperName)
	digest, err := captureFileHash(upperMetaPath)
	if err != nil {
		return directvm.ArtifactRef{}, fmt.Errorf("hash OCI rootfs upper metadata %q: %w", upperMetaPath, err)
	}
	var sizeBytes int64
	for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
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

func (p *ociArtifactProvider) recordPublishing(ctx context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.BootArtifact{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	if artifact.Kind == fastletapi.SnapshotKindCheckpoint {
		if pending, handled, err := p.tryRecordProvisionalCheckpoint(ctx, artifact); err != nil {
			return directvm.BootArtifact{}, err
		} else if handled {
			p.storePendingPublish(artifact.SnapshotID, pending)
			artifact.Mode = pending.producedMode
			artifact.ResourceLimits = pending.resourceLimits
			artifact.ManifestRef = pending.taskRecord.ProvisionalRef
			artifact.ArtifactDigest = pending.taskRecord.ProvisionalDigest
			artifact.LocalConsumable = true
			return artifact, nil
		}
	}

	pending, err := p.preparePublish(ctx, artifact, artifact.Kind, nil)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	p.storePendingPublish(artifact.SnapshotID, pending)

	artifact.Mode = pending.producedMode
	artifact.ResourceLimits = pending.resourceLimits
	artifact.ManifestRef = pending.prepared.Published.Reference
	artifact.ArtifactDigest = pending.prepared.ArtifactDigest
	artifact.LocalConsumable = pending.localConsumable
	return artifact, nil
}

func (p *ociArtifactProvider) storePendingPublish(snapshotID string, pending *pendingOCIPublish) {
	var prevBudget *pinBudgetReservation
	p.publishingMu.Lock()
	if prev, exists := p.pendingPublishes[snapshotID]; exists {
		prevBudget = prev.budget
	}
	p.pendingPublishes[snapshotID] = pending
	p.publishingMu.Unlock()
	if prevBudget != nil {
		prevBudget.Release()
	}
}

// tryRecordProvisionalCheckpoint decouples fsb-vm pack, PreparePublish, and
// cache-checkpoint from the synchronous PauseSandbox critical path. All
// deterministic pre-flight checks, parent blob pins, budget reservations, and
// .publish-task.json persistence still run synchronously so the background pack
// never races cache eviction and gracefully falls back to synchronous packing
// when publishing budgets are full.
func (p *ociArtifactProvider) tryRecordProvisionalCheckpoint(
	ctx context.Context,
	artifact directvm.BootArtifact,
) (pending *pendingOCIPublish, handled bool, resultErr error) {
	if !provisionalCheckpointEnabled() {
		return nil, false, nil
	}
	if artifact.SnapshotIdentity == nil ||
		artifact.SnapshotIdentity.Sandbox.SandboxUID == "" ||
		artifact.SnapshotIdentity.Sandbox.Namespace == "" {
		return nil, false, nil
	}
	defer func() {
		if resultErr != nil {
			p.cleanupDirectSpillDir(artifact.StateFiles)
		}
	}()

	raw, doc, manifestModified, err := loadOCIPublishManifest(artifact, fastletapi.SnapshotKindCheckpoint, nil)
	if err != nil {
		return nil, false, err
	}
	if doc.IsRootfsOnly() {
		return nil, false, nil
	}
	artifactsDir := filepath.Join(artifact.StagingDir, "artifacts", "snapshot_"+artifact.SnapshotID)
	if !manifestModified {
		if _, statErr := os.Stat(filepath.Join(artifactsDir, "manifest", "index.json")); statErr == nil {
			// Already packed on disk (e.g. idempotent retry); reuse via synchronous preparePublish.
			return nil, false, nil
		}
	} else {
		if err := invalidateStagedOCIPack(artifact.StagingDir, artifact.SnapshotID); err != nil {
			return nil, false, err
		}
	}

	publication, credentials, destPlainHTTP, err := p.resolveOCIPublication(artifact, doc)
	if err != nil {
		return nil, false, err
	}
	if err := ensureOCIPackOwner(artifact.StagingDir, p.parent.cfg.PodUID, artifact, nil); err != nil {
		return nil, false, err
	}

	pinBytes := provisionalPinBytes(artifact)
	budget, budgetOK := p.reservePublishingPinBudget(pinBytes)
	if !budgetOK {
		return nil, false, nil
	}

	if err := pinProvisionalRootfsParents(ctx, p.parent.cfg.Config.StateRoot, artifact.StagingDir); err != nil {
		klog.FromContext(ctx).Error(err, "provisional rootfs parent pin failed; falling back to synchronous pack",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID)
		budget.Release()
		return nil, false, nil
	}
	if err := pinProvisionalSnapfilesParents(ctx, p.parent.cfg.Config.StateRoot, artifact.StagingDir); err != nil {
		klog.FromContext(ctx).Error(err, "provisional snapfiles parent pin failed; falling back to synchronous pack",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID)
		_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentRootfsPinsDirName))
		budget.Release()
		return nil, false, nil
	}

	var dirtyCapture *dirtyCaptureMeta
	if meta, ok, metaErr := readDirtyCaptureMeta(artifact.StagingDir); metaErr != nil {
		klog.FromContext(ctx).Error(metaErr, "failed to read dirty capture metadata; skipping live baseline advance",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "staging", artifact.StagingDir)
	} else if ok {
		dirtyCapture = &meta
	}

	provRef := provisionalCheckpointRef(p.parent.cfg.PodUID, publication.destination)
	provDigest := artifacts.SHA256Of(raw)
	resourceLimits := artifact.ResourceLimits
	if resourceLimits == nil {
		resourceLimits = snapshotResourceLimits(doc)
	}
	var vmstatePath, memoryPath string
	if artifact.StateFiles != nil {
		vmstatePath = artifact.StateFiles.StatePath
		memoryPath = artifact.StateFiles.MemoryPath
	}

	taskRecord := persistedPublishTask{
		Stage:             publishTaskStageProvisionalStaged,
		Identity:          *artifact.SnapshotIdentity,
		SnapshotID:        artifact.SnapshotID,
		Kind:              fastletapi.SnapshotKindCheckpoint,
		Mode:              fastletapi.SnapshotModeFull,
		ProducerPodUID:    p.parent.cfg.PodUID,
		Destination:       publication.destination,
		Source:            publication.source,
		PlainHTTP:         destPlainHTTP,
		SizeBytes:         artifact.SizeBytes,
		PinBytes:          pinBytes,
		ArtifactDigest:    provDigest,
		ProvisionalRef:    provRef,
		ProvisionalDigest: provDigest,
		VMStatePath:       vmstatePath,
		MemoryPath:        memoryPath,
		ResourceLimits:    resourceLimits,
		DirtyCapture:      dirtyCapture,
	}
	if writeErr := writePublishTaskAtomic(artifact.StagingDir, taskRecord); writeErr != nil {
		klog.FromContext(ctx).Error(writeErr, "persist provisional .publish-task.json failed; falling back to synchronous pack",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "staging", artifact.StagingDir)
		_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentRootfsPinsDirName))
		_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentBlobPinsDirName))
		budget.Release()
		return nil, false, nil
	}

	var pushOptions []ocitemplate.RepositoryOption
	if destPlainHTTP {
		pushOptions = append(pushOptions, ocitemplate.WithPlainHTTP(true))
	}

	provEntry := p.registerProvisionalPacking(artifact.SnapshotID, provRef, provDigest)
	return &pendingOCIPublish{
		staging:          artifact.StagingDir,
		snapshotID:       artifact.SnapshotID,
		artifactsDir:     artifactsDir,
		publication:      publication,
		destPlainHTTP:    destPlainHTTP,
		credentials:      credentials,
		pushOptions:      pushOptions,
		taskRecord:       taskRecord,
		localConsumable:  true,
		provisional:      true,
		provisionalEntry: provEntry,
		rawManifest:      raw,
		doc:              doc,
		artifact:         artifact,
		budget:           budget,
		producedMode:     fastletapi.SnapshotModeFull,
		resourceLimits:   resourceLimits,
		dirtyCapture:     dirtyCapture,
	}, true, nil
}

func (p *ociArtifactProvider) publishTemplate(
	ctx context.Context,
	templateName string,
	artifact directvm.BootArtifact,
) (_ directvm.ArtifactRef, resultErr error) {
	defer func() {
		if resultErr != nil {
			p.cleanupDirectSpillDir(artifact.StateFiles)
		}
	}()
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

func (p *ociArtifactProvider) publishCheckpoint(
	ctx context.Context,
	owner artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (_ directvm.ArtifactRef, resultErr error) {
	enteredFinish := false
	defer func() {
		// Once finishPublish starts, it owns spillDir lifetime (keeping spillDir
		// intact on ErrFastletShutdown or if retaining a failed handle falls back
		// to preserving the existing provisional_staged record on ENOSPC).
		if !enteredFinish && resultErr != nil && !errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			p.cleanupDirectSpillDir(artifact.StateFiles)
		}
	}()
	if artifact.StagingDir == "" || artifact.SnapshotID == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: stagingDir and snapshotID are required", ErrInvalidConfig)
	}
	_, _, ownerModified, err := ensureCheckpointOwnerInManifest(artifact.StagingDir, owner)
	if err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	}
	_, _, volsModified, err := ensurePausedVolumesInManifest(artifact.StagingDir, artifact.PausedVolumes)
	if err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	}
	_, _, stateModified, err := syncCarriedStateFilesInManifest(artifact.StagingDir)
	if err != nil {
		p.discardPending(artifact.SnapshotID)
		return directvm.ArtifactRef{}, err
	}
	if ownerModified || volsModified || stateModified {
		p.discardPending(artifact.SnapshotID)
		// Stamping platform.checkpoint or refreshing platform.stateFiles mutates
		// manifest.json; drop any packed snapfiles/pins built from the earlier manifest.
		if err := invalidateStagedOCIPack(artifact.StagingDir, artifact.SnapshotID); err != nil {
			return directvm.ArtifactRef{}, err
		}
	}
	artifact.Kind = fastletapi.SnapshotKindCheckpoint
	enteredFinish = true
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
			return fmt.Errorf("invalidate stale OCI pack artifact %q: %w", target, err)
		}
	}
	return nil
}

func (p *ociArtifactProvider) preparePublish(
	ctx context.Context,
	artifact directvm.BootArtifact,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
) (pending *pendingOCIPublish, resultErr error) {
	defer func() {
		if resultErr != nil {
			_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentRootfsPinsDirName))
			_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentBlobPinsDirName))
			p.cleanupDirectSpillDir(artifact.StateFiles)
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
	// Pin locally cached rootfs and snapfiles parent lowers before packing and
	// uploading so derived SandboxSnapshots and budget-degraded (LocalConsumable=false)
	// checkpoints keep local-only layers from canceled parent checkpoints at
	// st_nlink >= 2 even if the source VM exits before PushPrepared finishes.
	if err := pinProvisionalRootfsParents(ctx, p.parent.cfg.Config.StateRoot, artifact.StagingDir); err != nil {
		return nil, fmt.Errorf("pin OCI rootfs parent lowers: %w", err)
	}
	if err := pinProvisionalSnapfilesParents(ctx, p.parent.cfg.Config.StateRoot, artifact.StagingDir); err != nil {
		return nil, fmt.Errorf("pin OCI snapfiles parent lowers: %w", err)
	}
	artifactsDir := filepath.Join(artifact.StagingDir, "artifacts", "snapshot_"+artifact.SnapshotID)
	if err := p.ensurePackedSnapshot(ctx, artifact, doc, artifactsDir, destPlainHTTP, false); err != nil {
		return nil, err
	}

	var pushOptions []ocitemplate.RepositoryOption
	if destPlainHTTP {
		pushOptions = append(pushOptions, ocitemplate.WithPlainHTTP(true))
	}

	pinBytes := publishingPinBytes(artifactsDir, artifact.SizeBytes)
	budget, budgetOK := p.reservePublishingPinBudget(pinBytes)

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
		if budget != nil {
			budget.Release()
		}
		return nil, fmt.Errorf("prepare OCI snapshot publish: %w", err)
	}

	var dirtyCapture *dirtyCaptureMeta
	if meta, ok, metaErr := readDirtyCaptureMeta(artifact.StagingDir); metaErr != nil {
		klog.FromContext(ctx).Error(metaErr, "failed to read dirty capture metadata; skipping live baseline advance",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "staging", artifact.StagingDir)
	} else if ok {
		dirtyCapture = &meta
	}
	snapVsizeBytes := readPackedSnapfilesVirtualSize(artifact.StagingDir, artifactsDir)

	localConsumable, taskRecord := p.pinAndPersistPublishTask(
		ctx, artifact, kind, owner, producedMode, publication, destPlainHTTP, pinBytes, resourceLimits, prepared, budgetOK, dirtyCapture, snapVsizeBytes,
	)
	if !localConsumable && budget != nil {
		budget.Release()
		budget = nil
	}
	if localConsumable {
		// Once packed_pinned .cache-pins is durable, it owns pins for all
		// required local blobs, superseding the staging parent-pin directories.
		_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentRootfsPinsDirName))
		_ = os.RemoveAll(filepath.Join(artifact.StagingDir, parentBlobPinsDirName))
		p.advanceDirtyBaselineForSnapshot(
			ctx, artifact.StagingDir, artifactsDir, artifact.SnapshotID, producedMode, prepared.Published, snapVsizeBytes, dirtyCapture, false,
		)
	}

	return &pendingOCIPublish{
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
		budget:          budget,
		producedMode:    producedMode,
		resourceLimits:  resourceLimits,
		dirtyCapture:    dirtyCapture,
		snapVsizeBytes:  snapVsizeBytes,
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
		_, _, volsModified, err := ensurePausedVolumesInManifest(artifact.StagingDir, artifact.PausedVolumes)
		if err != nil {
			return nil, artifacts.VMManifest{}, false, err
		}
		modified = modified || volsModified
	}
	raw, doc, stateModified, err := syncCarriedStateFilesInManifest(artifact.StagingDir)
	if err != nil {
		return nil, artifacts.VMManifest{}, false, err
	}
	return raw, doc, modified || stateModified, nil
}

func (p *ociArtifactProvider) resolveOCIPublication(
	artifact directvm.BootArtifact,
	doc artifacts.VMManifest,
) (ociPublication, ocitemplate.CredentialFunc, bool, error) {
	sourceRef := p.resolvePublicationSource(artifact, doc)
	destination, err := checkpointDestinationForSource(sourceRef, artifact.SnapshotID)
	if err != nil {
		return ociPublication{}, nil, false, err
	}
	if sourceRef == "" {
		sourceRef = ocitemplate.Prefix + strings.TrimPrefix(destination, ocitemplate.Prefix)
	}
	publication := ociPublication{source: sourceRef, destination: destination}
	credentials, destPlainHTTP, err := resolveOCIPublicationProtocolWithProvider(publication, p.parent.cfg.RegistryProvider)
	if err != nil {
		return ociPublication{}, nil, false, err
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
		return fmt.Errorf("%w: OCI pack requires fastletPodUID for NodeJanitor orphan reclamation", ErrInvalidConfig)
	}
	if podUID != "" && packOwner.FastletPodUID != podUID {
		return fmt.Errorf("%w: OCI pack owner pod %q does not match pod %q", directvm.ErrIdentityMismatch, packOwner.FastletPodUID, podUID)
	}
	return persistSnapshotOwner(stagingDir, packOwner)
}

func (p *ociArtifactProvider) ensurePackedSnapshot(
	ctx context.Context,
	artifact directvm.BootArtifact,
	doc artifacts.VMManifest,
	artifactsDir string,
	destPlainHTTP bool,
	keepSpill bool,
) error {
	_, err := os.Stat(filepath.Join(artifactsDir, "manifest", "index.json"))
	if errors.Is(err, os.ErrNotExist) {
		return p.packSnapshot(ctx, artifact, doc, destPlainHTTP, keepSpill)
	}
	if err != nil {
		return fmt.Errorf("stat packed OCI artifacts %q: %w", artifactsDir, err)
	}
	return nil
}

func (p *ociArtifactProvider) pinAndPersistPublishTask(
	ctx context.Context,
	artifact directvm.BootArtifact,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
	producedMode fastletapi.SnapshotMode,
	publication ociPublication,
	destPlainHTTP bool,
	pinBytes int64,
	resourceLimits *fastletapi.SandboxResourceVector,
	prepared *ocitemplate.PreparedPublish,
	budgetOK bool,
	dirtyCapture *dirtyCaptureMeta,
	snapVsizeBytes int64,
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
		Stage:                     publishTaskStagePackedPinned,
		Identity:                  snapIdentity,
		SnapshotID:                artifact.SnapshotID,
		Kind:                      kind,
		Mode:                      producedMode,
		TemplateName:              artifact.TemplateName,
		ProducerPodUID:            p.parent.cfg.PodUID,
		Destination:               publication.destination,
		Source:                    publication.source,
		PlainHTTP:                 destPlainHTTP,
		SizeBytes:                 artifact.SizeBytes,
		PinBytes:                  pinBytes,
		ArtifactDigest:            prepared.ArtifactDigest,
		ResourceLimits:            resourceLimits,
		Published:                 prepared.Published,
		DirtyCapture:              dirtyCapture,
		SnapfilesVirtualSizeBytes: snapVsizeBytes,
	}
	if writeErr := writePublishTaskAtomic(artifact.StagingDir, taskRecord); writeErr != nil {
		klog.FromContext(ctx).Error(writeErr, "persist .publish-task.json failed; degrading to LocalConsumable=false",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "staging", artifact.StagingDir)
		_ = os.RemoveAll(pinDir)
		return false, persistedPublishTask{}
	}
	return true, taskRecord
}

func (p *ociArtifactProvider) finishPublish(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (directvm.ArtifactRef, error) {
	pending, err := p.takeOrPreparePendingPublish(ctx, kind, owner, artifact)
	if err != nil {
		if !errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			p.cleanupDirectSpillDir(artifact.StateFiles)
		}
		return directvm.ArtifactRef{}, err
	}

	budget := pending.budget
	preserveStaging := false
	defer func() {
		if preserveStaging {
			return
		}
		p.cleanupFailedPublishStaging(ctx, pending.snapshotID, pending.staging, pending.provisionalEntry != nil, budget)
	}()

	if pending.provisional {
		if err := p.materializeProvisionalPublish(ctx, pending, owner); err != nil {
			preserveStaging, budget = p.handleProvisionalMaterializeFailure(ctx, pending, budget, err)
			klog.FromContext(ctx).Error(err, "firecracker OCI provisional checkpoint pack failed",
				"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "kind", kind)
			return directvm.ArtifactRef{}, err
		}
	}

	releaseFlushing, pushErr := p.waitCheckpointUploadDelay(ctx, pending, kind)
	if releaseFlushing != nil {
		defer releaseFlushing()
	}
	if pushErr == nil {
		pushErr = p.pushPreparedWithRetry(ctx, pending, kind)
	}
	if pushErr != nil {
		if pending.provisionalEntry != nil {
			failErr := pushErr
			if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
				failErr = runtimecontract.ErrFastletShutdown
			}
			p.failProvisionalPack(pending.snapshotID, pending.provisionalEntry, failErr)
		}
		if pending.localConsumable && errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			preserveStaging = true
			budget = releaseBudgetOnce(budget)
		} else if pending.localConsumable && kind == fastletapi.SnapshotKindCheckpoint && !errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled) {
			if retained, _ := p.retainFailedCheckpointHandle(ctx, artifact.SnapshotID, pending.staging, pending.taskRecord, pushErr); retained {
				preserveStaging = true
				budget = releaseBudgetOnce(budget)
			}
		}
		klog.FromContext(ctx).Error(pushErr, "firecracker OCI artifact publish failed",
			"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "kind", kind, "mode", pending.producedMode,
			"sourceRef", pending.prepared.Published.Reference, "digest", pending.prepared.ArtifactDigest)
		return directvm.ArtifactRef{}, fmt.Errorf("publish OCI snapshot: %w", pushErr)
	}
	if pending.provisionalEntry != nil {
		p.completeProvisionalPack(pending.snapshotID, pending.provisionalEntry, pending.prepared.Published.Reference, pending.prepared.ArtifactDigest)
	}
	pending.taskRecord.ProvisionalWaitPush = false

	releaseFn := budgetReleaseFunc(budget)
	preserveStaging, err = p.completePublishedOCI(ctx, kind, owner, artifact, pending, &releaseFn)
	if releaseFn == nil {
		budget = nil
	}
	if err != nil {
		return directvm.ArtifactRef{}, err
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

func (p *ociArtifactProvider) takeOrPreparePendingPublish(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
) (*pendingOCIPublish, error) {
	pending := p.popPending(artifact.SnapshotID)
	if pending != nil && pending.staging != artifact.StagingDir {
		if pending.provisionalEntry != nil {
			p.failProvisionalPack(pending.snapshotID, pending.provisionalEntry, runtimecontract.ErrLocalArtifactUnavailable)
		}
		releaseBudgetOnce(pending.budget)
		pending = nil
	}
	if pending != nil {
		return pending, nil
	}
	return p.preparePublish(ctx, artifact, kind, owner)
}

func (p *ociArtifactProvider) cleanupFailedPublishStaging(ctx context.Context, snapshotID, staging string, forgetProvisional bool, budget *pinBudgetReservation) {
	if forgetProvisional {
		p.forgetProvisionalPack(snapshotID)
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.cleanupSnapshotStaging(cleanupCtx, staging); err != nil {
		klog.FromContext(ctx).Error(err, "OCI staging cleanup failed; retained for recovery",
			"provider", ArtifactProviderOCI, "snapshotID", snapshotID, "staging", staging)
	}
	releaseBudgetOnce(budget)
}

func (p *ociArtifactProvider) handleProvisionalMaterializeFailure(
	ctx context.Context,
	pending *pendingOCIPublish,
	budget *pinBudgetReservation,
	err error,
) (preserveStaging bool, remaining *pinBudgetReservation) {
	if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
		p.failProvisionalPack(pending.snapshotID, pending.provisionalEntry, runtimecontract.ErrFastletShutdown)
		return true, releaseBudgetOnce(budget)
	}
	p.failProvisionalPack(pending.snapshotID, pending.provisionalEntry, err)
	if pending.taskRecord.Kind == fastletapi.SnapshotKindCheckpoint && !errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled) {
		retained, persistedFailed := p.retainFailedCheckpointHandle(ctx, pending.snapshotID, pending.staging, pending.taskRecord, err)
		// Only delete spill files once the failed ownership handle is durable;
		// if writing the failed handle fails (e.g. ENOSPC), the previous
		// provisional_staged record remains on disk and still references spillDir.
		if persistedFailed {
			p.cleanupDirectSpillDir(pending.artifact.StateFiles)
		}
		if retained {
			return true, releaseBudgetOnce(budget)
		}
	}
	p.cleanupDirectSpillDir(pending.artifact.StateFiles)
	return false, budget
}

func releaseBudgetOnce(budget *pinBudgetReservation) *pinBudgetReservation {
	if budget != nil {
		budget.Release()
	}
	return nil
}

func budgetReleaseFunc(budget *pinBudgetReservation) func() {
	if budget == nil {
		return nil
	}
	return budget.Release
}

func (p *ociArtifactProvider) materializeProvisionalPublish(
	ctx context.Context,
	pending *pendingOCIPublish,
	owner *artifacts.CheckpointOwner,
) error {
	releasePackSlot, err := p.acquirePackSlot(ctx)
	if err != nil {
		return err
	}
	defer releasePackSlot()

	// Keep spillDir intact until packed_pinned .publish-task.json is durable so
	// a crash or shutdown during PreparePublish or cache-checkpoint can still
	// recover provisional_staged from the spill files on restart.
	if err := p.ensurePackedSnapshot(ctx, pending.artifact, pending.doc, pending.artifactsDir, pending.destPlainHTTP, true); err != nil {
		return err
	}
	prepared, err := p.publisher().PreparePublish(
		ctx,
		pending.artifactsDir,
		pending.publication.destination,
		pending.rawManifest,
		pending.credentials,
		filepath.Join(p.parent.cfg.Config.StateRoot, "oci/blobs"),
		pending.pushOptions...,
	)
	if err != nil {
		return fmt.Errorf("prepare OCI snapshot publish: %w", err)
	}
	pinDir := filepath.Join(pending.staging, ".cache-pins")
	namespace := pending.taskRecord.Identity.Namespace
	if namespace == "" && owner != nil {
		namespace = owner.Namespace
	}
	if pinErr := p.cacheCheckpointWithPin(ctx, pending.staging, pending.snapshotID, prepared.Published, pinDir, namespace); pinErr != nil {
		_ = os.RemoveAll(pinDir)
		return pinErr
	}

	actualPinBytes := publishingPinBytes(pending.artifactsDir, pending.artifact.SizeBytes)
	if pending.budget != nil {
		pending.budget.Adjust(actualPinBytes)
	}
	snapVsizeBytes := readPackedSnapfilesVirtualSize(pending.staging, pending.artifactsDir)

	waitPush := !prepared.LocalConsumable
	pending.taskRecord.Stage = publishTaskStagePackedPinned
	pending.taskRecord.PinBytes = actualPinBytes
	pending.taskRecord.ArtifactDigest = prepared.ArtifactDigest
	pending.taskRecord.Published = prepared.Published
	pending.taskRecord.ProvisionalWaitPush = waitPush
	pending.taskRecord.SnapfilesVirtualSizeBytes = snapVsizeBytes
	pending.taskRecord.VMStatePath = ""
	pending.taskRecord.MemoryPath = ""
	if writeErr := writePublishTaskAtomic(pending.staging, pending.taskRecord); writeErr != nil {
		return fmt.Errorf("persist packed_pinned publish task: %w", writeErr)
	}

	// Spill files and parent lower pins are superseded once packed_pinned is durable.
	p.cleanupDirectSpillDir(pending.artifact.StateFiles)
	_ = os.RemoveAll(filepath.Join(pending.staging, parentRootfsPinsDirName))
	_ = os.RemoveAll(filepath.Join(pending.staging, parentBlobPinsDirName))

	pending.prepared = prepared
	pending.snapVsizeBytes = snapVsizeBytes
	pending.provisional = false
	pending.provisionalWaitPush = waitPush

	// When inherited layers are neither cached locally nor yet in the destination
	// repository (prepared.LocalConsumable == false), keep provisionalEntry in
	// progress until PushPrepared makes every layer reachable.
	if !waitPush {
		p.completeProvisionalPack(pending.snapshotID, pending.provisionalEntry, prepared.Published.Reference, prepared.ArtifactDigest)
		p.advanceDirtyBaselineForSnapshot(
			ctx, pending.staging, pending.artifactsDir, pending.snapshotID, pending.producedMode, prepared.Published, snapVsizeBytes, pending.dirtyCapture, false,
		)
	}
	return nil
}

func (p *ociArtifactProvider) packSnapshot(ctx context.Context, artifact directvm.BootArtifact, doc artifacts.VMManifest, destPlainHTTP, keepSpill bool) (packErr error) {
	if !doc.IsRootfsOnly() && !keepSpill {
		defer func() {
			// Keep spillDir intact on graceful Fastlet shutdown so same-Pod
			// restart recovery can re-run pack for provisional_staged tasks.
			if packErr != nil && errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
				return
			}
			p.cleanupDirectSpillDir(artifact.StateFiles)
		}()
	}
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
	output, err := p.runFSBVMPrivateMounts(ctx, args)
	if err != nil {
		return fmt.Errorf("package OCI snapshot: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

func (p *ociArtifactProvider) notifySpillFreed() {
	if p != nil && p.parent != nil && p.parent.cfg.OnSpillFreed != nil {
		p.parent.cfg.OnSpillFreed()
	}
}

func (p *ociArtifactProvider) cleanupDirectSpillDir(stateFiles *directvm.VMStateFiles) {
	if cleanupDirectSpillDir(stateFiles) {
		p.notifySpillFreed()
	}
}

func (p *ociArtifactProvider) cleanupSnapshotSpillForID(snapshotID string) {
	if cleanupSnapshotSpillForID(snapshotID) {
		p.notifySpillFreed()
	}
}

func cleanupDirectSpillDir(stateFiles *directvm.VMStateFiles) bool {
	if stateFiles == nil || stateFiles.StatePath == "" {
		return false
	}
	spillRoot := strings.TrimSpace(os.Getenv(snapshotSpillDirEnv))
	if spillRoot == "" {
		return false
	}
	spillDir := filepath.Dir(stateFiles.StatePath)
	if isPathWithinDir(spillDir, spillRoot) && filepath.Clean(spillDir) != filepath.Clean(spillRoot) {
		_ = os.RemoveAll(spillDir)
		return true
	}
	return false
}

func cleanupSnapshotSpillForID(snapshotID string) bool {
	if snapshotID == "" {
		return false
	}
	spillRoot := strings.TrimSpace(os.Getenv(snapshotSpillDirEnv))
	if spillRoot == "" {
		return false
	}
	spillDir := filepath.Join(spillRoot, snapshotID)
	if isPathWithinDir(spillDir, spillRoot) && filepath.Clean(spillDir) != filepath.Clean(spillRoot) {
		_ = os.RemoveAll(spillDir)
		return true
	}
	return false
}

func (p *ociArtifactProvider) pushPreparedWithRetry(ctx context.Context, pending *pendingOCIPublish, kind fastletapi.SnapshotKind) error {
	shouldRetry := kind == fastletapi.SnapshotKindCheckpoint && pending.localConsumable
	retryBackoff, maxBackoff := p.ociPushRetryBackoff()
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
		err := p.pushPreparedAttempt(attemptCtx, pending)
		deadlineExceeded := !deadline.IsZero() && (time.Now().After(deadline) || errors.Is(attemptCtx.Err(), context.DeadlineExceeded))
		if cancelAttempt != nil {
			cancelAttempt()
		}
		if err == nil {
			return nil
		}
		if !shouldRetry || ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return err
		}
		if deadlineExceeded {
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

func (p *ociArtifactProvider) pushPreparedAttempt(ctx context.Context, pending *pendingOCIPublish) error {
	releaseUploadSlot, err := p.acquireUploadSlot(ctx)
	if err != nil {
		return err
	}
	defer releaseUploadSlot()
	return p.publisher().PushPrepared(ctx, pending.prepared, pending.artifactsDir, pending.credentials, pending.pushOptions...)
}

func (p *ociArtifactProvider) acquireUploadSlot(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.uploadSem == nil {
		return func() {}, nil
	}
	select {
	case p.uploadSem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() { <-p.uploadSem })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *ociArtifactProvider) acquirePackSlot(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case p.packSem <- struct{}{}:
		return func() { <-p.packSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *ociArtifactProvider) acquireCachePinSlot(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case p.cachePinSem <- struct{}{}:
		return func() { <-p.cachePinSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *ociArtifactProvider) cacheCheckpointWithPin(
	ctx context.Context,
	staging, snapshotID string,
	published *ocitemplate.PublishedCheckpoint,
	pinDir, namespace string,
) error {
	credential, err := checkpointCredentialWithProvider(strings.TrimPrefix(published.Reference, ocitemplate.Prefix), p.parent.cfg.RegistryProvider)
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
	authDoc, err := marshalOCIDockerAuth(ref.Registry+"/"+ref.Repository, credential.Username, credential.Password)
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
	releasePinSlot, err := p.acquireCachePinSlot(pinCtx)
	if err != nil {
		return fmt.Errorf("populate OCI checkpoint cache: %w", err)
	}
	defer releasePinSlot()
	args := append(
		p.fsbArgs(ociPlainHTTP() || credential.PlainHTTP),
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
		detail := redactOCIRegistryCredential(strings.TrimSpace(string(output)), credential)
		return fmt.Errorf("populate OCI checkpoint cache: %w: %s", err, detail)
	}
	return nil
}

func (p *ociArtifactProvider) resolvePublicationSource(artifact directvm.BootArtifact, doc artifacts.VMManifest) string {
	if strings.HasPrefix(artifact.Rootfs.Ref, ocitemplate.Prefix) {
		return artifact.Rootfs.Ref
	}
	if strings.HasPrefix(artifact.ManifestRef, ocitemplate.Prefix) {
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
			return ocitemplate.Prefix + strings.TrimPrefix(state.RootfsRef, ocitemplate.Prefix)
		}
	}
	if doc.Lineage != nil && strings.HasPrefix(doc.Lineage.Image, ocitemplate.Prefix) {
		return doc.Lineage.Image
	}
	if raw, err := os.ReadFile(filepath.Join(artifact.StagingDir, ocitemplate.RootfsUpperName)); err == nil {
		var upper ocitemplate.RootfsUpper
		if json.Unmarshal(raw, &upper) == nil && upper.Repository != "" {
			return ocitemplate.Prefix + upper.Repository + ":base"
		}
	}
	return ""
}

func (p *ociArtifactProvider) popPending(snapshotID string) *pendingOCIPublish {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	pending, ok := p.pendingPublishes[snapshotID]
	if ok {
		delete(p.pendingPublishes, snapshotID)
	}
	return pending
}

func (p *ociArtifactProvider) discardPending(snapshotID string) {
	if pending := p.popPending(snapshotID); pending != nil {
		if pending.provisionalEntry != nil {
			p.failProvisionalPack(snapshotID, pending.provisionalEntry, runtimecontract.ErrLocalArtifactUnavailable)
			p.forgetProvisionalPack(snapshotID)
		}
		if pending.budget != nil {
			pending.budget.Release()
		}
	}
}

func (p *ociArtifactProvider) publishingPinLimits() (int, int64) {
	maxTasks := p.parent.cfg.MaxPublishingTasks
	if maxTasks <= 0 {
		maxTasks = defaultMaxPublishingTasks
	}
	if p.parent.cfg.MaxPublishingPinBytes > 0 {
		return maxTasks, p.parent.cfg.MaxPublishingPinBytes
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

func (p *ociArtifactProvider) reservePublishingPinBudget(pinBytes int64) (*pinBudgetReservation, bool) {
	if pinBytes < 0 {
		pinBytes = 0
	}
	var toFlush []*delayedOCIUpload
	p.publishingMu.Lock()
	maxTasks, maxBytes := p.publishingPinLimits()
	if maxBytes <= 0 || p.publishingTasks >= maxTasks || p.publishingPinnedBytes+pinBytes > maxBytes {
		toFlush = p.popDelayedUploadsForPressureLocked(maxTasks, maxBytes, pinBytes, false, true)
		p.publishingMu.Unlock()
		flushDelayedUploadBatch(toFlush, "pin_budget")
		return nil, false
	}
	p.publishingTasks++
	p.publishingPinnedBytes += pinBytes
	toFlush = p.popDelayedUploadsForPressureLocked(maxTasks, maxBytes, 0, false, false)
	p.publishingMu.Unlock()
	flushDelayedUploadBatch(toFlush, "soft_watermark")
	return &pinBudgetReservation{
		provider: p,
		bytes:    pinBytes,
	}, true
}

func (p *ociArtifactProvider) checkpointUploadDelay() time.Duration {
	if p != nil && p.parent != nil && p.parent.cfg.OCICheckpointUploadDelay > 0 {
		return p.parent.cfg.OCICheckpointUploadDelay
	}
	raw := strings.TrimSpace(os.Getenv(ociCheckpointUploadDelayEnv))
	if raw == "" {
		return 0
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil || parsed <= 0 {
		return 0
	}
	return parsed
}

func (p *ociArtifactProvider) delayedUploadSoftWatermarkPercent() int {
	if p != nil && p.parent != nil && p.parent.cfg.OCIDelayedUploadSoftWatermarkPercent > 0 {
		if p.parent.cfg.OCIDelayedUploadSoftWatermarkPercent > 100 {
			return 100
		}
		return p.parent.cfg.OCIDelayedUploadSoftWatermarkPercent
	}
	return defaultDelayedUploadSoftWatermark
}

func (p *ociArtifactProvider) setDraining(draining bool) {
	var toFlush []*delayedOCIUpload
	p.publishingMu.Lock()
	p.draining = draining
	if draining && len(p.delayedUploads) > 0 {
		toFlush = p.delayedUploads
		p.delayedUploads = nil
		for _, entry := range toFlush {
			p.markFlushingDelayedLocked(entry)
		}
	}
	p.publishingMu.Unlock()
	flushDelayedUploadBatch(toFlush, "draining")
}

func (p *ociArtifactProvider) markFlushingDelayedLocked(entry *delayedOCIUpload) {
	if entry == nil || entry.accountedFlushing {
		return
	}
	entry.accountedFlushing = true
	p.flushingDelayedTasks++
	if entry.pinBytes > 0 {
		p.flushingDelayedBytes += entry.pinBytes
	}
}

func (p *ociArtifactProvider) clearFlushingDelayed(entry *delayedOCIUpload) {
	if entry == nil {
		return
	}
	p.publishingMu.Lock()
	if entry.accountedFlushing {
		entry.accountedFlushing = false
		if p.flushingDelayedTasks > 0 {
			p.flushingDelayedTasks--
		}
		if entry.pinBytes > 0 {
			p.flushingDelayedBytes = max(int64(0), p.flushingDelayedBytes-entry.pinBytes)
		}
	}
	p.publishingMu.Unlock()
}

func flushDelayedUploadBatch(entries []*delayedOCIUpload, reason string) {
	for _, entry := range entries {
		if entry != nil && entry.flush(reason) {
			checkpointUploadEarlyFlushedTotal.WithLabelValues(reason).Inc()
		}
	}
}

// popDelayedUploadsForPressureLocked pops oldest delayed checkpoints FIFO when
// un-flushed task count, pinned bytes, or local blob cache utilization reach
// the soft watermark (or when a reservation was rejected for pin-budget exhaustion).
func (p *ociArtifactProvider) popDelayedUploadsForPressureLocked(
	maxTasks int,
	maxBytes, rejectedNeedBytes int64,
	cacheOverWatermark, budgetRejected bool,
) []*delayedOCIUpload {
	if len(p.delayedUploads) == 0 || maxTasks <= 0 || maxBytes <= 0 {
		return nil
	}
	pct := p.delayedUploadSoftWatermarkPercent()
	softTasks := max(1, (maxTasks*pct+99)/100)
	softBytes := maxBytes * int64(pct) / 100

	projectedTasks := max(0, p.publishingTasks-p.flushingDelayedTasks)
	projectedBytes := max(int64(0), p.publishingPinnedBytes-p.flushingDelayedBytes)
	var flushed []*delayedOCIUpload
	for len(p.delayedUploads) > 0 {
		overSoft := projectedTasks >= softTasks || projectedBytes >= softBytes
		needForReject := budgetRejected && (len(flushed) == 0 || projectedTasks >= maxTasks || projectedBytes+rejectedNeedBytes > maxBytes)
		needForCache := cacheOverWatermark && len(flushed) == 0
		if !overSoft && !needForReject && !needForCache {
			break
		}
		oldest := p.delayedUploads[0]
		p.delayedUploads = p.delayedUploads[1:]
		p.markFlushingDelayedLocked(oldest)
		flushed = append(flushed, oldest)
		if projectedTasks > 0 {
			projectedTasks--
		}
		if oldest.pinBytes > 0 {
			projectedBytes = max(int64(0), projectedBytes-oldest.pinBytes)
		}
	}
	return flushed
}

// popDelayedUploadsOnEnqueueLocked handles pressure when a checkpoint finishes
// local packing and enters delayedUploads. Unlike reservePublishingPinBudget,
// it checks only delayed-queue saturation and cache disk watermark so a task
// whose budget reservation already flushed an older checkpoint does not trigger
// a redundant second flush.
func (p *ociArtifactProvider) popDelayedUploadsOnEnqueueLocked(
	maxTasks int,
	maxBytes int64,
	cacheOverWatermark bool,
) []*delayedOCIUpload {
	if len(p.delayedUploads) == 0 || maxTasks <= 0 || maxBytes <= 0 {
		return nil
	}
	pct := p.delayedUploadSoftWatermarkPercent()
	softTasks := max(1, (maxTasks*pct+99)/100)
	softBytes := maxBytes * int64(pct) / 100

	var delayedBytes int64
	for _, item := range p.delayedUploads {
		if item.pinBytes > 0 {
			delayedBytes += item.pinBytes
		}
	}
	var flushed []*delayedOCIUpload
	for len(p.delayedUploads) > 0 {
		overDelayedSoft := len(p.delayedUploads) >= softTasks || delayedBytes >= softBytes
		needForCache := cacheOverWatermark && len(flushed) == 0
		if !overDelayedSoft && !needForCache {
			break
		}
		oldest := p.delayedUploads[0]
		p.delayedUploads = p.delayedUploads[1:]
		p.markFlushingDelayedLocked(oldest)
		flushed = append(flushed, oldest)
		if oldest.pinBytes > 0 {
			delayedBytes = max(int64(0), delayedBytes-oldest.pinBytes)
		}
	}
	return flushed
}

func (p *ociArtifactProvider) unregisterDelayedUpload(target *delayedOCIUpload) {
	p.publishingMu.Lock()
	for i, item := range p.delayedUploads {
		if item == target {
			p.delayedUploads = append(p.delayedUploads[:i], p.delayedUploads[i+1:]...)
			break
		}
	}
	p.publishingMu.Unlock()
}

func (p *ociArtifactProvider) ociBlobCacheOverWatermark(maxBytes int64) bool {
	if p == nil || p.parent == nil || p.parent.cfg.Config.StateRoot == "" {
		return false
	}
	budget := maxBytes
	if raw := strings.TrimSpace(os.Getenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES")); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil && parsed > 0 {
			budget = parsed
		}
	}
	if budget <= 0 {
		return false
	}
	pct := int64(p.delayedUploadSoftWatermarkPercent())
	threshold := budget * pct / 100
	if threshold <= 0 {
		return true
	}
	entries, err := os.ReadDir(filepath.Join(p.parent.cfg.Config.StateRoot, "oci", "blobs", "sha256"))
	if err != nil {
		return false
	}
	var total int64
	for _, entry := range entries {
		info, infoErr := entry.Info()
		if infoErr != nil || !info.Mode().IsRegular() {
			continue
		}
		total += info.Size()
		if total >= threshold {
			return true
		}
	}
	return false
}

func savedCheckpointUploadBytes(pending *pendingOCIPublish) int64 {
	if pending == nil {
		return 0
	}
	if pending.artifactsDir != "" {
		if entries, err := os.ReadDir(filepath.Join(pending.artifactsDir, "blobs", "sha256")); err == nil {
			var total int64
			for _, entry := range entries {
				info, infoErr := entry.Info()
				if infoErr != nil || !info.Mode().IsRegular() {
					continue
				}
				total += info.Size()
			}
			if total > 0 {
				return total
			}
		}
	}
	if pending.taskRecord.SizeBytes > 0 {
		return pending.taskRecord.SizeBytes
	}
	return 0
}

// waitCheckpointUploadDelay holds a locally consumable PauseSandbox checkpoint
// in an upload grace window before acquiring uploadSem. Same-node ResumeSandbox
// cancels the context and avoids all registry upload traffic; draining, cache
// or pin-budget pressure, and window expiry proceed straight to PushPrepared.
func (p *ociArtifactProvider) waitCheckpointUploadDelay(
	ctx context.Context,
	pending *pendingOCIPublish,
	kind fastletapi.SnapshotKind,
) (func(), error) {
	if kind != fastletapi.SnapshotKindCheckpoint || pending == nil || !pending.localConsumable || pending.provisionalWaitPush {
		return nil, nil
	}
	delay := p.checkpointUploadDelay()
	if delay <= 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	maxTasks, maxBytes := p.publishingPinLimits()
	cacheOverWatermark := p.ociBlobCacheOverWatermark(maxBytes)

	entry := &delayedOCIUpload{
		snapshotID: pending.snapshotID,
		pinBytes:   pending.taskRecord.PinBytes,
		flushCh:    make(chan struct{}),
	}
	p.publishingMu.Lock()
	if p.draining {
		p.publishingMu.Unlock()
		checkpointUploadEarlyFlushedTotal.WithLabelValues("draining").Inc()
		return nil, nil
	}
	p.delayedUploads = append(p.delayedUploads, entry)
	toFlush := p.popDelayedUploadsOnEnqueueLocked(maxTasks, maxBytes, cacheOverWatermark)
	p.publishingMu.Unlock()

	flushReason := "soft_watermark"
	if cacheOverWatermark {
		flushReason = "cache_watermark"
	}
	flushDelayedUploadBatch(toFlush, flushReason)

	timer := time.NewTimer(delay)
	defer func() {
		timer.Stop()
		p.unregisterDelayedUpload(entry)
	}()

	select {
	case <-ctx.Done():
		p.clearFlushingDelayed(entry)
		if errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled) {
			savedBytes := savedCheckpointUploadBytes(pending)
			checkpointUploadCanceledInGraceTotal.Inc()
			if savedBytes > 0 {
				checkpointUploadCanceledInGraceSavedBytesTotal.Add(float64(savedBytes))
			}
			klog.FromContext(ctx).Info("canceled delayed OCI checkpoint upload during grace window",
				"provider", ArtifactProviderOCI, "snapshotID", pending.snapshotID, "savedBytes", savedBytes)
		}
		return nil, ctx.Err()
	case <-entry.flushCh:
		klog.FromContext(ctx).V(2).Info("flushing delayed OCI checkpoint upload early",
			"provider", ArtifactProviderOCI, "snapshotID", pending.snapshotID, "reason", entry.reason)
		return func() { p.clearFlushingDelayed(entry) }, nil
	case <-timer.C:
		p.clearFlushingDelayed(entry)
		return nil, nil
	}
}

func provisionalPinBytes(artifact directvm.BootArtifact) int64 {
	var total int64
	if artifact.StagingDir != "" {
		for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
			if _, allocated, err := artifacts.AllocatedFileBytes(filepath.Join(artifact.StagingDir, name)); err == nil {
				total += allocated
			}
		}
	}
	if artifact.StateFiles != nil {
		for _, path := range []string{artifact.StateFiles.StatePath, artifact.StateFiles.MemoryPath} {
			if path == "" {
				continue
			}
			if _, allocated, err := artifacts.AllocatedFileBytes(path); err == nil {
				total += allocated
			}
		}
	}
	if total <= 0 && artifact.SizeBytes > 0 {
		return artifact.SizeBytes
	}
	return total
}

// pinProvisionalRootfsParents hardlink-pins locally cached rootfs parent lower
// blobs under the shared blob-cache flock so concurrent LRU trimming cannot
// evict them before background fsb-vm pack runs.
func pinProvisionalRootfsParents(ctx context.Context, stateRoot, staging string) error {
	if stateRoot == "" || staging == "" {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(staging, ocitemplate.RootfsUpperName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var upper ocitemplate.RootfsUpper
	if err := json.Unmarshal(raw, &upper); err != nil {
		return err
	}
	if len(upper.Lowers) == 0 {
		return nil
	}
	blobCacheRoot := filepath.Join(stateRoot, "oci/blobs")
	info, err := os.Stat(blobCacheRoot)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return nil
	}
	unlockCache, err := lockBlobCacheShared(ctx, blobCacheRoot)
	if err != nil {
		return err
	}
	defer unlockCache()

	blobCacheDir := filepath.Join(blobCacheRoot, "sha256")
	pinDir := filepath.Join(staging, parentRootfsPinsDirName)
	for _, layer := range upper.Lowers {
		if _, pinErr := pinLocalParentBlob(blobCacheDir, pinDir, layer); pinErr != nil {
			_ = os.RemoveAll(pinDir)
			return pinErr
		}
	}
	return nil
}

// pinProvisionalSnapfilesParents hardlink-pins locally cached snapfiles parent
// lower blobs into staging/.parent-blob-pins under the shared blob-cache flock.
// When a VM resumed from a canceled local-only checkpoint is paused again, its
// boot snapfiles lower drops to Nlink==1 as soon as the VM is released; pinning
// here protects it from concurrent LRU eviction until background fsb-vm pack runs.
func pinProvisionalSnapfilesParents(ctx context.Context, stateRoot, staging string) error {
	if stateRoot == "" || staging == "" {
		return nil
	}
	parent, err := ocitemplate.ReadSnapfilesParent(staging)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(parent.Lowers) == 0 {
		return nil
	}
	blobCacheRoot := filepath.Join(stateRoot, "oci/blobs")
	info, err := os.Stat(blobCacheRoot)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return nil
	}
	unlockCache, err := lockBlobCacheShared(ctx, blobCacheRoot)
	if err != nil {
		return err
	}
	defer unlockCache()

	blobCacheDir := filepath.Join(blobCacheRoot, "sha256")
	pinDir := filepath.Join(staging, parentBlobPinsDirName)
	for _, layer := range parent.Lowers {
		if _, pinErr := pinLocalParentBlob(blobCacheDir, pinDir, layer); pinErr != nil {
			_ = os.RemoveAll(pinDir)
			return pinErr
		}
	}
	return nil
}

func (p *ociArtifactProvider) registerProvisionalPacking(snapshotID, provRef, provDigest string) *provisionalPackEntry {
	entry := &provisionalPackEntry{
		snapshotID:        snapshotID,
		provisionalRef:    provRef,
		provisionalDigest: normalizeSHA256Hex(provDigest),
		state:             provisionalPackInProgress,
		readyCh:           make(chan struct{}),
	}
	p.publishingMu.Lock()
	if prev, exists := p.provisionalPacks[snapshotID]; exists && prev.state == provisionalPackInProgress {
		prev.state = provisionalPackFailed
		prev.err = runtimecontract.ErrLocalArtifactUnavailable
		close(prev.readyCh)
	}
	p.provisionalPacks[snapshotID] = entry
	p.publishingMu.Unlock()
	return entry
}

func (p *ociArtifactProvider) registerProvisionalReady(snapshotID, provRef, provDigest, packedRef, packedDigest string) {
	if snapshotID == "" || provRef == "" || packedRef == "" {
		return
	}
	readyCh := make(chan struct{})
	close(readyCh)
	entry := &provisionalPackEntry{
		snapshotID:        snapshotID,
		provisionalRef:    provRef,
		provisionalDigest: normalizeSHA256Hex(provDigest),
		state:             provisionalPackReady,
		packedRef:         packedRef,
		packedDigest:      normalizeSHA256Hex(packedDigest),
		readyCh:           readyCh,
	}
	p.publishingMu.Lock()
	if prev, exists := p.provisionalPacks[snapshotID]; exists && prev.state == provisionalPackInProgress {
		prev.state = provisionalPackReady
		prev.packedRef = entry.packedRef
		prev.packedDigest = entry.packedDigest
		close(prev.readyCh)
	}
	p.provisionalPacks[snapshotID] = entry
	p.publishingMu.Unlock()
}

func (p *ociArtifactProvider) completeProvisionalPack(snapshotID string, expected *provisionalPackEntry, packedRef, packedDigest string) {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	entry, ok := p.provisionalPacks[snapshotID]
	if !ok || (expected != nil && entry != expected) {
		return
	}
	if entry.state != provisionalPackInProgress {
		return
	}
	entry.state = provisionalPackReady
	entry.packedRef = packedRef
	entry.packedDigest = normalizeSHA256Hex(packedDigest)
	close(entry.readyCh)
}

func (p *ociArtifactProvider) failProvisionalPack(snapshotID string, expected *provisionalPackEntry, err error) {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	entry, ok := p.provisionalPacks[snapshotID]
	if !ok || (expected != nil && entry != expected) {
		return
	}
	if entry.state != provisionalPackInProgress {
		return
	}
	entry.state = provisionalPackFailed
	entry.err = err
	close(entry.readyCh)
}

func (p *ociArtifactProvider) forgetProvisionalPack(snapshotID string) {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	entry, ok := p.provisionalPacks[snapshotID]
	if !ok {
		return
	}
	if entry.state == provisionalPackInProgress {
		entry.state = provisionalPackFailed
		entry.err = runtimecontract.ErrLocalArtifactUnavailable
		close(entry.readyCh)
	}
	delete(p.provisionalPacks, snapshotID)
}

func (p *ociArtifactProvider) invalidateReadyProvisionalPack(snapshotID string) {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	if entry, ok := p.provisionalPacks[snapshotID]; ok && entry.state == provisionalPackReady {
		delete(p.provisionalPacks, snapshotID)
	}
}

func (p *ociArtifactProvider) snapshotProvisionalLocked(ref, expectedDigest string) (state provisionalPackState, packedRef, packedDigest string, readyCh <-chan struct{}, packErr error, found bool) {
	podUID, snapshotID, ok := parseProvisionalOCICheckpointRef(ref)
	if !ok {
		return provisionalPackFailed, "", "", nil, fmt.Errorf("%w: invalid provisional OCI checkpoint reference %q", ErrInvalidConfig, ref), false
	}
	if p.parent.cfg.PodUID != "" && podUID != p.parent.cfg.PodUID {
		return provisionalPackFailed, "", "", nil, fmt.Errorf("%w: provisional checkpoint %q belongs to pod %q", runtimecontract.ErrLocalArtifactUnavailable, ref, podUID), false
	}
	entry, exists := p.provisionalPacks[snapshotID]
	if !exists || entry.provisionalRef != ref {
		return provisionalPackFailed, "", "", nil, fmt.Errorf("%w: provisional checkpoint %q is not present on this Fastlet", runtimecontract.ErrLocalArtifactUnavailable, ref), false
	}
	if norm := normalizeSHA256Hex(expectedDigest); norm != "" && entry.provisionalDigest != "" && norm != entry.provisionalDigest {
		return provisionalPackFailed, "", "", nil, fmt.Errorf("%w: provisional checkpoint %q digest mismatch", runtimecontract.ErrLocalArtifactUnavailable, ref), false
	}
	return entry.state, entry.packedRef, entry.packedDigest, entry.readyCh, entry.err, true
}

func provisionalPackFailureError(ref string, packErr error) error {
	if packErr != nil {
		return fmt.Errorf("%w: %w", runtimecontract.ErrLocalArtifactUnavailable, packErr)
	}
	return fmt.Errorf("%w: provisional checkpoint %q failed background pack", runtimecontract.ErrLocalArtifactUnavailable, ref)
}

func (p *ociArtifactProvider) resolveProvisionalForPrepare(
	ctx context.Context,
	ref string,
	source directvm.ArtifactRef,
	config fastletapi.RuntimeSandboxConfig,
) (string, directvm.ArtifactRef, error) {
	if !isProvisionalOCICheckpointRef(ref) {
		return ref, source, nil
	}
	if config.Desired.Restore == nil {
		return "", source, fmt.Errorf("%w: provisional OCI checkpoint requires restore spec", ErrInvalidConfig)
	}
	expectedDigest := source.Digest
	if expectedDigest == "" {
		expectedDigest = config.Desired.Restore.ArtifactDigest
	}
	packedRef, packedDigest, err := p.waitProvisionalPacked(ctx, ref, expectedDigest)
	if err != nil {
		return "", source, err
	}
	source.Ref = packedRef
	source.Digest = packedDigest
	return packedRef, source, nil
}

func (p *ociArtifactProvider) checkProvisionalCheckpoint(ref, expectedDigest string) (runtimecontract.ImageDeliveryStatus, error) {
	if err := validateOCISupport(ref); err != nil {
		return "", err
	}
	if err := validateProvisionalOCICheckpointRef(ref, expectedDigest); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	p.publishingMu.Lock()
	state, _, _, _, packErr, found := p.snapshotProvisionalLocked(ref, expectedDigest)
	p.publishingMu.Unlock()
	if !found {
		return "", packErr
	}
	switch state {
	case provisionalPackReady:
		return runtimecontract.ImageDelivered, nil
	case provisionalPackInProgress:
		return runtimecontract.ImageDelivering, nil
	default:
		return "", provisionalPackFailureError(ref, packErr)
	}
}

func (p *ociArtifactProvider) resolveProvisionalBoot(ref, expectedDigest string) (directvm.ArtifactRef, error) {
	p.publishingMu.Lock()
	state, packedRef, packedDigest, _, packErr, found := p.snapshotProvisionalLocked(ref, expectedDigest)
	p.publishingMu.Unlock()
	if !found {
		return directvm.ArtifactRef{}, packErr
	}
	switch state {
	case provisionalPackReady:
		return directvm.ArtifactRef{
			Ref:      packedRef,
			Digest:   packedDigest,
			Provider: ArtifactProviderOCI,
			Mode:     fastletapi.SnapshotModeFull,
		}, nil
	case provisionalPackInProgress:
		return directvm.ArtifactRef{
			Ref:      ref,
			Digest:   normalizeSHA256Hex(expectedDigest),
			Provider: ArtifactProviderOCI,
			Mode:     fastletapi.SnapshotModeFull,
		}, nil
	default:
		return directvm.ArtifactRef{}, provisionalPackFailureError(ref, packErr)
	}
}

func (p *ociArtifactProvider) waitProvisionalPacked(ctx context.Context, ref, expectedDigest string) (string, string, error) {
	for {
		p.publishingMu.Lock()
		state, packedRef, packedDigest, readyCh, packErr, found := p.snapshotProvisionalLocked(ref, expectedDigest)
		p.publishingMu.Unlock()
		if !found {
			return "", "", packErr
		}
		switch state {
		case provisionalPackReady:
			return packedRef, packedDigest, nil
		case provisionalPackFailed:
			return "", "", provisionalPackFailureError(ref, packErr)
		case provisionalPackInProgress:
			select {
			case <-readyCh:
			case <-ctx.Done():
				return "", "", ctx.Err()
			}
		}
	}
}

func (p *ociArtifactProvider) ociPushRetryBackoff() (time.Duration, time.Duration) {
	initial := p.parent.cfg.OCIPushRetryInitial
	if initial <= 0 {
		initial = defaultOCIPushRetryInitialBackoff
	}
	maxDelay := p.parent.cfg.OCIPushRetryMax
	if maxDelay <= 0 {
		maxDelay = defaultOCIPushRetryMaxBackoff
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	return initial, maxDelay
}

func (p *ociArtifactProvider) detachedPublishCeiling() time.Duration {
	if p.parent.cfg.OCIPublishMaxDuration > 0 {
		return p.parent.cfg.OCIPublishMaxDuration
	}
	return defaultDetachedPublishTimeout
}

func (p *ociArtifactProvider) postPublishPinExpiry() time.Duration {
	if p.parent.cfg.PostPublishPinTTL > 0 {
		return p.parent.cfg.PostPublishPinTTL
	}
	return defaultPostPublishPinTTL
}

func (p *ociArtifactProvider) finalizePostPublishPin(ctx context.Context, snapshotID, staging string, record persistedPublishTask, release func()) {
	record.PublishedRemotely = true
	if writeErr := writePublishTaskAtomic(staging, record); writeErr != nil {
		klog.FromContext(ctx).Error(writeErr, "failed to persist PublishedRemotely state; skipping staging prune",
			"provider", ArtifactProviderOCI, "snapshotID", snapshotID, "staging", staging)
	} else {
		prunePostPublishStaging(staging)
	}
	p.retainPublishingPin(snapshotID, staging, release)
}

func (p *ociArtifactProvider) retainPublishingPin(snapshotID, staging string, release func()) {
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

func (p *ociArtifactProvider) retainPublishedHandle(snapshotID, staging string) {
	if snapshotID == "" || staging == "" {
		return
	}
	p.publishingMu.Lock()
	p.retainPublishedHandleLocked(snapshotID, staging, true)
	p.publishingMu.Unlock()
}

func (p *ociArtifactProvider) retainPublishedHandleLocked(snapshotID, staging string, armGC bool) {
	if prev, exists := p.retainedHandles[snapshotID]; exists && prev.timer != nil {
		prev.timer.Stop()
	}
	var timer *time.Timer
	if armGC {
		if ttl := p.postPublishPinExpiry(); ttl > 0 {
			timer = time.AfterFunc(ttl, func() {
				p.gcRetainedHandle(snapshotID, staging)
			})
		}
	}
	p.retainedHandles[snapshotID] = retainedPublishedHandle{
		staging: staging,
		timer:   timer,
	}
}

// sourceStillPausedForCheckpoint reports whether the producing source Sandbox
// on this Pod still exists and remains paused for record's checkpoint. Fails
// closed (returns true) when no FileInstanceStore directory exists or state
// cannot be read, so standalone ArtifactStore instances and transient I/O
// errors never prematurely delete an active recovery handle.
func (p *ociArtifactProvider) sourceStillPausedForCheckpoint(record *persistedPublishTask) bool {
	if record == nil || record.Kind != fastletapi.SnapshotKindCheckpoint || record.Identity.Sandbox.SandboxUID == "" {
		return false
	}
	stateRoot := p.parent.cfg.Config.StateRoot
	if stateRoot == "" {
		return true
	}
	if err := validateSandboxID(record.Identity.Sandbox.SandboxUID); err != nil {
		return false
	}
	if _, err := os.Stat(filepath.Join(stateRoot, sandboxStateDir)); err != nil {
		// Standalone ArtifactStore (no sandboxes dir) or transient stat error: keep handle.
		return true
	}
	st, err := loadState(filepath.Join(stateRoot, sandboxStateDir, record.Identity.Sandbox.SandboxUID))
	if err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	if st.Direct == nil || st.Direct.PausedForCheckpoint == "" {
		return false
	}
	return checkpointHandleMatchesID(record, st.Direct.PausedForCheckpoint) &&
		checkpointHandleMatchesSandbox(record.Identity.Sandbox, st.Config.Identity)
}

func (p *ociArtifactProvider) rescheduleRetainedHandle(snapshotID, staging string) {
	p.publishingMu.Lock()
	if cur, stillTracked := p.retainedHandles[snapshotID]; stillTracked && cur.staging == staging {
		p.retainPublishedHandleLocked(snapshotID, staging, true)
	}
	p.publishingMu.Unlock()
}

func (p *ociArtifactProvider) retainFailedCheckpointHandle(
	ctx context.Context,
	snapshotID, staging string,
	record persistedPublishTask,
	pushErr error,
) (retained bool, persistedFailed bool) {
	if staging == "" || snapshotID == "" || pushErr == nil {
		return false, false
	}
	record.Stage = ""
	record.NonLocal = true
	record.ProvisionalWaitPush = false
	record.VMStatePath = ""
	record.MemoryPath = ""
	record.PinBytes = 0
	record.FailedReason = "PublishingUploadFailed"
	record.FailedMessage = pushErr.Error()
	if record.ManifestRef == "" {
		if record.Published != nil && record.Published.Reference != "" {
			record.ManifestRef = record.Published.Reference
		} else if record.ProvisionalRef != "" {
			record.ManifestRef = record.ProvisionalRef
		}
	}
	if writeErr := writePublishTaskAtomic(staging, record); writeErr != nil {
		klog.FromContext(ctx).Error(writeErr, "failed to persist failed checkpoint ownership handle; keeping existing handle",
			"provider", ArtifactProviderOCI, "snapshotID", snapshotID, "staging", staging)
		// Keep the existing .publish-task.json handle intact rather than letting
		// defer os.RemoveAll delete it and expose the paused VM to restart thaw.
		p.retainPublishedHandle(snapshotID, staging)
		return true, false
	}
	packActive := false
	if _, statErr := os.Stat(filepath.Join(staging, ".pack-resources-active")); statErr == nil {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		args := append(p.fsbArgs(ociPlainHTTP()), "--build-work-dir", filepath.Join(staging, "pack-work"), "cleanup-pack", "--bundle-dir", staging)
		if output, cleanErr := p.runFSBVM(cleanupCtx, args, nil); cleanErr != nil {
			packActive = true
			klog.FromContext(ctx).Error(cleanErr, "failed checkpoint pack-resource cleanup deferred; preserving unpruned staging",
				"provider", ArtifactProviderOCI, "snapshotID", snapshotID, "staging", staging, "output", strings.TrimSpace(string(output)))
		}
		cancel()
	} else if !errors.Is(statErr, os.ErrNotExist) {
		packActive = true
		klog.FromContext(ctx).Error(statErr, "failed to stat .pack-resources-active; preserving unpruned staging",
			"provider", ArtifactProviderOCI, "snapshotID", snapshotID, "staging", staging)
	}
	// Only prune staging once active pack resources are confirmed released;
	// otherwise pack-work and .pack-owner.json must stay intact for retryable
	// cleanup and NodeJanitor reclamation.
	if !packActive {
		prunePostPublishStaging(staging)
		_ = os.RemoveAll(filepath.Join(staging, ".cache-pins"))
		_ = os.RemoveAll(filepath.Join(staging, parentRootfsPinsDirName))
		_ = os.RemoveAll(filepath.Join(staging, parentBlobPinsDirName))
	}
	p.invalidateReadyProvisionalPack(snapshotID)
	p.retainPublishedHandle(snapshotID, staging)
	return true, true
}

func (p *ociArtifactProvider) gcRetainedHandle(snapshotID, staging string) {
	p.publishingMu.Lock()
	entry, ok := p.retainedHandles[snapshotID]
	if !ok || entry.staging != staging {
		p.publishingMu.Unlock()
		return
	}
	p.publishingMu.Unlock()

	raw, err := os.ReadFile(filepath.Join(staging, publishTaskFileName))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		klog.ErrorS(err, "deferring retained checkpoint handle GC after transient read error", "snapshotID", snapshotID, "staging", staging)
		p.rescheduleRetainedHandle(snapshotID, staging)
		return
	}
	if err == nil {
		var record persistedPublishTask
		if json.Unmarshal(raw, &record) == nil && isValidPersistedPublishTask(&record) && p.sourceStillPausedForCheckpoint(&record) {
			p.rescheduleRetainedHandle(snapshotID, staging)
			return
		}
	}

	p.publishingMu.Lock()
	if cur, stillTracked := p.retainedHandles[snapshotID]; stillTracked && cur.staging == staging {
		if cur.timer != nil {
			cur.timer.Stop()
		}
		delete(p.retainedHandles, snapshotID)
	}
	p.publishingMu.Unlock()
	p.forgetProvisionalPack(snapshotID)

	if staging != "" {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if cleanErr := p.cleanupSnapshotStaging(cleanupCtx, staging); cleanErr != nil {
			klog.ErrorS(cleanErr, "orphaned published checkpoint handle cleanup failed", "snapshotID", snapshotID, "staging", staging)
		}
	}
}

func (p *ociArtifactProvider) expireCheckpointPinOnly(snapshotID, staging string) bool {
	if staging == "" {
		return false
	}
	raw, err := os.ReadFile(filepath.Join(staging, publishTaskFileName))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			klog.ErrorS(err, "deferring checkpoint pin expiry after transient .publish-task.json read error", "snapshotID", snapshotID, "staging", staging)
			p.rescheduleRetainedHandle(snapshotID, staging)
			return true
		}
		return false
	}
	var record persistedPublishTask
	if err := json.Unmarshal(raw, &record); err != nil || !isValidPersistedPublishTask(&record) {
		return false
	}
	if record.Kind != fastletapi.SnapshotKindCheckpoint || !record.PublishedRemotely {
		return false
	}
	if !p.sourceStillPausedForCheckpoint(&record) {
		return false
	}
	// Update .publish-task.json to NonLocal=true BEFORE removing .cache-pins so
	// a crash mid-expiry never leaves a record claiming local pins that were
	// already deleted. On non-ENOENT write errors (e.g. ENOSPC), keep the
	// existing handle intact and retry on the next GC tick rather than deleting it.
	record.NonLocal = true
	record.PinBytes = 0
	if writeErr := writePublishTaskAtomic(staging, record); writeErr != nil {
		if errors.Is(writeErr, os.ErrNotExist) {
			return false
		}
		klog.ErrorS(writeErr, "failed to rewrite checkpoint recovery handle on pin expiry; preserving existing handle", "snapshotID", snapshotID, "staging", staging)
		p.rescheduleRetainedHandle(snapshotID, staging)
		return true
	}
	_ = os.RemoveAll(filepath.Join(staging, ".cache-pins"))
	if record.Provider == ArtifactProviderNative {
		prunePostPublishStaging(staging)
	}
	p.invalidateReadyProvisionalPack(snapshotID)
	p.publishingMu.Lock()
	cur, stillTracked := p.retainedHandles[snapshotID]
	if stillTracked && cur.staging == staging {
		p.retainPublishedHandleLocked(snapshotID, staging, true)
		p.publishingMu.Unlock()
		return true
	}
	p.publishingMu.Unlock()
	return false
}

func (p *ociArtifactProvider) expireRetainedPin(snapshotID, staging string) {
	p.publishingMu.Lock()
	entry, ok := p.retainedPins[snapshotID]
	if !ok || entry.staging != staging {
		p.publishingMu.Unlock()
		return
	}
	delete(p.retainedPins, snapshotID)
	// Hand off staging ownership to retainedHandles atomically before dropping
	// publishingMu so a concurrent DeleteSnapshotStaging always discovers and
	// cleans staging without leaking an entry in retainedHandles.
	if staging != "" {
		p.retainPublishedHandleLocked(snapshotID, staging, false)
	}
	p.publishingMu.Unlock()
	if entry.release != nil {
		entry.release()
	}
	if p.expireCheckpointPinOnly(snapshotID, staging) {
		return
	}
	p.publishingMu.Lock()
	if cur, stillTracked := p.retainedHandles[snapshotID]; stillTracked && cur.staging == staging {
		if cur.timer != nil {
			cur.timer.Stop()
		}
		delete(p.retainedHandles, snapshotID)
	}
	p.publishingMu.Unlock()
	p.forgetProvisionalPack(snapshotID)
	if staging != "" {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := p.cleanupSnapshotStaging(cleanupCtx, staging); err != nil {
			klog.ErrorS(err, "expired OCI publishing pin staging cleanup failed", "snapshotID", snapshotID, "staging", staging)
		}
	}
}

func (p *ociArtifactProvider) releaseRetainedPin(snapshotID string) []string {
	p.publishingMu.Lock()
	entry, ok := p.retainedPins[snapshotID]
	if ok {
		delete(p.retainedPins, snapshotID)
	}
	handleEntry, hasHandle := p.retainedHandles[snapshotID]
	if hasHandle {
		delete(p.retainedHandles, snapshotID)
	}
	pending, hasPending := p.pendingPublishes[snapshotID]
	if hasPending {
		delete(p.pendingPublishes, snapshotID)
	}
	rec, hasRecovered := p.recoveredPublishes[snapshotID]
	if hasRecovered {
		delete(p.recoveredPublishes, snapshotID)
	}
	p.publishingMu.Unlock()
	p.forgetProvisionalPack(snapshotID)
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
	if hasHandle {
		if handleEntry.staging != "" {
			stagings = append(stagings, handleEntry.staging)
		}
		if handleEntry.timer != nil {
			handleEntry.timer.Stop()
		}
	}
	if hasPending {
		if pending.staging != "" {
			stagings = append(stagings, pending.staging)
		}
		if pending.budget != nil {
			pending.budget.Release()
		}
	}
	if hasRecovered && rec != nil {
		if rec.staging != "" {
			stagings = append(stagings, rec.staging)
		}
		if rec.budget != nil {
			rec.budget.Release()
		}
	}
	return stagings
}

func (p *ociArtifactProvider) hasRetainedPin(snapshotID string) bool {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	_, ok := p.retainedPins[snapshotID]
	return ok
}

func (p *ociArtifactProvider) completePublishedOCI(
	ctx context.Context,
	kind fastletapi.SnapshotKind,
	owner *artifacts.CheckpointOwner,
	artifact directvm.BootArtifact,
	pending *pendingOCIPublish,
	releasePinBudget *func(),
) (bool, error) {
	if !pending.localConsumable {
		if cacheErr := p.cacheCheckpointWithPin(ctx, pending.staging, artifact.SnapshotID, pending.prepared.Published, "", ""); cacheErr != nil {
			klog.FromContext(ctx).Error(cacheErr, "OCI checkpoint cache population skipped",
				"provider", ArtifactProviderOCI, "snapshotID", artifact.SnapshotID, "sourceRef", pending.prepared.Published.Reference)
		}
	}
	p.advanceDirtyBaselineForSnapshot(
		ctx, pending.staging, pending.artifactsDir, artifact.SnapshotID, pending.producedMode, pending.prepared.Published, pending.snapVsizeBytes, pending.dirtyCapture, true,
	)
	if pending.localConsumable {
		p.finalizePostPublishPin(ctx, artifact.SnapshotID, pending.staging, pending.taskRecord, *releasePinBudget)
		*releasePinBudget = nil
		return true, nil
	}
	if kind == fastletapi.SnapshotKindCheckpoint && pending.prepared.Published.Reference != "" {
		if err := p.persistPublishedNonLocalCheckpoint(
			artifact,
			owner,
			pending.staging,
			pending.producedMode,
			pending.prepared.Published.Reference,
			pending.prepared.ArtifactDigest,
			pending.resourceLimits,
		); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (p *ociArtifactProvider) persistPublishedNonLocalCheckpoint(
	artifact directvm.BootArtifact,
	owner *artifacts.CheckpointOwner,
	staging string,
	mode fastletapi.SnapshotMode,
	manifestRef, artifactDigest string,
	limits *fastletapi.SandboxResourceVector,
) error {
	identity := fastletapi.SnapshotIdentity{
		SnapshotUID: artifact.SnapshotID,
	}
	if owner != nil {
		identity.Sandbox = fastletapi.SandboxIdentity{
			SandboxUID: owner.SandboxUID,
			Namespace:  owner.Namespace,
		}
	}
	if artifact.SnapshotIdentity != nil {
		identity = *artifact.SnapshotIdentity
		if identity.SnapshotUID == "" {
			identity.SnapshotUID = artifact.SnapshotID
		}
		if identity.Sandbox.SandboxUID == "" && owner != nil {
			identity.Sandbox.SandboxUID = owner.SandboxUID
		}
		if identity.Sandbox.Namespace == "" && owner != nil {
			identity.Sandbox.Namespace = owner.Namespace
		}
	}
	record := persistedPublishTask{
		Identity:          identity,
		SnapshotID:        artifact.SnapshotID,
		Kind:              fastletapi.SnapshotKindCheckpoint,
		Mode:              mode,
		ProducerPodUID:    p.parent.cfg.PodUID,
		SizeBytes:         artifact.SizeBytes,
		ArtifactDigest:    artifactDigest,
		ResourceLimits:    limits,
		ManifestRef:       manifestRef,
		NonLocal:          true,
		PublishedRemotely: true,
	}
	if err := writePublishTaskAtomic(staging, record); err != nil {
		return fmt.Errorf("persist published checkpoint recovery handle: %w", err)
	}
	prunePostPublishStaging(staging)
	p.retainPublishedHandle(artifact.SnapshotID, staging)
	return nil
}

func (p *ociArtifactProvider) resolveStagingRoot() (string, string) {
	stateRoot := p.parent.cfg.Config.StateRoot
	if stateRoot == "" && p.parent.cfg.StagingRoot == "" {
		return "", ""
	}
	stagingRoot := p.parent.cfg.StagingRoot
	if stagingRoot == "" {
		stagingRoot = filepath.Join(stateRoot, snapshotStagingDir)
		if p.parent.cfg.PodUID != "" {
			stagingRoot = filepath.Join(stagingRoot, p.parent.cfg.PodUID)
		}
	}
	return stateRoot, stagingRoot
}

func (p *ociArtifactProvider) hasCheckpointRecoveryHandle(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	checkpointID string,
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if checkpointID == "" || identity.SandboxUID == "" {
		return false, nil
	}
	stateRoot, stagingRoot := p.resolveStagingRoot()
	if stagingRoot == "" {
		return false, nil
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	podUID := p.parent.cfg.PodUID
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		staging := filepath.Join(stagingRoot, entry.Name())
		matched, matchErr := p.matchesCheckpointRecoveryHandle(stateRoot, podUID, staging, identity, checkpointID)
		if matchErr != nil {
			return false, matchErr
		}
		if matched {
			return true, nil
		}
	}
	return false, nil
}

func (p *ociArtifactProvider) matchesCheckpointRecoveryHandle(
	stateRoot, podUID, staging string,
	identity fastletapi.SandboxIdentity,
	checkpointID string,
) (bool, error) {
	raw, readErr := os.ReadFile(filepath.Join(staging, publishTaskFileName))
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			return false, nil
		}
		return false, readErr
	}
	var record persistedPublishTask
	if unmarshalErr := json.Unmarshal(raw, &record); unmarshalErr != nil || !isValidPersistedPublishTask(&record) {
		//nolint:nilerr // corrupt or incomplete .publish-task.json is non-recoverable, matching recoverOnePublishingEntry.
		return false, nil
	}
	if podUID != "" && record.ProducerPodUID != "" && record.ProducerPodUID != podUID {
		return false, nil
	}
	if record.Kind != fastletapi.SnapshotKindCheckpoint {
		return false, nil
	}
	if !checkpointHandleMatchesID(&record, checkpointID) || !checkpointHandleMatchesSandbox(record.Identity.Sandbox, identity) {
		return false, nil
	}
	if record.PublishedRemotely || record.FailedMessage != "" {
		return true, nil
	}
	if record.Provider == ArtifactProviderNative {
		// Mirror nativeArtifactProvider.recoverOnePublishingEntry: an active
		// native checkpoint task is recoverable as long as its staged manifest
		// is intact on disk.
		if _, err := os.Stat(filepath.Join(staging, snapshotManifestName)); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	if record.isProvisionalStaged() {
		if record.ProvisionalRef == "" || record.ProvisionalDigest == "" || record.Destination == "" {
			return false, nil
		}
		missingReason, transientErr := verifyRecoveredProvisionalStaging(staging, &record)
		if transientErr != nil {
			return false, transientErr
		}
		return missingReason == "", nil
	}
	missingReason, transientErr := verifyRecoveredPublishStaging(stateRoot, staging, &record)
	if transientErr != nil {
		return false, transientErr
	}
	return missingReason == "", nil
}

func (p *ociArtifactProvider) recoverPublishingTasks(ctx context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stateRoot, stagingRoot := p.resolveStagingRoot()
	if stagingRoot == "" {
		return nil, nil
	}
	podUID := p.parent.cfg.PodUID
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if stateRoot != "" {
				reclaimOrphanedSnapshotCacheStaging(stateRoot)
			}
			return nil, nil
		}
		return nil, err
	}
	var (
		recovered         []runtimecontract.RecoveredPublishingTask
		orphanCandidates  []string
		firstTransientErr error
	)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		staging := filepath.Join(stagingRoot, entry.Name())
		task, isOrphan, transientErr := p.recoverOnePublishingEntry(ctx, stateRoot, podUID, staging, entry.Name())
		if transientErr != nil {
			if firstTransientErr == nil {
				firstTransientErr = transientErr
			}
			continue
		}
		if isOrphan {
			orphanCandidates = append(orphanCandidates, staging)
			continue
		}
		if task != nil {
			recovered = append(recovered, *task)
		}
	}
	if stateRoot != "" {
		reclaimOrphanedSnapshotCacheStaging(stateRoot)
	}
	if firstTransientErr != nil {
		return nil, firstTransientErr
	}
	if len(orphanCandidates) > 0 {
		p.sweepAbandonedSnapshotStaging(ctx, stateRoot, podUID, orphanCandidates)
	}
	return recovered, nil
}

func (p *ociArtifactProvider) recoverOnePublishingEntry(
	ctx context.Context,
	stateRoot, podUID, staging, entryName string,
) (task *runtimecontract.RecoveredPublishingTask, isOrphan bool, transientErr error) {
	raw, readErr := os.ReadFile(filepath.Join(staging, publishTaskFileName))
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			return nil, true, nil
		}
		klog.FromContext(ctx).Error(readErr, "deferring snapshot staging cleanup after transient .publish-task.json read error", "staging", staging)
		return nil, false, readErr
	}
	var record persistedPublishTask
	if unmarshalErr := json.Unmarshal(raw, &record); unmarshalErr != nil || !isValidPersistedPublishTask(&record) {
		klog.FromContext(ctx).Error(unmarshalErr, "invalid .publish-task.json record; cleaning broken staging", "staging", staging)
		_ = p.cleanupSnapshotStaging(ctx, staging)
		p.cleanupSnapshotSpillForID(entryName)
		return nil, false, nil
	}
	if record.Provider == ArtifactProviderNative {
		return p.parent.native.recoverOnePublishingEntry(ctx, stateRoot, podUID, staging, entryName, record)
	}
	if podUID != "" && record.ProducerPodUID != "" && record.ProducerPodUID != podUID {
		return nil, false, nil
	}
	if record.isProvisionalStaged() {
		return p.recoverProvisionalPublishingEntry(ctx, staging, &record)
	}
	baseResult := runtimecontract.SnapshotResult{
		SnapshotID:     record.SnapshotID,
		ManifestRef:    persistedPublishManifestRef(&record),
		ArtifactDigest: record.ArtifactDigest,
		SizeBytes:      record.SizeBytes,
		Mode:           record.Mode,
		ResourceLimits: record.ResourceLimits,
	}
	if record.FailedMessage != "" {
		if record.Kind == fastletapi.SnapshotKindCheckpoint && !p.sourceStillPausedForCheckpoint(&record) {
			_ = p.cleanupSnapshotStaging(ctx, staging)
			return nil, false, nil
		}
		p.retainPublishedHandle(record.SnapshotID, staging)
		return &runtimecontract.RecoveredPublishingTask{
			Identity:        record.Identity,
			SnapshotID:      record.SnapshotID,
			Kind:            record.Kind,
			Mode:            record.Mode,
			TemplateName:    record.TemplateName,
			Result:          baseResult,
			LocalConsumable: false,
			FailedReason:    record.FailedReason,
			FailedMessage:   record.FailedMessage,
		}, false, nil
	}
	if record.PublishedRemotely {
		if record.NonLocal {
			if record.Kind == fastletapi.SnapshotKindCheckpoint && !p.sourceStillPausedForCheckpoint(&record) {
				_ = p.cleanupSnapshotStaging(ctx, staging)
				return nil, false, nil
			}
			p.retainPublishedHandle(record.SnapshotID, staging)
		} else {
			budget, _ := p.reservePublishingPinBudget(record.PinBytes)
			if record.ProvisionalRef != "" && record.Published != nil {
				p.registerProvisionalReady(record.SnapshotID, record.ProvisionalRef, record.ProvisionalDigest, record.Published.Reference, record.ArtifactDigest)
			}
			p.retainPublishingPin(record.SnapshotID, staging, budgetReleaseFunc(budget))
		}
		return &runtimecontract.RecoveredPublishingTask{
			Identity:         record.Identity,
			SnapshotID:       record.SnapshotID,
			Kind:             record.Kind,
			Mode:             record.Mode,
			TemplateName:     record.TemplateName,
			Result:           baseResult,
			LocalConsumable:  !record.NonLocal,
			AlreadyPublished: true,
		}, false, nil
	}
	missingReason, verifyErr := verifyRecoveredPublishStaging(stateRoot, staging, &record)
	if verifyErr != nil {
		klog.FromContext(ctx).Error(verifyErr, "deferring snapshot staging cleanup after transient verification error", "staging", staging)
		return nil, false, verifyErr
	}
	if missingReason != "" {
		klog.FromContext(ctx).Error(errors.New(missingReason), "recovered publishing task missing required local artifacts; invalidating LocalConsumable",
			"snapshotID", record.SnapshotID, "staging", staging)
		_ = p.cleanupSnapshotStaging(ctx, staging)
		p.cleanupSnapshotSpillForID(record.SnapshotID)
		return &runtimecontract.RecoveredPublishingTask{
			Identity:        record.Identity,
			SnapshotID:      record.SnapshotID,
			Kind:            record.Kind,
			Mode:            record.Mode,
			TemplateName:    record.TemplateName,
			Result:          baseResult,
			LocalConsumable: false,
			FailedReason:    publishingArtifactCorruptedReason,
			FailedMessage:   missingReason,
		}, false, nil
	}
	budget, _ := p.reservePublishingPinBudget(record.PinBytes)
	provEntry := p.recoverPackedProvisionalState(&record, &baseResult)
	p.publishingMu.Lock()
	prev := p.recoveredPublishes[record.SnapshotID]
	p.recoveredPublishes[record.SnapshotID] = &recoveredOCIPublish{
		staging:          staging,
		record:           record,
		budget:           budget,
		provisionalEntry: provEntry,
	}
	p.publishingMu.Unlock()
	if prev != nil && prev.budget != nil {
		prev.budget.Release()
	}
	return &runtimecontract.RecoveredPublishingTask{
		Identity:        record.Identity,
		SnapshotID:      record.SnapshotID,
		Kind:            record.Kind,
		Mode:            record.Mode,
		TemplateName:    record.TemplateName,
		Result:          baseResult,
		LocalConsumable: true,
	}, false, nil
}

func (p *ociArtifactProvider) recoverPackedProvisionalState(record *persistedPublishTask, baseResult *runtimecontract.SnapshotResult) *provisionalPackEntry {
	if record.ProvisionalRef == "" {
		return nil
	}
	if record.ProvisionalWaitPush {
		baseResult.ManifestRef = record.ProvisionalRef
		baseResult.ArtifactDigest = record.ProvisionalDigest
		return p.registerProvisionalPacking(record.SnapshotID, record.ProvisionalRef, record.ProvisionalDigest)
	}
	p.registerProvisionalReady(record.SnapshotID, record.ProvisionalRef, record.ProvisionalDigest, record.Published.Reference, record.ArtifactDigest)
	return nil
}

func (p *ociArtifactProvider) recoverProvisionalPublishingEntry(
	ctx context.Context,
	staging string,
	record *persistedPublishTask,
) (task *runtimecontract.RecoveredPublishingTask, isOrphan bool, transientErr error) {
	if record.ProvisionalRef == "" || record.ProvisionalDigest == "" || record.Destination == "" {
		klog.FromContext(ctx).Error(errors.New("incomplete provisional .publish-task.json"), "cleaning broken provisional staging", "staging", staging)
		_ = p.cleanupSnapshotStaging(ctx, staging)
		p.cleanupSnapshotSpillForID(record.SnapshotID)
		return nil, false, nil
	}
	baseResult := runtimecontract.SnapshotResult{
		SnapshotID:     record.SnapshotID,
		ManifestRef:    record.ProvisionalRef,
		ArtifactDigest: record.ProvisionalDigest,
		SizeBytes:      record.SizeBytes,
		Mode:           record.Mode,
		ResourceLimits: record.ResourceLimits,
	}
	missingReason, verifyErr := verifyRecoveredProvisionalStaging(staging, record)
	if verifyErr != nil {
		klog.FromContext(ctx).Error(verifyErr, "deferring provisional staging cleanup after transient verification error", "staging", staging)
		return nil, false, verifyErr
	}
	if missingReason != "" {
		klog.FromContext(ctx).Error(errors.New(missingReason), "recovered provisional task missing required local artifacts; invalidating LocalConsumable",
			"snapshotID", record.SnapshotID, "staging", staging)
		_ = p.cleanupSnapshotStaging(ctx, staging)
		p.cleanupSnapshotSpillForID(record.SnapshotID)
		return &runtimecontract.RecoveredPublishingTask{
			Identity:        record.Identity,
			SnapshotID:      record.SnapshotID,
			Kind:            record.Kind,
			Mode:            record.Mode,
			TemplateName:    record.TemplateName,
			Result:          baseResult,
			LocalConsumable: false,
			FailedReason:    publishingArtifactCorruptedReason,
			FailedMessage:   missingReason,
		}, false, nil
	}
	budget, _ := p.reservePublishingPinBudget(record.PinBytes)
	provEntry := p.registerProvisionalPacking(record.SnapshotID, record.ProvisionalRef, record.ProvisionalDigest)
	p.publishingMu.Lock()
	prev := p.recoveredPublishes[record.SnapshotID]
	p.recoveredPublishes[record.SnapshotID] = &recoveredOCIPublish{
		staging:          staging,
		record:           *record,
		budget:           budget,
		provisionalEntry: provEntry,
	}
	p.publishingMu.Unlock()
	if prev != nil && prev.budget != nil {
		prev.budget.Release()
	}
	return &runtimecontract.RecoveredPublishingTask{
		Identity:        record.Identity,
		SnapshotID:      record.SnapshotID,
		Kind:            record.Kind,
		Mode:            record.Mode,
		TemplateName:    record.TemplateName,
		Result:          baseResult,
		LocalConsumable: true,
	}, false, nil
}

// sweepAbandonedSnapshotStaging removes staging directories that never reached
// .publish-task.json before a same-Pod crash, while leaving directories owned
// by another Pod (handled by NodeJanitor) or referenced by an active
// rootfs-capture journal intact. Fails closed on any I/O or corrupt-journal
// error so active or foreign staging is never mistakenly removed.
func (p *ociArtifactProvider) sweepAbandonedSnapshotStaging(ctx context.Context, stateRoot, podUID string, candidates []string) {
	activeJournalStagings, err := activeRootfsCaptureStagings(stateRoot)
	if err != nil {
		klog.FromContext(ctx).Error(err, "skipping orphaned snapshot staging sweep after capture journal scan error", "stateRoot", stateRoot)
		return
	}
	for _, staging := range candidates {
		cleaned := filepath.Clean(staging)
		if _, active := activeJournalStagings[cleaned]; active {
			continue
		}
		if podUID != "" && stagingOwnedByOtherPod(cleaned, podUID) {
			continue
		}
		if err := p.cleanupSnapshotStaging(ctx, cleaned); err != nil {
			klog.FromContext(ctx).Error(err, "reclaim orphaned snapshot staging failed", "staging", cleaned)
			continue
		}
		p.cleanupSnapshotSpillForID(filepath.Base(cleaned))
	}
}

func activeRootfsCaptureStagings(stateRoot string) (map[string]struct{}, error) {
	protected := make(map[string]struct{})
	if stateRoot == "" {
		return protected, nil
	}
	sandboxesDir := filepath.Join(stateRoot, sandboxStateDir)
	entries, err := os.ReadDir(sandboxesDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return protected, nil
		}
		return nil, fmt.Errorf("read sandboxes dir %q: %w", sandboxesDir, err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		journalDir := filepath.Join(sandboxesDir, entry.Name(), "rootfs-capture")
		if _, err := os.Lstat(journalDir); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat capture journal %q: %w", journalDir, err)
		}
		journal, err := loadCaptureJournal(journalDir)
		if err != nil {
			return nil, fmt.Errorf("load capture journal %q: %w", journalDir, err)
		}
		// Once PublicationOwned is true, staging protection belongs exclusively
		// to .publish-task.json; a crash between setting PublicationOwned and
		// writing .publish-task.json leaves an unrecoverable orphan to sweep.
		if journal.record.Staging != "" && journal.record.Phase != captureAborted && !journal.record.PublicationOwned {
			protected[filepath.Clean(journal.record.Staging)] = struct{}{}
		}
	}
	return protected, nil
}

func stagingOwnedByOtherPod(staging, podUID string) bool {
	raw, err := os.ReadFile(filepath.Join(staging, ".pack-owner.json"))
	if err != nil {
		// Fail closed on unreadable owner metadata so another Pod's staging is
		// never deleted on transient or permission errors.
		return !errors.Is(err, os.ErrNotExist)
	}
	var owner fastletapi.SandboxIdentity
	if err := json.Unmarshal(raw, &owner); err != nil {
		return true
	}
	return owner.FastletPodUID != "" && owner.FastletPodUID != podUID
}

func (p *ociArtifactProvider) resumePublishingTask(ctx context.Context, snapshotID string) (*runtimecontract.SnapshotResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rec, ok := p.popRecoveredPublish(snapshotID)
	if !ok {
		return nil, fmt.Errorf("recovered publishing task %q is not registered", snapshotID)
	}
	budget := rec.budget
	preserveStaging := false
	defer func() {
		if preserveStaging {
			return
		}
		p.cleanupFailedPublishStaging(ctx, snapshotID, rec.staging, true, budget)
	}()

	pending, shutdownPreserve, err := p.prepareRecoveredPublish(ctx, rec, budget)
	if err != nil {
		if shutdownPreserve {
			preserveStaging = true
			budget = releaseBudgetOnce(budget)
		}
		return nil, err
	}

	if pushErr := p.pushPreparedWithRetry(ctx, pending, rec.record.Kind); pushErr != nil {
		if pending.provisionalEntry != nil {
			failErr := pushErr
			if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
				failErr = runtimecontract.ErrFastletShutdown
			}
			p.failProvisionalPack(rec.record.SnapshotID, pending.provisionalEntry, failErr)
		}
		if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
			preserveStaging = true
			budget = releaseBudgetOnce(budget)
		} else if rec.record.Kind == fastletapi.SnapshotKindCheckpoint && !errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled) {
			if retained, _ := p.retainFailedCheckpointHandle(ctx, rec.record.SnapshotID, rec.staging, rec.record, pushErr); retained {
				preserveStaging = true
				budget = releaseBudgetOnce(budget)
			}
		}
		return nil, fmt.Errorf("resume OCI snapshot publish: %w", pushErr)
	}
	if pending.provisionalEntry != nil {
		p.completeProvisionalPack(rec.record.SnapshotID, pending.provisionalEntry, pending.prepared.Published.Reference, pending.prepared.ArtifactDigest)
	}
	rec.record.ProvisionalWaitPush = false
	p.advanceDirtyBaselineForSnapshot(
		ctx, rec.staging, pending.artifactsDir, rec.record.SnapshotID, rec.record.Mode, pending.prepared.Published, rec.record.SnapfilesVirtualSizeBytes, rec.record.DirtyCapture, true,
	)
	p.finalizePostPublishPin(ctx, rec.record.SnapshotID, rec.staging, rec.record, budgetReleaseFunc(budget))
	budget = nil
	preserveStaging = true
	return &runtimecontract.SnapshotResult{
		SnapshotID:     rec.record.SnapshotID,
		ManifestRef:    pending.prepared.Published.Reference,
		ArtifactDigest: pending.prepared.ArtifactDigest,
		SizeBytes:      rec.record.SizeBytes,
		Mode:           rec.record.Mode,
		ResourceLimits: rec.record.ResourceLimits,
	}, nil
}

func (p *ociArtifactProvider) popRecoveredPublish(snapshotID string) (*recoveredOCIPublish, bool) {
	p.publishingMu.Lock()
	defer p.publishingMu.Unlock()
	rec, ok := p.recoveredPublishes[snapshotID]
	if ok {
		delete(p.recoveredPublishes, snapshotID)
	}
	return rec, ok && rec != nil
}

func (p *ociArtifactProvider) handleRecoveredPrepareFailure(ctx context.Context, rec *recoveredOCIPublish, err error) bool {
	if errors.Is(context.Cause(ctx), runtimecontract.ErrFastletShutdown) {
		p.failProvisionalPack(rec.record.SnapshotID, rec.provisionalEntry, runtimecontract.ErrFastletShutdown)
		return true
	}
	p.failProvisionalPack(rec.record.SnapshotID, rec.provisionalEntry, err)
	var spillFiles *directvm.VMStateFiles
	if rec.record.isProvisionalStaged() && (rec.record.VMStatePath != "" || rec.record.MemoryPath != "") {
		spillFiles = &directvm.VMStateFiles{
			StatePath:  rec.record.VMStatePath,
			MemoryPath: rec.record.MemoryPath,
		}
	}
	if rec.record.Kind == fastletapi.SnapshotKindCheckpoint && !errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled) {
		retained, persistedFailed := p.retainFailedCheckpointHandle(ctx, rec.record.SnapshotID, rec.staging, rec.record, err)
		if persistedFailed {
			p.cleanupDirectSpillDir(spillFiles)
		}
		if retained {
			return true
		}
	}
	p.cleanupDirectSpillDir(spillFiles)
	return false
}

func (p *ociArtifactProvider) prepareRecoveredPublish(
	ctx context.Context,
	rec *recoveredOCIPublish,
	budget *pinBudgetReservation,
) (*pendingOCIPublish, bool, error) {
	credentials, err := checkpointCredentialsWithProvider(rec.record.Destination, p.parent.cfg.RegistryProvider)
	if err != nil {
		return nil, p.handleRecoveredPrepareFailure(ctx, rec, err), err
	}
	var pushOptions []ocitemplate.RepositoryOption
	if rec.record.PlainHTTP {
		pushOptions = append(pushOptions, ocitemplate.WithPlainHTTP(true))
	}
	raw, err := os.ReadFile(filepath.Join(rec.staging, snapshotManifestName))
	if err != nil {
		return nil, p.handleRecoveredPrepareFailure(ctx, rec, err), err
	}
	artifactsDir := filepath.Join(rec.staging, "artifacts", "snapshot_"+rec.record.SnapshotID)
	if rec.record.isProvisionalStaged() {
		return p.prepareRecoveredProvisionalPublish(ctx, rec, raw, artifactsDir, credentials, pushOptions, budget)
	}
	prepared, err := p.reprepareRecoveredPackedPublish(ctx, rec, raw, artifactsDir, credentials, pushOptions)
	if err != nil {
		return nil, p.handleRecoveredPrepareFailure(ctx, rec, err), err
	}
	return &pendingOCIPublish{
		staging:             rec.staging,
		snapshotID:          rec.record.SnapshotID,
		artifactsDir:        artifactsDir,
		credentials:         credentials,
		pushOptions:         pushOptions,
		prepared:            prepared,
		localConsumable:     true,
		provisionalWaitPush: rec.record.ProvisionalWaitPush,
		provisionalEntry:    rec.provisionalEntry,
	}, false, nil
}

func (p *ociArtifactProvider) prepareRecoveredProvisionalPublish(
	ctx context.Context,
	rec *recoveredOCIPublish,
	raw []byte,
	artifactsDir string,
	credentials ocitemplate.CredentialFunc,
	pushOptions []ocitemplate.RepositoryOption,
	budget *pinBudgetReservation,
) (*pendingOCIPublish, bool, error) {
	doc, decErr := artifacts.DecodeVMManifest(raw)
	if decErr != nil {
		return nil, p.handleRecoveredPrepareFailure(ctx, rec, decErr), decErr
	}
	if _, statErr := os.Stat(filepath.Join(rec.staging, ".pack-resources-active")); statErr == nil {
		args := append(p.fsbArgs(ociPlainHTTP()), "--build-work-dir", filepath.Join(rec.staging, "pack-work"), "cleanup-pack", "--bundle-dir", rec.staging)
		if output, cleanErr := p.runFSBVM(ctx, args, nil); cleanErr != nil {
			wrappedErr := fmt.Errorf("recover interrupted provisional pack resources: %w: %s", cleanErr, strings.TrimSpace(string(output)))
			return nil, p.handleRecoveredPrepareFailure(ctx, rec, wrappedErr), wrappedErr
		}
	}
	_ = os.RemoveAll(filepath.Join(rec.staging, "pack-work"))
	_ = os.RemoveAll(filepath.Join(rec.staging, ".cache-pins"))
	_ = os.RemoveAll(artifactsDir)

	var stateFiles *directvm.VMStateFiles
	if rec.record.VMStatePath != "" || rec.record.MemoryPath != "" {
		stateFiles = &directvm.VMStateFiles{
			StatePath:  rec.record.VMStatePath,
			MemoryPath: rec.record.MemoryPath,
		}
	}
	idCopy := rec.record.Identity
	pending := &pendingOCIPublish{
		staging:          rec.staging,
		snapshotID:       rec.record.SnapshotID,
		artifactsDir:     artifactsDir,
		publication:      ociPublication{source: rec.record.Source, destination: rec.record.Destination},
		destPlainHTTP:    rec.record.PlainHTTP,
		credentials:      credentials,
		pushOptions:      pushOptions,
		taskRecord:       rec.record,
		localConsumable:  true,
		provisional:      true,
		provisionalEntry: rec.provisionalEntry,
		rawManifest:      raw,
		doc:              doc,
		artifact: directvm.BootArtifact{
			SnapshotID:       rec.record.SnapshotID,
			SnapshotIdentity: &idCopy,
			Kind:             rec.record.Kind,
			Mode:             rec.record.Mode,
			StagingDir:       rec.staging,
			StateFiles:       stateFiles,
			SizeBytes:        rec.record.SizeBytes,
			ResourceLimits:   rec.record.ResourceLimits,
		},
		budget:         budget,
		producedMode:   rec.record.Mode,
		resourceLimits: rec.record.ResourceLimits,
		dirtyCapture:   rec.record.DirtyCapture,
	}
	if matErr := p.materializeProvisionalPublish(ctx, pending, nil); matErr != nil {
		shutdownPreserve, _ := p.handleProvisionalMaterializeFailure(ctx, pending, nil, matErr)
		return nil, shutdownPreserve, fmt.Errorf("resume provisional OCI snapshot pack: %w", matErr)
	}
	rec.record = pending.taskRecord
	return pending, false, nil
}

func (p *ociArtifactProvider) reprepareRecoveredPackedPublish(
	ctx context.Context,
	rec *recoveredOCIPublish,
	raw []byte,
	artifactsDir string,
	credentials ocitemplate.CredentialFunc,
	pushOptions []ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, error) {
	blobCacheDir := filepath.Join(p.parent.cfg.Config.StateRoot, "oci/blobs")
	var (
		prepared *ocitemplate.PreparedPublish
		err      error
	)
	if verifier, ok := p.publisher().(OCIPublishVerifier); ok {
		prepared, err = verifier.PreparePublishVerifyDigest(ctx, artifactsDir, rec.record.Destination, raw, credentials, blobCacheDir, pushOptions...)
	} else {
		prepared, err = p.publisher().PreparePublish(ctx, artifactsDir, rec.record.Destination, raw, credentials, blobCacheDir, pushOptions...)
	}
	if err != nil {
		return nil, fmt.Errorf("re-prepare recovered OCI publish: %w", err)
	}
	if prepared.ArtifactDigest != rec.record.ArtifactDigest || prepared.Published.Reference != rec.record.Published.Reference {
		return nil, fmt.Errorf("recovered OCI publish digest mismatch: want %s, got %s", rec.record.ArtifactDigest, prepared.ArtifactDigest)
	}
	return prepared, nil
}

func (p *ociArtifactProvider) cleanupSnapshotStaging(ctx context.Context, staging string) error {
	if _, err := os.Stat(filepath.Join(staging, ".pack-resources-active")); err == nil {
		args := append(p.fsbArgs(ociPlainHTTP()), "--build-work-dir", filepath.Join(staging, "pack-work"), "cleanup-pack", "--bundle-dir", staging)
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

func readPackedSnapfilesVirtualSize(staging, artifactsDir string) int64 {
	if artifactsDir != "" {
		if raw, err := os.ReadFile(filepath.Join(artifactsDir, "manifest", "index.json")); err == nil {
			var index struct {
				SnapfilesVirtualSizeBytes int64 `json:"snapfiles_vsize_bytes,omitempty"`
			}
			if json.Unmarshal(raw, &index) == nil && index.SnapfilesVirtualSizeBytes > 0 {
				return index.SnapfilesVirtualSizeBytes
			}
		}
	}
	if staging != "" {
		if parent, err := ocitemplate.ReadSnapfilesParent(staging); err == nil && parent.VirtualSizeBytes > 0 {
			return parent.VirtualSizeBytes
		}
	}
	return 0
}

func buildPublishedSnapfilesParent(
	staging, artifactsDir string,
	published *ocitemplate.PublishedCheckpoint,
	snapVsizeOverride int64,
) (ocitemplate.SnapfilesParent, []string, bool, error) {
	if published == nil || published.Reference == "" {
		return ocitemplate.SnapfilesParent{}, nil, false, nil
	}
	vsizeBytes := snapVsizeOverride
	if vsizeBytes <= 0 {
		vsizeBytes = readPackedSnapfilesVirtualSize(staging, artifactsDir)
	}
	if vsizeBytes <= 0 || vsizeBytes%(1<<30) != 0 {
		return ocitemplate.SnapfilesParent{}, nil, false, nil
	}
	trimmed := strings.TrimPrefix(published.Reference, ocitemplate.Prefix)
	ref, err := registry.ParseReference(trimmed)
	if err != nil {
		return ocitemplate.SnapfilesParent{}, nil, false, err
	}
	rawManifest, ok := published.Manifests[trimmed]
	if !ok || len(rawManifest) == 0 {
		return ocitemplate.SnapfilesParent{}, nil, false, nil
	}
	var manifest oci.Manifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		return ocitemplate.SnapfilesParent{}, nil, false, err
	}
	baseLayers := 0
	if rawBase := strings.TrimSpace(manifest.Annotations[ocitemplate.AnnotationSnapfilesBaseLayers]); rawBase != "" {
		parsedBase, parseErr := strconv.Atoi(rawBase)
		if parseErr != nil || parsedBase < 0 {
			return ocitemplate.SnapfilesParent{}, nil, false, fmt.Errorf("invalid %s annotation %q", ocitemplate.AnnotationSnapfilesBaseLayers, rawBase)
		}
		baseLayers = parsedBase
	}
	parent := ocitemplate.SnapfilesParent{
		Repository:       ref.Registry + "/" + ref.Repository,
		VirtualSizeBytes: vsizeBytes,
		Lowers:           append([]oci.Descriptor(nil), manifest.Layers...),
		BaseLayers:       baseLayers,
	}
	if err := parent.Validate(); err != nil {
		return ocitemplate.SnapfilesParent{}, nil, false, err
	}
	requiredSet := make(map[string]struct{}, len(published.RequiredLocalBlobs))
	for _, sum := range published.RequiredLocalBlobs {
		requiredSet[sum] = struct{}{}
	}
	seenLocal := make(map[string]struct{})
	var localOnly []string
	for _, layer := range parent.Lowers {
		sum := layer.Digest.String()
		if _, dup := seenLocal[sum]; dup {
			continue
		}
		_, isRequiredLocal := requiredSet[sum]
		isFreshStagingBlob := false
		if !isRequiredLocal && artifactsDir != "" {
			if _, statErr := os.Lstat(filepath.Join(artifactsDir, "blobs", "sha256", layer.Digest.Encoded())); statErr == nil {
				isFreshStagingBlob = true
			}
		}
		if isRequiredLocal || isFreshStagingBlob {
			seenLocal[sum] = struct{}{}
			localOnly = append(localOnly, sum)
		}
	}
	return parent, localOnly, true, nil
}

func (p *ociArtifactProvider) advanceDirtyBaselineForSnapshot(
	ctx context.Context,
	staging, artifactsDir, snapshotID string,
	producedMode fastletapi.SnapshotMode,
	published *ocitemplate.PublishedCheckpoint,
	snapVsizeOverride int64,
	dirtyCaptureOverride *dirtyCaptureMeta,
	remoteConfirmed bool,
) {
	if producedMode != fastletapi.SnapshotModeFull {
		return
	}
	var meta dirtyCaptureMeta
	if dirtyCaptureOverride != nil && dirtyCaptureOverride.Epoch > 0 && dirtyCaptureOverride.Identity.SandboxUID != "" {
		meta = *dirtyCaptureOverride
	} else {
		readMeta, ok, err := readDirtyCaptureMeta(staging)
		if err != nil || !ok {
			return
		}
		meta = readMeta
	}
	parent, localOnlyDigests, ok, err := buildPublishedSnapfilesParent(staging, artifactsDir, published, snapVsizeOverride)
	if err != nil {
		klog.FromContext(ctx).V(2).Info("skipping live dirty-page baseline advance after invalid snapfiles parent",
			"sandboxUID", meta.Identity.SandboxUID, "snapshotID", snapshotID, "epoch", meta.Epoch, "err", err)
		return
	}
	if !ok {
		return
	}
	if remoteConfirmed {
		localOnlyDigests = nil
	}
	var (
		advanced   bool
		advanceErr error
	)
	if p.parent.cfg.InstanceStore != nil {
		advanced, advanceErr = p.parent.cfg.InstanceStore.AdvanceDirtyBaseline(
			context.WithoutCancel(ctx), meta.Identity, meta.Epoch, snapshotID, parent, localOnlyDigests, remoteConfirmed,
		)
	} else {
		advanced, advanceErr = advanceDirtyBaselineOnDisk(
			p.parent.cfg.Config.StateRoot, meta.Identity, meta.Epoch, snapshotID, parent, localOnlyDigests, remoteConfirmed,
		)
	}
	if advanceErr != nil {
		klog.FromContext(ctx).Error(advanceErr, "failed to advance live dirty-page baseline; next snapshot will fall back to Full",
			"sandboxUID", meta.Identity.SandboxUID, "snapshotID", snapshotID, "epoch", meta.Epoch)
		return
	}
	if advanced {
		klog.FromContext(ctx).V(2).Info("advanced live dirty-page snapfiles baseline",
			"sandboxUID", meta.Identity.SandboxUID, "snapshotID", snapshotID, "epoch", meta.Epoch,
			"layers", len(parent.Lowers), "baseLayers", parent.BaseLayers, "remoteConfirmed", remoteConfirmed)
	}
}

func advanceDirtyBaselineOnDisk(
	stateRoot string,
	identity fastletapi.SandboxIdentity,
	epoch uint64,
	snapshotID string,
	parent ocitemplate.SnapfilesParent,
	localOnlyDigests []string,
	remoteConfirmed bool,
) (bool, error) {
	if stateRoot == "" || epoch == 0 || identity.SandboxUID == "" {
		return false, nil
	}
	dir, err := sandboxDir(stateRoot, identity.SandboxUID)
	if err != nil {
		return false, err
	}
	state, err := loadState(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if !runtimecontract.SameRuntimeIdentity(state.Config.Identity, identity) {
		return false, nil
	}
	if !applyDirtyBaselineAdvance(state, epoch, snapshotID, parent, localOnlyDigests, remoteConfirmed) {
		return false, nil
	}
	if err := saveStateAtomic(dir, state); err != nil {
		return false, err
	}
	return true, nil
}
