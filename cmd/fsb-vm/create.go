package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackerconfig"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
)

// createOptions holds the create-command flags (ADR-007/009/010). The machine
// sizing is fixed by the snapshot, so create takes no vCPU/memory flags.
type createOptions struct {
	prepareOnly       bool
	localManifestOnly bool
	namespace         string
	templateFile      string
	kernel            string
	network           string
	force             bool
}

func newCreateCommand() *cobra.Command {
	options := &createOptions{}
	command := &cobra.Command{
		Use:   "create -f template.json",
		Short: "Restore and start a microVM from a remote template",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runCreate(cmd.Context(), options)
		},
	}
	flags := command.Flags()
	flags.BoolVar(&options.prepareOnly, "prepare-only", false, "attach template disks for an external Firecracker lifecycle owner")
	flags.BoolVar(&options.localManifestOnly, "local-manifest-only", false, "resolve OCI manifests from local cache only without querying the registry")
	flags.StringVar(&options.namespace, "namespace", "", "optional Sandbox namespace for Pod-private local publication lookup under --local-manifest-only")
	flags.StringVarP(&options.templateFile, "file", "f", "", "path to template.json (required)")
	flags.StringVar(&options.kernel, "kernel", "", "override the resolved vmlinux path")
	flags.StringVar(&options.network, "network", networkNone, "network provider (only 'none' is supported)")
	flags.BoolVar(&options.force, "force", false, "downgrade version-compatibility errors to warnings")
	_ = command.MarkFlagRequired("file")
	return command
}

// rollback accumulates compensating actions executed in reverse order when
// the build flow fails partway. Steps are pushed in dependency order (a
// directory before the devices, mounts and VMM backed by its files), so the
// first step that fails stops the rollback: every earlier step guards a
// resource the failed one may still use, such as the config and upper of a
// live device or a local lower blob. Those are kept for a retry and listed
// in the returned error.
type rollback struct {
	steps []rollbackStep
}

type rollbackStep struct {
	describe func() string
	undo     func() error
}

func (r *rollback) push(resource string, undo func() error) {
	r.pushDescribed(func() string { return resource }, undo)
}

// pushDescribed registers a step whose resource description is rendered
// only when the rollback reports it (a reattached device changes its id).
func (r *rollback) pushDescribed(describe func() string, undo func() error) {
	r.steps = append(r.steps, rollbackStep{describe: describe, undo: undo})
}

func (r *rollback) run() error {
	return r.runFrom(0)
}

// runFrom releases a stage while leaving its backing resources registered
// for later rollback. A failed release protects the earlier steps as well.
func (r *rollback) runFrom(start int) error {
	steps := r.steps
	r.steps = steps[:start]
	for index := len(steps) - 1; index >= start; index-- {
		if err := steps[index].undo(); err != nil {
			r.disarm()
			kept := make([]string, 0, index+1)
			for _, step := range steps[:index+1] {
				kept = append(kept, step.describe())
			}
			return fmt.Errorf("rollback stopped at %s: %w; kept for retry: %s",
				steps[index].describe(), err, strings.Join(kept, ", "))
		}
	}
	return nil
}

func (r *rollback) disarm() { r.steps = nil }

func runCreate(ctx context.Context, options *createOptions) error { //nolint:gocognit,maintidx // ordered device transaction keeps rollback ownership visible
	provider, err := selectNetworkProvider(options.network)
	if err != nil {
		return err
	}
	template, err := loadTemplate(options.templateFile)
	if err != nil {
		return err
	}
	dockerAuth, err := parseDockerConfig(template.Template.Auth.DockerAuth)
	if err != nil {
		return err
	}

	// Startup reachability check: the daemon is pre-deployed via systemd; the
	// CLI never launches it (ADR-002).
	tStart := time.Now()
	ublkd := newUblkdClient(global.ublkdSocket)
	if err := ublkd.Ping(ctx); err != nil {
		return err
	}
	tPing := time.Since(tStart)
	t0 := time.Now()
	resolveTpl := resolveTemplate
	if options.localManifestOnly {
		resolveTpl = func(ctx context.Context, tpl *templateFile, auth dockerConfig) error {
			return resolveTemplateLocalOnlyInNamespace(ctx, tpl, auth, options.namespace)
		}
	}
	if err := resolveTpl(ctx, &template, dockerAuth); err != nil {
		return err
	}
	tResolveTpl := time.Since(t0)

	release, err := lockSandbox(template.SandboxID)
	if err != nil {
		return err
	}
	defer release()

	layout := newSandboxLayout(template.SandboxID)
	if err := claimSandbox(layout, template.SandboxID); err != nil {
		return err
	}
	state := &sandboxState{
		SandboxID:        template.SandboxID,
		Phase:            phaseCreating,
		RootfsRef:        template.rootfsRef(),
		SnapfilesRef:     template.snapfilesRef(),
		TemplateMetadata: template.Metadata,
		Network:          provider.Name(),
		MountPoint:       layout.mountPoint,
		APISocket:        layout.apiSocket,
		SerialLog:        layout.serialLog,
		CreatedAt:        time.Now().UTC().Format(time.RFC3339),
	}
	if template.RootfsMetadata != nil {
		state.RootfsMetadataSHA256 = artifacts.SHA256Of(template.RootfsMetadata.Manifest)
		state.TemplateMetadata = nil
	}
	// The creating record is the first durable write: from here on a crash
	// leaves state.json behind, and delete reclaims whatever was allocated.
	if err := writeStateAtomic(layout.home, state); err != nil {
		return errors.Join(err, removeSandboxDirs(layout))
	}

	created := false
	defer func() {
		if created {
			return
		}
		rollbackFailedCreate(ublkd, template.SandboxID, layout, state)
	}()
	persist := func() error { return writeState(layout.home, state) }

	// Synchronize credentials before resolving manifests, including failed creates.
	// Step 3: hand the credential to overlaybd's global cred.json before any
	// device add, or overlaybd's on-demand pulls fail with 401.
	t0 = time.Now()
	imageRefs := []string{state.RootfsRef}
	if state.SnapfilesRef != "" {
		imageRefs = append(imageRefs, state.SnapfilesRef)
	}
	handoff, err := overlaybdCredentials(dockerAuth, imageRefs...)
	if err != nil {
		return err
	}
	if err := mergeCredentials(global.credFile, handoff); err != nil {
		return err
	}
	tCred := time.Since(t0)

	// Resolve rootfs lowers before preparing the VM metadata files.
	t0 = time.Now()
	resolveImg := resolveImage
	if options.localManifestOnly {
		resolveImg = func(ctx context.Context, imageRef string, auth dockerConfig) (resolvedImage, error) {
			return resolveImageLocalOnlyInNamespace(ctx, imageRef, auth, options.namespace)
		}
	}
	rootfsImage, err := resolveImg(ctx, state.RootfsRef, dockerAuth)
	if err != nil {
		return err
	}
	// The base boundary rides with the rootfs manifest; record it before the
	// next persist so checkpoint capture finds it in state.json.
	state.RootfsBaseLayers = rootfsImage.BaseLayers
	tResolveImg := time.Since(t0)

	t0 = time.Now()
	if options.localManifestOnly {
		if err := prepareTemplateMetadataLocalOnlyInNamespace(ctx, ublkd, layout.home, state, template.RootfsMetadata, dockerAuth, options.namespace); err != nil {
			return err
		}
	} else if err := prepareTemplateMetadata(ctx, ublkd, layout.home, state, template.RootfsMetadata, dockerAuth); err != nil {
		return err
	}
	tSnapfiles := time.Since(t0)
	layout.mountPoint = state.MountPoint

	t0 = time.Now()
	metadata, err := loadManifest(filepath.Join(layout.mountPoint, inDiskManifest))
	if err != nil {
		return err
	}
	resolvedVersion := ""
	if global.vmmDir != "" {
		selected, err := firecrackervmm.Resolve(ctx, global.vmmDir, metadata.Compatibility.FirecrackerVersion, false)
		if err != nil {
			return err
		}
		global.firecrackerBin = selected.BinaryPath
		state.VMM = &selected
		resolvedVersion = selected.Version
	}
	if err := validateManifest(metadata, global.firecrackerBin, resolvedVersion, options.force && global.vmmDir == ""); err != nil {
		return err
	}
	tVMMCheck := time.Since(t0)
	state.VCPU, state.MemoryMB = metadata.Machine.VCPUCount, int(metadata.Machine.MemoryMiB)

	// rootfs device: create the hybrid writable upper sized from the
	// authoritative disk size, then attach it.
	t0 = time.Now()
	rootfsConfig, err := writeRootfsConfig(ctx, layout.home, rootfsImage, int(metadata.Machine.RootfsSizeMiB))
	if err != nil {
		return err
	}
	tRootfsCfg := time.Since(t0)
	t0 = time.Now()
	persistPreAttach := func() error { return writeStateAtomic(layout.home, state) }
	rootfsDevPath, err := acquireSandboxDevice(ctx, ublkd, rootfsConfig, &state.Rootfs, persistPreAttach, persist)
	if err != nil {
		return err
	}
	tAcquireDev := time.Since(t0)
	fmt.Fprintf(os.Stderr, "fsb-vm create timing: sandbox=%s rootfsOnly=%t layers=%d total=%s ping=%s resolveTpl=%s cred=%s resolveImg=%s snapfiles=%s vmmCheck=%s rootfsCfg=%s ublkdAcquire=%s\n",
		template.SandboxID, metadata.IsRootfsOnly(), len(rootfsImage.Lowers), time.Since(tStart), tPing, tResolveTpl, tCred, tResolveImg, tSnapfiles, tVMMCheck, tRootfsCfg, tAcquireDev)

	if options.prepareOnly {
		created = true
		return nil
	}
	// Step 6: resolve the kernel path (ADR-004). Firecracker snapshot restore
	// carries the guest kernel in the memory state, but the ADR requires the
	// host-local vmlinux to be present and version-matched.
	kernel, err := resolveKernel(global.kernelDir, metadata.Kernel.Version, options.kernel)
	if err != nil {
		return err
	}

	// Step 7: point the snapshot's relative rootfs drive path at this host's
	// device, launch Firecracker inside the runtime directory and resume.
	if _, err := linkRootfsDrive(layout.runtime, rootfsDevPath); err != nil {
		return err
	}
	process, err := launchFirecracker(global.firecrackerBin, layout.runtime, layout.apiSocket, template.SandboxID, layout.serialLog, metadata.Machine.PCIEnabled)
	if err != nil {
		return err
	}
	state.Firecracker = &process
	if err := persist(); err != nil {
		return err
	}
	if err := startTemplateVM(ctx, layout, metadata, provider, kernel); err != nil {
		return err
	}

	// Step 8: mark the sandbox running and report.
	state.Phase = phaseRunning
	if err := persist(); err != nil {
		return err
	}
	created = true
	printSandbox(state)
	return nil
}

// claimSandbox atomically takes ownership of the sandbox id: os.Mkdir fails
// if the home already exists, so two creates can never share (and later roll
// back) the same directories even without the operation lock.
func claimSandbox(layout sandboxLayout, sandboxID string) error {
	if err := os.MkdirAll(filepath.Dir(layout.home), 0o750); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}
	if err := os.Mkdir(layout.home, 0o750); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("sandbox %q already exists at %s", sandboxID, layout.home)
		}
		return fmt.Errorf("create sandbox home %s: %w", layout.home, err)
	}
	if err := os.MkdirAll(filepath.Dir(layout.runtime), 0o750); err != nil {
		_ = os.Remove(layout.home)
		return fmt.Errorf("create runtime directory root: %w", err)
	}
	if err := os.Mkdir(layout.runtime, 0o750); err != nil {
		_ = os.Remove(layout.home)
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("sandbox %q has a leftover runtime directory %s; run `delete %s` first", sandboxID, layout.runtime, sandboxID)
		}
		return fmt.Errorf("create runtime directory %s: %w", layout.runtime, err)
	}
	return nil
}

func diffMemorySnapshotEnabled() bool {
	return artifacts.DiffMemorySnapshotEnabled(func(msg string) { fmt.Fprintln(os.Stderr, "warning:", msg) })
}

func isCheckpointMetadata(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var envelope struct {
		Checkpoint *artifacts.CheckpointOwner `json:"checkpoint"`
	}
	return json.Unmarshal(raw, &envelope) == nil && envelope.Checkpoint != nil
}

func resolveSnapfilesBaseLayers(image resolvedImage, metadata json.RawMessage) int {
	if image.BaseLayers > 0 {
		return image.BaseLayers
	}
	// Pre-existing Golden Templates carry a single unannotated snapfiles layer
	// whose blocks are shared across sandboxes; legacy single-layer checkpoints
	// carry checkpoint ownership and have no shared template base.
	if !isCheckpointMetadata(metadata) {
		return len(image.Lowers)
	}
	return 0
}

func prepareTemplateMetadata(ctx context.Context, ublkd *ublkdClient, home string, state *sandboxState, metadata *ocitemplate.RootfsMetadata, auth dockerConfig) error {
	return prepareTemplateMetadataWithResolver(ctx, ublkd, home, state, metadata, auth, resolveImage)
}

func prepareTemplateMetadataLocalOnlyInNamespace(ctx context.Context, ublkd *ublkdClient, home string, state *sandboxState, metadata *ocitemplate.RootfsMetadata, auth dockerConfig, namespace string) error {
	return prepareTemplateMetadataWithResolver(ctx, ublkd, home, state, metadata, auth, func(ctx context.Context, imageRef string, auth dockerConfig) (resolvedImage, error) {
		return resolveImageLocalOnlyInNamespace(ctx, imageRef, auth, namespace)
	})
}

func prepareTemplateMetadataWithResolver(ctx context.Context, ublkd *ublkdClient, home string, state *sandboxState, metadata *ocitemplate.RootfsMetadata, auth dockerConfig, resolve func(context.Context, string, dockerConfig) (resolvedImage, error)) error {
	if metadata == nil {
		image, err := resolve(ctx, state.SnapfilesRef, auth)
		if err != nil {
			return err
		}
		state.SnapfilesBaseLayers = resolveSnapfilesBaseLayers(image, state.TemplateMetadata)
		return acquireSharedSnapfiles(ctx, ublkd, home, state, image, auth)
	}
	if err := os.Mkdir(state.MountPoint, 0o750); err != nil {
		return err
	}
	if err := writeFileAtomicNoSync(filepath.Join(state.MountPoint, inDiskManifest), metadata.Manifest, 0o600); err != nil {
		return err
	}
	for name, raw := range metadata.StateFiles {
		if err := writeFileAtomicNoSync(filepath.Join(state.MountPoint, name), raw, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// addSandboxDevice attaches config through ublkd add, used for the shared
// read-only snapfiles that the pool does not serve.
func addSandboxDevice(ctx context.Context, ublkd *ublkdClient, config string, record **deviceRecord, persist func() error) (string, error) {
	*record = &deviceRecord{Config: config, DevID: -1}
	return attachSandboxDevice(ctx, ublkd.Add, record, persist, persist)
}

// acquireSandboxDevice attaches config through ublkd acquire, an exclusive
// lease the warm pool can serve. Teardown must use Release.
func acquireSandboxDevice(ctx context.Context, ublkd *ublkdClient, config string, record **deviceRecord, persistBefore, persistAfter func() error) (string, error) {
	*record = &deviceRecord{Config: config, DevID: -1, Acquired: true}
	return attachSandboxDevice(ctx, ublkd.Acquire, record, persistBefore, persistAfter)
}

// attachSandboxDevice persists the pre-recorded device before calling attach so
// a crash mid-call leaves a trace, then completes the record once ublkd replies.
func attachSandboxDevice(ctx context.Context, attach func(context.Context, string) (int, string, error),
	record **deviceRecord, persistBefore, persistAfter func() error) (string, error) {
	if err := persistBefore(); err != nil {
		return "", err
	}
	var stamp ublkdSocketStamp
	captureCtx := context.WithValue(ctx, socketCaptureKey{}, &stamp)
	devID, devPath, err := attach(captureCtx, (*record).Config)
	if err != nil {
		(*record).addOutcomeUnknown = errors.Is(err, errAddOutcomeUnknown)
		return "", err
	}
	(*record).DevID, (*record).DevPath, (*record).Socket = devID, devPath, stamp.toRecord()
	return devPath, persistAfter()
}

// resumeVM drives the Firecracker restore sequence: LoadSnapshot must be the
// first API call (v1.16 rejects prior device/machine config) and opens the
// rootfs drive through the relative rootfs.dev link; the network is then
// acquired and the VM resumed (ADR create flow §7).
func resumeVM(ctx context.Context, layout sandboxLayout, metadata artifacts.VMManifest, provider networkProvider) error {
	client := newFirecrackerClient(layout.apiSocket)
	defer client.close()

	readyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.waitReady(readyCtx); err != nil {
		return err
	}

	if err := client.loadSnapshot(ctx, snapshotLoadRequest{
		SnapshotPath: filepath.Join(layout.mountPoint, inDiskVMState),
		MemBackend: snapshotMemBackend{
			BackendType: "File",
			BackendPath: filepath.Join(layout.mountPoint, inDiskMemfile),
		},
		TrackDirtyPages: diffMemorySnapshotEnabled(),
		ResumeVM:        false,
	}); err != nil {
		return fmt.Errorf("load snapshot: %w", err)
	}

	if _, cleanup, err := provider.Acquire(ctx, metadata); err != nil {
		return fmt.Errorf("acquire network: %w", err)
	} else {
		// The cleanup callback is a no-op for the none provider; teardown of
		// a real device is owned by delete once the networking integration
		// lands (ADR-010).
		_ = cleanup
	}

	if err := client.resume(ctx); err != nil {
		return fmt.Errorf("resume VM: %w", err)
	}
	return nil
}

// resolveKernel maps manifest.kernel.version to a host-local vmlinux path
// (ADR-004). An explicit override wins; a missing file is a hard error.
func resolveKernel(kernelDir, kernelVersion, override string) (string, error) {
	return firecrackerconfig.ResolveKernel(kernelDir, kernelVersion, override)
}

// printSandbox reports the created sandbox on stdout.
func printSandbox(state *sandboxState) {
	fmt.Printf("sandbox %s created\n", state.SandboxID)
	fmt.Printf("  firecracker pid : %d\n", state.Firecracker.PID)
	fmt.Printf("  api socket      : %s\n", state.APISocket)
	fmt.Printf("  rootfs device   : %s (dev_id %d)\n", state.Rootfs.DevPath, state.Rootfs.DevID)
	if state.SharedSnapfiles != "" {
		fmt.Printf("  snapfiles shared: %s\n", state.MountPoint)
	} else if state.Snapfiles != nil {
		fmt.Printf("  snapfiles device: %s (dev_id %d)\n", state.Snapfiles.DevPath, state.Snapfiles.DevID)
	}
	fmt.Printf("  vcpu / memory   : %d / %d MiB\n", state.VCPU, state.MemoryMB)
	fmt.Printf("  network         : %s\n", state.Network)
}

// startTemplateVM selects cold boot or Full restore from the declared mode; missing RAM never triggers an implicit fallback.
func startTemplateVM(ctx context.Context, layout sandboxLayout, metadata artifacts.VMManifest, provider networkProvider, kernel string) error {
	if !metadata.IsRootfsOnly() {
		return resumeVM(ctx, layout, metadata, provider)
	}
	client := newFirecrackerClient(layout.apiSocket)
	defer client.close()
	ready, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.waitReady(ready); err != nil {
		return err
	}
	return configureRootfsBoot(ctx, client, layout, metadata, provider, kernel)
}
func configureRootfsBoot(ctx context.Context, client *firecrackerClient, layout sandboxLayout, metadata artifacts.VMManifest, provider networkProvider, kernel string) error {
	if err := metadata.Validate(); err != nil {
		return err
	}
	if !metadata.IsRootfsOnly() || kernel == "" {
		return errors.New("explicit rootfsOnly metadata and resolved kernel required")
	}
	host, cleanup, err := provider.Acquire(ctx, metadata)
	if err != nil {
		return err
	}
	success := false
	defer func() {
		if !success && cleanup != nil {
			_ = cleanup()
		}
	}()
	ops, err := firecrackerconfig.RootfsBoot(metadata, kernel, rootfsDriveLink, host, "guest-control.sock")
	if err != nil {
		return err
	}
	for _, op := range ops {
		if err := client.do(ctx, "PUT", op.Path, op.Body, nil); err != nil {
			return err
		}
	}
	if err := client.startInstance(ctx); err != nil {
		return err
	}
	success = true
	return nil
}

func rollbackFailedCreate(ublkd *ublkdClient, sandboxID string, layout sandboxLayout, state *sandboxState) {
	rollbackCtx, cancelRollback := context.WithTimeout(context.Background(), 30*time.Second)
	err := releaseSandbox(rollbackCtx, ublkd, layout, state)
	cancelRollback()
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: rollback of sandbox %s is incomplete; state kept in %s, retry with `delete %s`: %v\n",
			sandboxID, layout.home, sandboxID, err)
		return
	}
	if err := removeSandboxDirs(layout); err != nil {
		fmt.Fprintf(os.Stderr, "warning: %v\n", err)
	}
	pruneCtx, cancelPrune := context.WithTimeout(context.Background(), 10*time.Second)
	if err := pruneSharedSnapfiles(pruneCtx, ublkd, false); err != nil {
		fmt.Fprintf(os.Stderr, "warning: prune shared snapfiles: %v\n", err)
	}
	cancelPrune()
}
