package firecracker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/observability"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

// launchSession binds the selected Firecracker executable and process to the
// durable attempt. The launch is complete only after the coordinator verifies
// boot and commits the running phase.
type launchSession struct {
	driver                                                            *Driver
	state                                                             *SandboxState
	metadata                                                          ociRestoreMetadata
	rootfsDriveName                                                   string
	binaryPath                                                        string
	jailerPath                                                        string
	jailRoot                                                          string
	logDir                                                            string
	directory                                                         string
	snapshot                                                          restoreFiles
	pinnedKernel                                                      string
	client                                                            *Client
	acquireDur, rootfsDur, infraDur, launchDur, configureDur, bootDur time.Duration
}

func (b *launchSession) Start(ctx context.Context, spec directvm.VMStartSpec) error {
	return b.boot(ctx, spec, nil)
}

func (b *launchSession) Restore(ctx context.Context, spec directvm.VMStartSpec) error {
	return b.boot(ctx, spec, &b.snapshot)
}

func (b *launchSession) boot(ctx context.Context, spec directvm.VMStartSpec, state *restoreFiles) error {
	if err := b.launch(ctx, spec); err != nil {
		return err
	}
	configureStarted := time.Now()
	jailed := b.jailRoot != ""
	loadStage := "vm.snapshot_load"
	if state == nil {
		loadStage = "vm.configure"
	}
	loadCtx, finishLoad := startStage(ctx, loadStage)
	var err error
	if state == nil {
		err = configureRootfsVM(loadCtx, b.client, spec.Network, b.metadata, b.pinnedKernel, b.rootfsDriveName, jailed)
	} else {
		err = configureRestoreVM(loadCtx, b.client, spec.Network, state.state, state.memory, jailed, b.state.DirtyPagesTracked)
	}
	finishLoad(err)
	if err != nil {
		return err
	}
	b.configureDur = time.Since(configureStarted)
	bootStarted := time.Now()
	if state == nil {
		err = b.client.Start(ctx)
		if err == nil {
			_, err = waitVMRunning(ctx, b.client, b.driver.config.BootTimeoutSeconds)
		}
	} else {
		_, err = resumeVM(ctx, b.client, b.driver.config.BootTimeoutSeconds)
	}
	b.bootDur = time.Since(bootStarted)
	return err
}

func (b *launchSession) launch(ctx context.Context, spec directvm.VMStartSpec) (resultErr error) {
	ctx, span := observability.Start(ctx, "fastlet.firecracker.vm.launch")
	defer func() { observability.End(span, resultErr) }()
	if !runtimecontract.SameRuntimeIdentity(b.state.Config.Identity, spec.VM.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	started := time.Now()
	id := b.state.Config.Identity.SandboxUID
	process, err := b.driver.launchVM(ctx, launchConfig{
		BinaryPath: b.binaryPath, JailerPath: b.jailerPath, SandboxID: id,
		APIAddress: b.state.APIAddress, WorkingDir: b.directory,
		LogPath: filepath.Join(b.logDir, processLogName), CgroupPath: spec.Cgroup,
	}, spec.Network)
	if err != nil {
		return err
	}
	b.state.PID = process.PID()
	b.driver.rememberProcess(id, process)
	if err := spec.PersistRuntimeHandles(ctx); err != nil {
		return err
	}
	if err := b.driver.waitSocket(ctx, b.state.APIAddress, firecrackerSocketWaitTimeout); err != nil {
		return fmt.Errorf("%w: firecracker API socket did not appear: %w%s", ErrRuntimeNotInitialized, err, readProcessLog(b.logDir))
	}
	b.client = b.driver.newClient(b.state.APIAddress)
	if b.state.VMM != nil {
		actual, err := b.client.Version(observability.WithoutTracing(ctx))
		if err != nil {
			return err
		}
		if actual != b.state.VMM.Version {
			return fmt.Errorf("launched VMM version %s differs from selected %s", actual, b.state.VMM.Version)
		}
	}
	if b.jailRoot != "" {
		if err := b.driver.alignJailKVM(hostKVMDevicePath, jailedKVMDevicePath(b.jailRoot)); err != nil {
			return fmt.Errorf("%w: align jailed KVM device: %w", ErrRuntimeNotInitialized, err)
		}
	}
	b.launchDur = time.Since(started)
	return nil
}

func (b *launchSession) InspectBoot(ctx context.Context) (directvm.VMObservation, error) {
	// Start and Restore both wait for the Firecracker Running observation.
	if err := verifyBootMachine(ctx, b.client, b.state); err != nil {
		return directvm.VMObservation{}, err
	}
	return directvm.VMObservation{PID: b.state.PID, State: runtimecontract.RuntimeRunning, BootVerified: true}, nil
}

func (b *launchSession) Abort(ctx context.Context) error {
	if b.state.PID == 0 && b.driver.runtimeCgroups == nil {
		// Without a cgroup, launch relies on ProcessRunner returning a handle
		// on every successful exec.
		return nil
	}
	return b.driver.stopOwnedVM(ctx, b.state, b.driver.runtimeCgroups)
}

func (b *launchSession) FinishBoot(ctx context.Context, infraDuration time.Duration) {
	if !b.metadata.IsRootfsOnly() {
		clockContext, finish := startStage(ctx, "vm.guest_clock_sync")
		b.driver.syncGuestClock(clockContext, b.state, b.metadata, b.client)
		finish(nil)
	}
	b.infraDur = infraDuration
	b.state.StageDurations = map[string]time.Duration{
		"acquire": b.acquireDur, "rootfs": b.rootfsDur, "infra": b.infraDur,
		"launch": b.launchDur, "configure": b.configureDur, "boot": b.bootDur,
	}
}

func (b *launchSession) DidStart(ctx context.Context) {
	klog.FromContext(ctx).Info("firecracker sandbox created",
		"rootfsOnly", b.metadata.IsRootfsOnly(), "acquire", b.acquireDur.String(), "rootfs", b.rootfsDur.String(),
		"infra", b.infraDur.String(), "launch", b.launchDur.String(), "configure", b.configureDur.String(), "boot", b.bootDur.String())
	b.driver.publishVMMetadata(b.logDir, b.state.Config.Identity)
}

func (b *launchSession) Close() {
	if b.client != nil {
		b.client.Close()
	}
	if b.pinnedKernel != "" {
		_ = os.Remove(b.pinnedKernel)
	}
}
