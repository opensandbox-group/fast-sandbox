package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

// bootAdapter binds the selected Firecracker executable and process to the
// durable attempt. The launch is complete only after the coordinator verifies
// boot and commits the running phase.
type bootAdapter struct {
	driver                                                            *Driver
	state                                                             *SandboxState
	metadata                                                          ociRestoreMetadata
	source                                                            string
	rootfsDriveName                                                   string
	binaryPath                                                        string
	jailerPath                                                        string
	jailRoot                                                          string
	logDir                                                            string
	directory                                                         string
	stateFiles                                                        directvm.VMStateFiles
	process                                                           Process
	client                                                            *Client
	acquireDur, rootfsDur, infraDur, launchDur, configureDur, bootDur time.Duration
}

func (b *bootAdapter) Start(ctx context.Context, spec directvm.VMStartSpec) error {
	return b.boot(ctx, spec, nil)
}

func (b *bootAdapter) Restore(ctx context.Context, spec directvm.VMStartSpec, state directvm.VMStateFiles) error {
	b.stateFiles = state
	return b.boot(ctx, spec, &state)
}

func (b *bootAdapter) boot(ctx context.Context, spec directvm.VMStartSpec, state *directvm.VMStateFiles) error {
	b.directory = spec.VM.Directory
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
		err = configureRootfsVM(loadCtx, b.client, spec.Network, b.metadata, spec.Parameters.Kernel, b.rootfsDriveName, jailed)
	} else {
		err = configureRestoreVM(loadCtx, b.client, spec.Network, state.State, state.Memory, jailed, b.state.DirtyPagesTracked)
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

func (b *bootAdapter) launch(ctx context.Context, spec directvm.VMStartSpec) (resultErr error) {
	ctx, span := observability.Start(ctx, "fastlet.firecracker.vm.launch")
	defer func() { observability.End(span, resultErr) }()
	started := time.Now()
	id := spec.VM.Identity.SandboxUID
	process, err := b.driver.launchVM(ctx, launchConfig{
		BinaryPath: b.binaryPath, JailerPath: b.jailerPath, SandboxID: id,
		APIAddress: b.state.APIAddress, WorkingDir: b.directory,
		LogPath: filepath.Join(b.logDir, processLogName), CgroupPath: spec.Cgroup,
	}, spec.Network)
	if err != nil {
		return err
	}
	b.process = process
	b.state.PID = process.PID()
	b.driver.rememberProcess(id, process)
	if err := saveStateAtomic(b.directory, b.state); err != nil {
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

func (b *bootAdapter) Inspect(ctx context.Context, vm directvm.VMRef, _ directvm.BootParameters) (directvm.VMObservation, error) {
	if !runtimecontract.SameRuntimeIdentity(b.state.Config.Identity, vm.Identity) {
		return directvm.VMObservation{}, runtimecontract.ErrSandboxIdentityMismatch
	}
	// Start and Restore both wait for the Firecracker Running observation.
	if err := verifyBootMachine(ctx, b.client, b.state); err != nil {
		return directvm.VMObservation{}, err
	}
	return directvm.VMObservation{State: runtimecontract.RuntimeRunning, BootVerified: true}, nil
}

func (b *bootAdapter) Stop(ctx context.Context, vm directvm.VMRef) error {
	if !runtimecontract.SameRuntimeIdentity(b.state.Config.Identity, vm.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	if b.process == nil {
		// The Firecracker launcher returns a handle on every successful exec.
		return nil
	}
	if err := b.process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) && !b.driver.recordedVMMExited(b.state) {
		return err
	}
	exited := make(chan struct{})
	go func() {
		_ = b.process.Wait()
		close(exited)
	}()
	select {
	case <-exited:
		b.driver.mu.Lock()
		delete(b.driver.processes, vm.Identity.SandboxUID)
		b.driver.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *bootAdapter) Cleanup(ctx context.Context, attempt directvm.VMRef) error {
	return (engineAdapter{driver: b.driver}).Cleanup(ctx, attempt)
}

func (b *bootAdapter) RestorePlatformState(ctx context.Context) error {
	if !b.metadata.IsRootfsOnly() {
		clockContext, finish := startStage(ctx, "vm.guest_clock_sync")
		b.driver.syncGuestClock(clockContext, b.state, b.metadata, b.client)
		finish(nil)
	}
	spec := b.state.Config.Desired
	id := b.state.Config.Identity.SandboxUID
	b.driver.importRestoreVault(ctx, spec, b.source, b.stateFiles.State, id)
	b.driver.importRestorePolicy(ctx, spec, b.source, b.stateFiles.State, id)
	bundleDir := filepath.Dir(b.stateFiles.State)
	if !strings.HasPrefix(b.source, ocitemplate.Prefix) {
		bundleDir = filepath.Dir(cachedManifestPath(b.driver.config.StateRoot, b.source))
	}
	b.driver.importTemplateCarry(ctx, spec, b.source, bundleDir, id)
	return nil
}

func (b *bootAdapter) CommitRunning(ctx context.Context) error {
	b.state.Phase = PhaseRunning
	b.state.StageDurations = map[string]time.Duration{
		"acquire": b.acquireDur, "rootfs": b.rootfsDur, "infra": b.infraDur,
		"launch": b.launchDur, "configure": b.configureDur, "boot": b.bootDur,
	}
	return (instanceStore{driver: b.driver}).Commit(ctx, b.state)
}

func (b *bootAdapter) close() {
	if b.client != nil {
		b.client.Close()
	}
}
