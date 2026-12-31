package directvm_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/observability/observabilitytest"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

type recordingVolumeDriver struct {
	inner  volumecontract.VolumeDriver
	events *eventLog

	mu                sync.Mutex
	prepareErr        map[string]error
	prepareLeak       map[string]error
	syncPauseErr      map[string]error
	syncPauseLeak     map[string]error
	prepareResumeErr  map[string]error
	prepareResumeLeak map[string]error
	onPrepareResume   func(claimName string)
	recoverErr        map[string]error
	releaseErr        map[string]error
	releaseCalls      []volumeReleaseCall
	recoverCalls      []volumecontract.PersistedVolumeAttachment
	syncPauseCalls    []string
	resumeHandles     []volumecontract.PausedVolumeHandle
}

type volumeReleaseCall struct {
	claimName string
	opts      volumecontract.ReleaseOptions
}

func newRecordingVolumeDriver(inner volumecontract.VolumeDriver, events *eventLog) *recordingVolumeDriver {
	return &recordingVolumeDriver{
		inner:             inner,
		events:            events,
		prepareErr:        make(map[string]error),
		prepareLeak:       make(map[string]error),
		syncPauseErr:      make(map[string]error),
		syncPauseLeak:     make(map[string]error),
		prepareResumeErr:  make(map[string]error),
		prepareResumeLeak: make(map[string]error),
		recoverErr:        make(map[string]error),
		releaseErr:        make(map[string]error),
	}
}

func (d *recordingVolumeDriver) Name() volumecontract.DriverKind { return d.inner.Name() }

func (d *recordingVolumeDriver) Prepare(ctx context.Context, owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest) (volumecontract.PreparedVolume, error) {
	d.events.add("volume.Prepare:" + req.ClaimName)
	d.mu.Lock()
	injected := d.prepareErr[req.ClaimName]
	leakErr := d.prepareLeak[req.ClaimName]
	d.mu.Unlock()
	if injected != nil {
		return volumecontract.PreparedVolume{}, injected
	}
	if leakErr != nil {
		// Simulate Prepare writing an owned lease before failing on a trailing fsync.
		_, _ = d.inner.Prepare(ctx, owner, req)
		return volumecontract.PreparedVolume{}, leakErr
	}
	return d.inner.Prepare(ctx, owner, req)
}

func (d *recordingVolumeDriver) MarkMounted(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) error {
	d.events.add("volume.MarkMounted:" + claimName)
	return d.inner.MarkMounted(ctx, owner, claimName)
}

func (d *recordingVolumeDriver) SyncPause(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) (volumecontract.PausedVolumeHandle, error) {
	d.events.add("volume.SyncPause:" + claimName)
	d.mu.Lock()
	d.syncPauseCalls = append(d.syncPauseCalls, claimName)
	injected := d.syncPauseErr[claimName]
	leakErr := d.syncPauseLeak[claimName]
	d.mu.Unlock()
	if injected != nil {
		return volumecontract.PausedVolumeHandle{}, injected
	}
	if leakErr != nil {
		// Simulate SyncPause writing the Paused lease and dropping the lock
		// handle before returning a trailing unlock/close error.
		_, _ = d.inner.SyncPause(ctx, owner, claimName)
		return volumecontract.PausedVolumeHandle{}, leakErr
	}
	return d.inner.SyncPause(ctx, owner, claimName)
}

func (d *recordingVolumeDriver) PrepareResume(ctx context.Context, owner fastletapi.SandboxIdentity, handle volumecontract.PausedVolumeHandle) (volumecontract.PreparedVolume, error) {
	d.events.add("volume.PrepareResume:" + handle.ClaimName)
	d.mu.Lock()
	d.resumeHandles = append(d.resumeHandles, handle)
	injected := d.prepareResumeErr[handle.ClaimName]
	leakErr := d.prepareResumeLeak[handle.ClaimName]
	onResume := d.onPrepareResume
	d.mu.Unlock()
	if onResume != nil {
		onResume(handle.ClaimName)
	}
	if injected != nil {
		return volumecontract.PreparedVolume{}, injected
	}
	if leakErr != nil {
		// Simulate WriteLease advancing the lease to Running before a trailing
		// directory sync fails and returns an error.
		_, _ = d.inner.PrepareResume(ctx, owner, handle)
		return volumecontract.PreparedVolume{}, leakErr
	}
	return d.inner.PrepareResume(ctx, owner, handle)
}

func (d *recordingVolumeDriver) Recover(ctx context.Context, owner fastletapi.SandboxIdentity, persisted volumecontract.PersistedVolumeAttachment) (volumecontract.PreparedVolume, error) {
	d.events.add("volume.Recover:" + persisted.ClaimName)
	d.mu.Lock()
	d.recoverCalls = append(d.recoverCalls, persisted)
	injected := d.recoverErr[persisted.ClaimName]
	d.mu.Unlock()
	if injected != nil {
		return volumecontract.PreparedVolume{}, injected
	}
	return d.inner.Recover(ctx, owner, persisted)
}

func (d *recordingVolumeDriver) Release(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string, opts volumecontract.ReleaseOptions) error {
	d.events.add("volume.Release:" + claimName)
	d.mu.Lock()
	d.releaseCalls = append(d.releaseCalls, volumeReleaseCall{claimName: claimName, opts: opts})
	injected := d.releaseErr[claimName]
	d.mu.Unlock()
	if injected != nil {
		return injected
	}
	return d.inner.Release(ctx, owner, claimName, opts)
}

type volumeAwareVMM struct {
	*fakeVMM

	volMu              sync.Mutex
	validateErr        error
	quiesceRes         directvm.VolumeQuiesceResult
	quiesceErr         error
	lastStartSpec      directvm.VMStartSpec
	lastRestoreSpec    directvm.VMStartSpec
	quiesceInvocations int
}

func (v *volumeAwareVMM) Start(ctx context.Context, spec directvm.VMStartSpec) error {
	v.volMu.Lock()
	v.lastStartSpec = spec
	v.volMu.Unlock()
	return v.fakeVMM.Start(ctx, spec)
}

func (v *volumeAwareVMM) Restore(ctx context.Context, spec directvm.VMStartSpec, state directvm.VMStateFiles) error {
	v.volMu.Lock()
	v.lastRestoreSpec = spec
	v.volMu.Unlock()
	return v.fakeVMM.Restore(ctx, spec, state)
}

func (v *volumeAwareVMM) ValidateVolumeBoot(_ directvm.BootParameters, _ []fastletapi.SandboxVolumeSpec) error {
	v.events.add("vmm.ValidateVolumeBoot")
	v.volMu.Lock()
	defer v.volMu.Unlock()
	return v.validateErr
}

func (v *volumeAwareVMM) QuiesceVolumesForStop(_ context.Context, _ directvm.VMRef, _ directvm.BootParameters, _ []volumecontract.PersistedVolumeAttachment) (directvm.VolumeQuiesceResult, error) {
	v.events.add("vmm.QuiesceVolumesForStop")
	v.volMu.Lock()
	v.quiesceInvocations++
	res := v.quiesceRes
	err := v.quiesceErr
	v.volMu.Unlock()
	return res, err
}

func sampleVolumeSpec(claimName string, readOnly, deleteOnTermination bool) fastletapi.SandboxVolumeSpec {
	return fastletapi.SandboxVolumeSpec{
		Name:                "vol-" + claimName,
		ClaimName:           claimName,
		SizeBytes:           1 << 30,
		ReadOnly:            readOnly,
		CreateIfNotExists:   true,
		DeleteOnTermination: deleteOnTermination,
		CacheMode:           fastletapi.VolumeCacheModeUnsafe,
		Mounts: []fastletapi.SandboxVolumeMountSpec{
			{MountPath: "/mnt/" + claimName, SubPath: "repo", ReadOnly: readOnly},
		},
	}
}

func TestCoordinatorVolumeCreateDeleteSixStepOrderingWithFakeBlockDriver(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	fakeDriver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	require.True(t, h.coord.Backend().Capabilities.Node.Volumes)

	id := makeIdentity("sb-vol-create", 1, 1)
	input := makeEnsureInput(id, "tpl:pci")
	input.ExpectEntrypointRestart = true
	input.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{
		sampleVolumeSpec("ws-ephemeral", false, true),
	}

	sb, err := h.coord.EnsureSandbox(context.Background(), input)
	require.NoError(t, err)
	require.True(t, sb.Observation.VerifiedRunning())

	// Verify FakeBlockDriver's AttachmentBlockDevice flowed into VMM untouched.
	volVMM.volMu.Lock()
	gotSpec := volVMM.lastStartSpec
	volVMM.volMu.Unlock()
	require.Len(t, gotSpec.Volumes, 1)
	assert.Equal(t, volumecontract.AttachmentBlockDevice, gotSpec.Volumes[0].Prepared.Kind)
	assert.Equal(t, volumecontract.IOEngineAsync, gotSpec.Volumes[0].Prepared.IOEngine)
	assert.Equal(t, "/dev/fake-blk-0", gotSpec.Volumes[0].Prepared.HostSource)
	assert.True(t, gotSpec.ExpectEntrypointRestart)

	// Verify persisted volume attachment stored in InstanceStore.
	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Len(t, rec.Volumes, 1)
	assert.Equal(t, "ws-ephemeral", rec.Volumes[0].ClaimName)
	assert.Equal(t, volumecontract.AttachmentBlockDevice, rec.Volumes[0].Kind)
	assert.Equal(t, uint64(1), rec.Volumes[0].VolumeEpoch)

	createEvents := h.events.snapshot()
	idxValidate := indexOfEvent(createEvents, "vmm.ValidateVolumeBoot")
	idxPrepare := indexOfEvent(createEvents, "volume.Prepare:ws-ephemeral")
	idxStart := indexOfEvent(createEvents, "vmm.Start")
	idxMarkMounted := indexOfEvent(createEvents, "volume.MarkMounted:ws-ephemeral")
	require.True(t, idxValidate >= 0 && idxValidate < idxPrepare && idxPrepare < idxStart && idxStart < idxMarkMounted,
		"unexpected create event ordering: %v", createEvents)

	// Full template snapshots remain rejected fail-closed on volume-attached
	// sandboxes in Phase 1, while RootfsOnly templates and Checkpoints pass preflight.
	fullSnapInput := &runtimecontract.SnapshotInput{
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		Identity:     &id,
		SandboxID:    id.SandboxUID,
		SnapshotID:   "snap-full-template",
		TemplateName: "tpl-snap",
	}
	require.ErrorIs(t, h.coord.CheckSnapshot(context.Background(), fullSnapInput), runtimecontract.ErrSnapshotUnsupported)
	_, snapErr := h.coord.CreateSnapshot(context.Background(), fullSnapInput)
	require.ErrorIs(t, snapErr, runtimecontract.ErrSnapshotUnsupported)

	for _, tc := range []struct {
		name       string
		mode       fastletapi.SnapshotMode
		kind       fastletapi.SnapshotKind
		tpl        string
		keepPaused bool
	}{
		{name: "rootfs-template", mode: fastletapi.SnapshotModeRootfsOnly, kind: fastletapi.SnapshotKindTemplate, tpl: "tpl-rootfs"},
		{name: "checkpoint", mode: fastletapi.SnapshotModeFull, kind: fastletapi.SnapshotKindCheckpoint, keepPaused: true},
	} {
		snapInput := &runtimecontract.SnapshotInput{
			Mode:         tc.mode,
			Kind:         tc.kind,
			Identity:     &id,
			SandboxID:    id.SandboxUID,
			SnapshotID:   "snap-" + tc.name,
			TemplateName: tc.tpl,
			KeepPaused:   tc.keepPaused,
		}
		require.NoError(t, h.coord.CheckSnapshot(context.Background(), snapInput), tc.name)
	}

	// Delete must follow quiesce -> Stop -> Cleanup -> Release ordering and reclaim deleteOnTermination claim.
	h.events.reset()
	require.NoError(t, h.coord.DeleteSandbox(context.Background(), id))

	delEvents := h.events.snapshot()
	idxQuiesce := indexOfEvent(delEvents, "vmm.QuiesceVolumesForStop")
	idxStop := indexOfEvent(delEvents, "vmm.Stop")
	idxCleanup := indexOfEvent(delEvents, "vmm.Cleanup")
	idxRelease := indexOfEvent(delEvents, "volume.Release:ws-ephemeral")
	require.True(t, idxQuiesce >= 0 && idxQuiesce < idxStop && idxStop < idxCleanup && idxCleanup < idxRelease,
		"unexpected delete event ordering: %v", delEvents)

	volDriver.mu.Lock()
	require.Len(t, volDriver.releaseCalls, 1)
	assert.True(t, volDriver.releaseCalls[0].opts.DeleteOnTermination)
	assert.False(t, volDriver.releaseCalls[0].opts.NeedsRecovery)
	volDriver.mu.Unlock()

	// Claim was auto-deleted; opening with CreateIfNotExists=false must report ErrVolumeNotFound.
	_, err = fakeDriver.Prepare(context.Background(), makeIdentity("sb-other", 1, 1), volumecontract.VolumeRequest{
		ClaimName:         "ws-ephemeral",
		CreateIfNotExists: false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeNotFound)
}

func TestCoordinatorVolumeDeleteQuiesceTimeoutSetsNeedsRecovery(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	fakeDriver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id1 := makeIdentity("sb-rwo-1", 1, 1)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-shared", false, false)}
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	// Simulate unresponsive guest during 5s unmount quiesce.
	volVMM.volMu.Lock()
	volVMM.quiesceErr = context.DeadlineExceeded
	volVMM.volMu.Unlock()

	require.NoError(t, h.coord.DeleteSandbox(context.Background(), id1))

	volDriver.mu.Lock()
	require.Len(t, volDriver.releaseCalls, 1)
	assert.True(t, volDriver.releaseCalls[0].opts.NeedsRecovery, "quiesce timeout must set ReleaseOptions.NeedsRecovery=true")
	volDriver.mu.Unlock()

	// Next ROX attach must be fenced by ErrVolumeRecoveryRequired until an RWO mount recovers it.
	idRO := makeIdentity("sb-rox-blocked", 1, 1)
	inRO := makeEnsureInput(idRO, "tpl:pci")
	inRO.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-shared", true, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), inRO)
	require.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)

	// Next RWO attach receives NeedsRecovery=true and clears it via MarkMounted.
	id2 := makeIdentity("sb-rwo-2", 1, 1)
	in2 := makeEnsureInput(id2, "tpl:pci")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-shared", false, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.NoError(t, err)

	volVMM.volMu.Lock()
	assert.True(t, volVMM.lastStartSpec.Volumes[0].Prepared.NeedsRecovery)
	volVMM.quiesceErr = nil
	volVMM.volMu.Unlock()

	require.NoError(t, h.coord.DeleteSandbox(context.Background(), id2))

	// Now ROX attach succeeds cleanly.
	_, err = h.coord.EnsureSandbox(context.Background(), inRO)
	require.NoError(t, err)
}

func TestCoordinatorVolumeDeleteBusyDetachSetsPerVolumeNeedsRecovery(t *testing.T) {
	t.Run("selective_per_volume_recovery_blocks_busy_rox_and_spares_clean_rwo", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		fakeDriver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver
		var volVMM *volumeAwareVMM

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
			volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		// Seed ws-ro first so it can be attached ReadOnly alongside two RWO claims.
		seedID := makeIdentity("sb-seed-ro", 1, 1)
		seedIn := makeEnsureInput(seedID, "tpl:pci")
		seedIn.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-ro", false, false)}
		_, err := h.coord.EnsureSandbox(context.Background(), seedIn)
		require.NoError(t, err)
		require.NoError(t, h.coord.DeleteSandbox(context.Background(), seedID))

		id1 := makeIdentity("sb-multi-rwo", 1, 1)
		in1 := makeEnsureInput(id1, "tpl:pci")
		in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{
			sampleVolumeSpec("ws-clean", false, false),
			sampleVolumeSpec("ws-busy", false, false),
			sampleVolumeSpec("ws-ro", true, false),
		}
		_, err = h.coord.EnsureSandbox(context.Background(), in1)
		require.NoError(t, err)

		rec, ok := h.store.get(id1.SandboxUID)
		require.True(t, ok)
		var busyUUID string
		for _, att := range rec.Volumes {
			if att.ClaimName == "ws-busy" {
				busyUUID = att.FSUUID
			}
		}
		require.NotEmpty(t, busyUUID)

		// Guest unmount returned nil (no RPC error), but ws-busy fell back to FIFREEZE + MNT_DETACH.
		volDriver.mu.Lock()
		volDriver.releaseCalls = nil
		volDriver.mu.Unlock()
		volVMM.volMu.Lock()
		volVMM.quiesceRes = directvm.VolumeQuiesceResult{NeedsRecoveryFSUUIDs: []string{busyUUID}}
		volVMM.volMu.Unlock()

		require.NoError(t, h.coord.DeleteSandbox(context.Background(), id1))

		gotByClaim := make(map[string]volumecontract.ReleaseOptions)
		volDriver.mu.Lock()
		for _, call := range volDriver.releaseCalls {
			gotByClaim[call.claimName] = call.opts
		}
		volDriver.mu.Unlock()
		require.Len(t, gotByClaim, 3)
		assert.True(t, gotByClaim["ws-busy"].NeedsRecovery, "busy-detached RWO claim must set NeedsRecovery=true")
		assert.False(t, gotByClaim["ws-clean"].NeedsRecovery, "cleanly unmounted sibling RWO claim must keep NeedsRecovery=false")
		assert.False(t, gotByClaim["ws-ro"].NeedsRecovery, "ROX claim must never set NeedsRecovery=true")

		// Clean sibling RWO claim admits ROX immediately.
		idROClean := makeIdentity("sb-rox-clean", 1, 1)
		inROClean := makeEnsureInput(idROClean, "tpl:pci")
		inROClean.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-clean", true, false)}
		_, err = h.coord.EnsureSandbox(context.Background(), inROClean)
		require.NoError(t, err)

		// Busy-detached RWO claim blocks ROX with ErrVolumeRecoveryRequired until RWO recovery mounts it.
		idROBusy := makeIdentity("sb-rox-busy", 1, 1)
		inROBusy := makeEnsureInput(idROBusy, "tpl:pci")
		inROBusy.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-busy", true, false)}
		_, err = h.coord.EnsureSandbox(context.Background(), inROBusy)
		require.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)

		// Next RWO mount on ws-busy receives Prepared.NeedsRecovery=true and clears it via MarkMounted.
		volVMM.volMu.Lock()
		volVMM.quiesceRes = directvm.VolumeQuiesceResult{}
		volVMM.volMu.Unlock()
		idRepair := makeIdentity("sb-rwo-repair", 1, 1)
		inRepair := makeEnsureInput(idRepair, "tpl:pci")
		inRepair.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-busy", false, false)}
		_, err = h.coord.EnsureSandbox(context.Background(), inRepair)
		require.NoError(t, err)
		volVMM.volMu.Lock()
		assert.True(t, volVMM.lastStartSpec.Volumes[0].Prepared.NeedsRecovery)
		volVMM.volMu.Unlock()
		require.NoError(t, h.coord.DeleteSandbox(context.Background(), idRepair))

		_, err = h.coord.EnsureSandbox(context.Background(), inROBusy)
		require.NoError(t, err)
	})

	for _, tc := range []struct {
		name string
		res  directvm.VolumeQuiesceResult
	}{
		{name: "all_rwo_fallback_flag", res: directvm.VolumeQuiesceResult{AllRWONeedRecovery: true}},
		{name: "unmatched_fsuuid_fails_closed", res: directvm.VolumeQuiesceResult{NeedsRecoveryFSUUIDs: []string{"ffffffff-ffff-5fff-8fff-ffffffffffff"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := drivertest.NewFakeBlockStore()
			fakeDriver := drivertest.NewFakeBlockDriver(store)
			var volDriver *recordingVolumeDriver
			var volVMM *volumeAwareVMM

			h := newTestHarness(t, func(cfg *directvm.Config) {
				volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
				volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriver
			})

			seedID := makeIdentity("sb-seed-ro", 1, 1)
			seedIn := makeEnsureInput(seedID, "tpl:pci")
			seedIn.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-ro", false, false)}
			_, err := h.coord.EnsureSandbox(context.Background(), seedIn)
			require.NoError(t, err)
			require.NoError(t, h.coord.DeleteSandbox(context.Background(), seedID))

			id := makeIdentity("sb-fallback", 1, 1)
			in := makeEnsureInput(id, "tpl:pci")
			in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{
				sampleVolumeSpec("ws-a", false, false),
				sampleVolumeSpec("ws-b", false, false),
				sampleVolumeSpec("ws-ro", true, false),
			}
			_, err = h.coord.EnsureSandbox(context.Background(), in)
			require.NoError(t, err)

			volDriver.mu.Lock()
			volDriver.releaseCalls = nil
			volDriver.mu.Unlock()
			volVMM.volMu.Lock()
			volVMM.quiesceRes = tc.res
			volVMM.volMu.Unlock()

			require.NoError(t, h.coord.DeleteSandbox(context.Background(), id))

			gotByClaim := make(map[string]volumecontract.ReleaseOptions)
			volDriver.mu.Lock()
			for _, call := range volDriver.releaseCalls {
				gotByClaim[call.claimName] = call.opts
			}
			volDriver.mu.Unlock()
			require.Len(t, gotByClaim, 3)
			assert.True(t, gotByClaim["ws-a"].NeedsRecovery)
			assert.True(t, gotByClaim["ws-b"].NeedsRecovery)
			assert.False(t, gotByClaim["ws-ro"].NeedsRecovery)
		})
	}

	t.Run("vmm_stop_failure_persists_recovery_disposition_across_retry", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		fakeDriver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver
		var volVMM *volumeAwareVMM

		h := newTestHarness(t, func(cfg *directvm.Config) {
			cfg.Store.(*fakeInstanceStore).jsonRoundTrip = true
			volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
			volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		seedID := makeIdentity("sb-seed-ro", 1, 1)
		seedIn := makeEnsureInput(seedID, "tpl:pci")
		seedIn.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-ro", false, false)}
		_, err := h.coord.EnsureSandbox(context.Background(), seedIn)
		require.NoError(t, err)
		require.NoError(t, h.coord.DeleteSandbox(context.Background(), seedID))

		id := makeIdentity("sb-stop-retry", 1, 1)
		in := makeEnsureInput(id, "tpl:pci")
		in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{
			sampleVolumeSpec("ws-clean", false, false),
			sampleVolumeSpec("ws-busy", false, false),
			sampleVolumeSpec("ws-ro", true, false),
		}
		_, err = h.coord.EnsureSandbox(context.Background(), in)
		require.NoError(t, err)

		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		var busyUUID string
		for _, att := range rec.Volumes {
			if att.ClaimName == "ws-busy" {
				busyUUID = att.FSUUID
			}
		}
		require.NotEmpty(t, busyUUID)

		// Attempt 1: guest reports ws-busy lazy-detached, then VMM.Stop fails while VM stays alive.
		volDriver.mu.Lock()
		volDriver.releaseCalls = nil
		volDriver.mu.Unlock()
		volVMM.volMu.Lock()
		volVMM.quiesceRes = directvm.VolumeQuiesceResult{NeedsRecoveryFSUUIDs: []string{busyUUID}}
		volVMM.volMu.Unlock()
		volVMM.mu.Lock()
		volVMM.stopErr = errors.New("transient VMM stop error")
		volVMM.mu.Unlock()

		h.events.reset()
		err = h.coord.DeleteSandbox(context.Background(), id)
		require.ErrorIs(t, err, directvm.ErrExitUnconfirmed)

		// Recovery disposition must have been committed strictly before VMM.Stop.
		ev1 := h.events.snapshot()
		idxQuiesce := indexOfEvent(ev1, "vmm.QuiesceVolumesForStop")
		idxCommit := indexOfEvent(ev1, "store.Commit:Running")
		idxStop := indexOfEvent(ev1, "vmm.Stop")
		require.True(t, idxQuiesce >= 0 && idxQuiesce < idxCommit && idxCommit < idxStop,
			"expected QuiesceVolumesForStop -> store.Commit -> VMM.Stop ordering: %v", ev1)

		persisted, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		assert.False(t, persisted.RWORecoveryAll)
		assert.Equal(t, []string{"ws-busy"}, persisted.RWORecoveryClaims)

		// Attempt 2: even if a restarted guest helper reports no dirty mounts on retry,
		// persisted RWORecoveryClaims preserves NeedsRecovery=true on ws-busy.
		volVMM.volMu.Lock()
		volVMM.quiesceRes = directvm.VolumeQuiesceResult{}
		volVMM.volMu.Unlock()
		volVMM.mu.Lock()
		volVMM.stopErr = nil
		volVMM.mu.Unlock()

		require.NoError(t, h.coord.DeleteSandbox(context.Background(), id))

		gotByClaim := make(map[string]volumecontract.ReleaseOptions)
		volDriver.mu.Lock()
		for _, call := range volDriver.releaseCalls {
			gotByClaim[call.claimName] = call.opts
		}
		volDriver.mu.Unlock()
		require.Len(t, gotByClaim, 3)
		assert.True(t, gotByClaim["ws-busy"].NeedsRecovery, "persisted busy RWO fence must survive VMM.Stop retry")
		assert.False(t, gotByClaim["ws-clean"].NeedsRecovery)
		assert.False(t, gotByClaim["ws-ro"].NeedsRecovery)
	})
}

func TestCoordinatorVolumePartialMountRollbackReleasesVolumes(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	fakeDriver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	// 1. Pre-launch rollback: 2nd volume Prepare fails -> 1st volume must be released cleanly (NeedsRecovery=false).
	volDriver.prepareErr["ws-second"] = errors.New("injected prepare failure")
	idPre := makeIdentity("sb-pre-fail", 1, 1)
	inPre := makeEnsureInput(idPre, "tpl:pci")
	inPre.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{
		sampleVolumeSpec("ws-first", false, false),
		sampleVolumeSpec("ws-second", false, false),
	}
	_, err := h.coord.EnsureSandbox(context.Background(), inPre)
	require.Error(t, err)
	delete(volDriver.prepareErr, "ws-second")

	volDriver.mu.Lock()
	require.Len(t, volDriver.releaseCalls, 2, "pre-launch rollback must release every attempted claim including the failing one")
	assert.False(t, volDriver.releaseCalls[0].opts.NeedsRecovery, "pre-launch rollback must not flag NeedsRecovery")
	assert.False(t, volDriver.releaseCalls[1].opts.NeedsRecovery, "pre-launch rollback must not flag NeedsRecovery")
	volDriver.mu.Unlock()

	// 2. Post-launch rollback: VMM Restore fails (e.g. partial guest mount / timeout) -> VMM stopped, cleaned up,
	// and RWO volumes conservatively released with NeedsRecovery=true so ROX readers stay fenced.
	h.artifacts.bootKind = directvm.BootKindFull
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/vmstate", MemoryPath: "/memory"}
	volVMM.restoreErr = errors.New("partial mount failed in guest")

	idPost := makeIdentity("sb-post-fail", 1, 1)
	inPost := makeEnsureInput(idPost, "tpl:pci")
	inPost.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-first", false, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), inPost)
	require.Error(t, err)
	_, found := h.store.get(idPost.SandboxUID)
	assert.False(t, found, "clean rollback must forget InstanceRecord")

	volDriver.mu.Lock()
	require.Len(t, volDriver.releaseCalls, 3)
	assert.True(t, volDriver.releaseCalls[2].opts.NeedsRecovery, "uncertain launch failure must conservatively set NeedsRecovery=true")
	volDriver.mu.Unlock()

	// Immediate ROX attach must be fenced until an RWO mount recovers the volume.
	volVMM.restoreErr = nil
	idRO := makeIdentity("sb-rox-fenced", 1, 1)
	inRO := makeEnsureInput(idRO, "tpl:pci")
	inRO.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-first", true, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), inRO)
	require.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)

	// Next RWO attach receives NeedsRecovery=true and clears it via MarkMounted.
	idNext := makeIdentity("sb-next-owner", 1, 1)
	inNext := makeEnsureInput(idNext, "tpl:pci")
	inNext.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-first", false, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), inNext)
	require.NoError(t, err)
	volVMM.volMu.Lock()
	assert.True(t, volVMM.lastRestoreSpec.Volumes[0].Prepared.NeedsRecovery)
	volVMM.volMu.Unlock()
}

func TestCoordinatorVolumeInterruptedStartingNotPromotedOnRecovery(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver1 := drivertest.NewFakeBlockDriver(store)
	events := &eventLog{}
	sharedStore := newFakeInstanceStore(events)
	sharedVMM := newFakeVMM(events)

	// Seed a Starting record whose VMM is already Running (simulating a crash
	// after VMM launch and before PUT /drives, MountVolumes, and MarkMounted).
	id := makeIdentity("sb-interrupted-start", 1, 1)
	prep, err := driver1.Prepare(context.Background(), id, volumecontract.VolumeRequest{
		ClaimName:         "ws-interrupted",
		SizeBytes:         1 << 30,
		CreateIfNotExists: true,
		CacheType:         volumecontract.CacheTypeUnsafe,
	})
	require.NoError(t, err)
	in := makeEnsureInput(id, "tpl:pci")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-interrupted", false, false)}

	sharedStore.seed(directvm.InstanceRecord{
		Attempt: directvm.VMRef{Identity: id},
		Config:  in.Sandbox,
		Phase:   directvm.InstancePhaseStarting,
		Source:  directvm.ArtifactRef{Ref: "tpl:pci", Digest: "sha256:tpl"},
		Volumes: []volumecontract.PersistedVolumeAttachment{{
			ClaimName:   prep.ClaimName,
			HostSource:  prep.HostSource,
			Kind:        prep.Kind,
			FSUUID:      prep.FSUUID,
			ReadOnly:    prep.ReadOnly,
			CacheType:   prep.CacheType,
			VolumeEpoch: prep.VolumeEpoch,
		}},
	})
	sharedVMM.vms[attemptKey(id)] = &fakeVMRuntime{
		state:        directvm.VMProcessRunning,
		bootVerified: true,
		pid:          4242,
	}

	require.NoError(t, driver1.Close())
	driver2 := drivertest.NewFakeBlockDriver(store)
	recDriver2 := newRecordingVolumeDriver(driver2, events)

	h := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = sharedStore
		cfg.VMM = &volumeAwareVMM{fakeVMM: sharedVMM}
		cfg.VMMState = cfg.VMM.(*volumeAwareVMM)
		cfg.VolumeDriver = recDriver2
	})

	// EnsureSandbox retry must refuse to promote Starting-with-volumes to Running.
	_, err = h.coord.EnsureSandbox(context.Background(), in)
	require.ErrorIs(t, err, directvm.ErrRecoveryRequired)

	// Recover must tear down the interrupted start rather than adopting it as Running.
	recovered, err := h.coord.Recover(context.Background())
	require.NoError(t, err)
	assert.Empty(t, recovered, "interrupted volume start must be torn down, not adopted as Running")

	_, stillStored := sharedStore.get(id.SandboxUID)
	assert.False(t, stillStored, "torn-down interrupted volume start record must be forgotten")

	recDriver2.mu.Lock()
	require.Len(t, recDriver2.releaseCalls, 1)
	assert.Equal(t, "ws-interrupted", recDriver2.releaseCalls[0].claimName)
	assert.True(t, recDriver2.releaseCalls[0].opts.NeedsRecovery,
		"interrupted volume start teardown must conservatively mark RWO volume NeedsRecovery=true")
	recDriver2.mu.Unlock()

	// Verify VMM was stopped and cleaned up.
	sharedVMM.mu.Lock()
	assert.Contains(t, sharedVMM.stopped, attemptKey(id))
	assert.Contains(t, sharedVMM.cleanedUp, attemptKey(id))
	sharedVMM.mu.Unlock()
}

func TestCoordinatorVolumeSamePodRestartRecovery(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver1 := drivertest.NewFakeBlockDriver(store)

	var sharedStore *fakeInstanceStore
	var sharedVMM *fakeVMM

	h1 := newTestHarness(t, func(cfg *directvm.Config) {
		sharedStore = cfg.Store.(*fakeInstanceStore)
		sharedVMM = cfg.VMM.(*fakeVMM)
		cfg.VMM = &volumeAwareVMM{fakeVMM: sharedVMM}
		cfg.VMMState = cfg.VMM.(*volumeAwareVMM)
		cfg.VolumeDriver = driver1
	})

	// 1. Active running sandbox with attached volume.
	idActive := makeIdentity("sb-active", 1, 1)
	inActive := makeEnsureInput(idActive, "tpl:pci")
	inActive.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-active", false, false)}
	_, err := h1.coord.EnsureSandbox(context.Background(), inActive)
	require.NoError(t, err)

	// 2. Seed Preparing, Reaping, and TerminalFailed records with owned volume leases.
	seedLeasedRecord := func(uid, claim string, phase directvm.InstancePhase) {
		id := makeIdentity(uid, 1, 1)
		prep, prepErr := driver1.Prepare(context.Background(), id, volumecontract.VolumeRequest{
			ClaimName:         claim,
			SizeBytes:         1 << 30,
			CreateIfNotExists: true,
			CacheType:         volumecontract.CacheTypeUnsafe,
		})
		require.NoError(t, prepErr)
		sharedStore.seed(directvm.InstanceRecord{
			Attempt: directvm.VMRef{Identity: id},
			Config:  makeEnsureInput(id, "tpl:pci").Sandbox,
			Phase:   phase,
			Source:  directvm.ArtifactRef{Ref: "tpl:pci", Digest: "sha256:tpl"},
			Volumes: []volumecontract.PersistedVolumeAttachment{{
				ClaimName:   prep.ClaimName,
				HostSource:  prep.HostSource,
				Kind:        prep.Kind,
				FSUUID:      prep.FSUUID,
				ReadOnly:    prep.ReadOnly,
				CacheType:   prep.CacheType,
				VolumeEpoch: prep.VolumeEpoch,
			}},
		})
	}
	seedLeasedRecord("sb-preparing", "ws-preparing", directvm.InstancePhasePreparing)
	seedLeasedRecord("sb-reaping", "ws-reaping", directvm.InstancePhaseReaping)
	seedLeasedRecord("sb-failed", "ws-failed", directvm.InstancePhaseTerminalFailed)

	// Simulate same-Pod Fastlet restart: close process-local lock handles in driver1,
	// open fresh driver2 sharing the same durable FakeBlockStore.
	require.NoError(t, driver1.Close())
	driver2 := drivertest.NewFakeBlockDriver(store)
	events2 := &eventLog{}
	recDriver2 := newRecordingVolumeDriver(driver2, events2)
	sharedVMM.events = events2

	h2 := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = sharedStore
		cfg.VMM = &volumeAwareVMM{fakeVMM: sharedVMM}
		cfg.VMMState = cfg.VMM.(*volumeAwareVMM)
		cfg.VolumeDriver = recDriver2
	})

	recovered, err := h2.coord.Recover(context.Background())
	require.NoError(t, err)

	// Active VM recovered + TerminalFailed retained; Preparing & Reaping cleaned up and forgotten.
	uids := make([]string, 0, len(recovered))
	for _, sb := range recovered {
		uids = append(uids, sb.Config.Identity.SandboxUID)
	}
	assert.ElementsMatch(t, []string{"sb-active", "sb-failed"}, uids)

	// VolumeDriver.Recover called for active VM.
	recDriver2.mu.Lock()
	require.Len(t, recDriver2.recoverCalls, 1)
	assert.Equal(t, "ws-active", recDriver2.recoverCalls[0].ClaimName)
	released := make([]string, 0, len(recDriver2.releaseCalls))
	for _, call := range recDriver2.releaseCalls {
		released = append(released, call.claimName)
	}
	recDriver2.mu.Unlock()
	assert.ElementsMatch(t, []string{"ws-preparing", "ws-reaping", "ws-failed"}, released)

	// Released claims are immediately reusable by a new sandbox.
	for _, claim := range []string{"ws-preparing", "ws-reaping", "ws-failed"} {
		newOwner := makeIdentity("sb-reuse-"+claim, 1, 1)
		_, err := driver2.Prepare(context.Background(), newOwner, volumecontract.VolumeRequest{
			ClaimName: claim, SizeBytes: 1 << 30, CreateIfNotExists: false,
		})
		require.NoError(t, err, "claim %s should have been released during recovery", claim)
	}

	// Verify refreshed volume metadata from VolumeDriver.Recover is durably committed on same-PID restart.
	activeRec, ok := sharedStore.get("sb-active")
	require.True(t, ok)
	activeRec.Volumes[0].HostSource = "/dev/fake-blk-stale"
	sharedStore.seed(activeRec)
	_, err = h2.coord.Recover(context.Background())
	require.NoError(t, err)
	persistedAfterRecover, ok := sharedStore.get("sb-active")
	require.True(t, ok)
	assert.Equal(t, "/dev/fake-blk-0", persistedAfterRecover.Volumes[0].HostSource,
		"refreshed volume metadata from VolumeDriver.Recover must be committed to InstanceStore")

	// Verify epoch mismatch fails closed on Recover.
	activeRec, ok = sharedStore.get("sb-active")
	require.True(t, ok)
	activeRec.Volumes[0].VolumeEpoch = 999
	sharedStore.seed(activeRec)
	_, err = h2.coord.Recover(context.Background())
	require.ErrorIs(t, err, volumecontract.ErrVolumeEpochMismatch)
}

func TestCoordinatorVolumeGuardRejectsBeforePrepare(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	fakeDriver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	volVMM.validateErr = runtimecontract.ErrIncompatibleArtifact
	id := makeIdentity("sb-mmio", 1, 1)
	in := makeEnsureInput(id, "tpl:legacy-mmio")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-guard", false, false)}

	_, err := h.coord.EnsureSandbox(context.Background(), in)
	require.ErrorIs(t, err, runtimecontract.ErrIncompatibleArtifact)
	assert.Equal(t, -1, indexOfEvent(h.events.snapshot(), "volume.Prepare:ws-guard"),
		"VolumeDriver.Prepare must not run when ValidateVolumeBoot rejects the template")
}

func TestCoordinatorVolumeCleanupTerminalFailureQuiescesOrMarksDirty(t *testing.T) {
	t.Run("unresponsive or dead VM on CleanupTerminalFailure marks RWO NeedsRecovery", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		fakeDriver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver
		var volVMM *volumeAwareVMM

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
			volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		id := makeIdentity("sb-term-dead", 1, 1)
		in := makeEnsureInput(id, "tpl:pci")
		in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-term-dead", false, false)}
		_, err := h.coord.EnsureSandbox(context.Background(), in)
		require.NoError(t, err)

		require.NoError(t, h.coord.RecordTerminalFailure(context.Background(), id, "VMM exited unexpectedly"))
		volVMM.volMu.Lock()
		volVMM.quiesceErr = errors.New("guest control unavailable: VMM exited")
		volVMM.volMu.Unlock()

		require.NoError(t, h.coord.CleanupTerminalFailure(context.Background(), id))

		volDriver.mu.Lock()
		require.Len(t, volDriver.releaseCalls, 1)
		assert.True(t, volDriver.releaseCalls[0].opts.NeedsRecovery,
			"CleanupTerminalFailure without confirmed clean unmount must mark RWO NeedsRecovery=true")
		volDriver.mu.Unlock()

		// Verify subsequent ROX attach is fenced until an RWO mount recovers the volume.
		inRO := makeEnsureInput(makeIdentity("sb-term-ro", 1, 1), "tpl:pci")
		inRO.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-term-dead", true, false)}
		_, err = h.coord.EnsureSandbox(context.Background(), inRO)
		require.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)
	})

	t.Run("live VM on Action terminal failure quiesces cleanly", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		fakeDriver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver
		var volVMM *volumeAwareVMM

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
			volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		id := makeIdentity("sb-term-action", 1, 1)
		in := makeEnsureInput(id, "tpl:pci")
		in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-term-action", false, false)}
		_, err := h.coord.EnsureSandbox(context.Background(), in)
		require.NoError(t, err)

		require.NoError(t, h.coord.RecordTerminalFailure(context.Background(), id, "action failed"))
		require.NoError(t, h.coord.CleanupTerminalFailure(context.Background(), id))

		volVMM.volMu.Lock()
		assert.Equal(t, 1, volVMM.quiesceInvocations)
		volVMM.volMu.Unlock()
		volDriver.mu.Lock()
		require.Len(t, volDriver.releaseCalls, 1)
		assert.False(t, volDriver.releaseCalls[0].opts.NeedsRecovery)
		volDriver.mu.Unlock()
	})
}

func TestCoordinatorVolumeFailedPrepareReleasesLeakedLeaseAndRetainsRecordOnReleaseFailure(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	fakeDriver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
		volVMM := &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	// 1. Prepare writes the lease then fails on trailing sync: rollbackPreLaunch must
	// release the failing claim before forgetting the attempt so another sandbox can attach it.
	volDriver.prepareLeak["ws-leaked"] = errors.New("trailing directory fsync failed")
	id1 := makeIdentity("sb-leak-clean", 1, 1)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-leaked", false, false)}
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.Error(t, err)
	_, found := h.store.get(id1.SandboxUID)
	assert.False(t, found, "clean rollback after releasing leaked claim should forget attempt")

	delete(volDriver.prepareLeak, "ws-leaked")
	id2 := makeIdentity("sb-reuse-after-leak", 1, 1)
	in2 := makeEnsureInput(id2, "tpl:pci")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-leaked", false, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.NoError(t, err, "leaked claim lease must have been released by rollbackPreLaunch")
	require.NoError(t, h.coord.DeleteSandbox(context.Background(), id2))

	// 2. If releasing the leaked claim also fails, the durable Preparing record must be retained for recovery.
	volDriver.prepareLeak["ws-leaked-retry"] = errors.New("trailing directory fsync failed")
	volDriver.releaseErr["ws-leaked-retry"] = errors.New("transient storage error during release")
	id3 := makeIdentity("sb-leak-retain", 1, 1)
	in3 := makeEnsureInput(id3, "tpl:pci")
	in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-leaked-retry", false, false)}
	_, err = h.coord.EnsureSandbox(context.Background(), in3)
	require.Error(t, err)
	_, retained := h.store.get(id3.SandboxUID)
	assert.True(t, retained, "durable Preparing record must be retained when releasing failed Prepare claim fails")
}

func TestCoordinatorVolumeRetainsOwnedRecordsWhenDriverDisabledOnRestart(t *testing.T) {
	t.Run("Preparing record with owned volume claim survives restart without VolumeDriver", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		fakeDriver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
			volVMM := &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		// Leave a Preparing record whose volume lease was prepared and retained on failure.
		volDriver.prepareLeak["ws-prep-nodrv"] = errors.New("trailing sync failed")
		volDriver.releaseErr["ws-prep-nodrv"] = errors.New("transient release error")
		id := makeIdentity("sb-prep-nodrv", 1, 1)
		in := makeEnsureInput(id, "tpl:pci")
		in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-prep-nodrv", false, false)}
		_, err := h.coord.EnsureSandbox(context.Background(), in)
		require.Error(t, err)
		recBefore, found := h.store.get(id.SandboxUID)
		require.True(t, found)
		require.Equal(t, directvm.InstancePhasePreparing, recBefore.Phase)

		// Restart coordinator without VolumeDriver: recovery must fail and retain
		// the durable Preparing record rather than forgetting the leased claim.
		hNoDriver := newTestHarness(t, func(cfg *directvm.Config) {
			cfg.Store = h.store
			cfg.VMM = h.vmm
			cfg.VMMState = h.vmm
			cfg.VolumeDriver = nil
		})
		_, err = hNoDriver.coord.Recover(context.Background())
		require.ErrorIs(t, err, runtimecontract.ErrRuntimeCapabilityUnavailable)
		_, stillPresent := h.store.get(id.SandboxUID)
		assert.True(t, stillPresent, "Preparing record owning volume claims must not be forgotten when VolumeDriver is nil")

		// Restart with VolumeDriver restored: recovery releases the leaked lease and forgets the record.
		delete(volDriver.prepareLeak, "ws-prep-nodrv")
		delete(volDriver.releaseErr, "ws-prep-nodrv")
		hRestored := newTestHarness(t, func(cfg *directvm.Config) {
			volVMM := &volumeAwareVMM{fakeVMM: h.vmm}
			cfg.Store = h.store
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})
		_, err = hRestored.coord.Recover(context.Background())
		require.NoError(t, err)
		_, afterRecovery := h.store.get(id.SandboxUID)
		assert.False(t, afterRecovery, "Preparing record should be forgotten once VolumeDriver releases the claim")

		// Confirm the volume is now unleased and attachable by another sandbox.
		idNext := makeIdentity("sb-prep-nodrv-next", 1, 1)
		inNext := makeEnsureInput(idNext, "tpl:pci")
		inNext.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-prep-nodrv", false, false)}
		_, err = hRestored.coord.EnsureSandbox(context.Background(), inNext)
		require.NoError(t, err)
		require.NoError(t, hRestored.coord.DeleteSandbox(context.Background(), idNext))
	})

	t.Run("unreleased TerminalFailed record retains ResourcesReleased=false without VolumeDriver", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		fakeDriver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(fakeDriver, cfg.VMM.(*fakeVMM).events)
			volVMM := &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		id := makeIdentity("sb-term-nodrv", 1, 1)
		in := makeEnsureInput(id, "tpl:pci")
		in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-term-nodrv", false, false)}
		_, err := h.coord.EnsureSandbox(context.Background(), in)
		require.NoError(t, err)
		require.NoError(t, h.coord.RecordTerminalFailure(context.Background(), id, "VMM exited unexpectedly"))

		// Restart without VolumeDriver: CleanupTerminalFailure must fail and keep ResourcesReleased=false.
		hNoDriver := newTestHarness(t, func(cfg *directvm.Config) {
			cfg.Store = h.store
			cfg.VMM = h.vmm
			cfg.VMMState = h.vmm
			cfg.VolumeDriver = nil
		})
		err = hNoDriver.coord.CleanupTerminalFailure(context.Background(), id)
		require.ErrorIs(t, err, runtimecontract.ErrRuntimeCapabilityUnavailable)
		rec, found := h.store.get(id.SandboxUID)
		require.True(t, found)
		assert.Equal(t, directvm.InstancePhaseTerminalFailed, rec.Phase)
		assert.False(t, rec.ResourcesReleased, "ResourcesReleased must stay false when VolumeDriver is nil")

		// Restart with VolumeDriver restored: CleanupTerminalFailure releases the volume and commits ResourcesReleased=true.
		hRestored := newTestHarness(t, func(cfg *directvm.Config) {
			volVMM := &volumeAwareVMM{fakeVMM: h.vmm}
			cfg.Store = h.store
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})
		require.NoError(t, hRestored.coord.CleanupTerminalFailure(context.Background(), id))
		recAfter, found := h.store.get(id.SandboxUID)
		require.True(t, found)
		assert.True(t, recAfter.ResourcesReleased)
	})
}

func TestCoordinatorVolumePauseReapAndCrossNodeResume(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driverNodeA := drivertest.NewFakeBlockDriver(store)
	var volDriverA *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	hA := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverA = newRecordingVolumeDriver(driverNodeA, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverA
	})

	id1 := makeIdentity("sb-vol-pause", 1, 1)
	volSpecs := []fastletapi.SandboxVolumeSpec{
		sampleVolumeSpec("ws-rw", false, true),
		sampleVolumeSpec("ws-ro", true, false),
	}
	// Pre-create RO claim so ReadOnly attach succeeds cleanly.
	_, err := driverNodeA.Prepare(context.Background(), makeIdentity("sb-seed", 1, 1), volumecontract.VolumeRequest{
		ClaimName:         "ws-ro",
		SizeBytes:         1 << 30,
		ReadOnly:          false,
		CreateIfNotExists: true,
		CacheType:         volumecontract.CacheTypeUnsafe,
	})
	require.NoError(t, err)
	require.NoError(t, driverNodeA.Release(context.Background(), makeIdentity("sb-seed", 1, 1), "ws-ro", volumecontract.ReleaseOptions{}))

	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = volSpecs
	_, err = hA.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	// Pause (Checkpoint + KeepPaused=true): Capture -> SyncPause -> PublishCheckpoint.
	hA.events.reset()
	_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-1",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)

	pauseEvents := hA.events.snapshot()
	idxCapture := indexOfEvent(pauseEvents, "vmm.Capture")
	idxSyncRW := indexOfEvent(pauseEvents, "volume.SyncPause:ws-rw")
	idxSyncRO := indexOfEvent(pauseEvents, "volume.SyncPause:ws-ro")
	idxPublish := indexOfEvent(pauseEvents, "artifacts.PublishCheckpoint")
	require.True(t, idxCapture >= 0 && idxCapture < idxSyncRW && idxSyncRW < idxSyncRO && idxSyncRO < idxPublish,
		"unexpected pause event ordering: %v", pauseEvents)

	hA.artifacts.mu.Lock()
	require.Len(t, hA.artifacts.checkpoints, 1)
	pausedHandles := hA.artifacts.checkpoints[0].artifact.PausedVolumes
	hA.artifacts.mu.Unlock()
	require.Len(t, pausedHandles, 2)
	assert.Equal(t, "ws-rw", pausedHandles[0].ClaimName)
	assert.False(t, pausedHandles[0].ReadOnly)
	assert.Equal(t, uint64(1), pausedHandles[0].VolumeEpoch)
	assert.Equal(t, "ws-ro", pausedHandles[1].ClaimName)
	assert.True(t, pausedHandles[1].ReadOnly)

	// StopAndMarkReaping + ReapSandbox must NOT call VolumeDriver.Release so
	// Paused leases (and DeleteOnTermination claims) survive for Resume.
	hA.events.reset()
	require.NoError(t, hA.coord.StopAndMarkReaping(context.Background(), id1))
	require.NoError(t, hA.coord.ReapSandbox(context.Background(), id1))
	volDriverA.mu.Lock()
	assert.Empty(t, volDriverA.releaseCalls, "ReapSandbox after SyncPause must preserve Paused volume leases")
	volDriverA.mu.Unlock()

	// Cross-node Resume on a second Coordinator sharing the same backing volume store.
	driverNodeB := drivertest.NewFakeBlockDriver(store)
	var volDriverB *recordingVolumeDriver
	var volVMMB *volumeAwareVMM
	hB := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverB = newRecordingVolumeDriver(driverNodeB, cfg.VMM.(*fakeVMM).events)
		volVMMB = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMMB
		cfg.VMMState = volVMMB
		cfg.VolumeDriver = volDriverB
	})
	hB.artifacts.bootKind = directvm.BootKindCheckpoint
	hB.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	hB.artifacts.pausedVolumes = pausedHandles

	id2 := makeIdentity("sb-vol-pause", 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-1")
	in2.Sandbox.Desired.Volumes = volSpecs
	sb2, err := hB.coord.EnsureSandbox(context.Background(), in2)
	require.NoError(t, err)
	require.True(t, sb2.Observation.VerifiedRunning())

	resumeEvents := hB.events.snapshot()
	idxResRW := indexOfEvent(resumeEvents, "volume.PrepareResume:ws-rw")
	idxResRO := indexOfEvent(resumeEvents, "volume.PrepareResume:ws-ro")
	idxRestore := indexOfEvent(resumeEvents, "vmm.Restore")
	idxMarkRW := indexOfEvent(resumeEvents, "volume.MarkMounted:ws-rw")
	require.True(t, idxResRW >= 0 && idxResRW < idxResRO && idxResRO < idxRestore && idxRestore < idxMarkRW,
		"unexpected resume event ordering: %v", resumeEvents)
	assert.Equal(t, -1, indexOfEvent(resumeEvents, "volume.Prepare:ws-rw"), "checkpoint resume must use PrepareResume, not Prepare")
}

func TestCoordinatorVolumeResumeEpochMismatchFailsClosedBeforeRestore(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id1 := makeIdentity("sb-epoch-mismatch", 1, 1)
	spec := sampleVolumeSpec("ws-epoch", false, false)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-epoch",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)
	h.artifacts.mu.Lock()
	staleHandles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
	h.artifacts.mu.Unlock()
	require.Len(t, staleHandles, 1)

	require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id1))
	require.NoError(t, h.coord.ReapSandbox(context.Background(), id1))

	// Tamper the checkpoint handle epoch to simulate a cross-node epoch mismatch.
	staleHandles[0].VolumeEpoch = 99
	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	h.artifacts.pausedVolumes = staleHandles

	h.events.reset()
	id2 := makeIdentity("sb-epoch-mismatch", 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-epoch")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.ErrorIs(t, err, volumecontract.ErrVolumeEpochMismatch)
	assert.Equal(t, -1, indexOfEvent(h.events.snapshot(), "vmm.Restore"), "epoch mismatch must fail closed before VMM.Restore")
}

func TestCoordinatorVolumePauseRollbackReacquiresLocksAndResumeRollbackRestoresPausedLease(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id1 := makeIdentity("sb-vol-rb", 1, 1)
	spec := sampleVolumeSpec("ws-rb", false, true)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	// 1) Pause publish failure (sync publish, LocalConsumable=false) after SyncPause
	// must reacquire locks via PrepareResume BEFORE RecoverCapture resumes/thaws the VM.
	h.artifacts.recordPublishingFn = func(_ context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
		artifact.LocalConsumable = false
		return artifact, nil
	}
	h.artifacts.publishCheckpointErr = errors.New("registry unavailable")
	h.events.reset()
	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-fail",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.Error(t, err)

	rbEvents := h.events.snapshot()
	idxSync := indexOfEvent(rbEvents, "volume.SyncPause:ws-rb")
	idxReattach := indexOfEvent(rbEvents, "volume.PrepareResume:ws-rb")
	idxRecover := indexOfEvent(rbEvents, "vmm.RecoverCapture")
	require.True(t, idxSync >= 0 && idxSync < idxReattach && idxReattach < idxRecover,
		"pause rollback must reacquire lock before RecoverCapture: %v", rbEvents)
	rec, ok := h.store.get(id1.SandboxUID)
	require.True(t, ok)
	assert.Empty(t, rec.PausedVolumes)

	// 2) Now succeed Pause, StopAndMarkReaping, and fail VMM.Restore during Resume:
	// rollback must SyncPause (NOT Release/delete) so a subsequent Resume retry succeeds.
	h.artifacts.recordPublishingFn = nil
	h.artifacts.publishCheckpointErr = nil
	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-ok",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)
	h.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
	h.artifacts.mu.Unlock()
	require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id1))

	// Same-node Resume while previous attempt is still Reaping, with injected
	// pre-resume Restore failure (proven before guest vCPUs resumed).
	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	h.artifacts.pausedVolumes = handles
	volVMM.restoreErr = fmt.Errorf("%w: snapshot load failed", directvm.ErrRestoreBeforeVMResume)

	id2 := makeIdentity("sb-vol-rb", 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-ok")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.Error(t, err)

	volDriver.mu.Lock()
	assert.Empty(t, volDriver.releaseCalls, "pre-resume checkpoint failure must not Release/delete volume claims")
	volDriver.mu.Unlock()

	// Retry on next attempt must succeed cleanly.
	volVMM.restoreErr = nil
	id3 := makeIdentity("sb-vol-rb", 2, 2)
	in3 := makeEnsureInput(id3, "ckpt:ckpt-ok")
	in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	sb3, err := h.coord.EnsureSandbox(context.Background(), in3)
	require.NoError(t, err)
	require.True(t, sb3.Observation.VerifiedRunning())
}

func TestCoordinatorCaptureFencedPausedVolumesTeardownKillsWithoutResuming(t *testing.T) {
	for _, viaStopReaping := range []bool{false, true} {
		name := "delete_sandbox"
		if viaStopReaping {
			name = "stop_and_mark_reaping"
		}
		t.Run(name, func(t *testing.T) {
			store := drivertest.NewFakeBlockStore()
			driver := drivertest.NewFakeBlockDriver(store)
			var volDriver *recordingVolumeDriver
			var volVMM *volumeAwareVMM

			h := newTestHarness(t, func(cfg *directvm.Config) {
				volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
				volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriver
			})

			id := makeIdentity("sb-fence-"+name, 1, 1)
			spec := sampleVolumeSpec("ws-fence", false, false)
			in := makeEnsureInput(id, "tpl:pci")
			in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
			_, err := h.coord.EnsureSandbox(context.Background(), in)
			require.NoError(t, err)

			// Force Pause rollback after SyncPause to fail during PrepareResume so
			// record stays CaptureFenced=true with PausedVolumes retained.
			h.artifacts.recordPublishingFn = func(_ context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
				artifact.LocalConsumable = false
				return artifact, nil
			}
			h.artifacts.publishCheckpointErr = errors.New("publish failed")
			volDriver.mu.Lock()
			volDriver.prepareResumeErr["ws-fence"] = errors.New("lease reclaimed by reconciler")
			volDriver.mu.Unlock()

			_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
				SandboxID:  id.SandboxUID,
				Identity:   &id,
				SnapshotID: "ckpt-fence",
				Mode:       fastletapi.SnapshotModeFull,
				Kind:       fastletapi.SnapshotKindCheckpoint,
				KeepPaused: true,
			})
			require.Error(t, err)

			// Even while PrepareResume cannot re-acquire the lease (e.g. orphan
			// reconciler already released it), teardown must NOT deadlock and
			// MUST NOT resume/thaw the guest via RecoverCapture: it kills the
			// paused VMM directly and releases volumes cleanly.
			h.events.reset()
			if viaStopReaping {
				require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id))
				rec, ok := h.store.get(id.SandboxUID)
				require.True(t, ok)
				assert.Empty(t, rec.PausedVolumes, "aborted pause rollback must clear PausedVolumes before ReapSandbox")
				require.NoError(t, h.coord.ReapSandbox(context.Background(), id))
			} else {
				require.NoError(t, h.coord.DeleteSandbox(context.Background(), id))
			}

			ev := h.events.snapshot()
			assert.Equal(t, -1, indexOfEvent(ev, "vmm.RecoverCapture"),
				"teardown of aborted paused rollback must never resume/thaw guest via RecoverCapture: %v", ev)
			assert.Equal(t, -1, indexOfEvent(ev, "volume.PrepareResume:ws-fence"),
				"teardown of aborted paused rollback must not block on PrepareResume: %v", ev)
			idxStop := indexOfEvent(ev, "vmm.Stop")
			idxRelease := indexOfEvent(ev, "volume.Release:ws-fence")
			require.True(t, idxStop >= 0 && idxStop < idxRelease, "expected Stop -> Release ordering: %v", ev)
			if !viaStopReaping {
				volDriver.mu.Lock()
				require.Len(t, volDriver.releaseCalls, 1)
				assert.True(t, volDriver.releaseCalls[0].opts.NeedsRecovery)
				volDriver.mu.Unlock()
			}
		})
	}
}

func TestCoordinatorRecoverInterruptedCaptureReacquiresVolumeLocksBeforeRecoverCapture(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driverNodeA := drivertest.NewFakeBlockDriver(store)
	var volDriverA *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	hA := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverA = newRecordingVolumeDriver(driverNodeA, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverA
	})

	id := makeIdentity("sb-crash-syncpause", 1, 1)
	spec := sampleVolumeSpec("ws-crash", false, false)
	in := makeEnsureInput(id, "tpl:pci")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := hA.coord.EnsureSandbox(context.Background(), in)
	require.NoError(t, err)

	// Simulate Fastlet crash right after SyncPause released the lock, BEFORE
	// record.PausedVolumes was committed (record still has CaptureFenced=true
	// and PausedVolumes=nil, while VMM is Paused and lease on disk is Paused).
	_, err = driverNodeA.SyncPause(context.Background(), id, "ws-crash")
	require.NoError(t, err)
	rec, ok := hA.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.CaptureFenced = true
	rec.PausedVolumes = nil
	require.NoError(t, hA.store.Commit(context.Background(), rec))
	hA.vmm.mu.Lock()
	hA.vmm.vms[attemptKey(id)].state = directvm.VMProcessPaused
	hA.vmm.mu.Unlock()

	// Restart with a fresh driver instance (simulating lost in-memory locks).
	driverNodeB := drivertest.NewFakeBlockDriver(store)
	eventsB := &eventLog{}
	volDriverB := newRecordingVolumeDriver(driverNodeB, eventsB)
	hA.vmm.events = eventsB
	hA.store.events = eventsB
	hA.artifacts.events = eventsB
	hB := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = hA.store
		cfg.Artifacts = hA.artifacts
		cfg.Storage = hA.storage
		cfg.Network = hA.network
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverB
	})

	_, err = hB.coord.Recover(context.Background())
	require.NoError(t, err)

	ev := eventsB.snapshot()
	idxRecoverVol := indexOfEvent(ev, "volume.Recover:ws-crash")
	idxRecoverCap := indexOfEvent(ev, "vmm.RecoverCapture")
	require.True(t, idxRecoverVol >= 0 && idxRecoverVol < idxRecoverCap,
		"interrupted capture recovery must re-acquire volume locks via Recover strictly before RecoverCapture: %v", ev)
}

func TestCoordinatorConfirmedExitPreservesAcceptedCheckpointPausedVolumes(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driverA := drivertest.NewFakeBlockDriver(store)
	var volDriverA *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	hA := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverA
	})

	id1 := makeIdentity("sb-exit-before-reap", 1, 1)
	spec := sampleVolumeSpec("ws-exit-ephemeral", false, true)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := hA.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-exit",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)
	hA.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), hA.artifacts.checkpoints[0].artifact.PausedVolumes...)
	hA.artifacts.mu.Unlock()

	// Simulate Fastlet crash after StopAndMarkReaping killed the VMM, BEFORE
	// committing InstancePhaseReaping (durable record is still Running with
	// PausedForCheckpoint + PausedVolumes, while VMM is Exited).
	hA.vmm.mu.Lock()
	hA.vmm.vms[attemptKey(id1)].state = directvm.VMProcessExited
	hA.vmm.mu.Unlock()

	driverB := drivertest.NewFakeBlockDriver(store)
	eventsB := &eventLog{}
	volDriverB := newRecordingVolumeDriver(driverB, eventsB)
	hA.vmm.events = eventsB
	hA.store.events = eventsB
	hA.artifacts.events = eventsB
	hB := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = hA.store
		cfg.Artifacts = hA.artifacts
		cfg.Storage = hA.storage
		cfg.Network = hA.network
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverB
	})

	// Inject a transient Cleanup error on first Recover so the record commits
	// TerminalFailed (clearing PausedForCheckpoint while retaining PausedVolumes),
	// then retry Recover via recoverTerminalFailedLocked.
	hA.vmm.cleanupErr = errors.New("transient jail cleanup failure")
	_, err = hB.coord.Recover(context.Background())
	require.Error(t, err)
	recMid, ok := hA.store.get(id1.SandboxUID)
	require.True(t, ok)
	assert.Equal(t, directvm.InstancePhaseTerminalFailed, recMid.Phase)
	assert.False(t, recMid.ResourcesReleased)
	assert.NotEmpty(t, recMid.PausedVolumes, "TerminalFailed retry must retain PausedVolumes disposition")

	hA.vmm.cleanupErr = nil
	_, err = hB.coord.Recover(context.Background())
	require.NoError(t, err)
	volDriverB.mu.Lock()
	assert.Empty(t, volDriverB.releaseCalls, "confirmed-exit and terminal-retry recovery of accepted checkpoint must preserve Paused leases")
	volDriverB.mu.Unlock()

	// Acknowledge/forget the TerminalFailed record via StopAndMarkReaping, then resume cleanly.
	require.NoError(t, hB.coord.StopAndMarkReaping(context.Background(), id1))
	hA.artifacts.bootKind = directvm.BootKindCheckpoint
	hA.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	hA.artifacts.pausedVolumes = handles
	id2 := makeIdentity("sb-exit-before-reap", 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-exit")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	sb2, err := hB.coord.EnsureSandbox(context.Background(), in2)
	require.NoError(t, err)
	require.True(t, sb2.Observation.VerifiedRunning())
}

func TestCoordinatorPreparingCheckpointCrashRePausesAcquiredVolumesWithoutRelease(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driverA := drivertest.NewFakeBlockDriver(store)
	var volDriverA *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	hA := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverA
	})

	id1 := makeIdentity("sb-prep-ckpt-crash", 1, 1)
	volSpecs := []fastletapi.SandboxVolumeSpec{
		sampleVolumeSpec("ws-prep-0", false, true),
		sampleVolumeSpec("ws-prep-1", false, true),
	}
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = volSpecs
	_, err := hA.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-prep",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)
	hA.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), hA.artifacts.checkpoints[0].artifact.PausedVolumes...)
	hA.artifacts.mu.Unlock()
	require.NoError(t, hA.coord.StopAndMarkReaping(context.Background(), id1))
	require.NoError(t, hA.coord.ReapSandbox(context.Background(), id1))

	// Simulate Fastlet crashing during Preparing on attempt 2 AFTER PrepareResume
	// succeeded for ws-prep-0 (transitioning its lease to Running under id2),
	// before ws-prep-1 was resumed and before Starting was committed.
	id2 := makeIdentity("sb-prep-ckpt-crash", 2, 1)
	_, err = driverA.PrepareResume(context.Background(), id2, handles[0])
	require.NoError(t, err)
	preparingRec := directvm.InstanceRecord{
		Attempt: directvm.VMRef{Identity: id2},
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id2,
			Desired: fastletapi.SandboxDesiredSpec{
				Image:   "ckpt:ckpt-prep",
				Volumes: volSpecs,
				Restore: &fastletapi.RestoreSpec{ManifestRef: "ckpt:ckpt-prep", ArtifactDigest: "sha256:ckpt-prep"},
			},
		},
		Phase: directvm.InstancePhasePreparing,
		Prepared: &directvm.PreparedBoot{
			Boot:          directvm.BootParameters{Kind: directvm.BootKindCheckpoint},
			PausedVolumes: handles,
		},
	}
	require.NoError(t, hA.store.Commit(context.Background(), preparingRec))

	// Restart Coordinator and run Recover: must re-pause ws-prep-0 (skipping
	// ws-prep-1 which is still Paused under id1) and NEVER call Release.
	driverB := drivertest.NewFakeBlockDriver(store)
	eventsB := &eventLog{}
	volDriverB := newRecordingVolumeDriver(driverB, eventsB)
	hA.vmm.events = eventsB
	hA.store.events = eventsB
	hA.artifacts.events = eventsB
	hB := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = hA.store
		cfg.Artifacts = hA.artifacts
		cfg.Storage = hA.storage
		cfg.Network = hA.network
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverB
	})

	_, err = hB.coord.Recover(context.Background())
	require.NoError(t, err)
	volDriverB.mu.Lock()
	assert.Empty(t, volDriverB.releaseCalls, "Preparing checkpoint recovery must never call VolumeDriver.Release")
	assert.Equal(t, []string{"ws-prep-0"}, volDriverB.syncPauseCalls, "Preparing checkpoint recovery must re-pause acquired claim")
	volDriverB.mu.Unlock()

	// Subsequent Resume on attempt 3 succeeds for both DeleteOnTermination volumes.
	hA.artifacts.bootKind = directvm.BootKindCheckpoint
	hA.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	hA.artifacts.pausedVolumes = handles
	id3 := makeIdentity("sb-prep-ckpt-crash", 2, 2)
	in3 := makeEnsureInput(id3, "ckpt:ckpt-prep")
	in3.Sandbox.Desired.Volumes = volSpecs
	sb3, err := hB.coord.EnsureSandbox(context.Background(), in3)
	require.NoError(t, err)
	require.True(t, sb3.Observation.VerifiedRunning())
}

func TestCoordinatorUncertainSyncPauseFailureReacquiresAllVolumeLocksBeforeRecoverCapture(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id := makeIdentity("sb-syncpause-uncertain", 1, 1)
	in := makeEnsureInput(id, "tpl:pci")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{
		sampleVolumeSpec("ws-uncertain-0", false, false),
		sampleVolumeSpec("ws-uncertain-1", false, false),
	}
	_, err := h.coord.EnsureSandbox(context.Background(), in)
	require.NoError(t, err)

	// Case 1: ws-uncertain-1 SyncPause writes Paused lease & drops lock before
	// returning an unlock error, AND Recover fails -> VM must remain fenced
	// without calling RecoverCapture.
	volDriver.mu.Lock()
	volDriver.syncPauseLeak["ws-uncertain-1"] = errors.New("flock unlock failed")
	volDriver.recoverErr["ws-uncertain-1"] = errors.New("storage unreachable")
	volDriver.mu.Unlock()

	h.events.reset()
	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id.SandboxUID,
		Identity:   &id,
		SnapshotID: "ckpt-uncertain-1",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.Error(t, err)
	ev1 := h.events.snapshot()
	assert.NotEqual(t, -1, indexOfEvent(ev1, "volume.Recover:ws-uncertain-1"),
		"rollback must attempt Recover on uncertain SyncPause claim: %v", ev1)
	assert.Equal(t, -1, indexOfEvent(ev1, "vmm.RecoverCapture"),
		"VM must stay fenced and never call RecoverCapture if uncertain SyncPause lock cannot be reacquired: %v", ev1)

	// Reconcile once storage recovers, then test Case 2: uncertain SyncPause
	// where Recover succeeds -> both ws-uncertain-0 (PrepareResume) and
	// ws-uncertain-1 (Recover) reacquire locks strictly before RecoverCapture.
	volDriver.mu.Lock()
	delete(volDriver.recoverErr, "ws-uncertain-1")
	volDriver.mu.Unlock()
	require.NoError(t, h.coord.ReconcileSandbox(context.Background(), id))

	h.events.reset()
	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id.SandboxUID,
		Identity:   &id,
		SnapshotID: "ckpt-uncertain-2",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.Error(t, err)
	ev2 := h.events.snapshot()
	idxResume0 := indexOfEvent(ev2, "volume.PrepareResume:ws-uncertain-0")
	idxRecover1 := indexOfEvent(ev2, "volume.Recover:ws-uncertain-1")
	idxRecoverCap := indexOfEvent(ev2, "vmm.RecoverCapture")
	require.True(t, idxResume0 >= 0 && idxRecover1 >= 0 && idxResume0 < idxRecoverCap && idxRecover1 < idxRecoverCap,
		"all locks (including uncertain SyncPause claim) must be reacquired strictly before RecoverCapture: %v", ev2)
}

func TestCoordinatorStartingROXCheckpointCrashRecoversHandleBeforeSyncPause(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driverA := drivertest.NewFakeBlockDriver(store)
	var volDriverA *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	hA := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverA
	})

	// Seed RO claim.
	_, err := driverA.Prepare(context.Background(), makeIdentity("sb-seed-rox-start", 1, 1), volumecontract.VolumeRequest{
		ClaimName: "ws-rox-start", SizeBytes: 1 << 30, ReadOnly: false, CreateIfNotExists: true, CacheType: volumecontract.CacheTypeUnsafe,
	})
	require.NoError(t, err)
	require.NoError(t, driverA.Release(context.Background(), makeIdentity("sb-seed-rox-start", 1, 1), "ws-rox-start", volumecontract.ReleaseOptions{}))

	id1 := makeIdentity("sb-rox-starting-crash", 1, 1)
	spec := sampleVolumeSpec("ws-rox-start", true, false)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err = hA.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: id1.SandboxUID, Identity: &id1, SnapshotID: "ckpt-rox-start", Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindCheckpoint, KeepPaused: true,
	})
	require.NoError(t, err)
	hA.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), hA.artifacts.checkpoints[0].artifact.PausedVolumes...)
	hA.artifacts.mu.Unlock()
	require.NoError(t, hA.coord.StopAndMarkReaping(context.Background(), id1))
	require.NoError(t, hA.coord.ReapSandbox(context.Background(), id1))

	// Simulate Fastlet crash during Starting on ROX-only checkpoint restore:
	// PrepareResume persisted Running lease under id2, then process restarted
	// with a brand-new driver (no in-memory handles).
	id2 := makeIdentity("sb-rox-starting-crash", 2, 1)
	preparedVol, err := driverA.PrepareResume(context.Background(), id2, handles[0])
	require.NoError(t, err)
	startingRec := directvm.InstanceRecord{
		Attempt: directvm.VMRef{Identity: id2},
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id2,
			Desired: fastletapi.SandboxDesiredSpec{
				Image:   "ckpt:ckpt-rox-start",
				Volumes: []fastletapi.SandboxVolumeSpec{spec},
				Restore: &fastletapi.RestoreSpec{ManifestRef: "ckpt:ckpt-rox-start", ArtifactDigest: "sha256:ckpt-rox-start"},
			},
		},
		Phase: directvm.InstancePhaseStarting,
		Prepared: &directvm.PreparedBoot{
			Boot:          directvm.BootParameters{Kind: directvm.BootKindCheckpoint},
			PausedVolumes: handles,
		},
		Volumes: []volumecontract.PersistedVolumeAttachment{{
			ClaimName:   preparedVol.ClaimName,
			HostSource:  preparedVol.HostSource,
			Kind:        preparedVol.Kind,
			FSUUID:      preparedVol.FSUUID,
			ReadOnly:    preparedVol.ReadOnly,
			CacheType:   preparedVol.CacheType,
			VolumeEpoch: preparedVol.VolumeEpoch,
		}},
	}
	require.NoError(t, hA.store.Commit(context.Background(), startingRec))

	driverB := drivertest.NewFakeBlockDriver(store)
	eventsB := &eventLog{}
	volDriverB := newRecordingVolumeDriver(driverB, eventsB)
	hA.vmm.events = eventsB
	hA.store.events = eventsB
	hA.artifacts.events = eventsB
	hB := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = hA.store
		cfg.Artifacts = hA.artifacts
		cfg.Storage = hA.storage
		cfg.Network = hA.network
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverB
	})

	_, err = hB.coord.Recover(context.Background())
	require.NoError(t, err)
	ev := eventsB.snapshot()
	idxRec := indexOfEvent(ev, "volume.Recover:ws-rox-start")
	idxSync := indexOfEvent(ev, "volume.SyncPause:ws-rox-start")
	require.True(t, idxRec >= 0 && idxRec < idxSync, "Starting ROX crash recovery must Recover handle before SyncPause: %v", ev)
	volDriverB.mu.Lock()
	assert.Empty(t, volDriverB.releaseCalls)
	volDriverB.mu.Unlock()

	// Next attempt resumes cleanly.
	hA.artifacts.bootKind = directvm.BootKindCheckpoint
	hA.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	hA.artifacts.pausedVolumes = handles
	id3 := makeIdentity("sb-rox-starting-crash", 2, 2)
	in3 := makeEnsureInput(id3, "ckpt:ckpt-rox-start")
	in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	sb3, err := hB.coord.EnsureSandbox(context.Background(), in3)
	require.NoError(t, err)
	require.True(t, sb3.Observation.VerifiedRunning())
}

func TestCoordinatorPrepareResumeLeakRePausesFailedClaimAndRetainsOwnershipOnError(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id1 := makeIdentity("sb-pr-leak", 1, 1)
	volSpecs := []fastletapi.SandboxVolumeSpec{
		sampleVolumeSpec("ws-leak-0", false, true),
		sampleVolumeSpec("ws-leak-1", false, true),
	}
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = volSpecs
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: id1.SandboxUID, Identity: &id1, SnapshotID: "ckpt-leak", Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindCheckpoint, KeepPaused: true,
	})
	require.NoError(t, err)
	h.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
	h.artifacts.mu.Unlock()
	require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id1))
	require.NoError(t, h.coord.ReapSandbox(context.Background(), id1))

	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	h.artifacts.pausedVolumes = handles

	// Case 1: ws-leak-1 advances lease to Running before returning an error,
	// AND rollback Recover fails transiently -> Preparing record MUST be retained.
	volDriver.mu.Lock()
	volDriver.prepareResumeLeak["ws-leak-1"] = errors.New("syncDir EIO")
	volDriver.recoverErr["ws-leak-1"] = errors.New("transient storage error")
	volDriver.mu.Unlock()

	id2 := makeIdentity("sb-pr-leak", 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-leak")
	in2.Sandbox.Desired.Volumes = volSpecs
	in2.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{ManifestRef: "ckpt:ckpt-leak", ArtifactDigest: "sha256:ckpt-leak"}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.Error(t, err)
	_, stillExists := h.store.get(id2.SandboxUID)
	require.True(t, stillExists, "Preparing record must be retained when re-pausing leaked PrepareResume claim fails")

	// Once storage recovers, retrying via DeleteSandbox (Fastlet's
	// cleanupFailedCreate path) re-pauses ws-leak-1 without calling Release
	// and forgets the Preparing record cleanly.
	volDriver.mu.Lock()
	delete(volDriver.recoverErr, "ws-leak-1")
	delete(volDriver.prepareResumeLeak, "ws-leak-1")
	volDriver.mu.Unlock()
	require.NoError(t, h.coord.DeleteSandbox(context.Background(), id2))
	_, stillExists = h.store.get(id2.SandboxUID)
	assert.False(t, stillExists)
	volDriver.mu.Lock()
	assert.Empty(t, volDriver.releaseCalls, "DeleteSandbox retry of Preparing checkpoint resume must not call Release")
	volDriver.mu.Unlock()

	// Case 2: ws-leak-1 leaks again, rollback succeeds immediately -> both
	// claims are re-paused, record forgotten, and attempt 3 resumes cleanly.
	volDriver.mu.Lock()
	volDriver.prepareResumeLeak["ws-leak-1"] = errors.New("syncDir EIO")
	volDriver.mu.Unlock()
	id3 := makeIdentity("sb-pr-leak", 2, 2)
	in3 := makeEnsureInput(id3, "ckpt:ckpt-leak")
	in3.Sandbox.Desired.Volumes = volSpecs
	in3.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{ManifestRef: "ckpt:ckpt-leak", ArtifactDigest: "sha256:ckpt-leak"}
	_, err = h.coord.EnsureSandbox(context.Background(), in3)
	require.Error(t, err)
	_, stillExists = h.store.get(id3.SandboxUID)
	assert.False(t, stillExists)

	volDriver.mu.Lock()
	delete(volDriver.prepareResumeLeak, "ws-leak-1")
	assert.Empty(t, volDriver.releaseCalls)
	volDriver.mu.Unlock()

	id4 := makeIdentity("sb-pr-leak", 2, 3)
	in4 := makeEnsureInput(id4, "ckpt:ckpt-leak")
	in4.Sandbox.Desired.Volumes = volSpecs
	in4.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{ManifestRef: "ckpt:ckpt-leak", ArtifactDigest: "sha256:ckpt-leak"}
	sb4, err := h.coord.EnsureSandbox(context.Background(), in4)
	require.NoError(t, err)
	require.True(t, sb4.Observation.VerifiedRunning())
}

func TestCoordinatorAdoptVerifiedRunningRecoversLocksDespiteStalePausedVolumes(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driverA := drivertest.NewFakeBlockDriver(store)
	var volDriverA *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	hA := newTestHarness(t, func(cfg *directvm.Config) {
		volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverA
	})

	id := makeIdentity("sb-stale-running", 1, 1)
	spec := sampleVolumeSpec("ws-stale-run", false, false)
	in := makeEnsureInput(id, "tpl:pci")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := hA.coord.EnsureSandbox(context.Background(), in)
	require.NoError(t, err)

	// Simulate crash after rollback resumed the VM to Running, leaving stale
	// PausedVolumes with CaptureFenced=false on the durable record.
	rec, ok := hA.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.CaptureFenced = false
	rec.PausedForCheckpoint = "ckpt-stale"
	rec.PausedVolumes = []volumecontract.PausedVolumeHandle{{
		ClaimName:   rec.Volumes[0].ClaimName,
		FSUUID:      rec.Volumes[0].FSUUID,
		VolumeEpoch: rec.Volumes[0].VolumeEpoch,
	}}
	require.NoError(t, hA.store.Commit(context.Background(), rec))

	driverB := drivertest.NewFakeBlockDriver(store)
	eventsB := &eventLog{}
	volDriverB := newRecordingVolumeDriver(driverB, eventsB)
	hA.vmm.events = eventsB
	hA.store.events = eventsB
	hA.artifacts.events = eventsB
	hB := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.Store = hA.store
		cfg.Artifacts = hA.artifacts
		cfg.Storage = hA.storage
		cfg.Network = hA.network
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriverB
	})

	_, err = hB.coord.Recover(context.Background())
	require.NoError(t, err)

	ev := eventsB.snapshot()
	assert.NotEqual(t, -1, indexOfEvent(ev, "volume.Recover:ws-stale-run"),
		"adopting a live Running guest must reacquire volume locks via Recover even with stale PausedVolumes: %v", ev)
	recAfter, ok := hA.store.get(id.SandboxUID)
	require.True(t, ok)
	assert.Empty(t, recAfter.PausedVolumes)
	assert.Empty(t, recAfter.PausedForCheckpoint)
}

func TestCoordinatorCheckpointPreResumeCleanupRetryPreservesPausedVolumes(t *testing.T) {
	for _, retryViaRecover := range []bool{false, true} {
		name := "retry_via_delete_sandbox"
		if retryViaRecover {
			name = "retry_via_startup_recover"
		}
		t.Run(name, func(t *testing.T) {
			store := drivertest.NewFakeBlockStore()
			driverA := drivertest.NewFakeBlockDriver(store)
			var volDriverA *recordingVolumeDriver
			var volVMM *volumeAwareVMM

			hA := newTestHarness(t, func(cfg *directvm.Config) {
				volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
				volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriverA
			})

			id1 := makeIdentity("sb-pre-retry-"+name, 1, 1)
			spec := sampleVolumeSpec("ws-pre-retry", false, true)
			in1 := makeEnsureInput(id1, "tpl:pci")
			in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
			_, err := hA.coord.EnsureSandbox(context.Background(), in1)
			require.NoError(t, err)

			_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
				SandboxID: id1.SandboxUID, Identity: &id1, SnapshotID: "ckpt-pre-retry", Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindCheckpoint, KeepPaused: true,
			})
			require.NoError(t, err)
			hA.artifacts.mu.Lock()
			handles := append([]volumecontract.PausedVolumeHandle(nil), hA.artifacts.checkpoints[0].artifact.PausedVolumes...)
			hA.artifacts.mu.Unlock()
			require.NoError(t, hA.coord.StopAndMarkReaping(context.Background(), id1))
			require.NoError(t, hA.coord.ReapSandbox(context.Background(), id1))

			// Attempt 2 fails strictly before VM resume, AND VMM.Cleanup fails transiently.
			hA.artifacts.bootKind = directvm.BootKindCheckpoint
			hA.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
			hA.artifacts.pausedVolumes = handles
			volVMM.restoreErr = fmt.Errorf("%w: snapshot load failed", directvm.ErrRestoreBeforeVMResume)
			hA.vmm.cleanupErr = errors.New("transient VMM cleanup error")

			id2 := makeIdentity("sb-pre-retry-"+name, 2, 1)
			in2 := makeEnsureInput(id2, "ckpt:ckpt-pre-retry")
			in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
			_, err = hA.coord.EnsureSandbox(context.Background(), in2)
			require.Error(t, err)

			recMid, ok := hA.store.get(id2.SandboxUID)
			require.True(t, ok)
			assert.True(t, recMid.RollbackCheckpointVolumes, "pre-resume rollback disposition must be durably persisted")

			// Clear transient cleanup failure and retry cleanup via DeleteSandbox or Recover.
			hA.vmm.cleanupErr = nil
			volVMM.restoreErr = nil
			if retryViaRecover {
				driverB := drivertest.NewFakeBlockDriver(store)
				eventsB := &eventLog{}
				volDriverB := newRecordingVolumeDriver(driverB, eventsB)
				hA.vmm.events = eventsB
				hA.store.events = eventsB
				hA.artifacts.events = eventsB
				hB := newTestHarness(t, func(cfg *directvm.Config) {
					cfg.Store = hA.store
					cfg.Artifacts = hA.artifacts
					cfg.Storage = hA.storage
					cfg.Network = hA.network
					cfg.VMM = volVMM
					cfg.VMMState = volVMM
					cfg.VolumeDriver = volDriverB
				})
				_, err = hB.coord.Recover(context.Background())
				require.NoError(t, err)
				volDriverB.mu.Lock()
				assert.Empty(t, volDriverB.releaseCalls)
				volDriverB.mu.Unlock()

				// Attempt 3 resumes cleanly.
				id3 := makeIdentity("sb-pre-retry-"+name, 2, 2)
				in3 := makeEnsureInput(id3, "ckpt:ckpt-pre-retry")
				in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
				sb3, err := hB.coord.EnsureSandbox(context.Background(), in3)
				require.NoError(t, err)
				require.True(t, sb3.Observation.VerifiedRunning())
			} else {
				require.NoError(t, hA.coord.DeleteSandbox(context.Background(), id2))
				volDriverA.mu.Lock()
				assert.Empty(t, volDriverA.releaseCalls)
				volDriverA.mu.Unlock()

				id3 := makeIdentity("sb-pre-retry-"+name, 2, 2)
				in3 := makeEnsureInput(id3, "ckpt:ckpt-pre-retry")
				in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
				sb3, err := hA.coord.EnsureSandbox(context.Background(), in3)
				require.NoError(t, err)
				require.True(t, sb3.Observation.VerifiedRunning())
			}
		})
	}
}

func TestReconcileSandboxRetriesInterruptedVolumeStartTeardown(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM
	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(drivertest.NewFakeBlockDriver(store), cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id := makeIdentity("sb-interrupted-retry", 1, 1)
	in := makeEnsureInput(id, "tpl:pci")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-interrupted-retry", false, false)}
	_, err := h.coord.EnsureSandbox(context.Background(), in)
	require.NoError(t, err)

	// Rewind to Starting, as if Fastlet crashed before MountVolumes was confirmed.
	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.Phase = directvm.InstancePhaseStarting
	require.NoError(t, h.store.Commit(context.Background(), rec))

	h.vmm.stopErr = errors.New("transient stop failure")
	recovered, err := h.coord.Recover(context.Background())
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.True(t, recovered[0].RecoveryRequired)

	// While Stop keeps failing the attempt stays fenced and keeps its volumes.
	require.ErrorIs(t, h.coord.ReconcileSandbox(context.Background(), id), directvm.ErrExitUnconfirmed)
	rec, ok = h.store.get(id.SandboxUID)
	require.True(t, ok)
	assert.Equal(t, directvm.InstancePhaseStarting, rec.Phase)
	assert.True(t, rec.RecoveryRequired)
	assert.Empty(t, volDriver.releaseCalls)

	h.vmm.stopErr = nil
	require.NoError(t, h.coord.ReconcileSandbox(context.Background(), id))
	assert.Contains(t, h.vmm.stopped, attemptKey(id))
	rec, ok = h.store.get(id.SandboxUID)
	require.True(t, ok)
	assert.Equal(t, directvm.InstancePhaseTerminalFailed, rec.Phase)
	assert.False(t, rec.RecoveryRequired)

	// The stopped guest can no longer unmount, so its RWO volume needs recovery.
	volVMM.quiesceErr = errors.New("guest control unavailable: VMM exited")
	require.NoError(t, h.coord.CleanupTerminalFailure(context.Background(), id))
	require.Len(t, volDriver.releaseCalls, 1)
	assert.True(t, volDriver.releaseCalls[0].opts.NeedsRecovery)
}

func TestReconcileSandboxInterruptedCheckpointRestoreKeepsPausedVolumes(t *testing.T) {
	for _, tc := range []struct {
		name            string
		readOnly        bool
		rollbackRecord  bool
		cleanupTerminal func(*directvm.Coordinator, fastletapi.SandboxIdentity) error
	}{
		{
			name:           "rwo rolled back before resume, live cleanup",
			rollbackRecord: true,
			cleanupTerminal: func(c *directvm.Coordinator, id fastletapi.SandboxIdentity) error {
				return c.CleanupTerminalFailure(context.Background(), id)
			},
		},
		{
			name:           "rwo rolled back before resume, startup cleanup",
			rollbackRecord: true,
			cleanupTerminal: func(c *directvm.Coordinator, _ fastletapi.SandboxIdentity) error {
				_, err := c.Recover(context.Background())
				return err
			},
		},
		{
			name:     "rox only, no rollback recorded",
			readOnly: true,
			cleanupTerminal: func(c *directvm.Coordinator, id fastletapi.SandboxIdentity) error {
				return c.CleanupTerminalFailure(context.Background(), id)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := drivertest.NewFakeBlockStore()
			var volDriver *recordingVolumeDriver
			var volVMM *volumeAwareVMM
			h := newTestHarness(t, func(cfg *directvm.Config) {
				volDriver = newRecordingVolumeDriver(drivertest.NewFakeBlockDriver(store), cfg.VMM.(*fakeVMM).events)
				volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriver
			})
			ctx := context.Background()

			seedID := makeIdentity("sb-seed", 1, 1)
			seed := makeEnsureInput(seedID, "tpl:pci")
			seed.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-restore", false, false)}
			_, err := h.coord.EnsureSandbox(ctx, seed)
			require.NoError(t, err)
			require.NoError(t, h.coord.DeleteSandbox(ctx, seedID))

			spec := sampleVolumeSpec("ws-restore", tc.readOnly, false)
			sourceID := makeIdentity("sb-restore", 1, 1)
			source := makeEnsureInput(sourceID, "tpl:pci")
			source.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
			_, err = h.coord.EnsureSandbox(ctx, source)
			require.NoError(t, err)
			_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
				SandboxID: sourceID.SandboxUID, Identity: &sourceID, SnapshotID: "ckpt-restore",
				Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindCheckpoint, KeepPaused: true,
			})
			require.NoError(t, err)
			handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
			require.NotEmpty(t, handles)
			require.NoError(t, h.coord.StopAndMarkReaping(ctx, sourceID))
			require.NoError(t, h.coord.ReapSandbox(ctx, sourceID))
			volDriver.releaseCalls = nil
			volVMM.quiesceInvocations = 0

			// The restore fails before the guest resumes and its VMM cannot be stopped.
			h.artifacts.bootKind = directvm.BootKindCheckpoint
			h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
			h.artifacts.pausedVolumes = handles
			h.vmm.restoreErr = fmt.Errorf("%w: snapshot load failed", directvm.ErrRestoreBeforeVMResume)
			h.vmm.stopErr = errors.New("transient stop failure")
			id := makeIdentity("sb-restore", 2, 1)
			in := makeEnsureInput(id, "ckpt:ckpt-restore")
			in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
			_, err = h.coord.EnsureSandbox(ctx, in)
			require.Error(t, err)
			rec, ok := h.store.get(id.SandboxUID)
			require.True(t, ok)
			require.Equal(t, directvm.InstancePhaseStarting, rec.Phase)
			rec.RollbackCheckpointVolumes = tc.rollbackRecord
			require.NoError(t, h.store.Commit(ctx, rec))

			h.vmm.restoreErr = nil
			h.vmm.stopErr = nil
			require.NoError(t, h.coord.ReconcileSandbox(ctx, id))
			require.NoError(t, tc.cleanupTerminal(h.coord, id))
			assert.Empty(t, volDriver.releaseCalls, "checkpoint leases must return to Paused, not be released")
			assert.Zero(t, volVMM.quiesceInvocations, "volumes going back to Paused must not be unmounted in the guest")

			// The checkpoint can still be resumed by the next attempt.
			require.NoError(t, h.coord.DeleteSandbox(ctx, id))
			next := makeEnsureInput(makeIdentity("sb-restore", 2, 2), "ckpt:ckpt-restore")
			next.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
			sb, err := h.coord.EnsureSandbox(ctx, next)
			require.NoError(t, err)
			assert.True(t, sb.Observation.VerifiedRunning())
		})
	}
}

func TestCoordinatorVolumePostResumeRWOCheckpointFailureFencesStaleReplay(t *testing.T) {
	t.Run("rwo_post_resume_restore_failure_releases_with_needs_recovery_and_blocks_stale_replay", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		driver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver
		var volVMM *volumeAwareVMM

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
			volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		id1 := makeIdentity("sb-rwo-post-thaw", 1, 1)
		spec := sampleVolumeSpec("ws-rwo-persist", false, false)
		in1 := makeEnsureInput(id1, "tpl:pci")
		in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
		_, err := h.coord.EnsureSandbox(context.Background(), in1)
		require.NoError(t, err)

		_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
			SandboxID:  id1.SandboxUID,
			Identity:   &id1,
			SnapshotID: "ckpt-rwo",
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
		})
		require.NoError(t, err)
		h.artifacts.mu.Lock()
		handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
		h.artifacts.mu.Unlock()
		require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id1))
		require.NoError(t, h.coord.ReapSandbox(context.Background(), id1))

		// Post-resume failure (NOT wrapped with ErrRestoreBeforeVMResume, e.g. thaw timeout).
		h.artifacts.bootKind = directvm.BootKindCheckpoint
		h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
		h.artifacts.pausedVolumes = handles
		volVMM.restoreErr = errors.New("thaw timeout after guest resumed")

		id2 := makeIdentity("sb-rwo-post-thaw", 2, 1)
		in2 := makeEnsureInput(id2, "ckpt:ckpt-rwo")
		in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
		_, err = h.coord.EnsureSandbox(context.Background(), in2)
		require.Error(t, err)

		// Must release with NeedsRecovery=true instead of SyncPause back to Paused.
		volDriver.mu.Lock()
		require.Len(t, volDriver.releaseCalls, 1)
		assert.True(t, volDriver.releaseCalls[0].opts.NeedsRecovery)
		assert.False(t, volDriver.releaseCalls[0].opts.DeleteOnTermination)
		volDriver.mu.Unlock()

		// Retrying the stale T0 checkpoint must fail closed rather than overlaying
		// stale RAM onto a potentially mutated T1 disk.ext4.
		volVMM.restoreErr = nil
		id3 := makeIdentity("sb-rwo-post-thaw", 2, 2)
		in3 := makeEnsureInput(id3, "ckpt:ckpt-rwo")
		in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
		_, err = h.coord.EnsureSandbox(context.Background(), in3)
		require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)
	})

	t.Run("rox_only_post_resume_failure_still_preserves_paused_lease", func(t *testing.T) {
		store := drivertest.NewFakeBlockStore()
		driver := drivertest.NewFakeBlockDriver(store)
		var volDriver *recordingVolumeDriver
		var volVMM *volumeAwareVMM

		h := newTestHarness(t, func(cfg *directvm.Config) {
			volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
			volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
			cfg.VMM = volVMM
			cfg.VMMState = volVMM
			cfg.VolumeDriver = volDriver
		})

		// Seed RO claim first.
		_, err := driver.Prepare(context.Background(), makeIdentity("sb-seed-ro", 1, 1), volumecontract.VolumeRequest{
			ClaimName: "ws-ro-only", SizeBytes: 1 << 30, ReadOnly: false, CreateIfNotExists: true, CacheType: volumecontract.CacheTypeUnsafe,
		})
		require.NoError(t, err)
		require.NoError(t, driver.Release(context.Background(), makeIdentity("sb-seed-ro", 1, 1), "ws-ro-only", volumecontract.ReleaseOptions{}))

		id1 := makeIdentity("sb-rox-post", 1, 1)
		spec := sampleVolumeSpec("ws-ro-only", true, false)
		in1 := makeEnsureInput(id1, "tpl:pci")
		in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
		_, err = h.coord.EnsureSandbox(context.Background(), in1)
		require.NoError(t, err)

		_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
			SandboxID: id1.SandboxUID, Identity: &id1, SnapshotID: "ckpt-rox", Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindCheckpoint, KeepPaused: true,
		})
		require.NoError(t, err)
		h.artifacts.mu.Lock()
		handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
		h.artifacts.mu.Unlock()
		require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id1))
		require.NoError(t, h.coord.ReapSandbox(context.Background(), id1))

		h.artifacts.bootKind = directvm.BootKindCheckpoint
		h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
		h.artifacts.pausedVolumes = handles
		volVMM.restoreErr = errors.New("post-resume error")

		id2 := makeIdentity("sb-rox-post", 2, 1)
		in2 := makeEnsureInput(id2, "ckpt:ckpt-rox")
		in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
		_, err = h.coord.EnsureSandbox(context.Background(), in2)
		require.Error(t, err)
		volDriver.mu.Lock()
		assert.Empty(t, volDriver.releaseCalls)
		volDriver.mu.Unlock()

		// ROX-only retry succeeds because disk.ext4 is read-only.
		volVMM.restoreErr = nil
		id3 := makeIdentity("sb-rox-post", 2, 2)
		in3 := makeEnsureInput(id3, "ckpt:ckpt-rox")
		in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
		sb3, err := h.coord.EnsureSandbox(context.Background(), in3)
		require.NoError(t, err)
		require.True(t, sb3.Observation.VerifiedRunning())
	})
}

func TestCoordinatorVolumeRootfsOnlySnapshotSucceedsAndFullSnapshotFailsClosed(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id := makeIdentity("sb-vol-snap", 1, 1)
	in := makeEnsureInput(id, "tpl:pci")
	in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{sampleVolumeSpec("ws-snap", false, false)}
	_, err := h.coord.EnsureSandbox(context.Background(), in)
	require.NoError(t, err)

	// RootfsOnly snapshot succeeds without calling SyncPause or Release.
	res, err := h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-rootfs-1",
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-from-vol",
	})
	require.NoError(t, err)
	assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, res.Mode)
	volDriver.mu.Lock()
	assert.Empty(t, volDriver.syncPauseCalls)
	assert.Empty(t, volDriver.releaseCalls)
	volDriver.mu.Unlock()

	// Full template snapshot remains fail-closed.
	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-full-1",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-full-from-vol",
	})
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)

	// Volume-attached checkpoint without KeepPaused=true must also fail closed
	// so SyncPause never unlocks a still-running writer.
	unpausedCkpt := &runtimecontract.SnapshotInput{
		SandboxID:  id.SandboxUID,
		Identity:   &id,
		SnapshotID: "ckpt-unpaused",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: false,
	}
	require.ErrorIs(t, h.coord.CheckSnapshot(context.Background(), unpausedCkpt), runtimecontract.ErrSnapshotUnsupported)
	_, err = h.coord.CreateSnapshot(context.Background(), unpausedCkpt)
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)
	volDriver.mu.Lock()
	assert.Empty(t, volDriver.syncPauseCalls)
	volDriver.mu.Unlock()
}

func TestCoordinatorRecordTerminalFailureIdempotentlyPreservesPausedVolumes(t *testing.T) {
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id1 := makeIdentity("sb-term-idem-paused", 1, 1)
	spec := sampleVolumeSpec("ws-term-idem-ephemeral", false, true)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "ckpt-term-idem",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)
	h.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
	h.artifacts.mu.Unlock()

	// Mark the paused source as needing recovery while its VMM exits:
	// ReconcileSandbox commits TerminalFailed (preserving PausedVolumes,
	// clearing PausedForCheckpoint).
	rec, ok := h.store.get(id1.SandboxUID)
	require.True(t, ok)
	rec.RecoveryRequired = true
	require.NoError(t, h.store.Commit(context.Background(), rec))
	h.vmm.mu.Lock()
	h.vmm.vms[attemptKey(id1)].state = directvm.VMProcessExited
	h.vmm.mu.Unlock()

	require.NoError(t, h.coord.ReconcileSandbox(context.Background(), id1))
	recAfterReconcile, ok := h.store.get(id1.SandboxUID)
	require.True(t, ok)
	assert.Equal(t, directvm.InstancePhaseTerminalFailed, recAfterReconcile.Phase)
	assert.Empty(t, recAfterReconcile.PausedForCheckpoint)
	assert.NotEmpty(t, recAfterReconcile.PausedVolumes)

	// Follow-up Fastlet probe calls RecordTerminalFailure again on the already-
	// terminal record, followed by CleanupTerminalFailure. PausedVolumes must
	// remain preserved so VolumeDriver.Release is never called.
	require.NoError(t, h.coord.RecordTerminalFailure(context.Background(), id1, "observed exited"))
	recAfterRecord, ok := h.store.get(id1.SandboxUID)
	require.True(t, ok)
	assert.NotEmpty(t, recAfterRecord.PausedVolumes, "idempotent RecordTerminalFailure must preserve PausedVolumes")

	require.NoError(t, h.coord.CleanupTerminalFailure(context.Background(), id1))
	volDriver.mu.Lock()
	assert.Empty(t, volDriver.releaseCalls, "CleanupTerminalFailure must preserve checkpoint leases after repeated RecordTerminalFailure")
	volDriver.mu.Unlock()

	require.NoError(t, h.coord.DeleteSandbox(context.Background(), id1))

	// Checkpoint remains resumable with its preserved DeleteOnTermination volume.
	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	h.artifacts.pausedVolumes = handles
	id2 := makeIdentity(id1.SandboxUID, 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-term-idem")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	sb2, err := h.coord.EnsureSandbox(context.Background(), in2)
	require.NoError(t, err)
	require.True(t, sb2.Observation.VerifiedRunning())
}

func TestCoordinatorRollbackAndReconcileCheckpointPausePersistFenceBeforePrepareResume(t *testing.T) {
	for _, tc := range []struct {
		name               string
		viaReconcileMethod bool
	}{
		{name: "rollback_paused_capture", viaReconcileMethod: false},
		{name: "reconcile_checkpoint_pause", viaReconcileMethod: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := drivertest.NewFakeBlockStore()
			driverA := drivertest.NewFakeBlockDriver(store)
			var volDriverA *recordingVolumeDriver
			var volVMM *volumeAwareVMM

			hA := newTestHarness(t, func(cfg *directvm.Config) {
				volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
				volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriverA
			})

			id := makeIdentity("sb-fence-order-"+tc.name, 1, 1)
			spec0 := sampleVolumeSpec("ws-ord-0-"+tc.name, false, false)
			spec1 := sampleVolumeSpec("ws-ord-1-"+tc.name, false, false)
			in := makeEnsureInput(id, "tpl:pci")
			in.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec0, spec1}
			_, err := hA.coord.EnsureSandbox(context.Background(), in)
			require.NoError(t, err)

			// fakeArtifactStore.HasCheckpointRecoveryHandle returns true by
			// default, so restart recovery would adopt an intentional
			// checkpoint pause if PausedForCheckpoint had not been cleared
			// before PrepareResume ran.
			var seenFenceBeforeResume bool
			var seenPausedClearedBeforeResume bool
			volDriverA.mu.Lock()
			volDriverA.onPrepareResume = func(claimName string) {
				if claimName == spec0.ClaimName {
					rec, ok := hA.store.get(id.SandboxUID)
					if ok {
						seenFenceBeforeResume = rec.CaptureFenced
						seenPausedClearedBeforeResume = rec.PausedForCheckpoint == ""
					}
				}
			}
			// Simulate a crash after ws-ord-0 was rewritten to Running by
			// PrepareResume, before ws-ord-1 or RecoverCapture can finish.
			volDriverA.prepareResumeErr[spec1.ClaimName] = errors.New("simulated crash mid-reattach")
			volDriverA.mu.Unlock()

			if tc.viaReconcileMethod {
				_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
					SandboxID:  id.SandboxUID,
					Identity:   &id,
					SnapshotID: "ckpt-ord-" + tc.name,
					Mode:       fastletapi.SnapshotModeFull,
					Kind:       fastletapi.SnapshotKindCheckpoint,
					KeepPaused: true,
				})
				require.NoError(t, err)
				err = hA.coord.ReconcileCheckpointPause(context.Background(), id, "ckpt-ord-"+tc.name)
				require.Error(t, err)
			} else {
				// Simulate control-plane cancellation of a locally consumable
				// checkpoint so publishStagedArtifact invokes rollbackPausedCapture.
				cancelCtx, cancel := context.WithCancelCause(context.Background())
				hA.artifacts.publishCheckpointErr = errors.New("publish canceled")
				_, err = hA.coord.CreateSnapshot(cancelCtx, &runtimecontract.SnapshotInput{
					SandboxID:  id.SandboxUID,
					Identity:   &id,
					SnapshotID: "ckpt-ord-" + tc.name,
					Mode:       fastletapi.SnapshotModeFull,
					Kind:       fastletapi.SnapshotKindCheckpoint,
					KeepPaused: true,
					OnPublishing: func(runtimecontract.SnapshotPublishingInfo) {
						cancel(runtimecontract.ErrPublishingCanceled)
					},
				})
				require.Error(t, err)
			}

			assert.True(t, seenFenceBeforeResume, "CaptureFenced=true must be persisted BEFORE PrepareResume rewrites any lease")
			assert.True(t, seenPausedClearedBeforeResume, "PausedForCheckpoint must be cleared BEFORE PrepareResume rewrites any lease")

			// Verify durable record after the interrupted rollback is fenced and
			// will NOT be adopted as an intentional pause on restart.
			recMid, ok := hA.store.get(id.SandboxUID)
			require.True(t, ok)
			assert.True(t, recMid.CaptureFenced)
			assert.Empty(t, recMid.PausedForCheckpoint)

			// Restart Coordinator with a fresh driver on the shared store:
			// Recover must finish the rollback (reattaching both leases and
			// resuming the paused VM) instead of adopting an intentional pause.
			driverB := drivertest.NewFakeBlockDriver(store)
			volDriverB := newRecordingVolumeDriver(driverB, &eventLog{})
			hB := newTestHarness(t, func(cfg *directvm.Config) {
				cfg.Store = hA.store
				cfg.Artifacts = hA.artifacts
				cfg.Storage = hA.storage
				cfg.Network = hA.network
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriverB
			})

			recovered, err := hB.coord.Recover(context.Background())
			require.NoError(t, err)
			require.Len(t, recovered, 1)
			recFinal, ok := hA.store.get(id.SandboxUID)
			require.True(t, ok)
			assert.False(t, recFinal.CaptureFenced)
			assert.Empty(t, recFinal.PausedForCheckpoint)
			assert.Empty(t, recFinal.PausedVolumes)
			require.NoError(t, hB.coord.ReconcileSandbox(context.Background(), id))
			inspected, err := hB.coord.InspectSandbox(context.Background(), id)
			require.NoError(t, err)
			assert.True(t, inspected.Observation.VerifiedRunning(), "restart recovery + reconcile must finish rollback and leave VM verified running")
		})
	}
}

func TestCoordinatorCheckpointResumeIdentityMismatchCleansUpAndRecovers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mutate    func(handles []volumecontract.PausedVolumeHandle)
		wantErrIs error
	}{
		{
			name: "epoch_mismatch",
			mutate: func(handles []volumecontract.PausedVolumeHandle) {
				handles[1].VolumeEpoch++
			},
			wantErrIs: volumecontract.ErrVolumeEpochMismatch,
		},
		{
			name: "fsuuid_mismatch",
			mutate: func(handles []volumecontract.PausedVolumeHandle) {
				handles[1].FSUUID = "00000000-0000-0000-0000-000000000000"
			},
			wantErrIs: volumecontract.ErrVolumeFSUUIDMismatch,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := drivertest.NewFakeBlockStore()
			driverA := drivertest.NewFakeBlockDriver(store)
			var volDriverA *recordingVolumeDriver
			var volVMM *volumeAwareVMM

			hA := newTestHarness(t, func(cfg *directvm.Config) {
				volDriverA = newRecordingVolumeDriver(driverA, cfg.VMM.(*fakeVMM).events)
				volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriverA
			})

			id1 := makeIdentity("sb-ckpt-mismatch-"+tc.name, 1, 1)
			spec0 := sampleVolumeSpec("ws-ok-"+tc.name, false, false)
			spec1 := sampleVolumeSpec("ws-stale-"+tc.name, false, false)
			in1 := makeEnsureInput(id1, "tpl:pci")
			in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec0, spec1}
			_, err := hA.coord.EnsureSandbox(context.Background(), in1)
			require.NoError(t, err)

			_, err = hA.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
				SandboxID:  id1.SandboxUID,
				Identity:   &id1,
				SnapshotID: "ckpt-" + tc.name,
				Mode:       fastletapi.SnapshotModeFull,
				Kind:       fastletapi.SnapshotKindCheckpoint,
				KeepPaused: true,
			})
			require.NoError(t, err)
			hA.artifacts.mu.Lock()
			validHandles := append([]volumecontract.PausedVolumeHandle(nil), hA.artifacts.checkpoints[0].artifact.PausedVolumes...)
			hA.artifacts.mu.Unlock()
			require.Len(t, validHandles, 2)

			require.NoError(t, hA.coord.StopAndMarkReaping(context.Background(), id1))
			require.NoError(t, hA.coord.ReapSandbox(context.Background(), id1))

			// Tamper with the second volume's epoch or FSUUID so PrepareResume
			// succeeds on ws-ok and rejects ws-stale before touching its lease.
			staleHandles := append([]volumecontract.PausedVolumeHandle(nil), validHandles...)
			tc.mutate(staleHandles)
			hA.artifacts.bootKind = directvm.BootKindCheckpoint
			hA.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
			hA.artifacts.pausedVolumes = staleHandles

			id2 := makeIdentity(id1.SandboxUID, 2, 1)
			in2 := makeEnsureInput(id2, "ckpt:ckpt-"+tc.name)
			in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec0, spec1}
			_, err = hA.coord.EnsureSandbox(context.Background(), in2)
			require.ErrorIs(t, err, tc.wantErrIs)

			// Rollback must re-pause ws-ok, skip the pre-acquisition mismatch on
			// ws-stale, forget the Preparing record, and never call Release.
			_, stillPresent := hA.store.get(id2.SandboxUID)
			assert.False(t, stillPresent, "failed Preparing attempt must be cleaned up on mismatch")
			volDriverA.mu.Lock()
			assert.Empty(t, volDriverA.releaseCalls, "mismatch cleanup must not release checkpoint leases")
			volDriverA.mu.Unlock()

			// Simulate a crash leaving a Preparing record with ws-ok resumed and
			// ws-stale mismatched: both DeleteSandbox and startup Coordinator.Recover
			// must re-pause ws-ok and clean up the record cleanly.
			id3 := makeIdentity(id1.SandboxUID, 3, 1)
			_, err = driverA.PrepareResume(context.Background(), id3, validHandles[0])
			require.NoError(t, err)
			prepRec := directvm.InstanceRecord{
				Phase:  directvm.InstancePhasePreparing,
				Config: in2.Sandbox,
				Prepared: &directvm.PreparedBoot{
					Boot:          directvm.BootParameters{Kind: directvm.BootKindCheckpoint},
					PausedVolumes: staleHandles,
				},
			}
			prepRec.Config.Identity = id3
			require.NoError(t, hA.store.Commit(context.Background(), prepRec))

			require.NoError(t, hA.coord.DeleteSandbox(context.Background(), id3))
			_, stillPresent = hA.store.get(id3.SandboxUID)
			assert.False(t, stillPresent, "DeleteSandbox must clean up Preparing record with mismatched volume")

			// Re-seed Preparing crash record and verify startup Coordinator.Recover
			// succeeds and does not block Fastlet admission.
			id4 := makeIdentity(id1.SandboxUID, 4, 1)
			_, err = driverA.PrepareResume(context.Background(), id4, validHandles[0])
			require.NoError(t, err)
			prepRec.Config.Identity = id4
			require.NoError(t, hA.store.Commit(context.Background(), prepRec))

			driverB := drivertest.NewFakeBlockDriver(store)
			volDriverB := newRecordingVolumeDriver(driverB, &eventLog{})
			hB := newTestHarness(t, func(cfg *directvm.Config) {
				cfg.Store = hA.store
				cfg.Artifacts = hA.artifacts
				cfg.VMM = volVMM
				cfg.VMMState = volVMM
				cfg.VolumeDriver = volDriverB
			})
			_, err = hB.coord.Recover(context.Background())
			require.NoError(t, err)
			_, stillPresent = hA.store.get(id4.SandboxUID)
			assert.False(t, stillPresent, "startup Recover must clean up Preparing record with mismatched volume")
			volDriverB.mu.Lock()
			assert.Empty(t, volDriverB.releaseCalls, "startup Recover must not release checkpoint leases")
			volDriverB.mu.Unlock()

			// Valid handles remain paused and resumable after all failed cleanups.
			hA.artifacts.pausedVolumes = validHandles
			id5 := makeIdentity(id1.SandboxUID, 5, 1)
			in5 := makeEnsureInput(id5, "ckpt:ckpt-"+tc.name)
			in5.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec0, spec1}
			sb5, err := hB.coord.EnsureSandbox(context.Background(), in5)
			require.NoError(t, err)
			require.True(t, sb5.Observation.VerifiedRunning())
		})
	}
}

func TestCheckpointVaultImportFailureBeforeVMMRestoreRePausesRWOVolume(t *testing.T) {
	t.Parallel()

	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)
	var volDriver *recordingVolumeDriver
	var volVMM *volumeAwareVMM

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver = newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM = &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	id1 := makeIdentity("sb-rwo-vault-fail", 1, 1)
	spec := sampleVolumeSpec("ws-rwo-vault", false, true)
	in1 := makeEnsureInput(id1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err := h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)

	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: id1.SandboxUID, Identity: &id1, SnapshotID: "ckpt-rwo-vault", Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindCheckpoint, KeepPaused: true,
	})
	require.NoError(t, err)
	h.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
	h.artifacts.mu.Unlock()
	require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), id1))
	require.NoError(t, h.coord.ReapSandbox(context.Background(), id1))

	// Attempt 2: checkpoint carries vault.json whose import fails (e.g., unknown kid).
	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.stateFiles = &directvm.VMStateFiles{
		StatePath:  "/tmp/vmstate",
		MemoryPath: "/tmp/memory",
		PlatformState: map[runtimecontract.StateKind]string{
			runtimecontract.StateKindVault: "/tmp/vault.json",
		},
	}
	h.artifacts.pausedVolumes = handles
	h.stateMover.importErrKind = runtimecontract.StateKindVault
	h.stateMover.importErr = errors.New("unknown vault key id")
	h.events.reset()

	id2 := makeIdentity(id1.SandboxUID, 2, 1)
	in2 := makeEnsureInput(id2, "ckpt:ckpt-rwo-vault")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	in2.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
		ManifestRef:    "s3://checkpoints/default/sb-rwo-vault-fail/manifest.json",
		ArtifactDigest: "sha256:ckpt-rwo-vault",
	}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.ErrorContains(t, err, "unknown vault key id")
	require.ErrorIs(t, err, runtimecontract.ErrCheckpointPreserved, "pre-launch vault import abort must signal CheckpointPreserved for cold-resume workers")
	require.NotContains(t, h.events.snapshot(), "store.Commit:Starting", "VAULT_IMPORT must run while Phase is still Preparing so crashes re-pause RWO volumes cleanly")
	require.NotContains(t, h.events.snapshot(), "vmm.Restore", "VAULT_IMPORT must abort before thawing RWO checkpoint vCPUs")
	_, exists := h.store.get(id2.SandboxUID)
	require.False(t, exists)
	volDriver.mu.Lock()
	assert.Empty(t, volDriver.releaseCalls, "pre-launch rollback must re-pause RWO checkpoint volume rather than releasing with NeedsRecovery")
	volDriver.mu.Unlock()

	// Attempt 3: after key remediation, the preserved RWO checkpoint resumes cleanly.
	h.stateMover.importErr = nil
	id3 := makeIdentity(id1.SandboxUID, 3, 1)
	in3 := makeEnsureInput(id3, "ckpt:ckpt-rwo-vault")
	in3.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	in3.Sandbox.Desired.Restore = in2.Sandbox.Desired.Restore
	sb3, err := h.coord.EnsureSandbox(context.Background(), in3)
	require.NoError(t, err)
	require.True(t, sb3.Observation.VerifiedRunning())
}

func indexOfEvent(events []string, target string) int {
	for i, e := range events {
		if e == target {
			return i
		}
	}
	return -1
}

func TestVolumeLifecycleOTelSpans(t *testing.T) {
	rec := observabilitytest.Install(t)
	store := drivertest.NewFakeBlockStore()
	driver := drivertest.NewFakeBlockDriver(store)

	h := newTestHarness(t, func(cfg *directvm.Config) {
		volDriver := newRecordingVolumeDriver(driver, cfg.VMM.(*fakeVMM).events)
		volVMM := &volumeAwareVMM{fakeVMM: cfg.VMM.(*fakeVMM)}
		cfg.VMM = volVMM
		cfg.VMMState = volVMM
		cfg.VolumeDriver = volDriver
	})

	// Non-volume sandbox must emit zero volume lifecycle spans.
	noVolID := makeIdentity("sb-no-vol-spans", 1, 1)
	_, err := h.coord.EnsureSandbox(context.Background(), makeEnsureInput(noVolID, "tpl:pci"))
	require.NoError(t, err)
	require.NoError(t, h.coord.DeleteSandbox(context.Background(), noVolID))
	assert.Empty(t, rec.Named("fastlet.volume.prepare"))
	assert.Empty(t, rec.Named("fastlet.volume.mark_mounted"))
	assert.Empty(t, rec.Named("fastlet.volume.sync_pause"))
	assert.Empty(t, rec.Named("fastlet.volume.release"))

	// Volume-attached sandbox must emit flat prepare, mark_mounted, sync_pause, and release spans.
	volID1 := makeIdentity("sb-vol-spans", 1, 1)
	spec := sampleVolumeSpec("ws-vol-spans", false, true)
	in1 := makeEnsureInput(volID1, "tpl:pci")
	in1.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	_, err = h.coord.EnsureSandbox(context.Background(), in1)
	require.NoError(t, err)
	require.Len(t, rec.Named("fastlet.volume.prepare"), 1)
	require.Len(t, rec.Named("fastlet.volume.mark_mounted"), 1)
	cnt, ok := observabilitytest.IntAttribute(rec.Named("fastlet.volume.prepare")[0], "fast_sandbox.volume_count")
	assert.True(t, ok)
	assert.Equal(t, int64(1), cnt)

	_, err = h.coord.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID:  volID1.SandboxUID,
		Identity:   &volID1,
		SnapshotID: "ckpt-vol-spans",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)
	require.Len(t, rec.Named("fastlet.volume.sync_pause"), 1)
	h.artifacts.mu.Lock()
	handles := append([]volumecontract.PausedVolumeHandle(nil), h.artifacts.checkpoints[0].artifact.PausedVolumes...)
	h.artifacts.mu.Unlock()
	require.NoError(t, h.coord.StopAndMarkReaping(context.Background(), volID1))
	require.NoError(t, h.coord.ReapSandbox(context.Background(), volID1))
	assert.Empty(t, rec.Named("fastlet.volume.release"), "paused checkpoint reap must not emit volume.release")

	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/tmp/vmstate", MemoryPath: "/tmp/memory"}
	h.artifacts.pausedVolumes = handles
	volID2 := makeIdentity(volID1.SandboxUID, 2, 1)
	in2 := makeEnsureInput(volID2, "ckpt:ckpt-vol-spans")
	in2.Sandbox.Desired.Volumes = []fastletapi.SandboxVolumeSpec{spec}
	in2.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
		ManifestRef:    "s3://checkpoints/default/sb-vol-spans/manifest.json",
		ArtifactDigest: "sha256:ckpt-vol-spans",
	}
	_, err = h.coord.EnsureSandbox(context.Background(), in2)
	require.NoError(t, err)
	require.Len(t, rec.Named("fastlet.volume.prepare"), 2)
	require.Len(t, rec.Named("fastlet.volume.mark_mounted"), 2)

	require.NoError(t, h.coord.DeleteSandbox(context.Background(), volID2))
	require.Len(t, rec.Named("fastlet.volume.release"), 1)
}
