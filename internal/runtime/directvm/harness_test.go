package directvm_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
)

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	l.events = append(l.events, event)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.events))
	copy(out, l.events)
	return out
}

func (l *eventLog) reset() {
	l.mu.Lock()
	l.events = nil
	l.mu.Unlock()
}

func attemptKey(id fastletapi.SandboxIdentity) string {
	return fmt.Sprintf("%s/%d/%d/%s", id.SandboxUID, id.InstanceGeneration, id.AssignmentAttempt, id.RuntimeInstanceID)
}

type fakeRootfsCutter struct {
	name   string
	events *eventLog

	mu    sync.Mutex
	calls []directvm.DiskRef
	err   error
}

func (f *fakeRootfsCutter) CutRootFS(_ context.Context, disk directvm.DiskRef, stagingDir string) (directvm.ArtifactRef, error) {
	f.events.add("cutter:" + f.name)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, disk)
	if f.err != nil {
		return directvm.ArtifactRef{}, f.err
	}
	return directvm.ArtifactRef{
		Ref:       filepath.Join(stagingDir, "rootfs.img"),
		Digest:    "sha256:cut-" + f.name,
		Provider:  f.name,
		Mode:      fastletapi.SnapshotModeRootfsOnly,
		SizeBytes: 1024,
	}, nil
}

func (f *fakeRootfsCutter) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

type publishedTemplateCall struct {
	templateName string
	artifact     directvm.BootArtifact
}

type publishedCheckpointCall struct {
	owner    artifacts.CheckpointOwner
	artifact directvm.BootArtifact
}

type fakeArtifactStore struct {
	events *eventLog

	mu                   sync.Mutex
	bootKind             directvm.BootKind
	jointAttachment      bool
	jointCutter          directvm.RootfsCutter
	guestNetwork         *directvm.GuestNetworkSpec
	stateFiles           *directvm.VMStateFiles
	platformState        map[runtimecontract.StateKind]string
	pausedVolumes        []volumecontract.PausedVolumeHandle
	resourceLimits       *fastletapi.SandboxResourceVector
	resolveErr           error
	prepareErr           error
	recoverErr           error
	releaseErr           error
	publishTemplateErr   error
	publishCheckpointErr error
	publishCheckpointFn  func(context.Context, artifacts.CheckpointOwner, directvm.BootArtifact) (directvm.ArtifactRef, error)
	recordPublishingErr  error
	recordPublishingFn   func(context.Context, directvm.BootArtifact) (directvm.BootArtifact, error)
	checkSnapshotFn      func(context.Context, directvm.InstanceRecord, *runtimecontract.SnapshotInput) error
	hasRecoveryHandleFn  func(context.Context, fastletapi.SandboxIdentity, string) (bool, error)

	// Durable attachment state simulates provider-owned devices (e.g. OverlayBD)
	// that survive a lost PrepareBoot return value.
	jointDevices      map[string]string
	protectedAttempts map[string]bool
	recoveredNilPrep  []string
	releasedAttempts  []string
	recordedPublishes []directvm.BootArtifact
	templates         []publishedTemplateCall
	checkpoints       []publishedCheckpointCall
}

func newFakeArtifactStore(events *eventLog) *fakeArtifactStore {
	return &fakeArtifactStore{
		events:            events,
		bootKind:          directvm.BootKindCold,
		jointDevices:      make(map[string]string),
		protectedAttempts: make(map[string]bool),
	}
}

func (f *fakeArtifactStore) ResolveBoot(_ context.Context, cfg fastletapi.RuntimeSandboxConfig) (directvm.ArtifactRef, error) {
	f.events.add("artifacts.ResolveBoot")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resolveErr != nil {
		return directvm.ArtifactRef{}, f.resolveErr
	}
	ref := cfg.Desired.Image
	digest := "sha256:resolved-" + cfg.Desired.Image
	if cfg.Desired.Restore != nil {
		ref = cfg.Desired.Restore.ManifestRef
		digest = cfg.Desired.Restore.ArtifactDigest
	}
	provider := "native"
	if f.jointAttachment {
		provider = "overlaybd-joint"
	}
	return directvm.ArtifactRef{
		Ref:      ref,
		Digest:   digest,
		Provider: provider,
	}, nil
}

func (f *fakeArtifactStore) PrepareBoot(_ context.Context, attempt directvm.VMRef, source directvm.ArtifactRef, _ fastletapi.RuntimeSandboxConfig) (directvm.PreparedBoot, error) {
	f.events.add("artifacts.PrepareBoot")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.prepareErr != nil {
		return directvm.PreparedBoot{}, f.prepareErr
	}
	key := attemptKey(attempt.Identity)
	f.protectedAttempts[key] = true

	prepared := directvm.PreparedBoot{
		Source:       source,
		RootfsSource: source,
		Boot: directvm.BootParameters{
			Kind:           f.bootKind,
			VCPUCount:      2,
			MemoryMiB:      1024,
			RootfsSizeMiB:  4096,
			KernelVersion:  "6.1",
			GuestNetwork:   f.guestNetwork,
			ResourceLimits: f.resourceLimits,
		},
		StateFiles:    f.stateFiles,
		PlatformState: f.platformState,
		PausedVolumes: append([]volumecontract.PausedVolumeHandle(nil), f.pausedVolumes...),
	}
	if f.jointAttachment {
		dev := "/dev/overlaybd/" + attempt.Identity.SandboxUID
		f.jointDevices[key] = dev
		prepared.AttachedRootDisk = &directvm.DiskAttachment{
			Ref: directvm.DiskRef{
				Identity: attempt.Identity,
				Device:   dev,
				Provider: "overlaybd-joint",
			},
			Path: dev,
		}
		prepared.RootfsCutter = f.jointCutter
	}
	return prepared, nil
}

func (f *fakeArtifactStore) RecoverBoot(_ context.Context, attempt directvm.VMRef, _ directvm.ArtifactRef, prepared *directvm.PreparedBoot) error {
	f.events.add("artifacts.RecoverBoot")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.recoverErr != nil {
		return f.recoverErr
	}
	key := attemptKey(attempt.Identity)
	if prepared == nil {
		f.recoveredNilPrep = append(f.recoveredNilPrep, key)
	}
	if dev, ok := f.jointDevices[key]; ok {
		f.protectedAttempts[key] = true
		if prepared != nil && prepared.AttachedRootDisk == nil {
			prepared.AttachedRootDisk = &directvm.DiskAttachment{
				Ref:  directvm.DiskRef{Identity: attempt.Identity, Device: dev, Provider: "overlaybd-joint"},
				Path: dev,
			}
		}
		if prepared != nil && prepared.RootfsCutter == nil {
			prepared.RootfsCutter = f.jointCutter
		}
		return nil
	}
	f.protectedAttempts[key] = true
	return nil
}

func (f *fakeArtifactStore) ReleaseBoot(_ context.Context, attempt directvm.VMRef) error {
	f.events.add("artifacts.ReleaseBoot")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.releaseErr != nil {
		return f.releaseErr
	}
	key := attemptKey(attempt.Identity)
	delete(f.protectedAttempts, key)
	delete(f.jointDevices, key)
	f.releasedAttempts = append(f.releasedAttempts, key)
	return nil
}

func (f *fakeArtifactStore) PublishTemplate(_ context.Context, templateName string, artifact directvm.BootArtifact) (directvm.ArtifactRef, error) {
	f.events.add("artifacts.PublishTemplate")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publishTemplateErr != nil {
		return directvm.ArtifactRef{}, f.publishTemplateErr
	}
	f.templates = append(f.templates, publishedTemplateCall{templateName: templateName, artifact: artifact})
	return directvm.ArtifactRef{
		Ref:            "s3://templates/" + templateName + "/manifest.json",
		Digest:         "sha256:tpl-" + artifact.SnapshotID,
		Mode:           artifact.Mode,
		SizeBytes:      artifact.SizeBytes,
		ResourceLimits: artifact.ResourceLimits,
	}, nil
}

func (f *fakeArtifactStore) PublishCheckpoint(ctx context.Context, owner artifacts.CheckpointOwner, artifact directvm.BootArtifact) (directvm.ArtifactRef, error) {
	f.events.add("artifacts.PublishCheckpoint")
	f.mu.Lock()
	fn := f.publishCheckpointFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, owner, artifact)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publishCheckpointErr != nil {
		return directvm.ArtifactRef{}, f.publishCheckpointErr
	}
	f.checkpoints = append(f.checkpoints, publishedCheckpointCall{owner: owner, artifact: artifact})
	return directvm.ArtifactRef{
		Ref:            "s3://checkpoints/" + owner.Namespace + "/" + owner.SandboxUID + "/" + artifact.SnapshotID + "/manifest.json",
		Digest:         "sha256:ckpt-" + artifact.SnapshotID,
		Mode:           artifact.Mode,
		SizeBytes:      artifact.SizeBytes,
		ResourceLimits: artifact.ResourceLimits,
	}, nil
}

func (f *fakeArtifactStore) CheckSnapshot(ctx context.Context, record directvm.InstanceRecord, input *runtimecontract.SnapshotInput) error {
	f.mu.Lock()
	fn := f.checkSnapshotFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, record, input)
	}
	return nil
}

func (f *fakeArtifactStore) RootfsCutterForBoot(_ context.Context, attempt directvm.VMRef, _ directvm.ArtifactRef, _ directvm.DiskAttachment) (directvm.RootfsCutter, error) {
	f.events.add("artifacts.RootfsCutterForBoot")
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.jointDevices[attemptKey(attempt.Identity)]; !ok {
		return nil, runtimecontract.ErrSnapshotUnsupported
	}
	return f.jointCutter, nil
}

func (f *fakeArtifactStore) RecordPublishing(ctx context.Context, artifact directvm.BootArtifact) (directvm.BootArtifact, error) {
	f.events.add("artifacts.RecordPublishing")
	f.mu.Lock()
	fn := f.recordPublishingFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, artifact)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.recordPublishingErr != nil {
		return directvm.BootArtifact{}, f.recordPublishingErr
	}
	f.recordedPublishes = append(f.recordedPublishes, artifact)
	return artifact, nil
}

func (f *fakeArtifactStore) HasCheckpointRecoveryHandle(ctx context.Context, identity fastletapi.SandboxIdentity, checkpointID string) (bool, error) {
	f.mu.Lock()
	fn := f.hasRecoveryHandleFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, identity, checkpointID)
	}
	return true, nil
}

type fakeInstanceStorage struct {
	events *eventLog
	cutter *fakeRootfsCutter

	mu         sync.Mutex
	disks      map[string]directvm.DiskAttachment
	recovered  []string
	released   []string
	prepareErr error
	recoverErr error
	releaseErr error
}

func newFakeInstanceStorage(events *eventLog) *fakeInstanceStorage {
	return &fakeInstanceStorage{
		events: events,
		cutter: &fakeRootfsCutter{name: "separate-storage", events: events},
		disks:  make(map[string]directvm.DiskAttachment),
	}
}

func (s *fakeInstanceStorage) Prepare(_ context.Context, disk directvm.DiskRef, _ directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	s.events.add("storage.Prepare")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prepareErr != nil {
		return directvm.DiskAttachment{}, s.prepareErr
	}
	key := attemptKey(disk.Identity)
	att := directvm.DiskAttachment{
		Ref:  disk,
		Path: "/var/lib/directvm/disks/" + disk.Identity.SandboxUID + ".ext4",
	}
	s.disks[key] = att
	return att, nil
}

func (s *fakeInstanceStorage) Recover(_ context.Context, disk directvm.DiskRef) (directvm.DiskAttachment, error) {
	s.events.add("storage.Recover")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recoverErr != nil {
		return directvm.DiskAttachment{}, s.recoverErr
	}
	key := attemptKey(disk.Identity)
	s.recovered = append(s.recovered, key)
	if att, ok := s.disks[key]; ok {
		return att, nil
	}
	att := directvm.DiskAttachment{Ref: disk, Path: disk.Path}
	s.disks[key] = att
	return att, nil
}

func (s *fakeInstanceStorage) Release(_ context.Context, disk directvm.DiskRef) error {
	s.events.add("storage.Release")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.releaseErr != nil {
		return s.releaseErr
	}
	key := attemptKey(disk.Identity)
	delete(s.disks, key)
	s.released = append(s.released, key)
	return nil
}

func (s *fakeInstanceStorage) CutRootFS(ctx context.Context, disk directvm.DiskRef, stagingDir string) (directvm.ArtifactRef, error) {
	return s.cutter.CutRootFS(ctx, disk, stagingDir)
}

type fakeInstanceStore struct {
	events *eventLog

	mu            sync.Mutex
	records       map[string]directvm.InstanceRecord
	jsonRoundTrip bool
	listErr       error
	currentErr    error
	commitErr     error
	forgetErr     error
}

func newFakeInstanceStore(events *eventLog) *fakeInstanceStore {
	return &fakeInstanceStore{
		events:  events,
		records: make(map[string]directvm.InstanceRecord),
	}
}

func (s *fakeInstanceStore) cloneRecordLocked(rec directvm.InstanceRecord) (directvm.InstanceRecord, error) {
	if !s.jsonRoundTrip {
		return rec, nil
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return directvm.InstanceRecord{}, err
	}
	var decoded directvm.InstanceRecord
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return directvm.InstanceRecord{}, err
	}
	return decoded, nil
}

func (s *fakeInstanceStore) List(_ context.Context) ([]directvm.InstanceRecord, error) {
	s.events.add("store.List")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	out := make([]directvm.InstanceRecord, 0, len(s.records))
	for _, rec := range s.records {
		cloned, err := s.cloneRecordLocked(rec)
		if err != nil {
			return nil, err
		}
		out = append(out, cloned)
	}
	return out, nil
}

func (s *fakeInstanceStore) Current(_ context.Context, sandboxUID string) (*directvm.InstanceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.currentErr != nil {
		return nil, s.currentErr
	}
	rec, ok := s.records[sandboxUID]
	if !ok {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	copied, err := s.cloneRecordLocked(rec)
	if err != nil {
		return nil, err
	}
	return &copied, nil
}

func (s *fakeInstanceStore) FindExact(_ context.Context, identity fastletapi.SandboxIdentity) (*directvm.InstanceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.currentErr != nil {
		return nil, s.currentErr
	}
	rec, ok := s.records[identity.SandboxUID]
	if !ok || !runtimecontract.SameRuntimeIdentity(rec.Config.Identity, identity) {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	copied, err := s.cloneRecordLocked(rec)
	if err != nil {
		return nil, err
	}
	return &copied, nil
}

func (s *fakeInstanceStore) Commit(ctx context.Context, record directvm.InstanceRecord) error {
	s.events.add("store.Commit:" + string(record.Phase))
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.commitErr != nil {
		return s.commitErr
	}
	stored, err := s.cloneRecordLocked(record)
	if err != nil {
		return err
	}
	s.records[record.Config.Identity.SandboxUID] = stored
	return nil
}

func (s *fakeInstanceStore) Forget(_ context.Context, identity fastletapi.SandboxIdentity) error {
	s.events.add("store.Forget")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.forgetErr != nil {
		return s.forgetErr
	}
	if rec, ok := s.records[identity.SandboxUID]; ok {
		if !runtimecontract.SameRuntimeIdentity(rec.Config.Identity, identity) {
			return directvm.ErrIdentityMismatch
		}
		delete(s.records, identity.SandboxUID)
	}
	return nil
}

func (s *fakeInstanceStore) get(uid string) (directvm.InstanceRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[uid]
	return rec, ok
}

func (s *fakeInstanceStore) seed(rec directvm.InstanceRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[rec.Config.Identity.SandboxUID] = rec
}

type fakeVMRuntime struct {
	state           directvm.VMProcessState
	bootVerified    bool
	captureInFlight bool
	pid             int
	message         string
}

type fakeVMM struct {
	events *eventLog

	mu                sync.Mutex
	vms               map[string]*fakeVMRuntime
	nextPID           int
	startErr          error
	restoreErr        error
	inspectErr        error
	stopErr           error
	cleanupErr        error
	captureErr        error
	recoverCaptureErr error
	onCapture         func(ctx context.Context, spec directvm.CaptureSpec)
	cleanedUp         []string
	stopped           []string
}

func newFakeVMM(events *eventLog) *fakeVMM {
	return &fakeVMM{
		events:  events,
		vms:     make(map[string]*fakeVMRuntime),
		nextPID: 1000,
	}
}

func (v *fakeVMM) Start(_ context.Context, spec directvm.VMStartSpec) error {
	v.events.add("vmm.Start")
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.startErr != nil {
		return v.startErr
	}
	v.nextPID++
	v.vms[attemptKey(spec.VM.Identity)] = &fakeVMRuntime{
		state:        directvm.VMProcessRunning,
		bootVerified: true,
		pid:          v.nextPID,
	}
	return nil
}

func (v *fakeVMM) Restore(_ context.Context, spec directvm.VMStartSpec, _ directvm.VMStateFiles) error {
	v.events.add("vmm.Restore")
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.restoreErr != nil {
		return v.restoreErr
	}
	v.nextPID++
	v.vms[attemptKey(spec.VM.Identity)] = &fakeVMRuntime{
		state:        directvm.VMProcessRunning,
		bootVerified: true,
		pid:          v.nextPID,
	}
	return nil
}

func (v *fakeVMM) Inspect(_ context.Context, vm directvm.VMRef, _ directvm.BootParameters) (directvm.VMObservation, error) {
	v.events.add("vmm.Inspect")
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.inspectErr != nil {
		return directvm.VMObservation{State: directvm.VMProcessUnknown, Message: v.inspectErr.Error()}, v.inspectErr
	}
	rt, ok := v.vms[attemptKey(vm.Identity)]
	if !ok {
		return directvm.VMObservation{State: directvm.VMProcessExited, Message: "no such VMM"}, nil
	}
	return directvm.VMObservation{
		State:           rt.state,
		BootVerified:    rt.bootVerified,
		CaptureInFlight: rt.captureInFlight,
		PID:             rt.pid,
		Message:         rt.message,
	}, nil
}

func (v *fakeVMM) Stop(_ context.Context, vm directvm.VMRef) error {
	v.events.add("vmm.Stop")
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopErr != nil {
		return v.stopErr
	}
	key := attemptKey(vm.Identity)
	v.stopped = append(v.stopped, key)
	if rt, ok := v.vms[key]; ok {
		rt.state = directvm.VMProcessExited
		rt.bootVerified = false
		rt.captureInFlight = false
	}
	return nil
}

func (v *fakeVMM) Cleanup(_ context.Context, vm directvm.VMRef) error {
	v.events.add("vmm.Cleanup")
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.cleanupErr != nil {
		return v.cleanupErr
	}
	key := attemptKey(vm.Identity)
	delete(v.vms, key)
	v.cleanedUp = append(v.cleanedUp, key)
	return nil
}

func (v *fakeVMM) Capture(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
	v.events.add("vmm.Capture")
	v.mu.Lock()
	hook := v.onCapture
	capErr := v.captureErr
	v.mu.Unlock()

	if hook != nil {
		hook(ctx, spec)
	}
	if capErr != nil {
		return directvm.BootArtifact{}, capErr
	}
	if err := os.MkdirAll(spec.StagingDir, 0o750); err != nil {
		return directvm.BootArtifact{}, err
	}

	artifact := directvm.BootArtifact{
		SnapshotID:      spec.SnapshotID,
		Mode:            spec.Mode,
		StagingDir:      spec.StagingDir,
		SizeBytes:       4096,
		LocalConsumable: true,
		ManifestRef:     "local://" + spec.SnapshotID + "/manifest.json",
		ArtifactDigest:  "sha256:local-" + spec.SnapshotID,
	}
	if spec.Mode == fastletapi.SnapshotModeRootfsOnly {
		if spec.CutRootFS == nil {
			return directvm.BootArtifact{}, errors.New("RootfsOnly capture missing CutRootFS callback")
		}
		cutRef, err := spec.CutRootFS(ctx, spec.StagingDir)
		if err != nil {
			return directvm.BootArtifact{}, err
		}
		artifact.Rootfs = cutRef
		artifact.SizeBytes = cutRef.SizeBytes
	} else {
		artifact.StateFiles = &directvm.VMStateFiles{
			StatePath:  filepath.Join(spec.StagingDir, "vmstate"),
			MemoryPath: filepath.Join(spec.StagingDir, "memory"),
		}
		if spec.KeepPaused {
			v.mu.Lock()
			if rt, ok := v.vms[attemptKey(spec.VM.Identity)]; ok {
				rt.state = directvm.VMProcessPaused
			}
			v.mu.Unlock()
		}
	}
	return artifact, nil
}

func (v *fakeVMM) RecoverCapture(ctx context.Context, vm directvm.VMRef) error {
	v.events.add("vmm.RecoverCapture")
	if err := ctx.Err(); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.recoverCaptureErr != nil {
		return v.recoverCaptureErr
	}
	if rt, ok := v.vms[attemptKey(vm.Identity)]; ok {
		if rt.state == directvm.VMProcessPaused {
			rt.state = directvm.VMProcessRunning
		}
		rt.captureInFlight = false
	}
	return nil
}

func (v *fakeVMM) setVM(id fastletapi.SandboxIdentity, rt fakeVMRuntime) {
	v.mu.Lock()
	defer v.mu.Unlock()
	copied := rt
	v.vms[attemptKey(id)] = &copied
}

type fakeNetworkManager struct {
	events *eventLog

	mu               sync.Mutex
	slots            map[string]*fastletnetwork.Slot
	nextSlot         int
	appliedGuests    map[string]string
	reconcileCalls   int
	reconcileOwners  []fastletnetwork.Owner
	destroyedOrphans []string
	acquireErr       error
	applyGuestErr    error
	releaseErr       error
	reconcileErr     error
}

func newFakeNetworkManager(events *eventLog) *fakeNetworkManager {
	return &fakeNetworkManager{
		events:        events,
		slots:         make(map[string]*fastletnetwork.Slot),
		appliedGuests: make(map[string]string),
	}
}

func (n *fakeNetworkManager) Acquire(_ context.Context, owner fastletnetwork.Owner) (*fastletnetwork.Slot, error) {
	n.events.add("network.Acquire")
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.acquireErr != nil {
		return nil, n.acquireErr
	}
	if existing, ok := n.slots[owner.SandboxUID]; ok {
		if !existing.Owner.Equal(owner) {
			return nil, fastletnetwork.ErrOwnerConflict
		}
		cp := *existing
		return &cp, nil
	}
	n.nextSlot++
	ip := fmt.Sprintf("172.30.0.%d", 10+n.nextSlot)
	slot := &fastletnetwork.Slot{
		ID:            fmt.Sprintf("slot-%d", n.nextSlot),
		Phase:         fastletnetwork.SlotPhaseBound,
		Owner:         owner,
		IP:            ip,
		Gateway:       "172.30.0.1",
		HostNetNSPath: fmt.Sprintf("/run/netns/slot-%d", n.nextSlot),
		Access: dataplane.AccessDescriptor{
			Kind:      dataplane.AccessKindDirectIP,
			Address:   ip,
			NetNSPath: fmt.Sprintf("/run/netns/slot-%d", n.nextSlot),
		},
	}
	n.slots[owner.SandboxUID] = slot
	cp := *slot
	return &cp, nil
}

func (n *fakeNetworkManager) Lookup(sandboxUID string) (*fastletnetwork.Slot, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	slot, ok := n.slots[sandboxUID]
	if !ok {
		return nil, false
	}
	cp := *slot
	return &cp, true
}

func (n *fakeNetworkManager) ApplyGuest(_ context.Context, owner fastletnetwork.Owner, guestIP string) error {
	n.events.add("network.ApplyGuest:" + guestIP)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.applyGuestErr != nil {
		return n.applyGuestErr
	}
	slot, ok := n.slots[owner.SandboxUID]
	if !ok || !slot.Owner.Equal(owner) {
		return fastletnetwork.ErrSlotNotFound
	}
	slot.GuestIP = guestIP
	n.appliedGuests[owner.SandboxUID] = guestIP
	return nil
}

func (n *fakeNetworkManager) Release(_ context.Context, owner fastletnetwork.Owner) error {
	n.events.add("network.Release")
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.releaseErr != nil {
		return n.releaseErr
	}
	slot, ok := n.slots[owner.SandboxUID]
	if !ok {
		return nil
	}
	if !slot.Owner.Equal(owner) {
		return fastletnetwork.ErrOwnerConflict
	}
	delete(n.slots, owner.SandboxUID)
	return nil
}

func (n *fakeNetworkManager) Reconcile(_ context.Context, runtimeOwners []fastletnetwork.Owner) error {
	n.events.add("network.Reconcile")
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reconcileCalls++
	n.reconcileOwners = append([]fastletnetwork.Owner(nil), runtimeOwners...)
	if n.reconcileErr != nil {
		return n.reconcileErr
	}
	byUID := make(map[string]fastletnetwork.Owner, len(runtimeOwners))
	for _, owner := range runtimeOwners {
		byUID[owner.SandboxUID] = owner
	}
	for uid, slot := range n.slots {
		owner, ok := byUID[uid]
		if !ok {
			n.destroyedOrphans = append(n.destroyedOrphans, slot.ID)
			delete(n.slots, uid)
			continue
		}
		if !slot.Owner.Equal(owner) {
			return fastletnetwork.ErrStateInconsistent
		}
	}
	return nil
}

type fakeCgroupManager struct {
	events *eventLog

	mu        sync.Mutex
	leaves    map[string]podcgroup.SandboxLimits
	removed   []string
	ensureErr error
	removeErr error
}

func newFakeCgroupManager(events *eventLog) *fakeCgroupManager {
	return &fakeCgroupManager{
		events: events,
		leaves: make(map[string]podcgroup.SandboxLimits),
	}
}

func (c *fakeCgroupManager) EnsureSandbox(sandboxID string, limits podcgroup.SandboxLimits) (string, error) {
	c.events.add("cgroup.EnsureSandbox")
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ensureErr != nil {
		return "", c.ensureErr
	}
	c.leaves[sandboxID] = limits
	return "/sys/fs/cgroup/fast-sandbox/" + sandboxID, nil
}

func (c *fakeCgroupManager) ConfirmAbsent(sandboxID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.leaves[sandboxID]; ok {
		return errors.New("cgroup still populated")
	}
	return nil
}

func (c *fakeCgroupManager) RemoveSandbox(sandboxID string) error {
	c.events.add("cgroup.RemoveSandbox")
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.removeErr != nil {
		return c.removeErr
	}
	delete(c.leaves, sandboxID)
	c.removed = append(c.removed, sandboxID)
	return nil
}

type fakeInfraManager struct {
	events *eventLog

	mu         sync.Mutex
	mounts     []fastletinfra.Mount
	services   []infracontract.ServiceEndpoint
	prepareErr error
	removeErr  error
	removed    []string
}

func newFakeInfraManager(events *eventLog) *fakeInfraManager {
	return &fakeInfraManager{
		events: events,
		mounts: []fastletinfra.Mount{{Source: "/host/execd", Destination: "/.fast/bin/execd"}},
		services: []infracontract.ServiceEndpoint{
			{Component: "execd", Protocol: "http", Port: 44772},
		},
	}
}

func (i *fakeInfraManager) PrepareInstance(_ context.Context, cfg *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error) {
	i.events.add("infra.PrepareInstance")
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.prepareErr != nil {
		return fastletinfra.PreparedInstance{}, i.prepareErr
	}
	return fastletinfra.PreparedInstance{
		SandboxUID: cfg.Identity.SandboxUID,
		Mounts:     append([]fastletinfra.Mount(nil), i.mounts...),
		Services:   append([]infracontract.ServiceEndpoint(nil), i.services...),
	}, nil
}

func (i *fakeInfraManager) RecoverInstance(_ context.Context, cfg *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error) {
	i.events.add("infra.RecoverInstance")
	i.mu.Lock()
	defer i.mu.Unlock()
	return fastletinfra.PreparedInstance{
		SandboxUID: cfg.Identity.SandboxUID,
		Mounts:     append([]fastletinfra.Mount(nil), i.mounts...),
		Services:   append([]infracontract.ServiceEndpoint(nil), i.services...),
	}, nil
}

func (i *fakeInfraManager) RemoveInstance(cfg *fastletapi.RuntimeSandboxConfig) error {
	i.events.add("infra.RemoveInstance")
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.removeErr != nil {
		return i.removeErr
	}
	i.removed = append(i.removed, cfg.Identity.SandboxUID)
	return nil
}

type fakeGuestInfra struct {
	events *eventLog
	err    error
	calls  int
}

func (g *fakeGuestInfra) DeliverOffline(_ context.Context, _ directvm.VMRef, _ directvm.DiskAttachment, _ fastletinfra.PreparedInstance) error {
	g.events.add("guestInfra.DeliverOffline")
	g.calls++
	return g.err
}

type fakeRestoreInfra struct {
	events *eventLog
	err    error
	calls  int
}

func (r *fakeRestoreInfra) QualifyRestore(_ context.Context, _ directvm.VMRef, _ directvm.BootParameters, _ directvm.DiskAttachment, _ fastletinfra.PreparedInstance) error {
	r.events.add("restoreInfra.QualifyRestore")
	r.calls++
	return r.err
}

type fakeStateMover struct {
	events *eventLog

	mu                   sync.Mutex
	exportData           map[runtimecontract.StateKind][]byte
	exportErrKind        runtimecontract.StateKind
	exportErr            error
	importErrKind        runtimecontract.StateKind
	importErr            error
	exported             []runtimecontract.StateKind
	imported             []runtimecontract.StateKind
	lastTransferIdentity runtimecontract.StateTransferIdentity
	sawTransferIdentity  bool
}

func newFakeStateMover(events *eventLog) *fakeStateMover {
	return &fakeStateMover{
		events: events,
		exportData: map[runtimecontract.StateKind][]byte{
			runtimecontract.StateKindVault:  []byte(`{"secret":"ok"}`),
			runtimecontract.StateKindPolicy: []byte(`{"allow":["example.com"]}`),
		},
	}
}

func (m *fakeStateMover) ExportState(_ context.Context, _ string, kind runtimecontract.StateKind, bundlePath string) error {
	m.events.add("stateMover.Export:" + string(kind))
	m.mu.Lock()
	defer m.mu.Unlock()
	m.exported = append(m.exported, kind)
	if m.exportErr != nil && (m.exportErrKind == "" || m.exportErrKind == kind) {
		return m.exportErr
	}
	data, ok := m.exportData[kind]
	if !ok {
		// Absent file signals "no state of this kind".
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(bundlePath), 0o750); err != nil {
		return err
	}
	return os.WriteFile(bundlePath, data, 0o600)
}

func (m *fakeStateMover) ImportState(ctx context.Context, _ string, kind runtimecontract.StateKind, _ string) error {
	m.events.add("stateMover.Import:" + string(kind))
	m.mu.Lock()
	defer m.mu.Unlock()
	if id, ok := runtimecontract.StateTransferIdentityFromContext(ctx); ok {
		m.lastTransferIdentity = id
		m.sawTransferIdentity = true
	}
	m.imported = append(m.imported, kind)
	if m.importErr != nil && (m.importErrKind == "" || m.importErrKind == kind) {
		return m.importErr
	}
	return nil
}

type fakeTemplateStateMover struct {
	*fakeStateMover
	templateExportErr     error
	templateImportErrKind runtimecontract.StateKind
	templateImportErr     error
	templateExported      []runtimecontract.StateKind
	templateImported      []runtimecontract.StateKind
}

func (m *fakeTemplateStateMover) ExportTemplateState(_ context.Context, _ string, kind runtimecontract.StateKind, bundlePath string) error {
	m.events.add("stateMover.ExportTemplate:" + string(kind))
	m.mu.Lock()
	defer m.mu.Unlock()
	m.templateExported = append(m.templateExported, kind)
	if m.templateExportErr != nil {
		return m.templateExportErr
	}
	data, ok := m.exportData[kind]
	if !ok {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(bundlePath), 0o750); err != nil {
		return err
	}
	return os.WriteFile(bundlePath, data, 0o600)
}

func (m *fakeTemplateStateMover) ImportTemplateState(ctx context.Context, _ string, kind runtimecontract.StateKind, _ string) error {
	m.events.add("stateMover.ImportTemplate:" + string(kind))
	m.mu.Lock()
	defer m.mu.Unlock()
	if id, ok := runtimecontract.StateTransferIdentityFromContext(ctx); ok {
		m.lastTransferIdentity = id
		m.sawTransferIdentity = true
	}
	m.templateImported = append(m.templateImported, kind)
	if m.templateImportErr != nil && (m.templateImportErrKind == "" || m.templateImportErrKind == kind) {
		return m.templateImportErr
	}
	return nil
}

type testHarness struct {
	t            *testing.T
	events       *eventLog
	artifacts    *fakeArtifactStore
	storage      *fakeInstanceStorage
	store        *fakeInstanceStore
	vmm          *fakeVMM
	network      *fakeNetworkManager
	cgroups      *fakeCgroupManager
	infra        *fakeInfraManager
	guestInfra   *fakeGuestInfra
	restoreInfra *fakeRestoreInfra
	stateMover   *fakeStateMover
	coord        *directvm.Coordinator
	stagingRoot  string
	now          time.Time
}

func newTestHarness(t *testing.T, mutateCfg ...func(*directvm.Config)) *testHarness {
	t.Helper()
	events := &eventLog{}
	stagingRoot := t.TempDir()
	h := &testHarness{
		t:            t,
		events:       events,
		artifacts:    newFakeArtifactStore(events),
		storage:      newFakeInstanceStorage(events),
		store:        newFakeInstanceStore(events),
		vmm:          newFakeVMM(events),
		network:      newFakeNetworkManager(events),
		cgroups:      newFakeCgroupManager(events),
		infra:        newFakeInfraManager(events),
		guestInfra:   &fakeGuestInfra{events: events},
		restoreInfra: &fakeRestoreInfra{events: events},
		stateMover:   newFakeStateMover(events),
		stagingRoot:  stagingRoot,
		now:          time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC),
	}

	cfg := directvm.Config{
		PodUID:          "pod-1",
		Namespace:       "fast-sandbox-system",
		ResidualProcess: runtimecatalog.ResidualProcessFirecracker,
		StateRoot:       t.TempDir(),
		StagingRoot:     stagingRoot,
		Artifacts:       h.artifacts,
		Storage:         h.storage,
		Store:           h.store,
		VMM:             h.vmm,
		VMMState:        h.vmm,
		Network:         h.network,
		Cgroups:         h.cgroups,
		Infra:           h.infra,
		GuestInfra:      h.guestInfra,
		RestoreInfra:    h.restoreInfra,
		StateMover:      h.stateMover,
		NodeCapabilities: runtimecontract.NodeCapabilities{
			RootfsOnlySnapshots:       true,
			NativeRootfsOnlySnapshots: true,
			RootfsBootCreate:          true,
			PublishingLocalConsume:    true,
		},
		Now: func() time.Time { return h.now },
	}
	for _, fn := range mutateCfg {
		fn(&cfg)
	}
	coord, err := directvm.New(cfg)
	require.NoError(t, err)
	h.coord = coord
	return h
}

func makeIdentity(uid string, gen, attempt int64) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID:         uid,
		Namespace:          "tenant-a",
		Name:               "sb-" + uid,
		InstanceGeneration: gen,
		RuntimeInstanceID:  fmt.Sprintf("%s-g%d-a%d", uid, gen, attempt),
		AssignmentAttempt:  attempt,
		RouteGeneration:    gen,
		FastletPodUID:      "pod-1",
	}
}

func makeEnsureInput(id fastletapi.SandboxIdentity, image string) *fastletapi.EnsureSandboxInput {
	return &fastletapi.EnsureSandboxInput{
		RequestID: "req-" + id.SandboxUID,
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired: fastletapi.SandboxDesiredSpec{
				Image:               image,
				RuntimeProfileHash:  "rt-hash-1",
				ResourceProfileHash: "res-hash-1",
				InfraRevision:       "infra-rev-1",
			},
			Limits: fastletapi.SandboxRuntimeLimits{
				CPU:    "2",
				Memory: "1Gi",
				PIDs:   256,
			},
			CPURequest: "1",
		},
	}
}
