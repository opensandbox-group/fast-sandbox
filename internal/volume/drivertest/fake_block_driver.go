package drivertest

import (
	"context"
	"fmt"
	"sync"

	"github.com/google/uuid"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
)

const DriverKindFakeBlock volumecontract.DriverKind = "fake-block"

type fakeFence struct {
	instanceGeneration int64
	assignmentAttempt  int64
	runtimeInstanceID  string
	fastletPodUID      string
}

func fakeFenceOf(owner fastletapi.SandboxIdentity) fakeFence {
	return fakeFence{
		instanceGeneration: owner.InstanceGeneration,
		assignmentAttempt:  owner.AssignmentAttempt,
		runtimeInstanceID:  owner.RuntimeInstanceID,
		fastletPodUID:      owner.FastletPodUID,
	}
}

func (f fakeFence) canResumeTo(next fakeFence) bool {
	if next.instanceGeneration > f.instanceGeneration {
		return true
	}
	if next.instanceGeneration < f.instanceGeneration {
		return false
	}
	if next.assignmentAttempt > f.assignmentAttempt {
		return true
	}
	if next.assignmentAttempt < f.assignmentAttempt {
		return false
	}
	return next == f
}

type fakeROLease struct {
	active    bool
	cacheType string
	fence     fakeFence
}

type fakeBlockClaim struct {
	fsUUID              string
	sizeBytes           int64
	volumeEpoch         uint64
	createdBySandboxUID string
	autoDelete          bool
	needsRecovery       bool

	rwOwner     string
	rwActive    bool
	rwCacheType string
	rwFence     fakeFence
	roOwners    map[string]fakeROLease
	deviceIndex int
}

// FakeBlockStore backs one or more FakeBlockDriver instances in memory to model
// a shared raw-block backend (AttachmentBlockDevice) for WP-8 coordinator and
// VMMEngine tests without any filesystem or ext4 assumptions.
type FakeBlockStore struct {
	mu      sync.Mutex
	nextDev int
	claims  map[string]*fakeBlockClaim
}

func NewFakeBlockStore() *FakeBlockStore {
	return &FakeBlockStore{
		claims: make(map[string]*fakeBlockClaim),
	}
}

type fakeHeldEntry struct {
	readOnly  bool
	cacheType string
	fence     fakeFence
}

// FakeBlockDriver implements volumecontract.VolumeDriver returning
// AttachmentBlockDevice (/dev/fake-blk-<N>) attachments.
type FakeBlockDriver struct {
	store *FakeBlockStore

	mu      sync.Mutex
	held    map[string]fakeHeldEntry // key: ns/claim/uid
	closed  bool
	degrade bool
}

func NewFakeBlockDriver(store *FakeBlockStore) *FakeBlockDriver {
	if store == nil {
		store = NewFakeBlockStore()
	}
	return &FakeBlockDriver{
		store: store,
		held:  make(map[string]fakeHeldEntry),
	}
}

func (d *FakeBlockDriver) SetDegraded(degraded bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.degrade = degraded
}

func (d *FakeBlockDriver) Assembled() volumecontract.AssembledVolumeBackend {
	return volumecontract.AssembledVolumeBackend{
		Driver: d,
		Probe:  d.Probe,
		Close:  d.Close,
	}
}

func (d *FakeBlockDriver) Probe(_ context.Context) volumecontract.CapabilityReport {
	d.mu.Lock()
	degraded := d.degrade
	d.mu.Unlock()
	if degraded {
		return volumecontract.CapabilityReport{
			Driver:  DriverKindFakeBlock,
			State:   volumecontract.CapabilityDegraded,
			Reason:  "FakeBlockDegraded",
			Message: "injected degraded probe state",
		}
	}
	return volumecontract.CapabilityReport{
		Driver: DriverKindFakeBlock,
		State:  volumecontract.CapabilityReady,
		Reason: "Ready",
	}
}

func (d *FakeBlockDriver) Name() volumecontract.DriverKind {
	return DriverKindFakeBlock
}

func (d *FakeBlockDriver) Prepare(_ context.Context, owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest) (volumecontract.PreparedVolume, error) {
	if owner.Namespace == "" || owner.SandboxUID == "" || req.ClaimName == "" {
		return volumecontract.PreparedVolume{}, volumecontract.ErrInvalidVolumeRequest
	}
	cacheType := req.CacheType
	if cacheType == "" {
		cacheType = volumecontract.CacheTypeUnsafe
	}

	claimKey := owner.Namespace + "/" + req.ClaimName
	d.store.mu.Lock()
	defer d.store.mu.Unlock()

	claim, exists := d.store.claims[claimKey]
	if !exists {
		if !req.CreateIfNotExists {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: %s", volumecontract.ErrVolumeNotFound, claimKey)
		}
		if req.SizeBytes <= 0 {
			return volumecontract.PreparedVolume{}, volumecontract.ErrInvalidVolumeRequest
		}
		fsUUID := req.DefaultFSUUID
		if fsUUID == "" {
			fsUUID = uuid.NewString()
		}
		claim = &fakeBlockClaim{
			fsUUID:              fsUUID,
			sizeBytes:           req.SizeBytes,
			volumeEpoch:         1,
			createdBySandboxUID: owner.SandboxUID,
			autoDelete:          req.DeleteOnTermination,
			roOwners:            make(map[string]fakeROLease),
			deviceIndex:         d.store.nextDev,
		}
		d.store.nextDev++
		d.store.claims[claimKey] = claim
	} else {
		if req.CreateIfNotExists && req.SizeBytes > 0 && req.SizeBytes > claim.sizeBytes {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeCapacityMismatch
		}
	}

	ownerFence := fakeFenceOf(owner)
	if err := admitFakePrepareLease(claim, owner.SandboxUID, ownerFence, req.ReadOnly, cacheType, exists); err != nil {
		return volumecontract.PreparedVolume{}, err
	}

	d.mu.Lock()
	d.held[claimKey+"/"+owner.SandboxUID] = fakeHeldEntry{
		readOnly:  req.ReadOnly,
		cacheType: cacheType,
		fence:     ownerFence,
	}
	d.mu.Unlock()

	return fakePreparedVolume(req.ClaimName, claim, req.ReadOnly, cacheType), nil
}

func admitFakePrepareLease(claim *fakeBlockClaim, sandboxUID string, ownerFence fakeFence, readOnly bool, cacheType string, existed bool) error {
	if readOnly {
		if claim.needsRecovery {
			return fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
		}
		if claim.rwOwner != "" {
			return volumecontract.ErrVolumeInUse
		}
		if existingRO, ok := claim.roOwners[sandboxUID]; ok && existingRO.fence != ownerFence {
			return volumecontract.ErrVolumeIdentityFenced
		}
		claim.roOwners[sandboxUID] = fakeROLease{active: true, cacheType: cacheType, fence: ownerFence}
		return nil
	}

	if len(claim.roOwners) > 0 {
		return volumecontract.ErrVolumeInUse
	}
	if claim.rwOwner != "" {
		if claim.rwOwner != sandboxUID {
			return volumecontract.ErrVolumeInUse
		}
		if claim.rwFence != ownerFence {
			return volumecontract.ErrVolumeIdentityFenced
		}
	}
	if existed && (!claim.rwActive || claim.rwOwner != sandboxUID) {
		claim.volumeEpoch++
	}
	claim.rwOwner = sandboxUID
	claim.rwActive = true
	claim.rwCacheType = cacheType
	claim.rwFence = ownerFence
	return nil
}

func (d *FakeBlockDriver) MarkMounted(_ context.Context, owner fastletapi.SandboxIdentity, claimName string) error {
	claimKey := owner.Namespace + "/" + claimName
	d.mu.Lock()
	entry, ok := d.held[claimKey+"/"+owner.SandboxUID]
	d.mu.Unlock()
	if !ok {
		return volumecontract.ErrVolumeNotPrepared
	}
	if entry.fence != fakeFenceOf(owner) {
		return volumecontract.ErrVolumeIdentityFenced
	}
	d.store.mu.Lock()
	defer d.store.mu.Unlock()
	claim, exists := d.store.claims[claimKey]
	if !exists {
		return volumecontract.ErrVolumeNotFound
	}
	if !entry.readOnly {
		claim.needsRecovery = false
	}
	return nil
}

func (d *FakeBlockDriver) SyncPause(_ context.Context, owner fastletapi.SandboxIdentity, claimName string) (volumecontract.PausedVolumeHandle, error) {
	claimKey := owner.Namespace + "/" + claimName
	ownerFence := fakeFenceOf(owner)
	d.mu.Lock()
	entry, ok := d.held[claimKey+"/"+owner.SandboxUID]
	if ok {
		if entry.fence != ownerFence {
			d.mu.Unlock()
			return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeIdentityFenced
		}
		delete(d.held, claimKey+"/"+owner.SandboxUID)
	}
	d.mu.Unlock()

	d.store.mu.Lock()
	defer d.store.mu.Unlock()
	claim, exists := d.store.claims[claimKey]
	if !exists {
		return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeNotFound
	}
	if !ok {
		return d.retryFakeSyncPause(claim, owner.SandboxUID, ownerFence, claimName)
	}
	if entry.readOnly {
		claim.roOwners[owner.SandboxUID] = fakeROLease{active: false, cacheType: entry.cacheType, fence: ownerFence}
	} else {
		claim.rwActive = false
		claim.rwCacheType = entry.cacheType
	}
	return volumecontract.PausedVolumeHandle{
		ClaimName:   claimName,
		FSUUID:      claim.fsUUID,
		ReadOnly:    entry.readOnly,
		CacheType:   entry.cacheType,
		VolumeEpoch: claim.volumeEpoch,
	}, nil
}

func (d *FakeBlockDriver) retryFakeSyncPause(claim *fakeBlockClaim, sandboxUID string, ownerFence fakeFence, claimName string) (volumecontract.PausedVolumeHandle, error) {
	if claim.rwOwner == sandboxUID {
		if claim.rwFence != ownerFence {
			return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeIdentityFenced
		}
		if claim.rwActive {
			return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeNotPrepared
		}
		return volumecontract.PausedVolumeHandle{
			ClaimName:   claimName,
			FSUUID:      claim.fsUUID,
			ReadOnly:    false,
			CacheType:   claim.rwCacheType,
			VolumeEpoch: claim.volumeEpoch,
		}, nil
	}
	if ro, exists := claim.roOwners[sandboxUID]; exists {
		if ro.fence != ownerFence {
			return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeIdentityFenced
		}
		if ro.active {
			return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeNotPrepared
		}
		return volumecontract.PausedVolumeHandle{
			ClaimName:   claimName,
			FSUUID:      claim.fsUUID,
			ReadOnly:    true,
			CacheType:   ro.cacheType,
			VolumeEpoch: claim.volumeEpoch,
		}, nil
	}
	return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeNotPrepared
}

func (d *FakeBlockDriver) PrepareResume(_ context.Context, owner fastletapi.SandboxIdentity, handle volumecontract.PausedVolumeHandle) (volumecontract.PreparedVolume, error) {
	return d.reattach(owner, handle.ClaimName, handle.ReadOnly, handle.CacheType, handle.VolumeEpoch, handle.FSUUID, true)
}

func (d *FakeBlockDriver) Recover(_ context.Context, owner fastletapi.SandboxIdentity, persisted volumecontract.PersistedVolumeAttachment) (volumecontract.PreparedVolume, error) {
	return d.reattach(owner, persisted.ClaimName, persisted.ReadOnly, persisted.CacheType, persisted.VolumeEpoch, persisted.FSUUID, false)
}

func (d *FakeBlockDriver) reattach(owner fastletapi.SandboxIdentity, claimName string, readOnly bool, cacheType string, expectedEpoch uint64, expectedFSUUID string, allowFenceAdvance bool) (volumecontract.PreparedVolume, error) {
	claimKey := owner.Namespace + "/" + claimName
	if cacheType == "" {
		cacheType = volumecontract.CacheTypeUnsafe
	}
	ownerFence := fakeFenceOf(owner)
	d.store.mu.Lock()
	defer d.store.mu.Unlock()

	claim, exists := d.store.claims[claimKey]
	if !exists {
		return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeNotFound
	}
	if readOnly && claim.needsRecovery {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
	}
	if expectedFSUUID == "" || claim.fsUUID != expectedFSUUID {
		return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeFSUUIDMismatch
	}
	if claim.volumeEpoch != expectedEpoch {
		return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeEpochMismatch
	}
	if readOnly {
		if claim.rwOwner != "" {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		roLease, ok := claim.roOwners[owner.SandboxUID]
		if !ok {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeNotPrepared
		}
		if roLease.fence != ownerFence {
			if !allowFenceAdvance || roLease.active || !roLease.fence.canResumeTo(ownerFence) {
				return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeIdentityFenced
			}
		}
		claim.roOwners[owner.SandboxUID] = fakeROLease{active: true, cacheType: cacheType, fence: ownerFence}
	} else {
		if len(claim.roOwners) > 0 || claim.rwOwner != owner.SandboxUID {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		if claim.rwFence != ownerFence {
			if !allowFenceAdvance || claim.rwActive || !claim.rwFence.canResumeTo(ownerFence) {
				return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeIdentityFenced
			}
		}
		claim.rwActive = true
		claim.rwCacheType = cacheType
		claim.rwFence = ownerFence
	}
	d.mu.Lock()
	d.held[claimKey+"/"+owner.SandboxUID] = fakeHeldEntry{
		readOnly:  readOnly,
		cacheType: cacheType,
		fence:     ownerFence,
	}
	d.mu.Unlock()

	return fakePreparedVolume(claimName, claim, readOnly, cacheType), nil
}

func (d *FakeBlockDriver) Release(_ context.Context, owner fastletapi.SandboxIdentity, claimName string, opts volumecontract.ReleaseOptions) error {
	claimKey := owner.Namespace + "/" + claimName
	ownerFence := fakeFenceOf(owner)
	d.mu.Lock()
	if entry, ok := d.held[claimKey+"/"+owner.SandboxUID]; ok {
		if entry.fence != ownerFence {
			d.mu.Unlock()
			return volumecontract.ErrVolumeIdentityFenced
		}
		delete(d.held, claimKey+"/"+owner.SandboxUID)
	}
	d.mu.Unlock()

	d.store.mu.Lock()
	defer d.store.mu.Unlock()
	claim, exists := d.store.claims[claimKey]
	if !exists {
		return nil
	}
	ownedRW := false
	if claim.rwOwner == owner.SandboxUID {
		if claim.rwFence != ownerFence {
			return volumecontract.ErrVolumeIdentityFenced
		}
		ownedRW = true
	}
	ownedRO := false
	if roLease, ok := claim.roOwners[owner.SandboxUID]; ok {
		if roLease.fence != ownerFence {
			return volumecontract.ErrVolumeIdentityFenced
		}
		ownedRO = true
	}
	if !ownedRW && !ownedRO {
		return nil
	}
	if ownedRW {
		if opts.NeedsRecovery {
			claim.needsRecovery = true
		}
		claim.rwOwner = ""
		claim.rwActive = false
		claim.rwFence = fakeFence{}
	}
	if ownedRO {
		delete(claim.roOwners, owner.SandboxUID)
	}

	if (opts.DeleteOnTermination || claim.autoDelete) &&
		claim.createdBySandboxUID == owner.SandboxUID &&
		claim.rwOwner == "" && len(claim.roOwners) == 0 {
		delete(d.store.claims, claimKey)
	}
	return nil
}

func (d *FakeBlockDriver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	// Drop process-local lock handles while leaving durable leases intact
	// (modeling same-Pod Fastlet restart recovery).
	d.held = make(map[string]fakeHeldEntry)
	return nil
}

func fakePreparedVolume(claimName string, claim *fakeBlockClaim, readOnly bool, cacheType string) volumecontract.PreparedVolume {
	return volumecontract.PreparedVolume{
		ClaimName:     claimName,
		HostSource:    fmt.Sprintf("/dev/fake-blk-%d", claim.deviceIndex),
		Kind:          volumecontract.AttachmentBlockDevice,
		FSUUID:        claim.fsUUID,
		ReadOnly:      readOnly,
		IOEngine:      volumecontract.IOEngineAsync,
		CacheType:     cacheType,
		NeedsRecovery: claim.needsRecovery,
		VolumeEpoch:   claim.volumeEpoch,
	}
}
