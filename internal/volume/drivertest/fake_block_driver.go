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

type fakeBlockClaim struct {
	fsUUID              string
	sizeBytes           int64
	volumeEpoch         uint64
	createdBySandboxUID string
	autoDelete          bool
	needsRecovery       bool

	rwOwner     string
	rwActive    bool
	roOwners    map[string]bool // sandboxUID -> active (true) or paused (false)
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
			roOwners:            make(map[string]bool),
			deviceIndex:         d.store.nextDev,
		}
		d.store.nextDev++
		d.store.claims[claimKey] = claim
	} else {
		if req.CreateIfNotExists && req.SizeBytes > 0 && req.SizeBytes > claim.sizeBytes {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeCapacityMismatch
		}
	}

	if req.ReadOnly {
		if claim.needsRecovery {
			return volumecontract.PreparedVolume{}, fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
		}
		if claim.rwOwner != "" {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		claim.roOwners[owner.SandboxUID] = true
	} else {
		if len(claim.roOwners) > 0 {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		if claim.rwOwner != "" && claim.rwOwner != owner.SandboxUID {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		if exists && (!claim.rwActive || claim.rwOwner != owner.SandboxUID) {
			claim.volumeEpoch++
		}
		claim.rwOwner = owner.SandboxUID
		claim.rwActive = true
	}

	d.mu.Lock()
	d.held[claimKey+"/"+owner.SandboxUID] = fakeHeldEntry{
		readOnly:  req.ReadOnly,
		cacheType: cacheType,
	}
	d.mu.Unlock()

	return fakePreparedVolume(req.ClaimName, claim, req.ReadOnly, cacheType), nil
}

func (d *FakeBlockDriver) MarkMounted(_ context.Context, owner fastletapi.SandboxIdentity, claimName string) error {
	claimKey := owner.Namespace + "/" + claimName
	d.mu.Lock()
	entry, ok := d.held[claimKey+"/"+owner.SandboxUID]
	d.mu.Unlock()
	if !ok {
		return volumecontract.ErrVolumeNotPrepared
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
	d.mu.Lock()
	entry, ok := d.held[claimKey+"/"+owner.SandboxUID]
	delete(d.held, claimKey+"/"+owner.SandboxUID)
	d.mu.Unlock()
	if !ok {
		return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeNotPrepared
	}

	d.store.mu.Lock()
	defer d.store.mu.Unlock()
	claim, exists := d.store.claims[claimKey]
	if !exists {
		return volumecontract.PausedVolumeHandle{}, volumecontract.ErrVolumeNotFound
	}
	if entry.readOnly {
		claim.roOwners[owner.SandboxUID] = false
	} else {
		claim.rwActive = false
	}
	return volumecontract.PausedVolumeHandle{
		ClaimName:   claimName,
		FSUUID:      claim.fsUUID,
		ReadOnly:    entry.readOnly,
		CacheType:   entry.cacheType,
		VolumeEpoch: claim.volumeEpoch,
	}, nil
}

func (d *FakeBlockDriver) PrepareResume(_ context.Context, owner fastletapi.SandboxIdentity, handle volumecontract.PausedVolumeHandle) (volumecontract.PreparedVolume, error) {
	return d.reattach(owner, handle.ClaimName, handle.ReadOnly, handle.CacheType, handle.VolumeEpoch)
}

func (d *FakeBlockDriver) Recover(_ context.Context, owner fastletapi.SandboxIdentity, persisted volumecontract.PersistedVolumeAttachment) (volumecontract.PreparedVolume, error) {
	return d.reattach(owner, persisted.ClaimName, persisted.ReadOnly, persisted.CacheType, persisted.VolumeEpoch)
}

func (d *FakeBlockDriver) reattach(owner fastletapi.SandboxIdentity, claimName string, readOnly bool, cacheType string, expectedEpoch uint64) (volumecontract.PreparedVolume, error) {
	claimKey := owner.Namespace + "/" + claimName
	if cacheType == "" {
		cacheType = volumecontract.CacheTypeUnsafe
	}
	d.store.mu.Lock()
	defer d.store.mu.Unlock()

	claim, exists := d.store.claims[claimKey]
	if !exists {
		return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeNotFound
	}
	if readOnly && claim.needsRecovery {
		return volumecontract.PreparedVolume{}, fmt.Errorf("%w: %w", volumecontract.ErrVolumeInUse, volumecontract.ErrVolumeRecoveryRequired)
	}
	if claim.volumeEpoch != expectedEpoch {
		return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeEpochMismatch
	}
	if readOnly {
		if claim.rwOwner != "" {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		if _, ok := claim.roOwners[owner.SandboxUID]; !ok {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeNotPrepared
		}
		claim.roOwners[owner.SandboxUID] = true
	} else {
		if len(claim.roOwners) > 0 || claim.rwOwner != owner.SandboxUID {
			return volumecontract.PreparedVolume{}, volumecontract.ErrVolumeInUse
		}
		claim.rwActive = true
	}
	d.mu.Lock()
	d.held[claimKey+"/"+owner.SandboxUID] = fakeHeldEntry{
		readOnly:  readOnly,
		cacheType: cacheType,
	}
	d.mu.Unlock()

	return fakePreparedVolume(claimName, claim, readOnly, cacheType), nil
}

func (d *FakeBlockDriver) Release(_ context.Context, owner fastletapi.SandboxIdentity, claimName string, opts volumecontract.ReleaseOptions) error {
	claimKey := owner.Namespace + "/" + claimName
	d.mu.Lock()
	delete(d.held, claimKey+"/"+owner.SandboxUID)
	d.mu.Unlock()

	d.store.mu.Lock()
	defer d.store.mu.Unlock()
	claim, exists := d.store.claims[claimKey]
	if !exists {
		return nil
	}
	if claim.rwOwner == owner.SandboxUID {
		if opts.NeedsRecovery {
			claim.needsRecovery = true
		}
		claim.rwOwner = ""
		claim.rwActive = false
	}
	delete(claim.roOwners, owner.SandboxUID)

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
