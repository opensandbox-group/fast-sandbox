package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletaction "fast-sandbox/internal/fastlet/action"
	fastletcache "fast-sandbox/internal/fastlet/cache"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastletsettings"
	"fast-sandbox/internal/observability"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/pkg/util/idgen"
)

const (
	defaultMaxAsyncDeleteWorkers = 32
	asyncDeleteAttemptTimeout    = 30 * time.Second
)

type asyncDeleteTask struct {
	ctx       context.Context
	sandboxID string
	expected  *SandboxMetadata
	done      chan struct{}
}

type SandboxManagerConfig struct {
	Capacity           int
	RuntimeName        apiv1alpha2.RuntimeName
	RuntimeProfileHash string
	ResourceProfile    *apiv1alpha2.SandboxResourceProfile
	ResourceAdmission  *fastletsettings.ResourceAdmissionSettings
	ResourceEpoch      string
	FastletPodUID      string
	Clock              Clock
	RecoverOnStart     bool
	CacheEpoch         string
	WarmImages         []string
	RoutePublisher     RoutePublisher
	InfraRevision      string
	InfraManager       *fastletinfra.Manager
	ActionManager      *fastletaction.Manager
	VolumeProbe        volumecontract.ProbeFunc
	VolumeProbeBounded bool
}

type SandboxManager struct {
	startupRecoveryMu sync.Mutex

	// Serialize recovery observations so an older successful probe cannot
	// clear a fence observed by a concurrent snapshot failure callback.
	recoveryMu      sync.Mutex
	recoveryWorkers map[string]*SandboxMetadata
	mu              sync.RWMutex
	// routeMu orders route writes and removal before runtime/network cleanup.
	// Acquire it before mu; never wait for routeMu while holding mu.
	routeMu                     sync.Mutex
	runtime                     runtimecontract.SandboxRuntime
	caps                        runtimecontract.Capabilities
	probe                       runtimecontract.ProbeFunc
	volumeProbe                 volumecontract.ProbeFunc
	volumeProbeBounded          bool
	volumeProbeTimeout          time.Duration
	volumeProbeMu               sync.Mutex
	volumeProbeFlight           *volumeProbeFlight
	runtimeName                 string
	capacity                    int
	runtimeProfileHash          string
	resourceProfile             *apiv1alpha2.SandboxResourceProfile
	resourceProfileHash         string
	resourceAdmission           *fastletsettings.ResourceAdmissionSettings
	staticResourceAdmission     bool
	resourceCommitments         resourceCommitmentLedger
	resourceEpoch               string
	resourceRevision            uint64
	resourceLastUsed            int
	resourceLastCommittedCPU    string
	resourceLastCommittedMemory string
	resourceLastState           fastletapi.AdmissionState
	resourceLastReason          fastletapi.AdmissionReason
	resourceState               fastletapi.AdmissionState
	resourceReason              fastletapi.AdmissionReason
	infraRevision               string
	infraManager                *fastletinfra.Manager
	actionManager               *fastletaction.Manager
	infraReady                  bool
	infraMessage                string
	fastletPodUID               string
	clock                       Clock
	recovering                  bool
	runtimeReady                bool
	routeReady                  bool
	nodeRuntimeUnavailable      bool
	nodeRuntimeReason           string
	draining                    bool
	closing                     bool
	drainID                     string
	drainReason                 string
	// drainNotifyMu serializes SetDraining state mutations with out-of-lock
	// SnapshotPublishDrainController notifications (lock order: drainNotifyMu -> mu)
	// so concurrent SetDraining(true/false) calls cannot deliver inverted states.
	drainNotifyMu    sync.Mutex
	tombstones       map[string]fastletapi.SandboxIdentity
	diagnostics      map[string][]fastletapi.SandboxDiagnosticEvent
	diagnosticOrder  []string
	cacheTracker     *fastletcache.Tracker
	cacheProtection  *fastletcache.ProtectionIndex
	warmImages       []string
	warmImageStates  map[string]fastletapi.WarmImageState
	routePublisher   RoutePublisher
	suspendedRoutes  map[string]int64
	dataPlaneWorkers map[string]dataPlaneWorker
	// deleteWorkers prevents multiple lifecycle callbacks from tearing down
	// one Sandbox concurrently; deleteDone signals completion of the active
	// worker pass (including any coalesced retry).
	deleteWorkers        map[string]*SandboxMetadata
	deleteDone           map[string]chan struct{}
	deleteRetryRequested map[string]*SandboxMetadata
	// asyncDeleteMu guards the bounded scale-to-zero teardown worker pool so
	// burst deletions queue cleanly without starting per-sandbox timeouts
	// before execution begins.
	asyncDeleteMu         sync.Mutex
	asyncDeleteQueue      []asyncDeleteTask
	asyncDeleteWorkers    int
	maxAsyncDeleteWorkers int
	// releasePausedDeletes remembers SandboxMetadata entries whose deletion was
	// requested with ReleasePaused=true so transient route/stop retries stay on
	// StopAndMarkReaping/ReapSandbox instead of falling back to DeleteSandbox.
	releasePausedDeletes map[string]*SandboxMetadata
	// reaping tracks paused Sandboxes whose VMMs have already been stopped and
	// detached from m.sandboxes while background resource reclamation finishes.
	reaping        map[string]*reapingEntry
	reapingChanged chan struct{}
	// terminalFailureWorkers reclaim an unexpectedly exited runtime without
	// deleting the durable identity that the Controller still has to observe.
	terminalFailureWorkers map[string]*SandboxMetadata
	// routeSuspendRetry holds RuntimeUnavailable owners whose proxy route
	// suspension failed; heartbeats retry it.
	routeSuspendRetry    map[string]*SandboxMetadata
	routeSuspendRetrying bool
	// imageBootWorkers drives cold Sandboxes from the image-pending phase to
	// a committed runtime: once the async artifact delivery reports
	// Delivered, the worker boots the runtime (EnsureSandbox) and commits it
	// exactly like the synchronous create path.
	imageBootWorkers map[string]imageBootWorker
	// runtimeMessages carries the per-Sandbox runtime observation message
	// (e.g. image delivery progress and terminal create failures) projected
	// onto SandboxStatus.Runtime.Message.
	runtimeMessages   map[string]string
	readinessChanged  chan struct{}
	heartbeatSequence atomic.Uint64
	// sandboxes  sandboxID -> metadata
	sandboxes map[string]*SandboxMetadata
	// snapshots tracks in-memory snapshot tasks keyed by the SandboxSnapshot
	// UID (snapshot.go). Tasks are ephemeral and never survive a restart.
	snapshots    map[string]*snapshotTask
	reclaimHooks MemoryReclaimHooks
}

// NewSandboxManagerWithBackend constructs a SandboxManager bound to an
// FSEP-0006 Backend and its independently wired startup/diagnostics probe.
func NewSandboxManagerWithBackend(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, config SandboxManagerConfig) (*SandboxManager, error) {
	if backend.Runtime == nil {
		return nil, ErrRuntimeNotInitialized
	}
	if config.Capacity <= 0 {
		return nil, fmt.Errorf("%w: capacity must be greater than zero", ErrInvalidConfig)
	}
	if config.Clock == nil {
		config.Clock = realClock{}
	}
	if config.CacheEpoch == "" {
		var err error
		config.CacheEpoch, err = idgen.GenerateRequestID()
		if err != nil {
			return nil, fmt.Errorf("generate cache epoch: %w", err)
		}
	}
	var profile *apiv1alpha2.SandboxResourceProfile
	resourceHash := ""
	if config.ResourceProfile != nil {
		if err := apiv1alpha2.ValidateSandboxResourceProfile(*config.ResourceProfile); err != nil {
			return nil, err
		}
		copied := *config.ResourceProfile
		profile = &copied
		resourceHash = copied.Hash()
	}
	var resourceAdmission *fastletsettings.ResourceAdmissionSettings
	resourceEpoch := config.ResourceEpoch
	if config.ResourceAdmission != nil {
		if profile == nil {
			return nil, fmt.Errorf("%w: resource admission settings require a Sandbox resource profile", ErrInvalidConfig)
		}
		if err := config.ResourceAdmission.Validate(*profile); err != nil {
			return nil, err
		}
		copied := *config.ResourceAdmission
		copied.Capacity = apiv1alpha2.SandboxComputeResources{
			CPU: config.ResourceAdmission.Capacity.CPU.DeepCopy(), Memory: config.ResourceAdmission.Capacity.Memory.DeepCopy(),
		}
		copied.SandboxRuntimeBudget = apiv1alpha2.SandboxComputeResources{
			CPU: config.ResourceAdmission.SandboxRuntimeBudget.CPU.DeepCopy(), Memory: config.ResourceAdmission.SandboxRuntimeBudget.Memory.DeepCopy(),
		}
		copied.RuntimeEnvelope = apiv1alpha2.SandboxComputeResources{
			CPU: config.ResourceAdmission.RuntimeEnvelope.CPU.DeepCopy(), Memory: config.ResourceAdmission.RuntimeEnvelope.Memory.DeepCopy(),
		}
		copied.PodMemoryBudget = config.ResourceAdmission.PodMemoryBudget.DeepCopy()
		resourceAdmission = &copied
		if resourceEpoch == "" {
			var err error
			resourceEpoch, err = idgen.GenerateRequestID()
			if err != nil {
				return nil, fmt.Errorf("generate resource admission epoch: %w", err)
			}
		}
	} else if profile != nil && profile.ResourceMode() == apiv1alpha2.SandboxResourceModeResourceAware {
		return nil, fmt.Errorf("%w: ResourceAware profile requires resource admission settings", ErrInvalidConfig)
	}
	var cacheSource fastletcache.ImageSource
	if backend.Capabilities.Cache != nil {
		cacheSource = backend.Capabilities.Cache
	}
	protection := fastletcache.NewProtectionIndex(config.Clock.Now)
	warmImageStates := make(map[string]fastletapi.WarmImageState, len(config.WarmImages))
	for _, image := range config.WarmImages {
		protection.Protect(image, fastletcache.ProtectWarm)
		warmImageStates[image] = fastletapi.WarmImageState{Image: image, State: "Pulling"}
	}
	if config.InfraManager != nil {
		if config.InfraRevision != "" && config.InfraManager.Revision() != config.InfraRevision {
			return nil, fmt.Errorf("infra revision %s does not match manager revision %s", config.InfraRevision, config.InfraManager.Revision())
		}
	}
	manager := &SandboxManager{
		runtime: backend.Runtime, caps: backend.Capabilities, probe: probe,
		volumeProbe: config.VolumeProbe, volumeProbeBounded: config.VolumeProbeBounded,
		runtimeName: string(config.RuntimeName), capacity: config.Capacity,
		runtimeProfileHash: config.RuntimeProfileHash,
		resourceProfile:    profile, resourceProfileHash: resourceHash,
		resourceAdmission: resourceAdmission, resourceEpoch: resourceEpoch, resourceLastUsed: -1,
		staticResourceAdmission: resourceAdmission != nil && resourceAdmission.StaticAdmission,
		resourceState:           fastletapi.AdmissionStateOpen,
		infraRevision:           config.InfraRevision,
		infraManager:            config.InfraManager, infraReady: config.InfraManager == nil,
		actionManager: config.ActionManager,
		fastletPodUID: config.FastletPodUID,
		clock:         config.Clock,
		recovering:    config.RecoverOnStart, runtimeReady: !config.RecoverOnStart,
		routeReady:      config.RoutePublisher == nil || !config.RecoverOnStart,
		tombstones:      make(map[string]fastletapi.SandboxIdentity),
		diagnostics:     make(map[string][]fastletapi.SandboxDiagnosticEvent),
		cacheTracker:    fastletcache.NewTracker(cacheSource, config.CacheEpoch, fastletcache.DefaultMaxInventory),
		cacheProtection: protection, warmImages: append([]string(nil), config.WarmImages...),
		warmImageStates:        warmImageStates,
		readinessChanged:       make(chan struct{}),
		routePublisher:         config.RoutePublisher,
		suspendedRoutes:        make(map[string]int64),
		dataPlaneWorkers:       make(map[string]dataPlaneWorker),
		deleteWorkers:          make(map[string]*SandboxMetadata),
		deleteDone:             make(map[string]chan struct{}),
		deleteRetryRequested:   make(map[string]*SandboxMetadata),
		maxAsyncDeleteWorkers:  defaultMaxAsyncDeleteWorkers,
		releasePausedDeletes:   make(map[string]*SandboxMetadata),
		reaping:                make(map[string]*reapingEntry),
		reapingChanged:         make(chan struct{}),
		terminalFailureWorkers: make(map[string]*SandboxMetadata),
		routeSuspendRetry:      make(map[string]*SandboxMetadata),
		imageBootWorkers:       make(map[string]imageBootWorker),
		runtimeMessages:        make(map[string]string),
		sandboxes:              make(map[string]*SandboxMetadata),
		snapshots:              make(map[string]*snapshotTask),
	}
	if manager.actionManager != nil {
		manager.actionManager.SetChangeNotifier(manager.actionStateChanged)
		manager.actionManager.SetTerminalFailureCallback(manager.handleActionTerminalFailure)
	}
	return manager, nil
}

func (m *SandboxManager) WarmCache(ctx context.Context) error {
	if len(m.warmImages) == 0 {
		return nil
	}
	cache := m.caps.Cache
	if cache == nil {
		return ErrUnsupportedRuntime
	}
	semaphore := make(chan struct{}, 2)
	var group sync.WaitGroup
	var mu sync.Mutex
	var result error
	for _, state := range m.WarmImageStates() {
		// Keep completed prewarms out of later passes to avoid resolving their tags again.
		if state.State == "Cached" {
			continue
		}
		image := state.Image
		group.Add(1)
		go func() {
			defer group.Done()
			select {
			case semaphore <- struct{}{}:
				defer func() { <-semaphore }()
			case <-ctx.Done():
				mu.Lock()
				result = errors.Join(result, ctx.Err())
				mu.Unlock()
				return
			}
			if err := cache.PullImage(ctx, image); err != nil {
				recordWarmImagePull(err)
				m.setWarmImageState(image, "Failed", err.Error())
				mu.Lock()
				result = errors.Join(result, fmt.Errorf("warm image %s: %w", image, err))
				mu.Unlock()
			} else {
				recordWarmImagePull(nil)
				m.setWarmImageState(image, "Cached", "")
			}
		}()
	}
	group.Wait()
	return result
}

func (m *SandboxManager) setWarmImageState(image, state, message string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(message) > 512 {
		message = message[:512]
	}
	m.warmImageStates[image] = fastletapi.WarmImageState{Image: image, State: state, Message: message}
}

func (m *SandboxManager) WarmImageStates() []fastletapi.WarmImageState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]fastletapi.WarmImageState, 0, len(m.warmImages))
	for _, image := range m.warmImages {
		state, found := m.warmImageStates[image]
		if !found {
			state = fastletapi.WarmImageState{Image: image, State: "Pulling"}
		}
		result = append(result, state)
	}
	return result
}

// PrepareInfra resolves and verifies the selected profile independently from
// ordinary warmImages. Kubernetes Pod readiness may become true before this
// completes; Registry hard-filtering and Fastlet admission use InfraReady.
func (m *SandboxManager) PrepareInfra(ctx context.Context) error {
	if m.infraManager == nil {
		m.mu.Lock()
		m.infraReady = true
		m.infraMessage = ""
		m.mu.Unlock()
		return nil
	}
	if err := m.infraManager.Prepare(ctx); err != nil {
		m.mu.Lock()
		m.infraReady = false
		m.infraMessage = err.Error()
		m.mu.Unlock()
		return err
	}
	for _, reference := range m.infraManager.ArtifactReferences() {
		m.cacheProtection.Protect(reference, fastletcache.ProtectInfra)
	}
	if err := m.ReconcilePendingInfra(ctx); err != nil {
		m.mu.Lock()
		m.infraReady = false
		m.infraMessage = err.Error()
		m.mu.Unlock()
		return err
	}
	if err := m.ReconcileProxyRoutes(ctx); err != nil {
		m.mu.Lock()
		m.infraReady = false
		m.infraMessage = err.Error()
		m.mu.Unlock()
		return err
	}
	m.mu.Lock()
	m.infraReady = true
	m.infraMessage = ""
	m.mu.Unlock()
	return nil
}

func (m *SandboxManager) InfraStatus() (string, bool, []string, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	artifacts := []string(nil)
	if m.infraManager != nil && m.infraReady {
		artifacts = m.infraManager.ArtifactReferences()
	}
	return m.infraRevision, m.infraReady, artifacts, m.infraMessage
}

func (m *SandboxManager) PlanCacheEviction(candidates []string) []string {
	return m.cacheProtection.PlanEviction(candidates)
}

func (m *SandboxManager) CacheSnapshot(ctx context.Context, cursor fastletapi.CacheCursor) (fastletapi.CacheSnapshot, error) {
	return m.cacheTracker.Snapshot(ctx, cursor)
}

func (m *SandboxManager) NextHeartbeatSequence() uint64 {
	return m.heartbeatSequence.Add(1)
}

func (m *SandboxManager) ResourceProfileHash() string {
	return m.resourceProfileHash
}

// SetResourceAdmissionState applies the latest local pressure decision. The
// next admission snapshot advances its revision when the state or reason
// changes, allowing Create feedback to fence older heartbeats.
func (m *SandboxManager) SetResourceAdmissionState(state fastletapi.AdmissionState, reason fastletapi.AdmissionReason) error {
	switch state {
	case fastletapi.AdmissionStateOpen, fastletapi.AdmissionStateBlocked, fastletapi.AdmissionStateUnknown:
	default:
		return fmt.Errorf("%w: unsupported resource admission state %q", ErrInvalidConfig, state)
	}
	if state == fastletapi.AdmissionStateOpen {
		reason = ""
	}
	m.mu.Lock()
	m.resourceState = state
	m.resourceReason = reason
	m.mu.Unlock()
	return nil
}

func (m *SandboxManager) RuntimeProfileHash() string {
	return m.runtimeProfileHash
}

func (m *SandboxManager) validateProfiles(spec *fastletapi.SandboxDesiredSpec) error {
	if m.runtimeProfileHash != "" && spec.RuntimeProfileHash != m.runtimeProfileHash {
		return fmt.Errorf("%w: runtime profile hash %q does not match Fastlet profile %q", ErrSandboxProfileMismatch, spec.RuntimeProfileHash, m.runtimeProfileHash)
	}
	if m.resourceProfile == nil {
		return m.validateInfraRevision(spec)
	}
	if spec.ResourceProfileHash != m.resourceProfileHash {
		return fmt.Errorf("%w: resource profile hash %q does not match Fastlet profile %q", ErrSandboxProfileMismatch, spec.ResourceProfileHash, m.resourceProfileHash)
	}
	return m.validateInfraRevision(spec)
}

func (m *SandboxManager) resolvedRuntimeLimits() (fastletapi.SandboxRuntimeLimits, error) {
	if m.resourceProfile == nil {
		return fastletapi.SandboxRuntimeLimits{}, nil
	}
	limits, ok := m.resourceProfile.LimitResources()
	if !ok {
		return fastletapi.SandboxRuntimeLimits{}, fmt.Errorf("%w: Fastlet resource profile has no runtime limits", ErrSandboxProfileMismatch)
	}
	return fastletapi.SandboxRuntimeLimits{
		CPU: limits.CPU.String(), Memory: limits.Memory.String(), PIDs: m.resourceProfile.PIDs,
	}, nil
}

func (m *SandboxManager) validateInfraRevision(spec *fastletapi.SandboxDesiredSpec) error {
	if m.infraRevision != "" && spec.InfraRevision != m.infraRevision {
		return fmt.Errorf("%w: Infra revision %q does not match Fastlet revision %q", ErrSandboxProfileMismatch, spec.InfraRevision, m.infraRevision)
	}
	return nil
}

// Heartbeats retry accepted deletion without returning the source to service.
func (m *SandboxManager) retryFailedDeletion(meta SandboxMetadata) {
	if meta.Phase != sandboxStateDeleteFailed {
		return
	}
	id := meta.Config.Identity.SandboxUID
	m.mu.RLock()
	current := m.sandboxes[id]
	retry := current != nil && current.Config.Identity == meta.Config.Identity && current.Phase == sandboxStateDeleteFailed
	releasePaused := retry && m.releasePausedDeletes[id] == current && m.caps.AsyncReaper != nil
	m.mu.RUnlock()
	if releasePaused {
		go func() {
			_, _, _ = m.tryReleasePausedSync(context.Background(), id, current, false)
		}()
		return
	}
	if retry {
		go m.asyncDelete(context.Background(), id, current)
	}
}

func (m *SandboxManager) asyncDelete(ctx context.Context, sandboxID string, expected *SandboxMetadata) {
	_ = m.startOrJoinAsyncDelete(ctx, sandboxID, expected)
}

func (m *SandboxManager) startOrJoinAsyncDelete(ctx context.Context, sandboxID string, expected *SandboxMetadata) <-chan struct{} {
	if expected == nil {
		return nil
	}
	m.mu.Lock()
	if m.sandboxes[sandboxID] != expected {
		m.mu.Unlock()
		return nil
	}
	if m.deleteWorkers[sandboxID] == expected {
		m.deleteRetryRequested[sandboxID] = expected
		done := m.deleteDone[sandboxID]
		m.mu.Unlock()
		return done
	}
	if m.releasePausedDeletes[sandboxID] == expected && m.caps.AsyncReaper != nil {
		m.mu.Unlock()
		if _, handled, _ := m.tryReleasePausedSync(ctx, sandboxID, expected, false); handled {
			return nil
		}
		m.mu.Lock()
		if m.sandboxes[sandboxID] != expected {
			m.mu.Unlock()
			return nil
		}
		if m.deleteWorkers[sandboxID] == expected {
			m.deleteRetryRequested[sandboxID] = expected
			done := m.deleteDone[sandboxID]
			m.mu.Unlock()
			return done
		}
	}
	done := make(chan struct{})
	m.deleteWorkers[sandboxID] = expected
	m.deleteDone[sandboxID] = done
	delete(m.deleteRetryRequested, sandboxID)
	m.mu.Unlock()
	m.enqueueAsyncDeleteTask(asyncDeleteTask{
		ctx:       observability.InheritTrace(observability.DetachRequest(ctx), ctx),
		sandboxID: sandboxID,
		expected:  expected,
		done:      done,
	})
	return done
}

func (m *SandboxManager) enqueueAsyncDeleteTask(task asyncDeleteTask) {
	m.asyncDeleteMu.Lock()
	m.asyncDeleteQueue = append(m.asyncDeleteQueue, task)
	limit := m.maxAsyncDeleteWorkers
	if limit <= 0 {
		limit = defaultMaxAsyncDeleteWorkers
	}
	if m.asyncDeleteWorkers < limit {
		m.asyncDeleteWorkers++
		go m.runAsyncDeleteWorkerLoop()
	}
	m.asyncDeleteMu.Unlock()
}

func (m *SandboxManager) runAsyncDeleteWorkerLoop() {
	for {
		m.asyncDeleteMu.Lock()
		if len(m.asyncDeleteQueue) == 0 {
			m.asyncDeleteWorkers--
			m.asyncDeleteMu.Unlock()
			return
		}
		task := m.asyncDeleteQueue[0]
		m.asyncDeleteQueue[0] = asyncDeleteTask{}
		m.asyncDeleteQueue = m.asyncDeleteQueue[1:]
		if len(m.asyncDeleteQueue) == 0 {
			m.asyncDeleteQueue = nil
		}
		m.asyncDeleteMu.Unlock()
		m.runAsyncDeleteWorker(task.ctx, task.sandboxID, task.expected, task.done)
	}
}

func (m *SandboxManager) runAsyncDeleteWorker(ctx context.Context, sandboxID string, expected *SandboxMetadata, done chan struct{}) {
	ctx, cancel := context.WithTimeout(observability.InheritTrace(observability.DetachRequest(ctx), ctx), asyncDeleteAttemptTimeout)
	defer cancel()
	ctx = observability.WithIdentity(ctx, runtimeIdentity(expected.Config.Identity))
	ctx, span := observability.Start(ctx, "fastlet.delete.worker", observability.BackgroundExecutionAttr())
	var deleteErr error
	defer func() {
		observability.End(span, deleteErr)
		m.mu.Lock()
		retry := m.deleteRetryRequested[sandboxID] == expected && m.sandboxes[sandboxID] == expected
		if m.deleteRetryRequested[sandboxID] == expected {
			delete(m.deleteRetryRequested, sandboxID)
		}
		if !retry {
			if m.deleteWorkers[sandboxID] == expected {
				delete(m.deleteWorkers, sandboxID)
			}
			if done != nil && m.deleteDone[sandboxID] == done {
				delete(m.deleteDone, sandboxID)
			}
			if done != nil {
				close(done)
			}
		}
		m.mu.Unlock()
		if retry {
			m.enqueueAsyncDeleteTask(asyncDeleteTask{
				ctx:       observability.DetachRequest(ctx),
				sandboxID: sandboxID,
				expected:  expected,
				done:      done,
			})
		}
	}()
	if routeErr := m.removeRoute(ctx, expected); routeErr != nil {
		deleteErr = routeErr
		m.mu.Lock()
		if m.sandboxes[sandboxID] == expected {
			expected.Phase = sandboxStateDeleteFailed
			m.recordDiagnosticLocked(sandboxID, "error", "route", sandboxStateDeleteFailed, routeErr.Error())
		}
		m.mu.Unlock()
		klog.ErrorS(routeErr, "Fastlet Proxy route removal failed; runtime retained", "sandboxID", sandboxID)
		return
	}
	err := m.runtime.DeleteSandbox(ctx, expected.Config.Identity)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		deleteErr = err
		if m.sandboxes[sandboxID] == expected {
			expected.Phase = sandboxStateDeleteFailed
			m.recordDiagnosticLocked(sandboxID, "error", "runtime", sandboxStateDeleteFailed, err.Error())
		}
		klog.ErrorS(err, "Runtime deletion failed; retaining admission capacity for retry", "sandboxID", sandboxID)
		return
	}
	// A delayed delete from an old generation must never erase a newer
	// manager entry for the same logical Sandbox.
	if m.sandboxes[sandboxID] == expected {
		identity := expected.Config.Identity
		m.recordTombstoneLocked(fastletapi.SandboxIdentity{
			SandboxUID: sandboxID, InstanceGeneration: identity.InstanceGeneration,
			RuntimeInstanceID: identity.RuntimeInstanceID, AssignmentAttempt: identity.AssignmentAttempt,
			FastletPodUID: identity.FastletPodUID,
		})
		m.removeSandboxLocked(sandboxID)
		delete(m.runtimeMessages, sandboxID)
		m.cacheProtection.Unprotect(expected.Config.Desired.Image, fastletcache.ProtectActive)
		m.cacheProtection.ProtectHotUntil(expected.Config.Desired.Image, m.clock.Now().Add(time.Hour))
		m.recordDiagnosticLocked(sandboxID, "info", "fastlet", "deleted", "proxy route and runtime resources were deleted")
		klog.FromContext(ctx).Info("sandbox deletion completed")
	}
}

// runtimeWorkAllowedLocked fences late lifecycle callbacks while a terminal
// record is being written, and after the runtime enters cleanup or deletion.
// Callers hold m.mu; physical cleanup still waits for durable failure recording.
func (m *SandboxManager) runtimeWorkAllowedLocked(metadata *SandboxMetadata) bool {
	if metadata == nil || metadata.RecoveryRequired {
		return false
	}
	id := metadata.Config.Identity.SandboxUID
	return m.sandboxes[id] == metadata && runtimeCreatedPhase(metadata.Phase) && m.terminalFailureWorkers[id] != metadata
}

func (m *SandboxManager) preserveExitedRuntime(ctx context.Context, sandboxID string, identity fastletapi.SandboxIdentity, message string) {
	m.preserveExitedRuntimeWithObservation(ctx, sandboxID, identity, message, runtimecontract.ObservationExitedConfirmed)
}

func (m *SandboxManager) preserveExitedRuntimeWithObservation(ctx context.Context, sandboxID string, identity fastletapi.SandboxIdentity, message string, observation runtimecontract.ObservationState) {
	handler := m.caps.TerminalFailure
	if handler == nil {
		return
	}
	m.mu.Lock()
	metadata := m.sandboxes[sandboxID]
	// A durably confirmed exit may follow a capture quarantine, startup
	// recovery, or an unverified runtime-unavailable observation. Keep its
	// readiness fence until terminal failure recording succeeds.
	eligible := metadata != nil && metadata.Config.Identity == identity &&
		canPreserveConfirmedExit(metadata.Phase) &&
		m.terminalFailureWorkers[sandboxID] != metadata
	if !eligible {
		m.mu.Unlock()
		return
	}
	// Reserve the worker before durable I/O so Delete cannot remove this
	// identity and allow a replacement while its failure record is written.
	m.terminalFailureWorkers[sandboxID] = metadata
	m.cancelDataPlaneReconcileLocked(metadata)
	m.mu.Unlock()
	if err := handler.RecordTerminalFailure(ctx, identity, message); err != nil {
		klog.FromContext(ctx).Error(err, "persist exited Sandbox identity",
			"sandboxUID", sandboxID, "observation", observation)
		m.finishTerminalFailureWorker(sandboxID, metadata)
		return
	}
	m.mu.Lock()
	if m.sandboxes[sandboxID] != metadata || !canPreserveConfirmedExit(metadata.Phase) {
		m.mu.Unlock()
		m.finishTerminalFailureWorker(sandboxID, metadata)
		return
	}
	metadata.RecoveryRequired = false
	metadata.Phase = sandboxStateRuntimeFailureCleanup
	m.runtimeMessages[sandboxID] = message
	m.recordDiagnosticLocked(sandboxID, "error", "runtime", sandboxStateRuntimeFailureCleanup, message)
	m.signalReadinessChangedLocked()
	m.mu.Unlock()
	klog.FromContext(ctx).Info("recorded confirmed Sandbox exit for terminal reclamation",
		"sandboxUID", sandboxID, "observation", observation, "message", message)
	go m.cleanupTerminalFailure(sandboxID, metadata)
}

func canPreserveConfirmedExit(phase string) bool {
	return runtimeLiveRecoveryPhase(phase) || phase == sandboxStateRuntimeExited
}

// markRuntimeUnavailable transitions a live Sandbox into
// sandboxStateRuntimeUnavailable when inspection reports a non-terminal,
// unverified observation (ObservationUnknown/ObservationStarting) without
// RecoveryRequired. When suspendRoute is true it also reversibly suspends the
// proxy route so InspectSandbox, Create(READY), heartbeats, and proxy traffic
// share one coherent fence without tombstoning RouteGeneration. A failed
// suspension stays scoped to this Sandbox and is retried by heartbeats.
func (m *SandboxManager) markRuntimeUnavailable(ctx context.Context, sandboxID string, identity fastletapi.SandboxIdentity, message string, suspendRoute bool) {
	m.mu.Lock()
	metadata := m.sandboxes[sandboxID]
	if metadata == nil || metadata.Config.Identity != identity || !runtimeCreatedPhase(metadata.Phase) ||
		metadata.RecoveryRequired || m.terminalFailureWorkers[sandboxID] == metadata {
		m.mu.Unlock()
		return
	}
	m.cancelDataPlaneReconcileLocked(metadata)
	metadata.Phase = sandboxStateRuntimeUnavailable
	if message != "" {
		m.runtimeMessages[sandboxID] = message
	}
	m.recordDiagnosticLocked(sandboxID, "error", "runtime", sandboxStateRuntimeUnavailable, message)
	m.signalReadinessChangedLocked()
	m.mu.Unlock()
	if suspendRoute {
		m.suspendUnavailableRoute(ctx, sandboxID, metadata)
	}
}

// markRuntimeExited records a confirmed exit for backends without
// TerminalFailureHandler (such as containerd) so route reconciliation omits
// the exited Sandbox without revoking healthy siblings, while admission
// capacity remains charged until DeleteSandbox cleans it up. When
// withdrawRoute is true it also removes any live proxy route immediately.
func (m *SandboxManager) markRuntimeExited(ctx context.Context, sandboxID string, identity fastletapi.SandboxIdentity, message string, withdrawRoute bool) {
	m.mu.Lock()
	metadata := m.sandboxes[sandboxID]
	if metadata == nil || metadata.Config.Identity != identity || !runtimeLiveRecoveryPhase(metadata.Phase) {
		m.mu.Unlock()
		return
	}
	m.cancelDataPlaneReconcileLocked(metadata)
	metadata.RecoveryRequired = false
	metadata.Phase = sandboxStateRuntimeExited
	m.runtimeMessages[sandboxID] = message
	m.recordDiagnosticLocked(sandboxID, "error", "runtime", sandboxStateRuntimeExited, message)
	m.signalReadinessChangedLocked()
	m.mu.Unlock()
	if withdrawRoute {
		if err := m.removeRoute(ctx, metadata); err != nil {
			m.MarkProxyRouteUnavailable()
			klog.FromContext(ctx).Error(err, "cannot withdraw route for exited Sandbox", "sandboxUID", sandboxID)
		}
	}
}

func (m *SandboxManager) startTerminalFailureCleanup(sandboxID string, expected *SandboxMetadata) {
	m.mu.Lock()
	if m.sandboxes[sandboxID] != expected || expected.Phase != sandboxStateRuntimeFailureCleanup || m.terminalFailureWorkers[sandboxID] == expected {
		m.mu.Unlock()
		return
	}
	m.terminalFailureWorkers[sandboxID] = expected
	supportsDurableFailure := m.caps.TerminalFailure != nil
	m.mu.Unlock()
	if !supportsDurableFailure {
		go m.reclaimFailedActionSandbox(sandboxID, expected)
		return
	}
	go m.cleanupTerminalFailure(sandboxID, expected)
}

func (m *SandboxManager) finishTerminalFailureWorker(sandboxID string, expected *SandboxMetadata) {
	m.mu.Lock()
	if m.terminalFailureWorkers[sandboxID] == expected {
		delete(m.terminalFailureWorkers, sandboxID)
	}
	deleteAccepted := m.sandboxes[sandboxID] == expected && expected.Phase == sandboxStateTerminating
	m.mu.Unlock()
	if deleteAccepted {
		go m.asyncDelete(context.Background(), sandboxID, expected)
	}
}

func (m *SandboxManager) cleanupTerminalFailure(sandboxID string, expected *SandboxMetadata) {
	defer m.finishTerminalFailureWorker(sandboxID, expected)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if m.actionManager != nil {
		if err := m.actionManager.Delete(ctx, sandboxID); err != nil {
			klog.ErrorS(err, "best-effort Action cleanup for exited Sandbox failed", "sandboxID", sandboxID)
		}
	}
	if err := m.removeRoute(ctx, expected); err != nil {
		m.recordTerminalCleanupError(sandboxID, expected, err.Error())
		return
	}
	handler := m.caps.TerminalFailure
	if handler == nil {
		m.recordTerminalCleanupError(sandboxID, expected, "runtime cannot retain terminal failure records")
		return
	}
	if err := handler.CleanupTerminalFailure(ctx, expected.Config.Identity); err != nil {
		m.recordTerminalCleanupError(sandboxID, expected, err.Error())
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sandboxes[sandboxID] != expected || expected.Phase != sandboxStateRuntimeFailureCleanup {
		return
	}
	m.setCommitmentPhaseLocked(expected, sandboxStateRuntimeFailed)
	m.cacheProtection.Unprotect(expected.Config.Desired.Image, fastletcache.ProtectActive)
	m.cacheProtection.ProtectHotUntil(expected.Config.Desired.Image, m.clock.Now().Add(time.Hour))
	m.recordDiagnosticLocked(sandboxID, "info", "runtime", sandboxStateRuntimeFailed, "runtime resources were reclaimed; terminal identity retained for Controller acknowledgement")
	m.signalReadinessChangedLocked()
}

func (m *SandboxManager) recordTerminalCleanupError(sandboxID string, expected *SandboxMetadata, message string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sandboxes[sandboxID] != expected || expected.Phase != sandboxStateRuntimeFailureCleanup {
		return
	}
	m.recordDiagnosticLocked(sandboxID, "error", "runtime", sandboxStateRuntimeFailureCleanup, message)
	klog.ErrorS(errors.New(message), "terminal Sandbox cleanup remains pending", "sandboxID", sandboxID)
}

func (m *SandboxManager) ListImages(ctx context.Context) ([]string, error) {
	if m.caps.Cache == nil {
		return nil, ErrUnsupportedRuntime
	}
	return m.caps.Cache.ListImages(ctx)
}

func (m *SandboxManager) GetCapacity() int {
	return m.capacity
}

func (m *SandboxManager) GetSandboxStatuses(ctx context.Context) []fastletapi.SandboxStatus {
	m.mu.RLock()
	snapshots := make(map[string]SandboxMetadata, len(m.sandboxes))
	for sandboxID, metadata := range m.sandboxes {
		snapshots[sandboxID] = *metadata
	}
	proxyReady := m.routePublisher == nil || m.routeReady
	m.mu.RUnlock()
	m.retryRouteSuspensions(ctx)

	result := make([]fastletapi.SandboxStatus, 0, len(snapshots))
	for sandboxID, meta := range snapshots {
		meta, inspected, recordedMessage := m.refreshRecoveryMetadata(ctx, meta)
		m.retryFailedDeletion(meta)
		if meta.Phase == sandboxStateRuntimeFailureCleanup {
			m.mu.RLock()
			current := m.sandboxes[sandboxID]
			m.mu.RUnlock()
			if current != nil {
				m.startTerminalFailureCleanup(sandboxID, current)
			}
		}
		identity := meta.Config.Identity
		dataPlaneReady := proxyReady && routeReadyForPhase(meta.Phase)
		runtimeObservation, dataPlaneObservation := observationsForPhase(meta.Phase, dataPlaneReady)
		if recordedMessage != "" {
			runtimeObservation.Message = recordedMessage
		}
		runtimeObservation, dataPlaneObservation = m.applyInspectedObservation(
			ctx, sandboxID, identity, inspected, recordedMessage, proxyReady, runtimeObservation, dataPlaneObservation,
		)
		dataPlaneReady = proxyReady && !meta.RecoveryRequired && dataPlaneObservation.State == fastletapi.DataPlaneStateReady
		runtimeObservation, dataPlaneObservation = applyRecoveryObservation(&meta, runtimeObservation, dataPlaneObservation)
		m.mu.RLock()
		activeCheckpointUID := m.activeCheckpointUIDLocked(identity)
		m.mu.RUnlock()
		result = append(result, fastletapi.SandboxStatus{
			SandboxID:           sandboxID,
			InstanceGeneration:  identity.InstanceGeneration,
			RuntimeInstanceID:   identity.RuntimeInstanceID,
			AssignmentAttempt:   identity.AssignmentAttempt,
			RouteGeneration:     identity.RouteGeneration,
			AcceptedGeneration:  meta.AcceptedGeneration,
			AppliedGeneration:   meta.AppliedGeneration,
			Runtime:             runtimeObservation,
			DataPlane:           dataPlaneObservation,
			InfraComponents:     apiInfraDiagnostics(meta.InfraDiagnostics, meta.InfraServices, identity.RouteGeneration, dataPlaneReady),
			ActionBindings:      append([]fastletapi.ActionBindingStatus(nil), meta.ActionBindingStatuses...),
			ActiveCheckpointUID: activeCheckpointUID,
			CreatedAt:           meta.CreatedAt,
		})
	}

	return result
}

func (m *SandboxManager) applyInspectedObservation(
	ctx context.Context,
	sandboxID string,
	identity fastletapi.SandboxIdentity,
	inspected *runtimecontract.Sandbox,
	recordedMessage string,
	proxyReady bool,
	runtimeObs fastletapi.RuntimeObservation,
	dataPlaneObs fastletapi.DataPlaneObservation,
) (fastletapi.RuntimeObservation, fastletapi.DataPlaneObservation) {
	if inspected == nil {
		return runtimeObs, dataPlaneObs
	}
	obs := inspected.Observation
	if runtimeObs.State != fastletapi.RuntimeStateFailed || recordedMessage == "" {
		if obs.Message != "" {
			runtimeObs.Message = obs.Message
		} else if obs.State != "" {
			runtimeObs.Message = string(obs.State)
		}
	}
	if obs.Terminal() && (runtimeObs.State == fastletapi.RuntimeStateReady || runtimeObs.State == fastletapi.RuntimeStateUnavailable) {
		runtimeObs.State = fastletapi.RuntimeStateFailed
		dataPlaneObs.State = fastletapi.DataPlaneStateFailed
		dataPlaneObs.Message = "runtime reported stopped"
		exitMsg := confirmedExitMessage(obs.Message)
		if m.caps.TerminalFailure != nil {
			m.preserveExitedRuntimeWithObservation(ctx, sandboxID, identity, exitMsg, obs.State)
		} else {
			m.markRuntimeExited(ctx, sandboxID, identity, exitMsg, true)
		}
		return runtimeObs, dataPlaneObs
	}
	if runtimeObs.State == fastletapi.RuntimeStateUnavailable && !inspected.RecoveryRequired && obs.VerifiedRunning() {
		if phase, promoted := m.promoteUnavailableToReady(ctx, sandboxID, identity); promoted {
			runtimeObs, dataPlaneObs = observationsForPhase(phase, proxyReady && routeReadyForPhase(phase))
			if obs.Message != "" {
				runtimeObs.Message = obs.Message
			} else {
				runtimeObs.Message = string(obs.State)
			}
			return runtimeObs, dataPlaneObs
		}
	}
	if runtimeObs.State == fastletapi.RuntimeStateReady && !obs.VerifiedRunning() {
		// When RecoveryRequired is active, LiveRecovery owns the readiness
		// fence and route suspension; do not overwrite the phase.
		if !inspected.RecoveryRequired {
			msg := obs.Message
			if msg == "" {
				msg = string(obs.State)
			}
			m.markRuntimeUnavailable(ctx, sandboxID, identity, msg, true)
		}
		runtimeObs.State = fastletapi.RuntimeStateUnavailable
		dataPlaneObs.State = fastletapi.DataPlaneStateUnavailable
		if dataPlaneObs.Message == "" {
			dataPlaneObs.Message = "runtime observation is not verified running"
		}
	}
	return runtimeObs, dataPlaneObs
}

// promoteUnavailableToReady transitions a recovered Sandbox out of
// sandboxStateRuntimeUnavailable once live inspection proves
// ObservationRunningVerified, resuming normal Infra, route, and Action
// readiness reconciliation.
func (m *SandboxManager) promoteUnavailableToReady(ctx context.Context, sandboxID string, identity fastletapi.SandboxIdentity) (string, bool) {
	m.mu.Lock()
	metadata := m.sandboxes[sandboxID]
	if metadata == nil || metadata.Config.Identity != identity || metadata.Phase != sandboxStateRuntimeUnavailable ||
		metadata.RecoveryRequired || m.terminalFailureWorkers[sandboxID] == metadata {
		m.mu.Unlock()
		return "", false
	}
	delete(m.runtimeMessages, sandboxID)
	startDataPlane := false
	dataPlaneReady := false
	switch {
	case m.infraManager != nil:
		metadata.Phase = sandboxStateInfraPending
		startDataPlane = true
	case m.routePublisher != nil:
		metadata.Phase = sandboxStateRoutePending
		startDataPlane = true
	case m.actionManager != nil && m.actionManager.Required():
		metadata.Phase = sandboxStateActionPending
		dataPlaneReady = true
	default:
		metadata.Phase = sandboxStateRunning
		dataPlaneReady = true
	}
	phase := metadata.Phase
	m.recordDiagnosticLocked(sandboxID, "info", "runtime", phase, "recovered Sandbox became verified running; resuming readiness reconciliation")
	m.signalReadinessChangedLocked()
	m.mu.Unlock()

	m.recordActionHook(ctx, metadata, actionapi.LifecycleHookRuntimeReady, 1)
	if dataPlaneReady {
		m.recordActionHook(ctx, metadata, actionapi.LifecycleHookDataPlaneReady, 2)
	}
	if startDataPlane {
		m.startDataPlaneReconcile(ctx, metadata, m.clock.Now())
	}
	return phase, true
}

func (m *SandboxManager) probeRuntime(ctx context.Context) CapabilityReport {
	if m.probe == nil {
		return CapabilityReport{
			Runtime:     apiv1alpha2.RuntimeName(m.runtimeName),
			ProfileHash: m.runtimeProfileHash,
			State:       runtimecatalog.CapabilityDegraded,
			Reason:      "RuntimeProbeMissing",
			Message:     "runtime capability probe is not configured",
		}
	}
	return m.probe(ctx)
}

const defaultVolumeProbeTimeout = 2 * time.Second

type volumeProbeFlight struct {
	done     chan struct{}
	probeCtx context.Context
	timedOut atomic.Bool
	report   volumecontract.CapabilityReport
}

func (m *SandboxManager) volumeProbeWaitTimeout() time.Duration {
	if m.volumeProbeTimeout > 0 {
		return m.volumeProbeTimeout
	}
	return defaultVolumeProbeTimeout
}

// probeVolume runs the optional VolumeDriver probe asynchronously behind a
// single-flight guard so uninterruptible NFS/FUSE syscalls cannot block
// Fastlet heartbeats or pile up goroutines.
func (m *SandboxManager) probeVolume(ctx context.Context) (volumecontract.CapabilityReport, bool) {
	if m.volumeProbe == nil {
		return volumecontract.CapabilityReport{}, false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if m.volumeProbeBounded {
		return m.volumeProbe(ctx), true
	}
	timeout := m.volumeProbeWaitTimeout()

	m.volumeProbeMu.Lock()
	if flight := m.volumeProbeFlight; flight != nil {
		m.volumeProbeMu.Unlock()
		if flight.timedOut.Load() {
			return volumecontract.CapabilityReport{
				State:   volumecontract.CapabilityDegraded,
				Reason:  "VolumeProbeTimedOut",
				Message: "previous volume backend readiness probe is still blocked",
			}, true
		}
		return m.waitVolumeProbeFlight(ctx, flight, timeout), true
	}
	probeCtx, probeCancel := context.WithTimeout(context.Background(), timeout)
	flight := &volumeProbeFlight{done: make(chan struct{}), probeCtx: probeCtx}
	m.volumeProbeFlight = flight
	m.volumeProbeMu.Unlock()

	go func() {
		defer probeCancel()
		flight.report = m.volumeProbe(probeCtx)
		close(flight.done)
		m.volumeProbeMu.Lock()
		if m.volumeProbeFlight == flight {
			m.volumeProbeFlight = nil
		}
		m.volumeProbeMu.Unlock()
	}()

	return m.waitVolumeProbeFlight(ctx, flight, timeout), true
}

func (m *SandboxManager) waitVolumeProbeFlight(
	ctx context.Context,
	flight *volumeProbeFlight,
	timeout time.Duration,
) volumecontract.CapabilityReport {
	select {
	case <-flight.done:
		return flight.report
	case <-flight.probeCtx.Done():
		select {
		case <-flight.done:
			return flight.report
		default:
		}
		if errors.Is(flight.probeCtx.Err(), context.DeadlineExceeded) {
			flight.timedOut.Store(true)
		}
		return volumecontract.CapabilityReport{
			State:   volumecontract.CapabilityDegraded,
			Reason:  "VolumeProbeTimedOut",
			Message: fmt.Sprintf("volume backend readiness probe timed out after %s: %v", timeout, flight.probeCtx.Err()),
		}
	case <-ctx.Done():
		select {
		case <-flight.done:
			return flight.report
		default:
		}
		return volumecontract.CapabilityReport{
			State:   volumecontract.CapabilityDegraded,
			Reason:  "VolumeProbeCanceled",
			Message: fmt.Sprintf("volume backend readiness probe wait canceled: %v", ctx.Err()),
		}
	}
}

// VolumeStatus probes the optional VolumeDriver readiness independently of the
// core runtime probe so degraded storage never crash-loops Fastlet or blocks
// non-volume sandboxes.
func (m *SandboxManager) VolumeStatus(ctx context.Context) (state, reason string, configured, ready bool) {
	report, ok := m.probeVolume(ctx)
	if !ok {
		return "", "", false, false
	}
	return string(report.State), report.Reason, true, report.Ready()
}

func (m *SandboxManager) RuntimeDiagnostics(ctx context.Context) fastletapi.RuntimeDiagnostics {
	report := m.probeRuntime(ctx)
	infraRevision, infraReady, _, infraMessage := m.InfraStatus()
	infraState := "Preparing"
	if infraReady {
		infraState = string(apiv1alpha2.InfraComponentReady)
	}
	diag := fastletapi.RuntimeDiagnostics{
		RuntimeProfileHash: m.runtimeProfileHash,
		InfraRevision:      infraRevision, InfraState: infraState, InfraMessage: infraMessage,
		State:   string(report.State),
		Reason:  report.Reason,
		Message: report.Message,
	}
	if volReport, ok := m.probeVolume(ctx); ok {
		diag.VolumeDriver = string(volReport.Driver)
		diag.VolumeState = string(volReport.State)
		diag.VolumeReason = volReport.Reason
		diag.VolumeMessage = volReport.Message
	}
	return diag
}

const (
	// DefaultNodeRuntimeHealthInterval bounds detection latency for a
	// firecracker-runtime DaemonSet preStop drain marker or socket outage.
	DefaultNodeRuntimeHealthInterval = time.Second
	nodeRuntimeHealthProbeTimeout    = 2 * time.Second
)

func (m *SandboxManager) NodeRuntimeStatus() (unavailable bool, reason string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.nodeRuntimeUnavailable, m.nodeRuntimeReason
}

// CheckNodeRuntimeHealth probes node-level runtime dependencies and updates
// the admission fence for new unpinned creates without flipping runtimeReady,
// keeping existing VM operations and LocalOnly resumes operational.
func (m *SandboxManager) CheckNodeRuntimeHealth(ctx context.Context) bool {
	if m.caps.NodeRuntimeHealth == nil {
		return true
	}
	probeCtx, cancel := context.WithTimeout(ctx, nodeRuntimeHealthProbeTimeout)
	err := m.caps.NodeRuntimeHealth.CheckNodeRuntimeHealth(probeCtx)
	cancel()

	unavailable := err != nil
	reason := ""
	if err != nil {
		reason = err.Error()
	}

	m.mu.Lock()
	changed := m.nodeRuntimeUnavailable != unavailable
	m.nodeRuntimeUnavailable = unavailable
	m.nodeRuntimeReason = reason
	m.mu.Unlock()

	if changed {
		if unavailable {
			klog.InfoS("node runtime dependencies became unavailable; fencing new unpinned creates", "reason", reason)
		} else {
			klog.InfoS("node runtime dependencies recovered; reopening unpinned creates")
		}
	}
	return !unavailable
}

// RunNodeRuntimeHealthMonitor periodically checks node-level runtime health
// until ctx is canceled.
func (m *SandboxManager) RunNodeRuntimeHealthMonitor(ctx context.Context, interval time.Duration) {
	if m.caps.NodeRuntimeHealth == nil {
		return
	}
	if interval <= 0 {
		interval = DefaultNodeRuntimeHealthInterval
	}
	m.CheckNodeRuntimeHealth(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.CheckNodeRuntimeHealth(ctx)
		}
	}
}

func (m *SandboxManager) FastletPodUID() string {
	return m.fastletPodUID
}

func (m *SandboxManager) cancelLifecycleWorkersForShutdown() []chan struct{} {
	m.mu.Lock()
	m.closing = true
	total := len(m.dataPlaneWorkers) + len(m.imageBootWorkers)
	cancels := make([]context.CancelFunc, 0, total)
	doneChannels := make([]chan struct{}, 0, total)
	for uid, worker := range m.dataPlaneWorkers {
		delete(m.dataPlaneWorkers, uid)
		if worker.cancel != nil {
			cancels = append(cancels, worker.cancel)
		}
		if worker.done != nil {
			doneChannels = append(doneChannels, worker.done)
		}
	}
	for uid, worker := range m.imageBootWorkers {
		delete(m.imageBootWorkers, uid)
		if worker.cancel != nil {
			cancels = append(cancels, worker.cancel)
		}
		if worker.done != nil {
			doneChannels = append(doneChannels, worker.done)
		}
	}
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return doneChannels
}

// Close cancels manager-owned background tasks for shutdown and waits up to
// their bounded grace periods for in-flight lifecycle, publishing, and reaper
// workers to unwind concurrently. The runtime driver lifecycle is owned by the
// process assembly layer, not SandboxManager.
func (m *SandboxManager) Close() error {
	lifecycleWorkers := m.cancelLifecycleWorkersForShutdown()
	publishingWorkers := m.cancelPublishingTasksForShutdown()
	reaperWorkers := m.activeReaperDoneChannels()
	waitShutdown := func(kind string, channels []chan struct{}, timeout time.Duration) {
		if !waitDoneChannelsWithTimeout(channels, timeout) {
			klog.Warningf("Fastlet shutdown timed out waiting for %d active %s worker(s) after %s", len(channels), kind, timeout)
		}
	}
	var wg sync.WaitGroup
	if len(lifecycleWorkers) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			waitShutdown("lifecycle", lifecycleWorkers, reapShutdownGraceTimeout)
		}()
	}
	if len(publishingWorkers) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			waitShutdown("publishing", publishingWorkers, snapshotShutdownGraceTimeout)
		}()
	}
	if len(reaperWorkers) > 0 {
		waitShutdown("reaper", reaperWorkers, reapShutdownGraceTimeout)
	}
	wg.Wait()
	return nil
}
