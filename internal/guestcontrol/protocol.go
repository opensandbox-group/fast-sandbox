package guestcontrol

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"
)

const (
	Protocol        = "fsb-freeze-v1"
	MaxRequestBytes = 16384

	defaultRequestDeadline        = 5 * time.Second
	mountVolumesRequestDeadline   = 30 * time.Second
	quiesceVolumesRequestDeadline = 15 * time.Second
	optimizePauseMinDeadline      = 30 * time.Second
	optimizePauseDeadlineMargin   = 5 * time.Second
	maxOptimizePauseDeadline      = 5 * time.Minute
	maxVolumeFreezeLease          = time.Minute
	maxThawedVolumeOps            = 64
	// Leave headroom inside quiesceVolumesRequestDeadline so a barrier timeout
	// encodes its structured JSON error before the socket deadline expires.
	defaultOptimizeBarrierTimeout = quiesceVolumesRequestDeadline - 2*time.Second

	methodCapabilities   = "capabilities"
	methodFreeze         = "freeze"
	methodThaw           = "thaw"
	methodStatus         = "status"
	methodSetTime        = "settime"
	methodMountVolumes   = "mount_volumes"
	methodQuiesceVolumes = "quiesce_volumes"

	// MethodOptimizePause and MethodUnfreezeWorkloads are advertised in
	// capabilities.SupportedMethods for OSEP-0039 pre-pause memory reclaim.
	MethodOptimizePause     = "optimize_pause"
	MethodUnfreezeWorkloads = "unfreeze_workloads"
	methodOptimizePause     = MethodOptimizePause
	methodUnfreezeWorkloads = MethodUnfreezeWorkloads
)

type VolumeMountTarget struct {
	MountPath string `json:"mountPath"`
	SubPath   string `json:"subPath,omitempty"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

type VolumeSpec struct {
	FSUUID        string              `json:"fsUuid"`
	ReadOnly      bool                `json:"readOnly,omitempty"`
	NeedsRecovery bool                `json:"needsRecovery,omitempty"`
	Mounts        []VolumeMountTarget `json:"mounts"`
}

type VolumeQuiesceAction string

const (
	VolumeQuiesceFreeze  VolumeQuiesceAction = "freeze"
	VolumeQuiesceThaw    VolumeQuiesceAction = "thaw"
	VolumeQuiesceUnmount VolumeQuiesceAction = "unmount"
)

// VolumeQuiesceResult reports writable volume recovery requirements from
// quiesce_volumes(unmount) when busy mounts fall back to FIFREEZE + MNT_DETACH
// instead of completing a clean ext4 unmount.
type VolumeQuiesceResult struct {
	NeedsRecoveryVolumes   []string
	VolumeRecoveryRequired bool
	BusyMountDiagnostics   []string
}

// PauseOptimizeOptions configures per-step timeout budgets (in milliseconds)
// for guest-side pre-pause memory reclamation. Zero disables an individual
// step; omitting the struct on the wire applies Full checkpoint defaults.
type PauseOptimizeOptions struct {
	FreezeWorkloadsMs int64 `json:"freezeWorkloadsMs,omitempty"`
	FreezeLeaseMs     int64 `json:"freezeLeaseMs,omitempty"`
	SyncRootfsMs      int64 `json:"syncRootfsMs,omitempty"`
	TrimRootfsMs      int64 `json:"trimRootfsMs,omitempty"`
	DropCachesMs      int64 `json:"dropCachesMs,omitempty"`
	CompactMemoryMs   int64 `json:"compactMemoryMs,omitempty"`
	IsDiffSnapshot    bool  `json:"isDiffSnapshot,omitempty"`
}

// OptimizeStepResult reports the outcome and latency of one guest reclaim step.
type OptimizeStepResult struct {
	Step       string `json:"step"`
	Outcome    string `json:"outcome"`
	DurationMs int64  `json:"durationMs,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

// GuestMemoryStats captures selected /proc/meminfo counters in KiB before and
// after optimize_pause so the host can guide Free Page Reporting wait loops.
type GuestMemoryStats struct {
	MemTotalKiB  uint64 `json:"memTotalKiB,omitempty"`
	MemFreeKiB   uint64 `json:"memFreeKiB,omitempty"`
	CachedKiB    uint64 `json:"cachedKiB,omitempty"`
	AnonPagesKiB uint64 `json:"anonPagesKiB,omitempty"`
	SlabKiB      uint64 `json:"slabKiB,omitempty"`
	SReclaimKiB  uint64 `json:"sReclaimableKiB,omitempty"`
}

// Request is a single-line JSON record on a stream authenticated as the host.
// Capabilities discovers the agent epoch; other operations must echo that
// epoch. Freeze-family methods additionally fence on generation and
// operation ID.
type Request struct {
	Protocol    string `json:"protocol"`
	Method      string `json:"method"`
	Epoch       string `json:"epoch,omitempty"`
	Generation  uint64 `json:"generation,omitempty"`
	OperationID string `json:"operationId,omitempty"`
	LeaseMillis int64  `json:"leaseMillis,omitempty"`
	// TimeUnixNano carries the host CLOCK_REALTIME reading for settime.
	TimeUnixNano            int64                 `json:"timeUnixNano,omitempty"`
	Volumes                 []VolumeSpec          `json:"volumes,omitempty"`
	ExpectEntrypointRestart bool                  `json:"expectEntrypointRestart,omitempty"`
	QuiesceAction           VolumeQuiesceAction   `json:"quiesceAction,omitempty"`
	Optimize                *PauseOptimizeOptions `json:"optimize,omitempty"`
}
type Response struct {
	HelperVersion  string `json:"helperVersion,omitempty"`
	ProtectedMount string `json:"protectedMount,omitempty"`
	Filesystem     string `json:"filesystem,omitempty"`
	Protocol       string `json:"protocol"`
	Epoch          string `json:"epoch"`
	MaxLeaseMillis int64  `json:"maxLeaseMillis"`
	Generation     uint64 `json:"generation,omitempty"`
	State          State  `json:"state,omitempty"`
	CleanupPending bool   `json:"cleanupPending"`
	Error          string `json:"error,omitempty"`
	Failure        string `json:"failure,omitempty"`
	// TimeUnixNano echoes the guest CLOCK_REALTIME reading after settime.
	TimeUnixNano int64 `json:"timeUnixNano,omitempty"`
	// NeedsRecoveryVolumes lists canonical lowercase fsUuids of writable volumes
	// that hit EBUSY during quiesce_volumes(unmount) and fell back to FIFREEZE +
	// MNT_DETACH without a clean ext4 unmount.
	NeedsRecoveryVolumes []string `json:"needsRecoveryVolumes,omitempty"`
	// VolumeRecoveryRequired reports that at least one writable volume fell back
	// to FIFREEZE + MNT_DETACH without a resolved fsUuid, requiring all attached
	// RWO volumes to be flagged for recovery.
	VolumeRecoveryRequired bool `json:"volumeRecoveryRequired,omitempty"`
	// BusyMountDiagnostics lists bounded best-effort guest process/mount holder
	// summaries for writable mounts that remained EBUSY after retries.
	BusyMountDiagnostics []string             `json:"busyMountDiagnostics,omitempty"`
	SupportedMethods     []string             `json:"supportedMethods,omitempty"`
	MemoryBefore         *GuestMemoryStats    `json:"memoryBefore,omitempty"`
	MemoryAfter          *GuestMemoryStats    `json:"memoryAfter,omitempty"`
	WorkloadsFrozen      bool                 `json:"workloadsFrozen,omitempty"`
	FrozenCgroup         string               `json:"frozenCgroup,omitempty"`
	FPRFlushed           bool                 `json:"fprFlushed,omitempty"`
	OptimizeSteps        []OptimizeStepResult `json:"optimizeSteps,omitempty"`
}

// SupportsMethod reports whether a capabilities response advertises method.
func (r Response) SupportsMethod(method string) bool {
	return slices.Contains(r.SupportedMethods, method)
}

// Service binds each generation to a unique operation ID.
// Callers provide transport authentication, source incarnation fencing, and restart reconciliation.
type Service struct {
	helperVersion          string
	mu                     sync.Mutex
	manager                *Manager
	epoch                  string
	generation             uint64
	operationID            string
	volumes                *volumeState
	workloadFreeze         *workloadFreezeState
	optimizeMu             sync.Mutex
	optimizeDone           chan struct{}
	freezePending          int
	volThawEpoch           uint64
	volThawedOps           map[string]struct{}
	volThawedOrder         []string
	volThawNotify          chan struct{}
	optimizePauseFn        func(PauseOptimizeOptions, uint64, string, *sync.WaitGroup) (optimizePauseResult, error)
	unfreezeWorkloadsFn    func(string) error
	optimizeBarrierTimeout time.Duration
}

type admissionEpochs struct {
	workloadThaw uint64
	volumeThaw   uint64
}

var errVolumeFreezeSuperseded = errors.New("volume freeze superseded by concurrent thaw")

func NewService(manager *Manager) (*Service, error) {
	if manager == nil {
		return nil, errors.New("manager required")
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	version, err := helperExecutableVersion()
	if err != nil {
		return nil, err
	}
	wf := newWorkloadFreezeState()
	return &Service{
		manager:        manager,
		epoch:          hex.EncodeToString(nonce[:]),
		helperVersion:  version,
		volumes:        newVolumeState(),
		workloadFreeze: wf,
		optimizePauseFn: func(opts PauseOptimizeOptions, attemptEpoch uint64, opID string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
			return runOptimizePause(wf, opts, attemptEpoch, opID, bgWG)
		},
		optimizeBarrierTimeout: defaultOptimizeBarrierTimeout,
	}, nil
}

// Close releases retained volume descriptors and cancels any pending volume or
// workload auto-thaw timers when the service exits.
func (s *Service) Close() {
	s.recordVolumeThaw("")
	if s.workloadFreeze != nil {
		s.workloadFreeze.close()
	}
	if s.volumes != nil {
		s.volumes.close()
	}
}

var helperExecutableVersion = sync.OnceValues(func() (string, error) {
	// Fingerprint the running executable, independently of the wire protocol.
	// Linux exposes the loaded inode even if a deployment replaced its path.
	file, err := os.Open("/proc/self/exe")
	if err != nil {
		if runtime.GOOS == "linux" {
			return "", err
		}
		path, pathErr := os.Executable()
		if pathErr != nil {
			return "", pathErr
		}
		file, err = os.Open(path)
	}
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), nil
})

func (s *Service) baseResponse(generation uint64) Response {
	out := Response{HelperVersion: s.helperVersion, Protocol: Protocol, Epoch: s.epoch, Generation: generation, MaxLeaseMillis: s.manager.maxLease.Milliseconds()}
	if identity, ok := s.manager.fs.(interface{ ProtectionIdentity() (string, string) }); ok {
		out.ProtectedMount, out.Filesystem = identity.ProtectionIdentity()
	}
	return out
}

func (s *Service) currentWorkloadThawEpoch() uint64 {
	if s.workloadFreeze == nil {
		return 0
	}
	return s.workloadFreeze.currentThawEpoch()
}

func (s *Service) currentVolumeThawEpoch() uint64 {
	s.optimizeMu.Lock()
	defer s.optimizeMu.Unlock()
	return s.volThawEpoch
}

func (s *Service) currentAdmissionEpochs() admissionEpochs {
	return admissionEpochs{
		workloadThaw: s.currentWorkloadThawEpoch(),
		volumeThaw:   s.currentVolumeThawEpoch(),
	}
}

func (s *Service) Handle(r Request) Response {
	return s.handleWithEpochs(r, s.currentAdmissionEpochs())
}

func (s *Service) handleWithEpochs(r Request, admitted admissionEpochs) Response {
	// Dispatch optimize_pause and unfreeze_workloads before acquiring s.mu so
	// slow syncfs/compaction never blocks capabilities/status/thaw or races
	// with freeze generation.
	if r.Protocol == Protocol {
		switch r.Method {
		case methodOptimizePause:
			return s.handleOptimizePauseRequest(r, admitted.workloadThaw)
		case methodUnfreezeWorkloads:
			return s.handleUnfreezeWorkloadsRequest(r)
		}
	}
	s.mu.Lock()
	out := s.baseResponse(s.generation)
	fail := func(message string) Response { out.Error = message; return out }
	if r.Protocol != Protocol {
		s.mu.Unlock()
		return fail("unsupported protocol")
	}
	if r.Method == methodCapabilities {
		out.SupportedMethods = []string{MethodOptimizePause, MethodUnfreezeWorkloads}
		s.mu.Unlock()
		return out
	}
	if r.Epoch != s.epoch {
		s.mu.Unlock()
		return fail("agent epoch mismatch")
	}
	// Volume operations serialize on s.volumes.opMu instead of holding s.mu so
	// slow e2fsck/mount/freeze calls never starve 5s capabilities, settime, or
	// rootfs freeze/status/thaw RPCs.
	switch r.Method {
	case methodMountVolumes:
		s.mu.Unlock()
		if err := s.handleMountVolumes(r); err != nil {
			return fail(err.Error())
		}
		return out
	case methodQuiesceVolumes:
		s.mu.Unlock()
		res, err := s.handleQuiesceVolumes(r, admitted.volumeThaw)
		out.NeedsRecoveryVolumes = res.NeedsRecoveryVolumes
		out.VolumeRecoveryRequired = res.VolumeRecoveryRequired
		out.BusyMountDiagnostics = res.BusyMountDiagnostics
		if err != nil {
			return fail(err.Error())
		}
		return out
	}
	defer s.mu.Unlock()
	// settime returns before the rootfs freeze generation/operation fencing
	// below; every other method must be classified by stateMachineMethod.
	if r.Method == methodSetTime {
		if r.TimeUnixNano <= 0 {
			return fail("positive timeUnixNano required")
		}
		if err := setTimeClock(time.Unix(0, r.TimeUnixNano)); err != nil {
			return fail("set realtime clock: " + err.Error())
		}
		out.TimeUnixNano = time.Now().UnixNano()
		return out
	}
	if !stateMachineMethod(r.Method) {
		return fail("unknown method")
	}
	return s.handleStateMachineLocked(r, out, fail)
}

func (s *Service) handleStateMachineLocked(r Request, out Response, fail func(string) Response) Response {
	if r.Generation == 0 || r.OperationID == "" || len(r.OperationID) > 128 {
		return fail("generation and operation ID required")
	}
	if r.Generation < s.generation {
		return fail("stale generation")
	}
	if r.Generation == s.generation && r.OperationID != s.operationID {
		return fail("operation ID mismatch")
	}
	if r.Method == methodFreeze && (r.LeaseMillis <= 0 || r.LeaseMillis > s.manager.maxLease.Milliseconds()) {
		return fail("invalid lease")
	}
	if r.Method != methodFreeze && r.LeaseMillis != 0 {
		return fail("lease only allowed on freeze")
	}
	var state Status
	var err error
	switch r.Method {
	case methodFreeze:
		state, err = s.manager.Freeze(r.Generation, time.Duration(r.LeaseMillis)*time.Millisecond)
	case methodThaw:
		state, err = s.manager.Thaw(r.Generation)
	case methodStatus:
		state, err = s.manager.Status(r.Generation)
	}
	if err != nil {
		return fail(err.Error())
	}
	if r.Generation > s.generation {
		s.generation = r.Generation
		s.operationID = r.OperationID
	}
	out.Generation = state.Generation
	out.State = state.State
	out.CleanupPending = state.CleanupPending
	if state.Failure != nil {
		out.Failure = state.Failure.Error()
	}
	return out
}

// ServeOne rejects malformed or oversized frames before executing any mutation.
// The transport must enforce deadlines and limit concurrent connections.
func (s *Service) ServeOne(reader io.Reader, writer io.Writer) error {
	return s.serveOneWithEpochs(reader, writer, s.currentAdmissionEpochs())
}

func (s *Service) serveOneWithEpochs(reader io.Reader, writer io.Writer, admitted admissionEpochs) error {
	// Read byte by byte to avoid waiting for EOF on an active connection.
	// Requests are intentionally small, with one operation per connection.
	frame := make([]byte, 0, 256)
	var b [1]byte
	for len(frame) <= MaxRequestBytes {
		if _, err := io.ReadFull(reader, b[:]); err != nil {
			return err
		}
		if b[0] == '\n' {
			break
		}
		frame = append(frame, b[0])
	}
	if len(frame) > MaxRequestBytes {
		return errors.New("request too large")
	}
	var req Request
	// Reject unknown fields so protocol version mismatches fail safely.
	dec := json.NewDecoder(bytes.NewReader(frame))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("expected one JSON request")
	}
	// Extend the initial 5s transport deadline before Handle acquires s.mu so
	// multi-drive mount_volumes, quiesce_volumes, and optimize_pause do not time out mid-call.
	if req.Protocol == Protocol {
		if err := extendRequestDeadline(req, reader, writer); err != nil {
			return err
		}
	}
	return json.NewEncoder(writer).Encode(s.handleWithEpochs(req, admitted))
}

type deadlineSetter interface {
	SetDeadline(time.Time) error
}

func extendRequestDeadline(req Request, reader io.Reader, writer io.Writer) error {
	var timeout time.Duration
	switch req.Method {
	case methodMountVolumes:
		timeout = mountVolumesRequestDeadline
	case methodQuiesceVolumes:
		timeout = quiesceVolumesRequestDeadline
	case methodOptimizePause:
		timeout = optimizePauseRequestDeadline(req.Optimize)
	default:
		return nil
	}
	deadline := time.Now().Add(timeout)
	var err error
	if ds, ok := writer.(deadlineSetter); ok {
		err = ds.SetDeadline(deadline)
	} else if ds, ok := reader.(deadlineSetter); ok {
		err = ds.SetDeadline(deadline)
	}
	if err != nil && !errors.Is(err, os.ErrNoDeadline) {
		return err
	}
	return nil
}

func optimizePauseRequestDeadline(raw *PauseOptimizeOptions) time.Duration {
	timeout := optimizePauseMinDeadline
	if opts, err := normalizePauseOptimizeOptions(raw); err == nil {
		var sumMs int64
		for _, stepMs := range []int64{
			opts.FreezeWorkloadsMs,
			opts.SyncRootfsMs,
			opts.TrimRootfsMs,
			opts.DropCachesMs,
			opts.CompactMemoryMs,
		} {
			if stepMs > 0 {
				if sumMs > (1<<40)-stepMs {
					sumMs = 1 << 40
					break
				}
				sumMs += stepMs
			}
		}
		if candidate := time.Duration(sumMs)*time.Millisecond + optimizePauseDeadlineMargin; candidate > timeout {
			timeout = candidate
		}
	}
	if timeout > maxOptimizePauseDeadline {
		timeout = maxOptimizePauseDeadline
	}
	return timeout
}

func (s *Service) handleMountVolumes(r Request) error {
	if r.Generation != 0 || r.OperationID != "" || r.LeaseMillis != 0 || r.TimeUnixNano != 0 || r.QuiesceAction != "" || r.Optimize != nil {
		return errors.New("unexpected fields on mount_volumes request")
	}
	return s.volumes.mountVolumes(r.Volumes, r.ExpectEntrypointRestart)
}

func (s *Service) handleQuiesceVolumes(r Request, admittedVolumeThawEpoch uint64) (VolumeQuiesceResult, error) {
	if r.Generation != 0 || r.TimeUnixNano != 0 || len(r.Volumes) != 0 || r.ExpectEntrypointRestart || len(r.OperationID) > 128 || r.Optimize != nil {
		return VolumeQuiesceResult{}, errors.New("unexpected fields on quiesce_volumes request")
	}
	if r.QuiesceAction == VolumeQuiesceUnmount && r.OperationID != "" {
		return VolumeQuiesceResult{}, errors.New("operationId only allowed on freeze/thaw")
	}
	var freezeFence func() error
	if r.QuiesceAction == VolumeQuiesceFreeze {
		if r.LeaseMillis < 0 || r.LeaseMillis > maxVolumeFreezeLease.Milliseconds() {
			return VolumeQuiesceResult{}, errors.New("invalid lease")
		}
		if err := s.beginVolumeFreezeBarrier(admittedVolumeThawEpoch, r.OperationID); err != nil {
			return VolumeQuiesceResult{}, err
		}
		defer s.endVolumeFreezeBarrier()
		freezeFence = func() error {
			return s.checkVolumeFreezeAllowed(admittedVolumeThawEpoch, r.OperationID)
		}
	}
	return s.volumes.quiesceVolumesWithFence(r.QuiesceAction, r.LeaseMillis, r.OperationID, freezeFence, s.recordVolumeThaw)
}

func (s *Service) handleOptimizePauseRequest(r Request, attemptEpoch uint64) Response {
	// Read only immutable Service fields and leave Generation zero so concurrent
	// freeze state transitions do not race under -race.
	out := s.baseResponse(0)
	fail := func(message string) Response { out.Error = message; return out }
	if r.Epoch != s.epoch {
		return fail("agent epoch mismatch")
	}
	if r.Generation != 0 || len(r.OperationID) > 128 || r.LeaseMillis != 0 || r.TimeUnixNano != 0 ||
		len(r.Volumes) != 0 || r.ExpectEntrypointRestart || r.QuiesceAction != "" {
		return fail("unexpected fields on optimize_pause request")
	}
	opts, err := normalizePauseOptimizeOptions(r.Optimize)
	if err != nil {
		return fail(err.Error())
	}

	s.optimizeMu.Lock()
	if s.optimizeDone != nil {
		s.optimizeMu.Unlock()
		return fail("optimize already in progress")
	}
	if s.freezePending > 0 || (s.volumes != nil && s.volumes.hasFrozenVolumes()) {
		s.optimizeMu.Unlock()
		return fail("volumes are freezing or frozen")
	}
	done := make(chan struct{})
	s.optimizeDone = done
	s.optimizeMu.Unlock()

	var bgWG sync.WaitGroup
	asyncRelease := false
	defer func() {
		if asyncRelease {
			go func() {
				bgWG.Wait()
				s.releaseOptimizeDone(done)
			}()
			return
		}
		bgWG.Wait()
		s.releaseOptimizeDone(done)
	}()

	fn := s.optimizePauseFn
	if fn == nil {
		fn = func(o PauseOptimizeOptions, epoch uint64, opID string, wg *sync.WaitGroup) (optimizePauseResult, error) {
			return runOptimizePause(s.workloadFreeze, o, epoch, opID, wg)
		}
	}
	res, runErr := fn(opts, attemptEpoch, r.OperationID, &bgWG)
	asyncRelease = res.HasStraggler
	if runErr != nil {
		return fail(runErr.Error())
	}
	if res.UnsafeKernel {
		return fail(OptimizeErrorUnsafeKernel)
	}
	out.MemoryBefore = res.MemoryBefore
	out.MemoryAfter = res.MemoryAfter
	out.WorkloadsFrozen = res.WorkloadsFrozen
	out.FrozenCgroup = res.FrozenCgroup
	out.FPRFlushed = res.FPRFlushed
	out.OptimizeSteps = res.Steps
	return out
}

func (s *Service) handleUnfreezeWorkloadsRequest(r Request) Response {
	out := s.baseResponse(0)
	fail := func(message string) Response { out.Error = message; return out }
	if r.Epoch != s.epoch {
		return fail("agent epoch mismatch")
	}
	if r.Generation != 0 || len(r.OperationID) > 128 || r.LeaseMillis != 0 || r.TimeUnixNano != 0 ||
		len(r.Volumes) != 0 || r.ExpectEntrypointRestart || r.QuiesceAction != "" || r.Optimize != nil {
		return fail("unexpected fields on unfreeze_workloads request")
	}
	if err := s.unfreezeWorkloads(r.OperationID); err != nil {
		return fail(err.Error())
	}
	return out
}

func (s *Service) unfreezeWorkloads(opID string) error {
	if s.unfreezeWorkloadsFn != nil {
		return s.unfreezeWorkloadsFn(opID)
	}
	if s.workloadFreeze == nil {
		return nil
	}
	return s.workloadFreeze.unfreeze(opID)
}

func (s *Service) releaseOptimizeDone(done chan struct{}) {
	s.optimizeMu.Lock()
	if s.optimizeDone == done {
		s.optimizeDone = nil
	}
	close(done)
	s.optimizeMu.Unlock()
}

func (s *Service) recordVolumeThaw(opID string) {
	s.optimizeMu.Lock()
	defer s.optimizeMu.Unlock()
	s.volThawEpoch++
	if opID != "" {
		if s.volThawedOps == nil {
			s.volThawedOps = make(map[string]struct{}, maxThawedVolumeOps)
		}
		if _, exists := s.volThawedOps[opID]; !exists {
			if len(s.volThawedOrder) >= maxThawedVolumeOps {
				delete(s.volThawedOps, s.volThawedOrder[0])
				s.volThawedOrder = s.volThawedOrder[1:]
			}
			s.volThawedOps[opID] = struct{}{}
			s.volThawedOrder = append(s.volThawedOrder, opID)
		}
	}
	if s.volThawNotify != nil {
		close(s.volThawNotify)
		s.volThawNotify = nil
	}
}

func (s *Service) isVolumeFreezeSupersededLocked(admittedEpoch uint64, opID string) bool {
	if s.volThawEpoch != admittedEpoch {
		return true
	}
	if opID != "" {
		if _, thawed := s.volThawedOps[opID]; thawed {
			return true
		}
	}
	return false
}

func (s *Service) checkVolumeFreezeAllowed(admittedEpoch uint64, opID string) error {
	s.optimizeMu.Lock()
	defer s.optimizeMu.Unlock()
	if s.isVolumeFreezeSupersededLocked(admittedEpoch, opID) {
		return errVolumeFreezeSuperseded
	}
	return nil
}

func (s *Service) beginVolumeFreezeBarrier(admittedEpoch uint64, opID string) error {
	s.optimizeMu.Lock()
	if s.isVolumeFreezeSupersededLocked(admittedEpoch, opID) {
		s.optimizeMu.Unlock()
		return errVolumeFreezeSuperseded
	}
	s.freezePending++
	done := s.optimizeDone
	if done != nil && s.volThawNotify == nil {
		s.volThawNotify = make(chan struct{})
	}
	thawNotify := s.volThawNotify
	s.optimizeMu.Unlock()

	// Unfreeze any frozen workload cgroup before waiting so a frozen process
	// cannot impede in-flight cleanup or persist across FIFREEZE.
	if err := s.unfreezeWorkloads(""); err != nil {
		s.endVolumeFreezeBarrier()
		return err
	}
	if done != nil {
		timeout := s.optimizeBarrierTimeout
		if timeout <= 0 {
			timeout = defaultOptimizeBarrierTimeout
		}
		timer := time.NewTimer(timeout)
		select {
		case <-done:
			timer.Stop()
		case <-thawNotify:
			timer.Stop()
			s.endVolumeFreezeBarrier()
			return errVolumeFreezeSuperseded
		case <-timer.C:
			s.endVolumeFreezeBarrier()
			return errors.New("timed out waiting for in-flight optimize_pause to complete")
		}
		if err := s.checkVolumeFreezeAllowed(admittedEpoch, opID); err != nil {
			s.endVolumeFreezeBarrier()
			return err
		}
		// Re-run idempotent unfreeze in case optimize_pause armed cgroup.freeze
		// while we were waiting on optimizeDone.
		if err := s.unfreezeWorkloads(""); err != nil {
			s.endVolumeFreezeBarrier()
			return err
		}
	}
	return nil
}

func (s *Service) endVolumeFreezeBarrier() {
	s.optimizeMu.Lock()
	s.freezePending--
	s.optimizeMu.Unlock()
}

// stateMachineMethod is the single classifier for the freeze-family methods
// (freeze/thaw/status): Service.Handle rejects unclassified methods on it
// and Client.Call gates response validation on it, so a classified method
// is fenced on both sides.
func stateMachineMethod(method string) bool {
	return method == methodFreeze || method == methodThaw || method == methodStatus
}

// setTimeClock is the injectable clock seam; only Linux can set it.
var setTimeClock = setGuestClock
