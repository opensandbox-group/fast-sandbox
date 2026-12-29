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
	"sync"
	"time"
)

const (
	Protocol        = "fsb-freeze-v1"
	MaxRequestBytes = 16384

	defaultRequestDeadline        = 5 * time.Second
	mountVolumesRequestDeadline   = 30 * time.Second
	quiesceVolumesRequestDeadline = 15 * time.Second

	methodCapabilities   = "capabilities"
	methodFreeze         = "freeze"
	methodThaw           = "thaw"
	methodStatus         = "status"
	methodSetTime        = "settime"
	methodMountVolumes   = "mount_volumes"
	methodQuiesceVolumes = "quiesce_volumes"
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
	TimeUnixNano            int64               `json:"timeUnixNano,omitempty"`
	Volumes                 []VolumeSpec        `json:"volumes,omitempty"`
	ExpectEntrypointRestart bool                `json:"expectEntrypointRestart,omitempty"`
	QuiesceAction           VolumeQuiesceAction `json:"quiesceAction,omitempty"`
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
	BusyMountDiagnostics []string `json:"busyMountDiagnostics,omitempty"`
}

// Service binds each generation to a unique operation ID.
// Callers provide transport authentication, source incarnation fencing, and restart reconciliation.
type Service struct {
	helperVersion string
	mu            sync.Mutex
	manager       *Manager
	epoch         string
	generation    uint64
	operationID   string
	volumes       *volumeState
}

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
	return &Service{
		manager:       manager,
		epoch:         hex.EncodeToString(nonce[:]),
		helperVersion: version,
		volumes:       newVolumeState(),
	}, nil
}

// Close releases retained volume descriptors and cancels any pending volume
// auto-thaw timer when the service exits.
func (s *Service) Close() {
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

func (s *Service) Handle(r Request) Response {
	s.mu.Lock()
	out := Response{HelperVersion: s.helperVersion, Protocol: Protocol, Epoch: s.epoch, Generation: s.generation, MaxLeaseMillis: s.manager.maxLease.Milliseconds()}
	if identity, ok := s.manager.fs.(interface{ ProtectionIdentity() (string, string) }); ok {
		out.ProtectedMount, out.Filesystem = identity.ProtectionIdentity()
	}
	fail := func(message string) Response { out.Error = message; return out }
	if r.Protocol != Protocol {
		s.mu.Unlock()
		return fail("unsupported protocol")
	}
	if r.Method == methodCapabilities {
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
		res, err := s.handleQuiesceVolumes(r)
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
	// multi-drive mount_volumes and quiesce_volumes do not time out mid-call.
	if req.Protocol == Protocol {
		if err := extendRequestDeadline(req.Method, reader, writer); err != nil {
			return err
		}
	}
	return json.NewEncoder(writer).Encode(s.Handle(req))
}

type deadlineSetter interface {
	SetDeadline(time.Time) error
}

func extendRequestDeadline(method string, reader io.Reader, writer io.Writer) error {
	var timeout time.Duration
	switch method {
	case methodMountVolumes:
		timeout = mountVolumesRequestDeadline
	case methodQuiesceVolumes:
		timeout = quiesceVolumesRequestDeadline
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

func (s *Service) handleMountVolumes(r Request) error {
	if r.Generation != 0 || r.OperationID != "" || r.LeaseMillis != 0 || r.TimeUnixNano != 0 || r.QuiesceAction != "" {
		return errors.New("unexpected fields on mount_volumes request")
	}
	return s.volumes.mountVolumes(r.Volumes, r.ExpectEntrypointRestart)
}

func (s *Service) handleQuiesceVolumes(r Request) (VolumeQuiesceResult, error) {
	if r.Generation != 0 || r.TimeUnixNano != 0 || len(r.Volumes) != 0 || r.ExpectEntrypointRestart || len(r.OperationID) > 128 {
		return VolumeQuiesceResult{}, errors.New("unexpected fields on quiesce_volumes request")
	}
	if r.QuiesceAction == VolumeQuiesceUnmount && r.OperationID != "" {
		return VolumeQuiesceResult{}, errors.New("operationId only allowed on freeze/thaw")
	}
	return s.volumes.quiesceVolumes(r.QuiesceAction, r.LeaseMillis, r.OperationID)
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
