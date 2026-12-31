package guestcontrol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestProtocolFencesEpochAndOperationIdentity(t *testing.T) {
	m, f := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	caps := s.Handle(Request{Protocol: Protocol, Method: "capabilities"})
	r := Request{Protocol: Protocol, Method: "freeze", Epoch: "old", Generation: 1, OperationID: "first", LeaseMillis: 1000}
	if s.Handle(r).Error == "" {
		t.Fatal("old epoch accepted")
	}
	select {
	case <-f.started:
		t.Fatal("invalid request reached filesystem")
	default:
	}
	r.Epoch = caps.Epoch
	if out := s.Handle(r); out.Error != "" || out.State != Pending {
		t.Fatalf("%+v", out)
	}
	r.Method = "thaw"
	r.LeaseMillis = 0
	r.OperationID = "different"
	if s.Handle(r).Error == "" {
		t.Fatal("operation ID mismatch accepted")
	}
	r.OperationID = "first"
	if out := s.Handle(r); out.Error != "" || out.State != Released || !out.CleanupPending {
		t.Fatalf("%+v", out)
	}
	close(f.complete)
	waitStatus(t, m, func(s Status) bool { return !s.CleanupPending && s.State == Released })
}
func TestProtocolThawBeforeFreezeAndUnknownStatus(t *testing.T) {
	m, f := fixture(t)
	s, _ := NewService(m)
	r := Request{Protocol: Protocol, Epoch: s.epoch, Generation: 2, OperationID: "second", Method: "status"}
	if s.Handle(r).Error == "" {
		t.Fatal("unknown operation reported as successful")
	}
	r.Method = "thaw"
	if s.Handle(r).Error != "" {
		t.Fatal("cannot cancel unseen request")
	}
	r.Method = "freeze"
	r.LeaseMillis = 1000
	if s.Handle(r).Error == "" {
		t.Fatal("canceled operation accepted")
	}
	r.Generation = 1
	r.OperationID = "first"
	if s.Handle(r).Error == "" {
		t.Fatal("stale generation accepted")
	}
	select {
	case <-f.started:
		t.Fatal("canceled request reached filesystem")
	default:
	}
}
func TestProtocolSetTimeAppliesHostClockWithoutFreezeIdentity(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	var applied time.Time
	appliedErr := errors.New("clock is read-only")
	previous := setTimeClock
	setTimeClock = func(at time.Time) error {
		applied = at
		return appliedErr
	}
	t.Cleanup(func() { setTimeClock = previous })

	// settime echoes the live epoch like every non-capabilities operation.
	if out := s.Handle(Request{Protocol: Protocol, Method: methodSetTime, TimeUnixNano: 1234}); out.Error == "" {
		t.Fatal("missing epoch accepted")
	}
	// An implausible reading must not reach the clock.
	if out := s.Handle(Request{Protocol: Protocol, Method: methodSetTime, Epoch: s.epoch}); out.Error == "" {
		t.Fatal("zero time accepted")
	}
	out := s.Handle(Request{Protocol: Protocol, Method: methodSetTime, Epoch: s.epoch, TimeUnixNano: 1234})
	if out.Error == "" || !strings.Contains(out.Error, "clock is read-only") {
		t.Fatalf("setter failure not reported: %+v", out)
	}
	appliedErr = nil
	out = s.Handle(Request{Protocol: Protocol, Method: methodSetTime, Epoch: s.epoch, TimeUnixNano: 1234})
	if out.Error != "" || !applied.Equal(time.Unix(0, 1234)) || out.TimeUnixNano <= 0 {
		t.Fatalf("apply failed: applied=%v out=%+v", applied, out)
	}
	// settime is stateless: it must not mint a freeze generation identity.
	if s.generation != 0 || s.operationID != "" {
		t.Fatalf("settime created freeze identity: generation=%d operationID=%q", s.generation, s.operationID)
	}
}

func TestProtocolRejectsMalformedFramesWithoutSideEffects(t *testing.T) {
	for _, frame := range []string{
		strings.Repeat("x", MaxRequestBytes+1) + "\n",
		`{"protocol":"fsb-freeze-v1","method":"freeze","unexpected":true}` + "\n",
		`{"protocol":"fsb-freeze-v1","method":"capabilities"} {}` + "\n",
		`{"protocol":"fsb-freeze-v1"}`,
	} {
		t.Run(frame[:min(len(frame), 32)], func(t *testing.T) {
			m, f := fixture(t)
			s, _ := NewService(m)
			var out bytes.Buffer
			if s.ServeOne(strings.NewReader(frame), &out) == nil {
				t.Fatal("malformed frame accepted")
			}
			select {
			case <-f.started:
				t.Fatal("malformed request mutated filesystem")
			default:
			}
		})
	}
}
func TestProtocolCapabilitiesRoundTrip(t *testing.T) {
	m, _ := fixture(t)
	s, _ := NewService(m)
	var out bytes.Buffer
	if err := s.ServeOne(strings.NewReader(`{"protocol":"fsb-freeze-v1","method":"capabilities"}`+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	var r Response
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(r.HelperVersion, "sha256:") || len(r.HelperVersion) != 71 || r.Protocol != Protocol || r.Epoch == "" || r.MaxLeaseMillis != time.Minute.Milliseconds() {
		t.Fatalf("%+v", r)
	}
}

func TestCapabilitiesExposeCurrentGeneration(t *testing.T) {
	manager, err := NewManager(&protocolIdentityFS{}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(manager)
	if err != nil {
		t.Fatal(err)
	}
	first := service.Handle(Request{Protocol: Protocol, Method: "capabilities"})
	if first.ProtectedMount != "/" || first.Filesystem != "ext4" {
		t.Fatalf("missing live mount identity: %+v", first)
	}
	terminal := service.Handle(Request{Protocol: Protocol, Method: "thaw", Epoch: first.Epoch, Generation: 7, OperationID: "cancel-before-freeze"})
	if terminal.Error != "" {
		t.Fatal(terminal.Error)
	}
	next := service.Handle(Request{Protocol: Protocol, Method: "capabilities"})
	if next.Generation != 7 {
		t.Fatalf("generation=%d, want 7", next.Generation)
	}
}

type protocolIdentityFS struct{}

func (*protocolIdentityFS) Freeze() error                        { return nil }
func (*protocolIdentityFS) Thaw() error                          { return nil }
func (*protocolIdentityFS) ProtectionIdentity() (string, string) { return "/", "ext4" }

type recordingDeadlineWriter struct {
	bytes.Buffer
	mu        sync.Mutex
	deadlines []time.Time
}

func (w *recordingDeadlineWriter) SetDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadlines = append(w.deadlines, t)
	w.mu.Unlock()
	return nil
}

func (w *recordingDeadlineWriter) snapshotDeadlines() []time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]time.Time(nil), w.deadlines...)
}

func buildLargeMountPayload(t *testing.T, epoch, uuid string) []byte {
	t.Helper()
	mounts := make([]VolumeMountTarget, 0, 90)
	for i := range 90 {
		mounts = append(mounts, VolumeMountTarget{
			MountPath: fmt.Sprintf("/mnt/v%02d/%s", i, strings.Repeat("a", 50)),
			SubPath:   fmt.Sprintf("sub-%02d", i),
		})
	}
	raw, err := json.Marshal(Request{
		Protocol: Protocol, Method: methodMountVolumes, Epoch: epoch,
		Volumes: []VolumeSpec{{FSUUID: uuid, Mounts: mounts}},
	})
	if err != nil || len(raw) <= 4096 || len(raw) > MaxRequestBytes {
		t.Fatalf("unexpected payload size %d (err=%v)", len(raw), err)
	}
	return append(raw, '\n')
}

func TestProtocolVolumeFramingAndDynamicDeadlines(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 16 KiB frame limit accepts a ~10 KiB mount_volumes request and extends deadline to 30s.
	payload := buildLargeMountPayload(t, "stale", "11111111-2222-5333-8444-555555555555")
	before := time.Now()
	var w recordingDeadlineWriter
	if err := s.ServeOne(bytes.NewReader(payload), &w); err != nil {
		t.Fatalf("ServeOne 10KiB frame failed: %v", err)
	}
	if ds := w.snapshotDeadlines(); len(ds) != 1 || ds[0].Sub(before) < 28*time.Second {
		t.Fatalf("mount_volumes deadlines = %v, want ~30s", ds)
	}

	// quiesce_volumes extends deadline to ~15s BEFORE Handle acquires s.mu.
	before = time.Now()
	var qw recordingDeadlineWriter
	s.mu.Lock()
	done := make(chan error, 1)
	go func() {
		done <- s.ServeOne(strings.NewReader(`{"protocol":"fsb-freeze-v1","method":"quiesce_volumes","epoch":"stale","quiesceAction":"thaw"}`+"\n"), &qw)
	}()
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if len(qw.snapshotDeadlines()) > 0 {
			break
		}
	}
	gotWhileLocked := len(qw.snapshotDeadlines())
	s.mu.Unlock()
	if err := <-done; err != nil || gotWhileLocked != 1 || qw.snapshotDeadlines()[0].Sub(before) < 13*time.Second {
		t.Fatalf("quiesce_volumes deadlines = %v (locked=%d, err=%v), want ~15s before s.mu", qw.snapshotDeadlines(), gotWhileLocked, err)
	}

	// capabilities and unknown protocol leave default 5s deadline untouched.
	for _, frame := range []string{
		`{"protocol":"fsb-freeze-v1","method":"capabilities"}` + "\n",
		`{"protocol":"wrong-v0","method":"mount_volumes"}` + "\n",
	} {
		var cw recordingDeadlineWriter
		if err := s.ServeOne(strings.NewReader(frame), &cw); err != nil {
			t.Fatal(err)
		}
		if ds := cw.snapshotDeadlines(); len(ds) != 0 {
			t.Fatalf("frame %q unexpectedly extended deadline: %v", frame, ds)
		}
	}

	// optimize_pause extends deadline to at least 30s floor, or step budgets + 5s margin when larger.
	before = time.Now()
	var owFloor recordingDeadlineWriter
	if err := s.ServeOne(strings.NewReader(`{"protocol":"fsb-freeze-v1","method":"optimize_pause","epoch":"stale"}`+"\n"), &owFloor); err != nil {
		t.Fatal(err)
	}
	if ds := owFloor.snapshotDeadlines(); len(ds) != 1 || ds[0].Sub(before) < 28*time.Second || ds[0].Sub(before) > 35*time.Second {
		t.Fatalf("optimize_pause default deadlines = %v, want ~30s floor", ds)
	}

	before = time.Now()
	var owLarge recordingDeadlineWriter
	largeOptimize := `{"protocol":"fsb-freeze-v1","method":"optimize_pause","epoch":"stale","optimize":{"syncRootfsMs":25000,"trimRootfsMs":20000}}` + "\n"
	if err := s.ServeOne(strings.NewReader(largeOptimize), &owLarge); err != nil {
		t.Fatal(err)
	}
	if ds := owLarge.snapshotDeadlines(); len(ds) != 1 || ds[0].Sub(before) < 48*time.Second {
		t.Fatalf("optimize_pause custom budget deadlines = %v, want ~50s", ds)
	}
}
