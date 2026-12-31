package guestcontrol

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCapabilitiesAndClientOptimizeWireProtocol(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	caps := s.Handle(Request{Protocol: Protocol, Method: methodCapabilities})
	if caps.Error != "" || !caps.SupportsMethod(MethodOptimizePause) || !caps.SupportsMethod(MethodUnfreezeWorkloads) {
		t.Fatalf("capabilities missing optimize methods: %+v", caps)
	}

	serveOnce := func(reply Response) (string, <-chan Request) {
		reqCh := make(chan Request, 1)
		sock := scriptedSocket(t, func(conn net.Conn) {
			defer conn.Close()
			br := bufio.NewReader(conn)
			if _, err := br.ReadString('\n'); err != nil {
				return
			}
			if _, err := conn.Write([]byte("OK 1234\n")); err != nil {
				return
			}
			reqLine, err := br.ReadString('\n')
			if err != nil {
				return
			}
			var req Request
			if err := json.Unmarshal([]byte(reqLine), &req); err != nil {
				return
			}
			reqCh <- req
			raw, _ := json.Marshal(reply)
			_, _ = conn.Write(append(raw, '\n'))
		})
		return sock, reqCh
	}

	optSock, optReqCh := serveOnce(Response{
		Protocol:        Protocol,
		Epoch:           "ep-opt",
		MemoryBefore:    &GuestMemoryStats{MemTotalKiB: 4096000, MemFreeKiB: 512000, CachedKiB: 2048000},
		MemoryAfter:     &GuestMemoryStats{MemTotalKiB: 4096000, MemFreeKiB: 2560000, CachedKiB: 32000},
		WorkloadsFrozen: true,
		FrozenCgroup:    "/sys/fs/cgroup/fsb-workload",
		FPRFlushed:      true,
		OptimizeSteps: []OptimizeStepResult{
			{Step: OptimizeStepFreezeWorkloads, Outcome: OptimizeOutcomeOK, DurationMs: 6},
			{Step: OptimizeStepDropCaches, Outcome: OptimizeOutcomeOK, DurationMs: 42},
		},
	})
	opts := &PauseOptimizeOptions{
		FreezeWorkloadsMs: 500,
		FreezeLeaseMs:     7000,
		SyncRootfsMs:      1000,
		DropCachesMs:      500,
		CompactMemoryMs:   0,
		IsDiffSnapshot:    true,
	}
	c := Client{SocketPath: optSock, Port: 1234, Timeout: 2 * time.Second}
	resp, err := c.OptimizePause(t.Context(), Request{Protocol: Protocol, Epoch: "ep-opt", OperationID: "opt-1"}, opts)
	if err != nil || !resp.WorkloadsFrozen || !resp.FPRFlushed || resp.FrozenCgroup != "/sys/fs/cgroup/fsb-workload" || len(resp.OptimizeSteps) != 2 {
		t.Fatalf("OptimizePause resp=%+v err=%v", resp, err)
	}
	optReq := <-optReqCh
	if optReq.Method != methodOptimizePause || optReq.OperationID != "opt-1" || optReq.Optimize == nil || optReq.Optimize.CompactMemoryMs != 0 || !optReq.Optimize.IsDiffSnapshot || optReq.Optimize.FreezeLeaseMs != 7000 {
		t.Fatalf("wire optimize request = %+v", optReq)
	}

	thawSock, thawReqCh := serveOnce(Response{Protocol: Protocol, Epoch: "ep-opt"})
	c.SocketPath = thawSock
	if _, err := c.UnfreezeWorkloads(t.Context(), Request{Protocol: Protocol, Epoch: "ep-opt", OperationID: "opt-1"}); err != nil {
		t.Fatalf("UnfreezeWorkloads: %v", err)
	}
	if thawReq := <-thawReqCh; thawReq.Method != methodUnfreezeWorkloads || thawReq.OperationID != "opt-1" || thawReq.Optimize != nil {
		t.Fatalf("wire unfreeze request = %+v", thawReq)
	}
}

func TestNormalizePauseOptimizeOptions(t *testing.T) {
	got, err := normalizePauseOptimizeOptions(nil)
	if err != nil || got.FreezeWorkloadsMs != 500 || got.FreezeLeaseMs != 7000 || got.SyncRootfsMs != 1000 ||
		got.TrimRootfsMs != 0 || got.DropCachesMs != 500 || got.CompactMemoryMs != 500 || got.IsDiffSnapshot {
		t.Fatalf("nil defaults = %+v, err=%v", got, err)
	}
	// Explicit 0 disables individual steps; FreezeLeaseMs defaults to 7000 and clamps to 10000.
	got, err = normalizePauseOptimizeOptions(&PauseOptimizeOptions{FreezeWorkloadsMs: 200, DropCachesMs: 500, IsDiffSnapshot: true})
	if err != nil || got.FreezeLeaseMs != 7000 || got.SyncRootfsMs != 0 || got.CompactMemoryMs != 0 {
		t.Fatalf("explicit partial = %+v, err=%v", got, err)
	}
	got, err = normalizePauseOptimizeOptions(&PauseOptimizeOptions{FreezeWorkloadsMs: 200, FreezeLeaseMs: 99000})
	if err != nil || got.FreezeLeaseMs != 10000 {
		t.Fatalf("clamped lease = %+v, err=%v", got, err)
	}
	if _, err := normalizePauseOptimizeOptions(&PauseOptimizeOptions{SyncRootfsMs: -1}); err == nil {
		t.Fatal("expected error for negative step budget")
	}
}

func TestOptimizePauseValidationAndLockFreeConcurrency(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, req := range []Request{
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, Generation: 1},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, OperationID: strings.Repeat("x", 129)},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, LeaseMillis: 1000},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, TimeUnixNano: 100},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, Optimize: &PauseOptimizeOptions{DropCachesMs: -5}},
		{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, Generation: 1},
		{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, OperationID: strings.Repeat("y", 129)},
		{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, Optimize: &PauseOptimizeOptions{DropCachesMs: 100}},
		{Protocol: Protocol, Method: methodMountVolumes, Epoch: s.epoch, Optimize: &PauseOptimizeOptions{DropCachesMs: 100}},
		{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceThaw, Optimize: &PauseOptimizeOptions{DropCachesMs: 100}},
	} {
		if resp := s.Handle(req); resp.Error == "" {
			t.Fatalf("expected validation error for %+v", req)
		}
	}

	started, release := make(chan struct{}), make(chan struct{})
	var gotOpts PauseOptimizeOptions
	var gotOptOpID string
	s.optimizePauseFn = func(opts PauseOptimizeOptions, _ uint64, opID string, _ *sync.WaitGroup) (optimizePauseResult, error) {
		gotOpts = opts
		gotOptOpID = opID
		close(started)
		<-release
		return optimizePauseResult{
			MemoryBefore: &GuestMemoryStats{MemFreeKiB: 100},
			MemoryAfter:  &GuestMemoryStats{MemFreeKiB: 900},
		}, nil
	}

	var wg sync.WaitGroup
	var optResp Response
	wg.Add(1)
	go func() {
		defer wg.Done()
		optResp = s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, OperationID: "opt-live"})
	}()
	<-started

	// Overlap fails fast while capabilities/unfreeze/freeze/thaw proceed lock-free without racing s.generation.
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "optimize already in progress" {
		t.Fatalf("overlap error = %q", resp.Error)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, OperationID: "opt-live"}); resp.Error != "" || resp.Generation != 0 {
		t.Fatalf("unfreeze_workloads failed: %+v", resp)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodCapabilities}); resp.Error != "" {
		t.Fatalf("capabilities failed: %+v", resp)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodFreeze, Epoch: s.epoch, Generation: 1, OperationID: "op-race", LeaseMillis: 1000}); resp.Error != "" || resp.Generation != 1 {
		t.Fatalf("freeze failed: %+v", resp)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodThaw, Epoch: s.epoch, Generation: 1, OperationID: "op-race"}); resp.Error != "" {
		t.Fatalf("thaw failed: %+v", resp)
	}

	close(release)
	wg.Wait()
	if optResp.Error != "" || optResp.Generation != 0 || gotOptOpID != "opt-live" {
		t.Fatalf("unexpected optimize_pause response=%+v opID=%q", optResp, gotOptOpID)
	}
	if gotOpts.FreezeWorkloadsMs != 500 || gotOpts.SyncRootfsMs != 1000 || gotOpts.DropCachesMs != 500 || gotOpts.CompactMemoryMs != 500 {
		t.Fatalf("unexpected default opts: %+v", gotOpts)
	}
}

func TestServeOneWithAdmissionPropagatesPreThawEpochAndOperationID(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var gotEpoch uint64
	var gotOpID string
	var gotUnfreezeOpID string
	s.optimizePauseFn = func(_ PauseOptimizeOptions, attemptEpoch uint64, opID string, _ *sync.WaitGroup) (optimizePauseResult, error) {
		gotEpoch = attemptEpoch
		gotOpID = opID
		return optimizePauseResult{}, nil
	}
	s.unfreezeWorkloadsFn = func(opID string) error {
		gotUnfreezeOpID = opID
		return nil
	}

	rawOpt, err := json.Marshal(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, OperationID: "opt-admit"})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := s.serveOneWithEpochs(bytes.NewReader(append(rawOpt, '\n')), &out, admissionEpochs{workloadThaw: 42}); err != nil {
		t.Fatalf("serveOneWithEpochs: %v", err)
	}
	if gotEpoch != 42 || gotOpID != "opt-admit" {
		t.Fatalf("optimizePauseFn got epoch=%d opID=%q, want epoch=42 opID=opt-admit", gotEpoch, gotOpID)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, OperationID: "opt-admit"}); resp.Error != "" {
		t.Fatalf("unfreeze_workloads failed: %+v", resp)
	}
	if gotUnfreezeOpID != "opt-admit" {
		t.Fatalf("unfreezeWorkloadsFn got opID=%q, want opt-admit", gotUnfreezeOpID)
	}
}

func TestQuiesceVolumesFreezeBarrierUnfreezesAndAwaitsStraggler(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if s.optimizeBarrierTimeout != defaultOptimizeBarrierTimeout || defaultOptimizeBarrierTimeout >= quiesceVolumesRequestDeadline {
		t.Fatalf("optimizeBarrierTimeout = %v, want < %v", s.optimizeBarrierTimeout, quiesceVolumesRequestDeadline)
	}

	var unfreezeCount atomic.Int32
	s.unfreezeWorkloadsFn = func(string) error {
		unfreezeCount.Add(1)
		return nil
	}

	// Simulate an optimize_pause RPC that returned early after sync_rootfs timed out
	// while a straggler syscall goroutine is still tracked by bgWG.
	stragglerStarted, releaseStraggler := make(chan struct{}), make(chan struct{})
	s.optimizePauseFn = func(_ PauseOptimizeOptions, _ uint64, _ string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			close(stragglerStarted)
			<-releaseStraggler
		}()
		<-stragglerStarted
		return optimizePauseResult{HasStraggler: true, WorkloadsFrozen: true}, nil
	}
	s.optimizeBarrierTimeout = 2 * time.Second

	optResp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch})
	if optResp.Error != "" || !optResp.WorkloadsFrozen {
		t.Fatalf("optimize_pause resp = %+v", optResp)
	}
	// Overlap must still be rejected while straggler is active.
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "optimize already in progress" {
		t.Fatalf("straggler overlap error = %q", resp.Error)
	}

	// quiesce_volumes(freeze) invokes unfreezeWorkloads and blocks until straggler completes.
	freezeDone := make(chan Response, 1)
	go func() {
		freezeDone <- s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, OperationID: "op-f1"})
	}()
	select {
	case resp := <-freezeDone:
		t.Fatalf("freeze returned before straggler finished: %+v", resp)
	case <-time.After(40 * time.Millisecond):
	}
	if unfreezeCount.Load() < 1 {
		t.Fatalf("expected unfreezeWorkloads before waiting on optimizeDone, got %d", unfreezeCount.Load())
	}

	close(releaseStraggler)
	select {
	case resp := <-freezeDone:
		if resp.Error == "timed out waiting for in-flight optimize_pause to complete" || resp.Error == errVolumeFreezeSuperseded.Error() {
			t.Fatalf("freeze failed unexpectedly: %+v", resp)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("freeze did not unblock after straggler finished")
	}
	if unfreezeCount.Load() < 2 {
		t.Fatalf("expected post-wait idempotent unfreezeWorkloads, got %d", unfreezeCount.Load())
	}

	// Rollback quiesce_volumes(thaw) arriving while quiesce_volumes(freeze) is waiting on
	// optimizeDone must not block and must supersede the waiting freeze immediately.
	rollbackStarted, releaseRollback := make(chan struct{}), make(chan struct{})
	s.optimizePauseFn = func(_ PauseOptimizeOptions, _ uint64, _ string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			close(rollbackStarted)
			<-releaseRollback
		}()
		<-rollbackStarted
		return optimizePauseResult{HasStraggler: true}, nil
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "" {
		t.Fatalf("optimize_pause (rollback test) failed: %+v", resp)
	}
	supersededDone := make(chan Response, 1)
	go func() {
		supersededDone <- s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, OperationID: "op-rb"})
	}()
	select {
	case resp := <-supersededDone:
		t.Fatalf("freeze returned before rollback thaw: %+v", resp)
	case <-time.After(40 * time.Millisecond):
	}
	thawCh := make(chan Response, 1)
	go func() {
		thawCh <- s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceThaw, OperationID: "op-rb"})
	}()
	select {
	case <-thawCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("quiesce_volumes(thaw) blocked on optimizeDone")
	}
	select {
	case resp := <-supersededDone:
		if resp.Error != errVolumeFreezeSuperseded.Error() {
			t.Fatalf("waiting freeze error = %q, want %q", resp.Error, errVolumeFreezeSuperseded.Error())
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("waiting freeze did not abort promptly on concurrent rollback thaw")
	}
	close(releaseRollback)
	// Wait for straggler goroutine to release optimizeDone before continuing.
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		s.optimizeMu.Lock()
		done := s.optimizeDone
		s.optimizeMu.Unlock()
		if done == nil {
			break
		}
	}

	// Barrier timeout returns explicit error and releases freezePending cleanly.
	started2, release2 := make(chan struct{}), make(chan struct{})
	s.optimizeBarrierTimeout = 30 * time.Millisecond
	s.optimizePauseFn = func(PauseOptimizeOptions, uint64, string, *sync.WaitGroup) (optimizePauseResult, error) {
		close(started2)
		<-release2
		return optimizePauseResult{}, nil
	}
	optDone := make(chan Response, 1)
	go func() { optDone <- s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}) }()
	<-started2

	timeoutResp := s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, OperationID: "op-f2"})
	if timeoutResp.Error != "timed out waiting for in-flight optimize_pause to complete" {
		t.Fatalf("barrier timeout error = %q", timeoutResp.Error)
	}
	close(release2)
	<-optDone

	// TOCTOU guard: active freeze barrier rejects new optimize_pause; releasing allows it again.
	if err := s.beginVolumeFreezeBarrier(s.currentVolumeThawEpoch(), ""); err != nil {
		t.Fatalf("beginVolumeFreezeBarrier: %v", err)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "volumes are freezing or frozen" {
		t.Fatalf("blocked error = %q", resp.Error)
	}
	s.endVolumeFreezeBarrier()
	s.optimizePauseFn = func(PauseOptimizeOptions, uint64, string, *sync.WaitGroup) (optimizePauseResult, error) {
		return optimizePauseResult{MemoryBefore: &GuestMemoryStats{MemFreeKiB: 1}, MemoryAfter: &GuestMemoryStats{MemFreeKiB: 2}}, nil
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "" {
		t.Fatalf("optimize_pause after barrier release failed: %+v", resp)
	}
}
