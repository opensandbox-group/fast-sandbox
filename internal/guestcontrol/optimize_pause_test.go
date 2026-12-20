package guestcontrol

import (
	"bufio"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

func TestClientOptimizePauseOmitsUnknownWireFieldWhenNil(t *testing.T) {
	rawCh := make(chan string, 1)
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
		rawCh <- reqLine
		resp, _ := json.Marshal(Response{
			Protocol:     Protocol,
			Epoch:        "ep-opt",
			MemoryBefore: &GuestMemoryStats{MemTotalKiB: 4096000, MemFreeKiB: 512000, CachedKiB: 2048000},
			MemoryAfter:  &GuestMemoryStats{MemTotalKiB: 4096000, MemFreeKiB: 2560000, CachedKiB: 32000},
		})
		_, _ = conn.Write(append(resp, '\n'))
	})

	c := Client{SocketPath: sock, Port: 1234, Timeout: 2 * time.Second}
	resp, err := c.OptimizePause(t.Context(), Request{Protocol: Protocol, Epoch: "ep-opt"}, nil)
	if err != nil || resp.MemoryAfter == nil || resp.MemoryAfter.MemFreeKiB != 2560000 {
		t.Fatalf("OptimizePause resp=%+v err=%v", resp, err)
	}

	var wire map[string]any
	if err := json.Unmarshal([]byte(<-rawCh), &wire); err != nil {
		t.Fatalf("unmarshal wire payload: %v", err)
	}
	if _, hasOptimize := wire["optimize"]; hasOptimize {
		t.Fatalf("Phase 1 nil opts must omit \"optimize\" key on the wire: %v", wire)
	}
	if wire["method"] != methodOptimizePause {
		t.Fatalf("method = %v, want %q", wire["method"], methodOptimizePause)
	}
}

func TestOptimizePauseValidationDefaultsAndLockFreeConcurrency(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Reject unexpected fields symmetrically across optimize_pause and volume RPCs.
	for _, req := range []Request{
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, Generation: 1},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, OperationID: "op-1"},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, LeaseMillis: 1000},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, TimeUnixNano: 100},
		{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze},
		{Protocol: Protocol, Method: methodMountVolumes, Epoch: s.epoch, Optimize: &PauseOptimizeOptions{DropCaches: true}},
		{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceThaw, Optimize: &PauseOptimizeOptions{DropCaches: true}},
	} {
		if resp := s.Handle(req); resp.Error == "" {
			t.Fatalf("expected validation error for %+v", req)
		}
	}

	started, release := make(chan struct{}), make(chan struct{})
	var gotOpts PauseOptimizeOptions
	var gotDeadline time.Time
	s.optimizePauseFn = func(opts PauseOptimizeOptions, deadline time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
		gotOpts, gotDeadline = opts, deadline
		close(started)
		<-release
		return &GuestMemoryStats{MemFreeKiB: 100}, &GuestMemoryStats{MemFreeKiB: 900}, nil
	}

	var wg sync.WaitGroup
	var optResp Response
	wg.Add(1)
	go func() {
		defer wg.Done()
		optResp = s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch})
	}()
	<-started

	// Overlap fails fast while capabilities/freeze/thaw proceed lock-free without racing s.generation.
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "optimize already in progress" {
		t.Fatalf("overlap error = %q", resp.Error)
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
	if optResp.Error != "" || optResp.Generation != 0 {
		t.Fatalf("unexpected optimize_pause response: %+v", optResp)
	}
	if !gotOpts.DropCaches || !gotOpts.CompactMemory || gotOpts.TrimRootfs || gotDeadline.IsZero() {
		t.Fatalf("unexpected defaults: opts=%+v deadline=%v", gotOpts, gotDeadline)
	}
}

func TestQuiesceVolumesFreezeOptimizeBarrier(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if s.optimizeBarrierTimeout != defaultOptimizeBarrierTimeout || defaultOptimizeBarrierTimeout >= quiesceVolumesRequestDeadline {
		t.Fatalf("optimizeBarrierTimeout = %v, want < %v", s.optimizeBarrierTimeout, quiesceVolumesRequestDeadline)
	}

	started, release := make(chan struct{}), make(chan struct{})
	s.optimizePauseFn = func(PauseOptimizeOptions, time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
		close(started)
		<-release
		return nil, nil, errors.New("simulated slow syncfs")
	}
	s.optimizeBarrierTimeout = 2 * time.Second

	optDone := make(chan Response, 1)
	go func() { optDone <- s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}) }()
	<-started

	// Invalid lease fails fast before waiting on the optimize barrier.
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, LeaseMillis: -1}); resp.Error != "invalid lease" {
		t.Fatalf("invalid lease error = %q, want %q", resp.Error, "invalid lease")
	}

	// quiesce_volumes(freeze) waits on optimizeDone; thaw stays unblocked.
	freezeDone := make(chan Response, 1)
	go func() {
		freezeDone <- s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, OperationID: "op-f1"})
	}()
	select {
	case resp := <-freezeDone:
		t.Fatalf("freeze returned before optimize_pause finished: %+v", resp)
	case <-time.After(40 * time.Millisecond):
	}

	thawCh := make(chan Response, 1)
	go func() {
		thawCh <- s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceThaw})
	}()
	select {
	case <-thawCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("quiesce_volumes(thaw) blocked on optimizeDone")
	}

	close(release)
	<-optDone
	select {
	case resp := <-freezeDone:
		if resp.Error == "timed out waiting for in-flight optimize_pause to complete" {
			t.Fatalf("freeze timed out unexpectedly: %+v", resp)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("freeze did not unblock after optimize_pause completed")
	}

	// Barrier timeout returns explicit error and releases freezePending cleanly.
	started2, release2 := make(chan struct{}), make(chan struct{})
	s.optimizeBarrierTimeout = 30 * time.Millisecond
	s.optimizePauseFn = func(PauseOptimizeOptions, time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
		close(started2)
		<-release2
		return nil, nil, nil
	}
	go func() { optDone <- s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}) }()
	<-started2

	timeoutResp := s.Handle(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, OperationID: "op-f2"})
	if timeoutResp.Error != "timed out waiting for in-flight optimize_pause to complete" {
		t.Fatalf("barrier timeout error = %q", timeoutResp.Error)
	}
	close(release2)
	<-optDone

	// TOCTOU guard: active freeze barrier rejects new optimize_pause; releasing allows it again.
	if err := s.beginVolumeFreezeBarrier(); err != nil {
		t.Fatalf("beginVolumeFreezeBarrier: %v", err)
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "volumes are freezing or frozen" {
		t.Fatalf("blocked error = %q", resp.Error)
	}
	s.endVolumeFreezeBarrier()
	s.optimizePauseFn = func(PauseOptimizeOptions, time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
		return &GuestMemoryStats{MemFreeKiB: 1}, &GuestMemoryStats{MemFreeKiB: 2}, nil
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "" {
		t.Fatalf("optimize_pause after barrier release failed: %+v", resp)
	}
}
