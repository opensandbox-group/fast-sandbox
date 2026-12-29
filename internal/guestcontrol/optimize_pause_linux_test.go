//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestOptimizePauseRejectedWhileVolumesFrozen(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.optimizePauseFn = func(PauseOptimizeOptions, uint64, string, *sync.WaitGroup) (optimizePauseResult, error) {
		return optimizePauseResult{
			MemoryBefore: &GuestMemoryStats{MemFreeKiB: 10},
			MemoryAfter:  &GuestMemoryStats{MemFreeKiB: 20},
		}, nil
	}

	s.volumes.frozen.Store(true)
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "volumes are freezing or frozen" {
		t.Fatalf("frozen error = %q", resp.Error)
	}
	s.volumes.frozen.Store(false)
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "" {
		t.Fatalf("post-thaw optimize_pause failed: %+v", resp)
	}
}

func TestQuiesceVolumesRollbackThawPreventsDelayedFreeze(t *testing.T) {
	const uuidRW = "55555555-5555-5555-8555-555555555555"
	h := newVolHarness(t)
	h.addDevice(t, "vdb", ext4SuperMagic, uuidRW)
	if out := h.callMount([]VolumeSpec{
		{FSUUID: uuidRW, Mounts: []VolumeMountTarget{{MountPath: "/mnt/work"}}},
	}, false); out.Error != "" {
		t.Fatalf("mount failed: %s", out.Error)
	}

	s := h.service
	s.unfreezeWorkloadsFn = func(string) error { return nil }
	s.optimizeBarrierTimeout = 2 * time.Second

	// Case 1: Empty-OperationID rollback thaw (as sent by Firecracker freezeRWVolumesForPause)
	// arrives while freeze is blocked on optimizeDone; FIFREEZE must never run.
	stragglerStarted, releaseStraggler := make(chan struct{}), make(chan struct{})
	s.optimizePauseFn = func(_ PauseOptimizeOptions, _ uint64, _ string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			close(stragglerStarted)
			<-releaseStraggler
		}()
		<-stragglerStarted
		return optimizePauseResult{HasStraggler: true}, nil
	}
	if resp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch}); resp.Error != "" {
		t.Fatalf("optimize_pause failed: %+v", resp)
	}

	freezeDone := make(chan Response, 1)
	go func() {
		freezeDone <- h.callQuiesce(VolumeQuiesceFreeze, 15000)
	}()
	select {
	case resp := <-freezeDone:
		t.Fatalf("freeze returned before rollback thaw: %+v", resp)
	case <-time.After(40 * time.Millisecond):
	}

	if resp := h.callQuiesce(VolumeQuiesceThaw, 0); resp.Error != "" {
		t.Fatalf("rollback thaw failed: %+v", resp)
	}
	select {
	case resp := <-freezeDone:
		if resp.Error != errVolumeFreezeSuperseded.Error() {
			t.Fatalf("superseded freeze error = %q, want %q", resp.Error, errVolumeFreezeSuperseded.Error())
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("waiting freeze did not abort after rollback thaw")
	}
	close(releaseStraggler)
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		s.optimizeMu.Lock()
		done := s.optimizeDone
		s.optimizeMu.Unlock()
		if done == nil {
			break
		}
	}
	h.mu.Lock()
	freezeCount := len(h.freezes)
	h.mu.Unlock()
	if freezeCount != 0 || s.volumes.hasFrozenVolumes() {
		t.Fatalf("expected zero FIFREEZE calls after rollback thaw, got freezes=%d frozen=%v", freezeCount, s.volumes.hasFrozenVolumes())
	}

	// Case 2: Queued freeze admitted before rollback thaw (and out-of-order opID reuse)
	// must be rejected before FIFREEZE, while a fresh subsequent freeze still succeeds.
	preThawEpochs := s.currentAdmissionEpochs()
	if resp := h.callQuiesceOp(VolumeQuiesceThaw, 0, "op-queued"); resp.Error != "" {
		t.Fatalf("thaw op-queued failed: %+v", resp)
	}
	var buf bytes.Buffer
	rawFreeze, err := json.Marshal(Request{Protocol: Protocol, Method: methodQuiesceVolumes, Epoch: s.epoch, QuiesceAction: VolumeQuiesceFreeze, LeaseMillis: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.serveOneWithEpochs(bytes.NewReader(append(rawFreeze, '\n')), &buf, preThawEpochs); err != nil {
		t.Fatalf("serveOneWithEpochs: %v", err)
	}
	var queuedResp Response
	if err := json.Unmarshal(buf.Bytes(), &queuedResp); err != nil {
		t.Fatalf("decode queuedResp: %v", err)
	}
	if queuedResp.Error != errVolumeFreezeSuperseded.Error() {
		t.Fatalf("queued pre-thaw freeze error = %q, want %q", queuedResp.Error, errVolumeFreezeSuperseded.Error())
	}
	if resp := h.callQuiesceOp(VolumeQuiesceFreeze, 5000, "op-queued"); resp.Error != errVolumeFreezeSuperseded.Error() {
		t.Fatalf("out-of-order thawed opID freeze error = %q, want %q", resp.Error, errVolumeFreezeSuperseded.Error())
	}
	h.mu.Lock()
	freezeCount = len(h.freezes)
	h.mu.Unlock()
	if freezeCount != 0 {
		t.Fatalf("expected zero FIFREEZE calls for superseded freezes, got %d", freezeCount)
	}

	// Fresh freeze after rollback succeeds cleanly and can be thawed normally.
	if resp := h.callQuiesce(VolumeQuiesceFreeze, 5000); resp.Error != "" {
		t.Fatalf("fresh post-rollback freeze failed: %+v", resp)
	}
	if !s.volumes.hasFrozenVolumes() {
		t.Fatal("expected volume frozen after fresh freeze")
	}
	if resp := h.callQuiesce(VolumeQuiesceThaw, 0); resp.Error != "" {
		t.Fatalf("final thaw failed: %+v", resp)
	}
}

func TestCgroupTargetSelectionSelfAndAncestorExclusion(t *testing.T) {
	mkLeaf := func(root, rel string) string {
		dir := filepath.Join(root, rel)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	cases := []struct {
		name      string
		setup     func(root string)
		selfLine  string
		wantRel   string
		wantFound bool
	}{
		{
			name: "prefers_fsb_workload_opensandbox_workload_when_osep31_active",
			setup: func(root string) {
				mkLeaf(root, "fsb-workload")
				mkLeaf(root, "opensandbox-workload")
				mkLeaf(root, "fsb-workload/opensandbox-workload")
			},
			selfLine:  "0::/fsb-system\n",
			wantRel:   "fsb-workload/opensandbox-workload",
			wantFound: true,
		},
		{
			name: "falls_back_to_root_opensandbox_workload_on_intermediate_template",
			setup: func(root string) {
				mkLeaf(root, "opensandbox-workload")
			},
			selfLine:  "0::/\n",
			wantRel:   "opensandbox-workload",
			wantFound: true,
		},
		{
			name: "falls_back_to_fsb_workload_when_osep31_disabled",
			setup: func(root string) {
				mkLeaf(root, "fsb-system")
				mkLeaf(root, "fsb-workload")
			},
			selfLine:  "0::/fsb-system\n",
			wantRel:   "fsb-workload",
			wantFound: true,
		},
		{
			name: "rejects_self_cgroup",
			setup: func(root string) {
				mkLeaf(root, "fsb-workload")
			},
			selfLine:  "0::/fsb-workload\n",
			wantFound: false,
		},
		{
			name: "rejects_ancestor_of_self",
			setup: func(root string) {
				mkLeaf(root, "fsb-workload")
			},
			selfLine:  "0::/fsb-workload/nested\n",
			wantFound: false,
		},
		{
			name: "allows_sibling_prefix_sharing_name",
			setup: func(root string) {
				mkLeaf(root, "fsb-workload")
			},
			selfLine:  "0::/fsb-workload2\n",
			wantRel:   "fsb-workload",
			wantFound: true,
		},
		{
			name: "rejects_symlink_target",
			setup: func(root string) {
				real := mkLeaf(root, "real-dir")
				if err := os.Symlink(real, filepath.Join(root, "fsb-workload")); err != nil {
					t.Fatal(err)
				}
			},
			selfLine:  "0::/fsb-system\n",
			wantFound: false,
		},
		{
			name:      "legacy_template_without_leaves_returns_false",
			setup:     func(string) {},
			selfLine:  "0::/\n",
			wantFound: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			tc.setup(root)
			selfDir, ok := parseSelfCgroupV2Dir(root, []byte(tc.selfLine))
			if !ok {
				t.Fatalf("parseSelfCgroupV2Dir(%q) failed", tc.selfLine)
			}
			got, found := resolveWorkloadFreezeTarget(root, selfDir)
			if found != tc.wantFound {
				t.Fatalf("found = %v (got=%q), want %v", found, got, tc.wantFound)
			}
			if tc.wantFound && got != filepath.Join(root, tc.wantRel) {
				t.Fatalf("target = %q, want %q", got, filepath.Join(root, tc.wantRel))
			}
		})
	}
}

func TestCmdlineAndMeminfoAndEventsParsers(t *testing.T) {
	if !cmdlineHasUnsafeDiffFlags([]byte("root=/dev/vda init_on_free=1 rw\n")) {
		t.Fatal("expected init_on_free=1 to be unsafe")
	}
	if !cmdlineHasUnsafeDiffFlags([]byte("root=/dev/vda page_poison=on\n")) {
		t.Fatal("expected page_poison=on to be unsafe")
	}
	if cmdlineHasUnsafeDiffFlags([]byte("root=/dev/vda init_on_free=1 init_on_free=0 page_poison=off\n")) {
		t.Fatal("expected last-wins override to be safe")
	}
	if cmdlineHasUnsafeDiffFlags([]byte("root=/dev/vda custom_init_on_free=1\n")) {
		t.Fatal("unexpected substring match on unrelated parameter")
	}
	if !cgroupEventsFrozen([]byte("populated 1\nfrozen 1\n")) {
		t.Fatal("expected frozen 1 to match")
	}
	if cgroupEventsFrozen([]byte("populated 1\nother_frozen 1\nfrozen 0\n")) {
		t.Fatal("unexpected match on non-frozen cgroup.events")
	}

	sample := []byte("MemTotal: 4096000 kB\nMemFree: 512000 kB\nCached: 2048000 kB\nAnonPages: 320000 kB\nSlab: 128000 kB\nSReclaimable: 96000 kB\n")
	got := parseProcMeminfo(sample)
	if got == nil || got.MemTotalKiB != 4096000 || got.MemFreeKiB != 512000 || got.CachedKiB != 2048000 ||
		got.AnonPagesKiB != 320000 || got.SlabKiB != 128000 || got.SReclaimKiB != 96000 {
		t.Fatalf("unexpected meminfo stats: %+v", got)
	}
	if parseProcMeminfo([]byte("unrelated: 123 kB\n")) != nil {
		t.Fatal("expected nil for unrecognized meminfo")
	}
}

func TestRunOptimizePauseStepPipeline(t *testing.T) {
	memBefore := []byte("MemTotal: 4096000 kB\nMemFree: 512000 kB\nCached: 2048000 kB\nSReclaimable: 128000 kB\n")
	memAfter := []byte("MemTotal: 4096000 kB\nMemFree: 2560000 kB\nCached: 32000 kB\nSReclaimable: 16000 kB\n")

	setupCgroup := func(t *testing.T, events string) (string, string) {
		t.Helper()
		root := t.TempDir()
		wl := filepath.Join(root, "fsb-workload")
		if err := os.MkdirAll(wl, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wl, "cgroup.freeze"), []byte("0"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wl, "cgroup.events"), []byte(events), 0o644); err != nil {
			t.Fatal(err)
		}
		return root, wl
	}

	stepOutcomes := func(steps []OptimizeStepResult) map[string]string {
		m := make(map[string]string, len(steps))
		for _, s := range steps {
			m[s.Step] = s.Outcome
		}
		return m
	}

	newTestOps := func(cgRoot string, isCG2 bool, files map[string][]byte) optimizePauseOps {
		ops := defaultOptimizePauseOps()
		ops.cgroupRoot = cgRoot
		ops.isCgroup2 = func(string) bool { return isCG2 }
		ops.pollInterval = time.Millisecond
		ops.readFile = func(path string) ([]byte, error) {
			if data, ok := files[path]; ok {
				return data, nil
			}
			return os.ReadFile(path)
		}
		return ops
	}

	t.Run("full_happy_path_freeze_and_stock_kernel_flush_enoent", func(t *testing.T) {
		cgRoot, wl := setupCgroup(t, "populated 1\nfrozen 1\n")
		wf := newWorkloadFreezeState()
		defer wf.close()
		var writes []string
		var bgWG sync.WaitGroup
		reads := 0
		ops := newTestOps(cgRoot, true, map[string][]byte{
			procSelfCgroupPath: []byte("0::/fsb-system\n"),
			procCmdlinePath:    []byte("root=/dev/vda rw\n"),
		})
		baseRead := ops.readFile
		ops.readFile = func(path string) ([]byte, error) {
			if path == procMeminfoPath {
				reads++
				if reads == 1 {
					return memBefore, nil
				}
				return memAfter, nil
			}
			return baseRead(path)
		}
		ops.syncRoot = func() error { writes = append(writes, "syncRoot"); return nil }
		ops.writeFile = func(path string, data []byte) error {
			writes = append(writes, path+"="+string(data))
			if path == sysfsPageReportingFlushPath {
				return os.ErrNotExist
			}
			return nil
		}
		res, err := runOptimizePauseWithOps(ops, wf, defaultPauseOptimizeOptions(), wf.currentThawEpoch(), "", &bgWG)
		bgWG.Wait()
		if err != nil || !res.WorkloadsFrozen || res.FrozenCgroup != wl || res.FPRFlushed || res.HasStraggler {
			t.Fatalf("unexpected res=%+v err=%v", res, err)
		}
		got := stepOutcomes(res.Steps)
		if got[OptimizeStepFreezeWorkloads] != OptimizeOutcomeOK ||
			got[OptimizeStepSyncRootfs] != OptimizeOutcomeOK ||
			got[OptimizeStepTrimRootfs] != OptimizeOutcomeSkippedDisabled ||
			got[OptimizeStepDropCaches] != OptimizeOutcomeOK ||
			got[OptimizeStepCompactMemory] != OptimizeOutcomeOK ||
			got[OptimizeStepFlushFPR] != OptimizeOutcomeSkippedUnsupported {
			t.Fatalf("unexpected step outcomes: %v", got)
		}
		if err := wf.unfreeze(""); err != nil {
			t.Fatalf("unfreeze: %v", err)
		}
		if err := wf.unfreeze(""); err != nil {
			t.Fatalf("second unfreeze: %v", err)
		}
		if writes[len(writes)-1] != filepath.Join(wl, "cgroup.freeze")+"=0" {
			t.Fatalf("expected cgroup.freeze=0 on unfreeze, writes=%v", writes)
		}
	})

	t.Run("diff_unsafe_kernel_skips_with_zero_mutation", func(t *testing.T) {
		wf := newWorkloadFreezeState()
		defer wf.close()
		mutated := false
		ops := newTestOps("", false, map[string][]byte{procCmdlinePath: []byte("root=/dev/vda init_on_free=1\n")})
		ops.syncRoot = func() error { mutated = true; return nil }
		ops.writeFile = func(string, []byte) error { mutated = true; return nil }
		opts := defaultPauseOptimizeOptions()
		opts.IsDiffSnapshot = true
		opts.CompactMemoryMs = 0
		res, err := runOptimizePauseWithOps(ops, wf, opts, wf.currentThawEpoch(), "", nil)
		if err != nil || !res.UnsafeKernel || res.WorkloadsFrozen || len(res.Steps) != 0 || mutated {
			t.Fatalf("unexpected unsafe kernel result=%+v err=%v mutated=%v", res, err, mutated)
		}
	})

	t.Run("freeze_timeout_rolls_back_and_continues_pipeline", func(t *testing.T) {
		cgRoot, wl := setupCgroup(t, "populated 1\nfrozen 0\n")
		wf := newWorkloadFreezeState()
		defer wf.close()
		var freezeWrites []string
		var bgWG sync.WaitGroup
		ops := newTestOps(cgRoot, true, map[string][]byte{
			procSelfCgroupPath: []byte("0::/fsb-system\n"),
			procMeminfoPath:    memBefore,
		})
		ops.syncRoot = func() error { return nil }
		ops.writeFile = func(path string, data []byte) error {
			if path == filepath.Join(wl, "cgroup.freeze") {
				freezeWrites = append(freezeWrites, string(data))
			}
			if path == sysfsPageReportingFlushPath {
				return os.ErrNotExist
			}
			return nil
		}
		opts := PauseOptimizeOptions{FreezeWorkloadsMs: 15, FreezeLeaseMs: 5000, SyncRootfsMs: 500, DropCachesMs: 500, CompactMemoryMs: 0}
		res, err := runOptimizePauseWithOps(ops, wf, opts, wf.currentThawEpoch(), "", &bgWG)
		bgWG.Wait()
		if err != nil || res.WorkloadsFrozen {
			t.Fatalf("expected rolled-back freeze, res=%+v err=%v", res, err)
		}
		if !slices.Equal(freezeWrites, []string{"1", "0"}) {
			t.Fatalf("freezeWrites = %v, want [1 0]", freezeWrites)
		}
		got := stepOutcomes(res.Steps)
		if got[OptimizeStepFreezeWorkloads] != OptimizeOutcomeTimedOut || got[OptimizeStepDropCaches] != OptimizeOutcomeOK {
			t.Fatalf("expected freeze timed_out + drop_caches ok, got %v", got)
		}
	})

	t.Run("sync_timeout_continues_to_drop_caches_and_flush_fpr", func(t *testing.T) {
		wf := newWorkloadFreezeState()
		defer wf.close()
		releaseSync := make(chan struct{})
		defer close(releaseSync)
		var bgWG sync.WaitGroup
		ops := newTestOps("", false, map[string][]byte{procMeminfoPath: memAfter})
		ops.syncRoot = func() error { <-releaseSync; return nil }
		ops.writeFile = func(string, []byte) error { return nil }
		opts := PauseOptimizeOptions{FreezeWorkloadsMs: 500, SyncRootfsMs: 15, DropCachesMs: 500, CompactMemoryMs: 500}
		res, err := runOptimizePauseWithOps(ops, wf, opts, wf.currentThawEpoch(), "", &bgWG)
		if err != nil || !res.HasStraggler || !res.FPRFlushed {
			t.Fatalf("unexpected sync-timeout res=%+v err=%v", res, err)
		}
		got := stepOutcomes(res.Steps)
		if got[OptimizeStepFreezeWorkloads] != OptimizeOutcomeSkippedNoCgroup ||
			got[OptimizeStepSyncRootfs] != OptimizeOutcomeTimedOut ||
			got[OptimizeStepDropCaches] != OptimizeOutcomeOK ||
			got[OptimizeStepCompactMemory] != OptimizeOutcomeOK ||
			got[OptimizeStepFlushFPR] != OptimizeOutcomeOK {
			t.Fatalf("unexpected outcomes: %v", got)
		}
	})

	t.Run("drop_caches_error_skips_compact_memory_and_flush_fpr", func(t *testing.T) {
		wf := newWorkloadFreezeState()
		defer wf.close()
		var bgWG sync.WaitGroup
		compactCalled := false
		ops := newTestOps("", false, map[string][]byte{procMeminfoPath: memBefore})
		ops.syncRoot = func() error { return nil }
		ops.writeFile = func(path string, _ []byte) error {
			if path == sysctlDropCachesPath {
				return errors.New("eperm")
			}
			if path == sysctlCompactMemoryPath {
				compactCalled = true
			}
			return nil
		}
		opts := PauseOptimizeOptions{SyncRootfsMs: 500, DropCachesMs: 500, CompactMemoryMs: 500}
		res, err := runOptimizePauseWithOps(ops, wf, opts, wf.currentThawEpoch(), "", &bgWG)
		bgWG.Wait()
		if err != nil || compactCalled || res.FPRFlushed {
			t.Fatalf("unexpected drop-error res=%+v err=%v compactCalled=%v", res, err, compactCalled)
		}
		got := stepOutcomes(res.Steps)
		if got[OptimizeStepDropCaches] != OptimizeOutcomeError ||
			got[OptimizeStepCompactMemory] != OptimizeOutcomeSkippedDisabled ||
			got[OptimizeStepFlushFPR] != OptimizeOutcomeSkippedDisabled {
			t.Fatalf("unexpected outcomes: %v", got)
		}
	})

	t.Run("auto_thaw_lease_fires_on_host_crash_and_stale_gen_never_unfreezes_new_pause", func(t *testing.T) {
		wf := newWorkloadFreezeState()
		defer wf.close()
		thawed := make(chan string, 4)
		writeFn := func(path string, data []byte) error {
			if string(data) == "0" {
				thawed <- path
			}
			return nil
		}
		gen1, err := wf.freeze("/cg/wl1", 25*time.Millisecond, wf.currentThawEpoch(), "", writeFn)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case p := <-thawed:
			if p != filepath.Join("/cg/wl1", "cgroup.freeze") {
				t.Fatalf("auto-thawed unexpected path %q", p)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("auto-thaw safety lease did not fire")
		}
		gen2, err := wf.freeze("/cg/wl2", time.Hour, wf.currentThawEpoch(), "", writeFn)
		if err != nil || gen2 <= gen1 {
			t.Fatalf("second freeze failed: gen2=%d err=%v", gen2, err)
		}
		wf.autoThaw(gen1)
		if !wf.isActive(gen2) {
			t.Fatal("stale timer generation unfroze newer pause")
		}
		if err := wf.unfreeze(""); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("concurrent_unfreeze_before_freeze_supersedes_late_cgroup_freeze", func(t *testing.T) {
		cgRoot, wl := setupCgroup(t, "populated 1\nfrozen 1\n")
		m, _ := fixture(t)
		s, err := NewService(m)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		step0Entered, releaseStep0 := make(chan struct{}), make(chan struct{})
		wroteFreeze := false
		ops := newTestOps(cgRoot, true, map[string][]byte{procSelfCgroupPath: []byte("0::/fsb-system\n")})
		baseRead := ops.readFile
		ops.readFile = func(path string) ([]byte, error) {
			if path == procMeminfoPath {
				select {
				case <-step0Entered:
				default:
					close(step0Entered)
					<-releaseStep0
				}
				return memBefore, nil
			}
			return baseRead(path)
		}
		ops.syncRoot = func() error { return nil }
		ops.writeFile = func(path string, data []byte) error {
			if path == filepath.Join(wl, "cgroup.freeze") && string(data) == "1" {
				wroteFreeze = true
			}
			if path == sysfsPageReportingFlushPath {
				return os.ErrNotExist
			}
			return nil
		}
		s.optimizePauseFn = func(opts PauseOptimizeOptions, attemptEpoch uint64, opID string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
			return runOptimizePauseWithOps(ops, s.workloadFreeze, opts, attemptEpoch, opID, bgWG)
		}

		optDone := make(chan Response, 1)
		go func() {
			optDone <- s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch})
		}()
		<-step0Entered

		// Host thaw barrier arrives while optimize_pause is still in Step 0 before wf.freeze().
		if resp := s.Handle(Request{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch}); resp.Error != "" {
			t.Fatalf("unfreeze_workloads failed: %+v", resp)
		}
		close(releaseStep0)
		optResp := <-optDone
		if optResp.Error != "" || optResp.WorkloadsFrozen || wroteFreeze {
			t.Fatalf("late freeze must be superseded: resp=%+v wroteFreeze=%v", optResp, wroteFreeze)
		}
		got := stepOutcomes(optResp.OptimizeSteps)
		if got[OptimizeStepFreezeWorkloads] != OptimizeOutcomeError {
			t.Fatalf("freeze_workloads outcome = %q, want error", got[OptimizeStepFreezeWorkloads])
		}
	})

	t.Run("failed_prior_thaw_preserved_on_reentrant_freeze_failure", func(t *testing.T) {
		wf := newWorkloadFreezeState()
		defer wf.close()

		var failThaw bool
		var mu sync.Mutex
		var writes []string
		writeFn := func(path string, data []byte) error {
			mu.Lock()
			defer mu.Unlock()
			writes = append(writes, path+"="+string(data))
			if string(data) == "0" && failThaw {
				return errors.New("injected thaw failure")
			}
			return nil
		}

		if _, err := wf.freeze("/cg/wl1", time.Hour, wf.currentThawEpoch(), "", writeFn); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		failThaw = true
		mu.Unlock()
		if err := wf.unfreeze(""); err == nil {
			t.Fatal("expected thaw failure")
		}
		// Re-entering freeze while prior thaw is failing must keep /cg/wl1 tracked and retryable.
		if _, err := wf.freeze("/cg/wl2", time.Hour, wf.currentThawEpoch(), "", writeFn); err == nil {
			t.Fatal("expected reentrant freeze to fail when prior cgroup cannot thaw")
		}
		mu.Lock()
		failThaw = false
		mu.Unlock()
		if err := wf.unfreeze(""); err != nil {
			t.Fatalf("subsequent unfreeze failed: %v", err)
		}
		mu.Lock()
		last := writes[len(writes)-1]
		mu.Unlock()
		if last != filepath.Join("/cg/wl1", "cgroup.freeze")+"=0" {
			t.Fatalf("last write = %q, want thaw of original /cg/wl1", last)
		}
	})

	t.Run("queued_optimize_admitted_before_thaw_never_freezes", func(t *testing.T) {
		cgRoot, wl := setupCgroup(t, "populated 1\nfrozen 1\n")
		m, _ := fixture(t)
		s, err := NewService(m)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		wroteFreeze := false
		ops := newTestOps(cgRoot, true, map[string][]byte{
			procSelfCgroupPath: []byte("0::/fsb-system\n"),
			procMeminfoPath:    memBefore,
		})
		ops.syncRoot = func() error { return nil }
		ops.writeFile = func(path string, data []byte) error {
			if path == filepath.Join(wl, "cgroup.freeze") && string(data) == "1" {
				wroteFreeze = true
			}
			if path == sysfsPageReportingFlushPath {
				return os.ErrNotExist
			}
			return nil
		}
		s.optimizePauseFn = func(opts PauseOptimizeOptions, attemptEpoch uint64, opID string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
			return runOptimizePauseWithOps(ops, s.workloadFreeze, opts, attemptEpoch, opID, bgWG)
		}

		// Simulate ServeVSock accepting optimize_pause and capturing admissionEpoch
		// before its goroutine runs, while unfreeze_workloads runs first.
		admissionEpoch := s.currentWorkloadThawEpoch()
		if resp := s.Handle(Request{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch}); resp.Error != "" {
			t.Fatalf("unfreeze_workloads failed: %+v", resp)
		}

		rawReq, err := json.Marshal(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch})
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := s.serveOneWithEpochs(bytes.NewReader(append(rawReq, '\n')), &out, admissionEpochs{workloadThaw: admissionEpoch}); err != nil {
			t.Fatalf("serveOneWithEpochs: %v", err)
		}
		var optResp Response
		if err := json.Unmarshal(out.Bytes(), &optResp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if optResp.Error != "" || optResp.WorkloadsFrozen || wroteFreeze {
			t.Fatalf("queued optimize_pause must not freeze after thaw: resp=%+v wroteFreeze=%v", optResp, wroteFreeze)
		}
		if got := stepOutcomes(optResp.OptimizeSteps); got[OptimizeStepFreezeWorkloads] != OptimizeOutcomeError {
			t.Fatalf("freeze_workloads outcome = %q, want error", got[OptimizeStepFreezeWorkloads])
		}
	})

	t.Run("thaw_with_operation_id_invalidates_out_of_order_optimize", func(t *testing.T) {
		cgRoot, wl := setupCgroup(t, "populated 1\nfrozen 1\n")
		m, _ := fixture(t)
		s, err := NewService(m)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		var freezeWrites int
		ops := newTestOps(cgRoot, true, map[string][]byte{
			procSelfCgroupPath: []byte("0::/fsb-system\n"),
			procMeminfoPath:    memBefore,
		})
		ops.syncRoot = func() error { return nil }
		ops.writeFile = func(path string, data []byte) error {
			if path == filepath.Join(wl, "cgroup.freeze") && string(data) == "1" {
				freezeWrites++
			}
			if path == sysfsPageReportingFlushPath {
				return os.ErrNotExist
			}
			return nil
		}
		s.optimizePauseFn = func(opts PauseOptimizeOptions, attemptEpoch uint64, opID string, bgWG *sync.WaitGroup) (optimizePauseResult, error) {
			return runOptimizePauseWithOps(ops, s.workloadFreeze, opts, attemptEpoch, opID, bgWG)
		}

		// unfreeze_workloads(op-late) arrives before optimize_pause(op-late) is even admitted.
		if resp := s.Handle(Request{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, OperationID: "op-late"}); resp.Error != "" {
			t.Fatalf("unfreeze_workloads failed: %+v", resp)
		}
		lateResp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, OperationID: "op-late"})
		if lateResp.Error != "" || lateResp.WorkloadsFrozen || freezeWrites != 0 {
			t.Fatalf("out-of-order optimize_pause(op-late) must not freeze: resp=%+v freezeWrites=%d", lateResp, freezeWrites)
		}
		if got := stepOutcomes(lateResp.OptimizeSteps); got[OptimizeStepFreezeWorkloads] != OptimizeOutcomeError {
			t.Fatalf("freeze_workloads outcome = %q, want error", got[OptimizeStepFreezeWorkloads])
		}

		// A fresh attempt with a new operation ID freezes normally.
		nextResp := s.Handle(Request{Protocol: Protocol, Method: methodOptimizePause, Epoch: s.epoch, OperationID: "op-next"})
		if nextResp.Error != "" || !nextResp.WorkloadsFrozen || freezeWrites != 1 {
			t.Fatalf("fresh optimize_pause(op-next) should freeze: resp=%+v freezeWrites=%d", nextResp, freezeWrites)
		}
		if resp := s.Handle(Request{Protocol: Protocol, Method: methodUnfreezeWorkloads, Epoch: s.epoch, OperationID: "op-next"}); resp.Error != "" {
			t.Fatalf("cleanup unfreeze failed: %+v", resp)
		}
	})
}
