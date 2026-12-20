//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"
)

func TestParseProcMeminfo(t *testing.T) {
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

func TestRunOptimizePauseWithOps(t *testing.T) {
	memBefore := []byte("MemTotal: 4096000 kB\nMemFree: 512000 kB\nCached: 2048000 kB\nSReclaimable: 128000 kB\n")
	memAfter := []byte("MemTotal: 4096000 kB\nMemFree: 2560000 kB\nCached: 32000 kB\nSReclaimable: 16000 kB\n")

	cases := []struct {
		name       string
		opts       PauseOptimizeOptions
		syncDelta  time.Duration
		writeDelta time.Duration
		writeErr   map[string]error
		wantSteps  []string
		wantErr    error
	}{
		{
			name:      "syncfs_drop_and_compact",
			opts:      PauseOptimizeOptions{DropCaches: true, CompactMemory: true},
			wantSteps: []string{"syncRoot", sysctlDropCachesPath + "=3\n", sysctlCompactMemoryPath + "=1\n"},
		},
		{
			name:      "compact_memory_enoent_non_fatal",
			opts:      PauseOptimizeOptions{DropCaches: true, CompactMemory: true},
			writeErr:  map[string]error{sysctlCompactMemoryPath: os.ErrNotExist},
			wantSteps: []string{"syncRoot", sysctlDropCachesPath + "=3\n", sysctlCompactMemoryPath + "=1\n"},
		},
		{
			name:      "deadline_after_syncfs_aborts_before_sysctl",
			opts:      PauseOptimizeOptions{DropCaches: true, CompactMemory: true},
			syncDelta: 2 * time.Second,
			wantSteps: []string{"syncRoot"},
			wantErr:   context.DeadlineExceeded,
		},
		{
			name:       "drop_only_past_deadline_does_not_false_timeout",
			opts:       PauseOptimizeOptions{DropCaches: true, CompactMemory: false},
			writeDelta: 2 * time.Second,
			wantSteps:  []string{"syncRoot", sysctlDropCachesPath + "=3\n"},
		},
		{
			name: "all_disabled_zero_side_effects",
			opts: PauseOptimizeOptions{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			var steps []string
			reads := 0
			ops := optimizePauseOps{
				syncRoot: func() error {
					steps = append(steps, "syncRoot")
					now = now.Add(tc.syncDelta)
					return nil
				},
				readMeminfo: func() ([]byte, error) {
					reads++
					if reads == 1 {
						return memBefore, nil
					}
					return memAfter, nil
				},
				writeSysctl: func(path string, data []byte) error {
					steps = append(steps, path+"="+string(data))
					now = now.Add(tc.writeDelta)
					return tc.writeErr[path]
				},
				now: func() time.Time { return now },
			}

			before, after, err := runOptimizePauseWithOps(ops, tc.opts, time.Unix(101, 500_000_000))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if !slices.Equal(steps, tc.wantSteps) {
				t.Fatalf("steps = %v, want %v", steps, tc.wantSteps)
			}
			if before == nil || before.CachedKiB != 2048000 || after == nil {
				t.Fatalf("unexpected stats before=%+v after=%+v", before, after)
			}
		})
	}
}

func TestOptimizePauseRejectedWhileVolumesFrozen(t *testing.T) {
	m, _ := fixture(t)
	s, err := NewService(m)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.optimizePauseFn = func(PauseOptimizeOptions, time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
		return &GuestMemoryStats{MemFreeKiB: 10}, &GuestMemoryStats{MemFreeKiB: 20}, nil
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
