package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSharedSnapfilesRepeatedRestartAndConcurrentGenerationAcquire(t *testing.T) {
	client, adds, _ := sharedSnapfilesFixture(t)
	ctx := context.Background()
	var survivors []*sandboxState
	for epoch := range 3 {
		states := make([]*sandboxState, 4)
		results := make(chan error, len(states))
		for i := range states {
			state := &sandboxState{SandboxID: fmt.Sprintf("epoch-%d-%d", epoch, i), SnapfilesRef: "r.example/team/t:v1"}
			states[i] = state
			require.NoError(t, claimSandbox(newSandboxLayout(state.SandboxID), state.SandboxID))
			go func() {
				results <- acquireSharedSnapfiles(ctx, client, global.sandboxHome(state.SandboxID), state, resolvedImage{}, dockerConfig{})
			}()
		}
		var failures []error
		for range states {
			failures = append(failures, <-results)
		}
		require.NoError(t, errors.Join(failures...))
		require.Equal(t, epoch+1, *adds, "one replacement for all concurrent creates")
		for _, state := range states {
			require.Equal(t, states[0].SharedSnapfiles, state.SharedSnapfiles)
			durable, err := readState(global.sandboxHome(state.SandboxID))
			require.NoError(t, err)
			require.Equal(t, state.SharedSnapfiles, durable.SharedSnapfiles)
		}
		for _, old := range survivors {
			require.NotEqual(t, old.SharedSnapfiles, states[0].SharedSnapfiles)
			require.True(t, isMounted(old.MountPoint))
		}
		survivors = append(survivors, states...)
		if epoch < 2 {
			require.NoError(t, client.Del(ctx, epoch+1))
		}
	}
	latest := survivors[len(survivors)-1]
	unlock, err := lockSharedSnapfiles(ctx, latest.SharedSnapfiles)
	require.NoError(t, err)
	_, err = pruneSharedSnapfilesEntry(ctx, client, survivors[0].SharedSnapfiles, true, 0)
	require.ErrorIs(t, err, errBusy, "old and new generations must share the eviction lock")
	unlock()

	for _, state := range survivors[:len(survivors)-1] {
		require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(state.SandboxID), state))
	}
	for _, state := range []*sandboxState{survivors[0], survivors[4]} {
		key := filepath.Base(filepath.Dir(state.MountPoint))
		_, err := pruneSharedSnapfilesEntry(ctx, client, key, true, 0)
		require.NoError(t, err)
		require.NoDirExists(t, filepath.Dir(state.MountPoint))
	}
	// Selection must still find the live generation after the legacy entry is gone.
	next := &sandboxState{SandboxID: "after-prune", SnapfilesRef: latest.SnapfilesRef}
	require.NoError(t, claimSandbox(newSandboxLayout(next.SandboxID), next.SandboxID))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(next.SandboxID), next, resolvedImage{}, dockerConfig{}))
	require.Equal(t, latest.SharedSnapfiles, next.SharedSnapfiles)
	require.Equal(t, 3, *adds)

	// Lost state must recover ownership from a generation alias during teardown.
	require.NoError(t, os.Remove(statePath(global.sandboxHome(latest.SandboxID))))
	aliasOnly := &sandboxState{SandboxID: latest.SandboxID}
	require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(latest.SandboxID), aliasOnly))
	require.True(t, isMounted(next.MountPoint))
	require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(next.SandboxID), next))
	require.NoError(t, pruneSharedSnapfiles(ctx, client, true))
}

func TestSharedSnapfilesRecoversSuccessorAfterInterruptedPrune(t *testing.T) {
	for _, successorMissing := range []bool{false, true} {
		t.Run(fmt.Sprintf("successor-missing-%t", successorMissing), func(t *testing.T) {
			client, adds, _ := sharedSnapfilesFixture(t)
			ctx := context.Background()
			acquire := func(id string) *sandboxState {
				state := &sandboxState{SandboxID: id, SnapfilesRef: "r.example/team/t:v1"}
				require.NoError(t, claimSandbox(newSandboxLayout(id), id))
				require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(id), state, resolvedImage{}, dockerConfig{}))
				return state
			}
			legacy := acquire("legacy")
			legacyHome := filepath.Dir(legacy.MountPoint)
			cached, err := readSharedSnapfiles(legacyHome)
			require.NoError(t, err)
			require.NoError(t, client.Del(ctx, cached.Device.DevID))
			successor := acquire("successor")
			successorHome := filepath.Dir(successor.MountPoint)
			before, err := readSharedSnapfiles(successorHome)
			require.NoError(t, err)
			config, err := os.ReadFile(before.Device.Config)
			require.NoError(t, err)

			// A prune can stop after unlinking state.json but before removing
			// the directory, allowing the legacy key to be initialized again.
			require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(legacy.SandboxID), legacy))
			require.NoError(t, unmount(legacy.MountPoint))
			require.NoError(t, os.Remove(cached.Device.Config))
			require.NoError(t, os.Remove(statePath(legacyHome)))
			reinitialized := acquire("reinitialized")
			require.Equal(t, legacy.MountPoint, reinitialized.MountPoint)
			require.NotEqual(t, successor.SharedSnapfiles, reinitialized.SharedSnapfiles)
			cached, err = readSharedSnapfiles(legacyHome)
			require.NoError(t, err)
			require.NoError(t, client.Del(ctx, cached.Device.DevID))
			if successorMissing {
				require.NoError(t, client.Del(ctx, before.Device.DevID))
			}

			next := acquire("next")
			require.NotEqual(t, reinitialized.SharedSnapfiles, next.SharedSnapfiles)
			if successorMissing {
				require.NotEqual(t, successor.SharedSnapfiles, next.SharedSnapfiles, "a stale successor must also be retired")
				require.Equal(t, 4, *adds)
			} else {
				require.Equal(t, successor.SharedSnapfiles, next.SharedSnapfiles)
				require.Equal(t, 3, *adds, "a live successor must not be attached again")
			}
			after, err := readSharedSnapfiles(successorHome)
			require.NoError(t, err)
			require.Equal(t, before.Device, after.Device, "preserve the successor's cleanup ownership")
			require.Equal(t, successorMissing, after.Retired)
			afterConfig, err := os.ReadFile(before.Device.Config)
			require.NoError(t, err)
			require.Equal(t, config, afterConfig)
			for _, survivor := range []*sandboxState{successor, reinitialized} {
				durable, err := readState(global.sandboxHome(survivor.SandboxID))
				require.NoError(t, err)
				require.Equal(t, survivor.SharedSnapfiles, durable.SharedSnapfiles)
				alias, err := sharedSnapfilesAlias(global.sandboxHome(survivor.SandboxID))
				require.NoError(t, err)
				require.Equal(t, survivor.SharedSnapfiles, alias)
				require.True(t, isMounted(survivor.MountPoint))
			}
			for _, state := range []*sandboxState{successor, reinitialized, next} {
				require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(state.SandboxID), state))
			}
			require.NoError(t, pruneSharedSnapfiles(ctx, client, true))
		})
	}
}

func TestSharedSnapfilesResumesInterruptedGenerationRotation(t *testing.T) {
	for _, interruption := range []string{"retirement-write", "after-retirement", "after-lease", "after-add"} {
		t.Run(interruption, func(t *testing.T) {
			client, adds, _ := sharedSnapfilesFixture(t)
			ctx := context.Background()
			old := &sandboxState{SandboxID: "old", SnapfilesRef: "r.example/team/t:v1"}
			require.NoError(t, claimSandbox(newSandboxLayout(old.SandboxID), old.SandboxID))
			require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(old.SandboxID), old, resolvedImage{}, dockerConfig{}))
			cached, err := readSharedSnapfiles(filepath.Dir(old.MountPoint))
			require.NoError(t, err)
			require.NoError(t, client.Del(ctx, cached.Device.DevID))
			candidate := &sandboxState{SandboxID: "interrupted", SharedSnapfiles: old.SharedSnapfiles, MountPoint: old.MountPoint}
			persist := func() error {
				if interruption == "retirement-write" {
					return errors.New("write failed")
				}
				raw, err := json.Marshal(cached)
				if err != nil {
					return err
				}
				return writeFileAtomic(statePath(filepath.Dir(old.MountPoint)), raw, 0600)
			}
			err = recoverSharedSnapfilesDevice(ctx, client, candidate, &cached, persist)
			if interruption == "retirement-write" {
				require.ErrorContains(t, err, "write failed")
			} else {
				require.NoError(t, err)
			}
			var interruptedKey string
			if interruption == "after-lease" || interruption == "after-add" {
				interruptedKey, err = currentSharedSnapfilesKey(old.SharedSnapfiles)
				require.NoError(t, err)
				home := filepath.Join(sharedSnapfilesRoot(), interruptedKey)
				require.NoError(t, os.MkdirAll(home, 0700))
				require.NoError(t, claimSandbox(newSandboxLayout(candidate.SandboxID), candidate.SandboxID))
				require.NoError(t, installSharedSnapfilesLease(global.sandboxHome(candidate.SandboxID), interruptedKey, home, candidate))
				if interruption == "after-add" {
					config, err := writeSnapfilesConfig(home, resolvedImage{})
					require.NoError(t, err)
					raw, err := json.Marshal(sharedSnapfilesState{Device: &deviceRecord{Config: config, DevID: -1}})
					require.NoError(t, err)
					require.NoError(t, writeFileAtomic(statePath(home), raw, 0600))
					_, _, err = client.Add(ctx, config)
					require.NoError(t, err)
				}
			}
			next := &sandboxState{SandboxID: "next", SnapfilesRef: old.SnapfilesRef}
			require.NoError(t, claimSandbox(newSandboxLayout(next.SandboxID), next.SandboxID))
			require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(next.SandboxID), next, resolvedImage{}, dockerConfig{}))
			require.NotEqual(t, old.SharedSnapfiles, next.SharedSnapfiles)
			if interruptedKey != "" {
				require.Equal(t, interruptedKey, next.SharedSnapfiles)
			}
			require.Equal(t, 2, *adds)
			require.True(t, isMounted(old.MountPoint))
		})
	}
}

func TestSharedSnapfilesRetiredPendingAddCleanup(t *testing.T) {
	client, _, _ := sharedSnapfilesFixture(t)
	ctx := context.Background()
	old := &sandboxState{SandboxID: "old", SnapfilesRef: "r.example/team/t:v1"}
	require.NoError(t, claimSandbox(newSandboxLayout(old.SandboxID), old.SandboxID))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(old.SandboxID), old, resolvedImage{}, dockerConfig{}))
	cached, err := readSharedSnapfiles(filepath.Dir(old.MountPoint))
	require.NoError(t, err)
	cached.Device.DevPath, cached.Device.DevID = "", -1
	raw, err := json.Marshal(cached)
	require.NoError(t, err)
	require.NoError(t, writeFileAtomic(statePath(filepath.Dir(old.MountPoint)), raw, 0600))

	late := false
	failFence := true
	var replacement *ublkdDevice
	var released []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/list":
			var devices []ublkdDevice
			if replacement != nil {
				devices = append(devices, *replacement)
			}
			if late {
				devices = append(devices, ublkdDevice{DevID: 7, Dev: "/dev/ublkb7", Config: cached.Device.Config})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": devices})
		case "/v1/add":
			var body struct{ Config string }
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Config == cached.Device.Config {
				late = true // An old Add finishes just before the fence acknowledges it.
				message := "device failed to start (see daemon log)"
				if failFence {
					message = "unknown failure"
				}
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": message})
				return
			}
			// Reuse the old numeric ID under a different config ownership identity.
			replacement = &ublkdDevice{DevID: 1, Dev: "/dev/ublkb1", Config: body.Config}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": 1, "dev": "/dev/ublkb1"})
		case "/v1/release":
			var body struct {
				ID int `json:"dev_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			released = append(released, body.ID)
			late = false
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.Error(w, "unexpected request", 500)
		}
	}))
	t.Cleanup(server.Close)
	target, err := url.Parse(server.URL)
	require.NoError(t, err)
	client = &ublkdClient{httpClient: &http.Client{Transport: snapfilesTransport{target}}}
	next := &sandboxState{SandboxID: "next", SnapfilesRef: old.SnapfilesRef}
	require.NoError(t, claimSandbox(newSandboxLayout(next.SandboxID), next.SandboxID))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(next.SandboxID), next, resolvedImage{}, dockerConfig{}))
	require.False(t, late, "rotation must not fence the old generation")
	key := old.SharedSnapfiles
	require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(old.SandboxID), old))
	_, err = pruneSharedSnapfilesEntry(ctx, client, key, true, 0)
	require.ErrorContains(t, err, "did not acknowledge")
	require.Empty(t, released)
	require.FileExists(t, statePath(filepath.Dir(old.MountPoint)))
	failFence = false
	_, err = pruneSharedSnapfilesEntry(ctx, client, key, true, 0)
	require.NoError(t, err)
	require.Equal(t, []int{7}, released)
	require.True(t, isMounted(next.MountPoint))
	require.NoDirExists(t, filepath.Dir(old.MountPoint))
}

func TestSharedSnapfilesGenerationAliasValidation(t *testing.T) {
	setupManifestCache(t)
	home := t.TempDir()
	base := strings.Repeat("a", 64)
	generation := base + "-" + strings.Repeat("b", 32)
	for _, key := range []string{base, generation, base + "-", generation + "-extra", strings.Repeat("z", 64), "../" + generation} {
		require.NoError(t, os.Symlink(filepath.Join(sharedSnapfilesRoot(), key, snapfilesMount), filepath.Join(home, snapfilesMount)))
		alias, err := sharedSnapfilesAlias(home)
		if key == base || key == generation {
			require.NoError(t, err)
			require.Equal(t, key, alias)
		} else {
			require.ErrorContains(t, err, "invalid shared snapfiles alias")
		}
		require.NoError(t, os.Remove(filepath.Join(home, snapfilesMount)))
	}
	unlock, err := lockSharedSnapfiles(context.Background(), base)
	require.NoError(t, err)
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	_, err = lockSharedSnapfilesRead(ctx, generation)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
