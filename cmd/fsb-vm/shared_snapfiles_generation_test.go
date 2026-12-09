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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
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

func TestSharedSnapfilesMissingStateDoesNotShadowAndPrunes(t *testing.T) {
	for _, forceAll := range []bool{false, true} {
		t.Run(fmt.Sprintf("all-%t", forceAll), func(t *testing.T) {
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
			require.Equal(t, 2, *adds)

			// Simulate an interrupted prune that unlinked state.json while leaving
			// the legacy <scope>/ directory behind alongside an initialized successor.
			require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(legacy.SandboxID), legacy))
			require.NoError(t, unmount(legacy.MountPoint))
			require.NoError(t, os.Remove(cached.Device.Config))
			require.NoError(t, os.Remove(statePath(legacyHome)))

			// New creates must select the initialized successor instead of the
			// empty legacy directory.
			next := acquire("next")
			require.Equal(t, successor.SharedSnapfiles, next.SharedSnapfiles)
			require.Equal(t, 2, *adds, "empty legacy directory must not shadow an initialized successor")

			// Both normal and forced prune must remove the unreferenced directory
			// missing state.json so Janitor is never blocked.
			require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(successor.SandboxID), successor))
			require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(next.SandboxID), next))
			require.NoError(t, pruneSharedSnapfiles(ctx, client, forceAll))
			require.NoDirExists(t, legacyHome)
			if forceAll {
				require.NoDirExists(t, filepath.Dir(successor.MountPoint))
			} else {
				require.DirExists(t, filepath.Dir(successor.MountPoint))
			}
		})
	}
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
			legacyKey := legacy.SharedSnapfiles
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

			// Seed a second initialized non-retired generation on the legacy key
			// (for example, created concurrently by an older binary without
			// generation support) so both legacy and successor are active.
			require.NoError(t, releaseSandbox(ctx, client, newSandboxLayout(legacy.SandboxID), legacy))
			require.NoError(t, unmount(legacy.MountPoint))
			reinitialized := &sandboxState{SandboxID: "reinitialized", SnapfilesRef: "r.example/team/t:v1"}
			require.NoError(t, claimSandbox(newSandboxLayout(reinitialized.SandboxID), reinitialized.SandboxID))
			require.NoError(t, installSharedSnapfilesLease(global.sandboxHome(reinitialized.SandboxID), legacyKey, legacyHome, reinitialized))
			legacyConfig, err := writeSnapfilesConfig(ctx, legacyHome, resolvedImage{})
			require.NoError(t, err)
			legacyDevID, legacyDevPath, err := client.Add(ctx, legacyConfig)
			require.NoError(t, err)
			require.NoError(t, mountReadOnly(legacyDevPath, reinitialized.MountPoint))
			require.NoError(t, writeSharedSnapfiles(legacyHome, sharedSnapfilesState{
				Device: &deviceRecord{Config: legacyConfig, DevID: legacyDevID, DevPath: legacyDevPath},
			}))

			require.NoError(t, client.Del(ctx, legacyDevID))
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
					config, err := writeSnapfilesConfig(ctx, home, resolvedImage{})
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

func TestSharedSnapfilesPrunesRetiredGenerationImmediately(t *testing.T) {
	client, _, _ := sharedSnapfilesFixture(t)
	ctx := context.Background()

	// Create and retire a legacy generation while holding an active lease.
	retiredOwner := &sandboxState{SandboxID: "retired-owner", SnapfilesRef: "r.example/team/retired:v1"}
	retiredLayout := newSandboxLayout(retiredOwner.SandboxID)
	require.NoError(t, claimSandbox(retiredLayout, retiredOwner.SandboxID))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, retiredLayout.home, retiredOwner, resolvedImage{
		Lowers: []lowerLayer{{Digest: "sha256:" + strings.Repeat("0", 64), Size: 1024}},
	}, dockerConfig{}))
	retiredHome := filepath.Dir(retiredOwner.MountPoint)
	retiredCached, err := readSharedSnapfiles(retiredHome)
	require.NoError(t, err)
	require.NoError(t, client.Del(ctx, retiredCached.Device.DevID))

	replacement := &sandboxState{SandboxID: "replacement", SnapfilesRef: retiredOwner.SnapfilesRef}
	replacementLayout := newSandboxLayout(replacement.SandboxID)
	require.NoError(t, claimSandbox(replacementLayout, replacement.SandboxID))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, replacementLayout.home, replacement, resolvedImage{
		Lowers: []lowerLayer{{Digest: "sha256:" + strings.Repeat("0", 64), Size: 1024}},
	}, dockerConfig{}))
	require.NotEqual(t, retiredOwner.SharedSnapfiles, replacement.SharedSnapfiles)

	// Fill all sharedSnapfilesMaxIdle warm slots with healthy idle templates
	// (including replacement once released).
	warmHomes := []string{filepath.Dir(replacement.MountPoint)}
	require.NoError(t, releaseSandbox(ctx, client, replacementLayout, replacement))
	for i := 1; i < sharedSnapfilesMaxIdle; i++ {
		id := fmt.Sprintf("warm-%d", i)
		s := &sandboxState{SandboxID: id, SnapfilesRef: fmt.Sprintf("r.example/team/t-%d:v1", i)}
		l := newSandboxLayout(id)
		require.NoError(t, claimSandbox(l, id))
		img := resolvedImage{Lowers: []lowerLayer{{Digest: fmt.Sprintf("sha256:%064x", i), Size: 1024}}}
		require.NoError(t, acquireSharedSnapfiles(ctx, client, l.home, s, img, dockerConfig{}))
		warmHomes = append(warmHomes, filepath.Dir(s.MountPoint))
		require.NoError(t, releaseSandbox(ctx, client, l, s))
	}

	// Set a known past mtime on the retired generation's state.json and release
	// its last lease: releaseSharedSnapfilesLease must not refresh mtime on a
	// retired entry, and normal prune must evict it immediately without evicting
	// any of the sharedSnapfilesMaxIdle healthy warm entries.
	past := time.Now().Add(-time.Minute).Truncate(time.Second)
	require.NoError(t, os.Chtimes(statePath(retiredHome), past, past))
	require.NoError(t, releaseSandbox(ctx, client, retiredLayout, retiredOwner))
	info, err := os.Stat(statePath(retiredHome))
	require.NoError(t, err)
	require.True(t, info.ModTime().Equal(past), "releasing a retired lease must not refresh its mtime")

	require.NoError(t, pruneSharedSnapfiles(ctx, client, false))
	require.NoDirExists(t, retiredHome, "unreferenced retired generation must be evicted immediately")
	for _, home := range warmHomes {
		require.DirExists(t, home, "evicted retired generation must not consume warm idle slots")
	}
}

func TestSharedSnapfilesMaterializedRootfsOnlyFastPathAfterRetirement(t *testing.T) {
	setupManifestCache(t)
	global.runtimeDir = t.TempDir()
	sourceMount := t.TempDir()
	manifestRaw := []byte(`{
  "schemaVersion": 1,
  "runtime": "firecracker",
  "machine": {"vcpuCount": 2, "memoryMiB": 512, "rootfsSizeMiB": 1024, "rootfsDriveID": "rootfs", "rootfsDrivePath": "rootfs.dev"},
  "kernel": {"version": "6.1.0", "cmdline": "root=/dev/vda rw"},
  "compatibility": {"cpuArch": "x86_64", "firecrackerVersion": "1.17.0"},
  "platform": {"snapshotMode": "rootfsOnly"}
}`)
	require.NoError(t, os.WriteFile(filepath.Join(sourceMount, inDiskManifest), manifestRaw, 0o600))

	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte("#!/bin/sh\nset -eu\nrmdir \"$6\"\nln -s '"+sourceMount+"' \"$6\"\n"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\nset -eu\nif [ -L \"$1\" ]; then rm \"$1\"; fi\n"), 0o755))
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

	var mu sync.Mutex
	var adds, lists int
	var devices []ublkdDevice
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/v1/add":
			var body struct {
				Config string `json:"config"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			adds++
			d := ublkdDevice{DevID: adds, Dev: fmt.Sprintf("/dev/ublkb%d", adds), Config: body.Config}
			devices = append(devices, d)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": d.DevID, "dev": d.Dev})
		case "/v1/list":
			lists++
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": devices})
		case "/v1/del", "/v1/release":
			var body struct {
				ID int `json:"dev_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			for i, d := range devices {
				if d.DevID == body.ID {
					devices = append(devices[:i], devices[i+1:]...)
					break
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.Error(w, "unexpected request", 500)
		}
	}))
	t.Cleanup(server.Close)
	target, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := &ublkdClient{httpClient: &http.Client{Transport: snapfilesTransport{target}}}

	ctx := context.Background()
	image := resolvedImage{RepoBlobURL: "https://r.example/v2/team/t/blobs", Lowers: []lowerLayer{{Digest: "sha256:" + strings.Repeat("c", 64), Size: 4096}}}
	scope, err := sharedSnapfilesKey("r.example/team/t:rootfs-only", image, dockerConfig{})
	require.NoError(t, err)

	// Seed a retired legacy generation holding an active lease.
	legacyHome := filepath.Join(sharedSnapfilesRoot(), scope)
	require.NoError(t, os.MkdirAll(legacyHome, 0o700))
	require.NoError(t, writeSharedSnapfiles(legacyHome, sharedSnapfilesState{
		Device:  &deviceRecord{Config: filepath.Join(legacyHome, snapfilesConfigName), DevID: 99, DevPath: "/dev/ublkb99"},
		Retired: true,
	}))
	legacy := &sandboxState{SandboxID: "legacy-ro", SnapfilesRef: "r.example/team/t:rootfs-only"}
	require.NoError(t, claimSandbox(newSandboxLayout(legacy.SandboxID), legacy.SandboxID))
	require.NoError(t, installSharedSnapfilesLease(global.sandboxHome(legacy.SandboxID), scope, legacyHome, legacy))

	// First create under the retired scope creates and materializes a new generation.
	first := &sandboxState{SandboxID: "gen-first", SnapfilesRef: "r.example/team/t:rootfs-only"}
	require.NoError(t, claimSandbox(newSandboxLayout(first.SandboxID), first.SandboxID))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(first.SandboxID), first, image, dockerConfig{}))
	require.NotEqual(t, scope, first.SharedSnapfiles)
	require.Equal(t, 1, adds)

	// Subsequent concurrent creates must hit the LOCK_SH materialized fast path
	// on the rotated generation with zero ublkd.List / ublkd.Add RPCs.
	mu.Lock()
	listsBefore := lists
	mu.Unlock()
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := range 4 {
		id := fmt.Sprintf("gen-warm-%d", i)
		s := &sandboxState{SandboxID: id, SnapfilesRef: first.SnapfilesRef}
		l := newSandboxLayout(id)
		require.NoError(t, claimSandbox(l, id))
		wg.Add(1)
		go func(state *sandboxState, home string) {
			defer wg.Done()
			errs <- acquireSharedSnapfiles(ctx, client, home, state, image, dockerConfig{})
		}(s, l.home)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	mu.Lock()
	require.Equal(t, 1, adds, "warm creates on rotated RootfsOnly generation must not add ublk device")
	require.Equal(t, listsBefore, lists, "warm creates on rotated RootfsOnly generation must hit LOCK_SH fast path without ublkd.List")
	mu.Unlock()
	gotManifest, err := os.ReadFile(filepath.Join(global.sandboxHome("gen-warm-0"), snapfilesMount, inDiskManifest))
	require.NoError(t, err)
	require.Equal(t, artifacts.SHA256Of(manifestRaw), artifacts.SHA256Of(gotManifest))
}

func TestSharedSnapfilesMaterializeCleansLeftoverUninitializedMountDir(t *testing.T) {
	freshManifest := []byte(`{
  "schemaVersion": 1,
  "runtime": "firecracker",
  "machine": {"vcpuCount": 2, "memoryMiB": 512, "rootfsSizeMiB": 1024, "rootfsDriveID": "rootfs", "rootfsDrivePath": "rootfs.dev"},
  "kernel": {"version": "6.1.0", "cmdline": "root=/dev/vda rw"},
  "compatibility": {"cpuArch": "x86_64", "firecrackerVersion": "1.17.0"},
  "platform": {"snapshotMode": "rootfsOnly"}
}`)

	t.Run("reuses-uninitialized-dir-with-leftover-snapfiles", func(t *testing.T) {
		setupManifestCache(t)
		global.runtimeDir = t.TempDir()
		sourceMount := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(sourceMount, inDiskManifest), freshManifest, 0o600))

		bin := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte("#!/bin/sh\nset -eu\nrmdir \"$6\"\nln -s '"+sourceMount+"' \"$6\"\n"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\nset -eu\nif [ -L \"$1\" ]; then rm \"$1\"; fi\n"), 0o755))
		t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

		var mu sync.Mutex
		var devices []ublkdDevice
		nextID := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch r.URL.Path {
			case "/v1/add":
				var body struct {
					Config string `json:"config"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				nextID++
				d := ublkdDevice{DevID: nextID, Dev: fmt.Sprintf("/dev/ublkb%d", nextID), Config: body.Config}
				devices = append(devices, d)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": d.DevID, "dev": d.Dev})
			case "/v1/list":
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": devices})
			case "/v1/del", "/v1/release":
				var body struct {
					ID int `json:"dev_id"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				for i, d := range devices {
					if d.DevID == body.ID {
						devices = append(devices[:i], devices[i+1:]...)
						break
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			default:
				http.Error(w, "unexpected request", 500)
			}
		}))
		t.Cleanup(server.Close)
		target, err := url.Parse(server.URL)
		require.NoError(t, err)
		client := &ublkdClient{httpClient: &http.Client{Transport: snapfilesTransport{target}}}

		image := resolvedImage{RepoBlobURL: "https://r.example/v2/team/t/blobs", Lowers: []lowerLayer{{Digest: "sha256:" + strings.Repeat("d", 64), Size: 4096}}}
		scope, err := sharedSnapfilesKey("r.example/team/t:leftover", image, dockerConfig{})
		require.NoError(t, err)

		// Simulate an interrupted os.RemoveAll(home) on a materialized RootfsOnly
		// generation that removed state.json but left snapfiles/vm-manifest.json behind.
		orphanHome := filepath.Join(sharedSnapfilesRoot(), scope)
		orphanMount := filepath.Join(orphanHome, snapfilesMount)
		require.NoError(t, os.MkdirAll(orphanMount, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(orphanMount, inDiskManifest), []byte(`{"stale":true}`), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(orphanMount, "stale-extra"), []byte("leftover"), 0o600))

		state := &sandboxState{SandboxID: "reuse-leftover", SnapfilesRef: "r.example/team/t:leftover"}
		require.NoError(t, claimSandbox(newSandboxLayout(state.SandboxID), state.SandboxID))
		require.NoError(t, acquireSharedSnapfiles(context.Background(), client, global.sandboxHome(state.SandboxID), state, image, dockerConfig{}))

		gotManifest, err := os.ReadFile(filepath.Join(state.MountPoint, inDiskManifest))
		require.NoError(t, err)
		require.Equal(t, artifacts.SHA256Of(freshManifest), artifacts.SHA256Of(gotManifest))
		require.NoFileExists(t, filepath.Join(state.MountPoint, "stale-extra"))
		cached, err := readSharedSnapfiles(orphanHome)
		require.NoError(t, err)
		require.True(t, cached.RootfsOnly)
		require.Nil(t, cached.Device)
	})

	t.Run("materialize-cleans-non-empty-mountpoint-after-unmount", func(t *testing.T) {
		setupManifestCache(t)
		global.runtimeDir = t.TempDir()
		sourceMount := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(sourceMount, inDiskManifest), freshManifest, 0o600))

		// Simulate real kernel umount exposing a leftover non-empty directory
		// underneath the unmounted mountpoint.
		bin := t.TempDir()
		umountScript := "#!/bin/sh\nset -eu\nrm -f \"$1\"\nmkdir -p \"$1\"\nprintf 'stale' > \"$1/vm-manifest.json\"\n"
		require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte(umountScript), 0o755))
		t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

		var devices []ublkdDevice
		home := filepath.Join(sharedSnapfilesRoot(), "direct-materialize")
		mountPoint := filepath.Join(home, snapfilesMount)
		configPath := filepath.Join(home, snapfilesConfigName)
		require.NoError(t, os.MkdirAll(home, 0o700))
		require.NoError(t, os.WriteFile(configPath, []byte(`{}`), 0o600))
		require.NoError(t, os.Symlink(sourceMount, mountPoint))
		devices = append(devices, ublkdDevice{DevID: 7, Dev: "/dev/ublkb7", Config: configPath})

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/list":
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": devices})
			case "/v1/del", "/v1/release":
				devices = nil
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			default:
				http.Error(w, "unexpected request", 500)
			}
		}))
		t.Cleanup(server.Close)
		target, err := url.Parse(server.URL)
		require.NoError(t, err)
		client := &ublkdClient{httpClient: &http.Client{Transport: snapfilesTransport{target}}}

		state := &sandboxState{SandboxID: "mat-direct", SharedSnapfiles: "direct-materialize", MountPoint: mountPoint}
		cached := sharedSnapfilesState{Device: &deviceRecord{Config: configPath, DevID: 7, DevPath: "/dev/ublkb7"}}
		persist := func() error { return writeSharedSnapfiles(home, cached) }
		require.NoError(t, materializeRootfsOnlySnapfiles(context.Background(), client, home, state, &cached, persist))

		gotManifest, err := os.ReadFile(filepath.Join(mountPoint, inDiskManifest))
		require.NoError(t, err)
		require.Equal(t, artifacts.SHA256Of(freshManifest), artifacts.SHA256Of(gotManifest))
		require.True(t, cached.RootfsOnly)
		require.Nil(t, cached.Device)
	})
}
