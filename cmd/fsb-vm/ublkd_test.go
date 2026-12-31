package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/ublkd"
)

// acquireClient wires Acquire/Release to a fake transport, no daemon needed.
func acquireClient(t *testing.T, handle fenceTransport) *ublkdClient {
	t.Helper()
	return &ublkdClient{httpClient: &http.Client{Transport: handle}}
}

func TestAcquireSendsExclusiveLease(t *testing.T) {
	var method, path string
	var body map[string]string
	client := acquireClient(t, func(r *http.Request) (*http.Response, error) {
		method, path = r.Method, r.URL.Path
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		return fenceReply(200, `{"ok":true,"dev_id":7,"dev":"/dev/ublkb7","mode":"exclusive","refcount":1}`), nil
	})

	devID, dev, err := client.Acquire(context.Background(), "/state/sb/rootfs.config.v1.json")
	require.NoError(t, err)
	require.Equal(t, 7, devID)
	require.Equal(t, "/dev/ublkb7", dev)
	require.Equal(t, http.MethodPost, method)
	require.Equal(t, "/v1/acquire", path)
	require.Equal(t, "/state/sb/rootfs.config.v1.json", body[ublkdConfigKey])
	require.Equal(t, "exclusive", body["mode"])
}

func TestAcquireReportsDaemonError(t *testing.T) {
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		return fenceReply(200, `{"ok":false,"error":"no pooled device matched"}`), nil
	})

	_, _, err := client.Acquire(context.Background(), "/state/sb/rootfs.config.v1.json")
	require.ErrorContains(t, err, "no pooled device matched")
}

// A lost response leaves the lease outcome unknown: keep the config and roll
// back by listing devices.
func TestAcquireUnknownOutcomeWhenResponseLost(t *testing.T) {
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		return nil, errors.New("lost response")
	})

	_, _, err := client.Acquire(context.Background(), "/state/sb/rootfs.config.v1.json")
	require.ErrorIs(t, err, errAddOutcomeUnknown)
}

// A failed connect means the daemon never saw the request.
func TestAcquireNotSentIsNotUnknown(t *testing.T) {
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	})

	_, _, err := client.Acquire(context.Background(), "/state/sb/rootfs.config.v1.json")
	require.Error(t, err)
	require.NotErrorIs(t, err, errAddOutcomeUnknown)
}

func TestReleaseSendsDevID(t *testing.T) {
	var method, path string
	var body map[string]int
	client := acquireClient(t, func(r *http.Request) (*http.Response, error) {
		method, path = r.Method, r.URL.Path
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		return fenceReply(200, `{"ok":true,"refcount":0}`), nil
	})

	require.NoError(t, client.Release(context.Background(), 7))
	require.Equal(t, http.MethodPost, method)
	require.Equal(t, "/v1/release", path)
	require.Equal(t, 7, body["dev_id"])
}

func TestReleaseReportsDaemonError(t *testing.T) {
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		return fenceReply(404, `{"ok":false,"error":"no such device: 7"}`), nil
	})

	err := client.Release(context.Background(), 7)
	require.ErrorContains(t, err, "no such device: 7")
}

func TestAcquireRetriesDialErrorsAcrossRestart(t *testing.T) {
	attempts := 0
	client := acquireClient(t, func(r *http.Request) (*http.Response, error) {
		attempts++
		if attempts < 3 {
			return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
		}
		var body map[string]string
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.Equal(t, "/state/sb/rootfs.config.v1.json", body[ublkdConfigKey])
		return fenceReply(200, `{"ok":true,"dev_id":9,"dev":"/dev/ublkb9","mode":"exclusive","refcount":1}`), nil
	})
	client.dialRetryBudget = time.Second

	devID, dev, err := client.Acquire(context.Background(), "/state/sb/rootfs.config.v1.json")
	require.NoError(t, err)
	require.Equal(t, 3, attempts)
	require.Equal(t, 9, devID)
	require.Equal(t, "/dev/ublkb9", dev)
}

func TestAcquireNeverRetriesPostConnectError(t *testing.T) {
	attempts := 0
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		attempts++
		return nil, errors.New("lost response after write")
	})
	client.dialRetryBudget = time.Second

	_, _, err := client.Acquire(context.Background(), "/state/sb/rootfs.config.v1.json")
	require.ErrorIs(t, err, errAddOutcomeUnknown)
	require.Equal(t, 1, attempts)
}

func TestListRetriesDialErrorsAcrossRestart(t *testing.T) {
	attempts := 0
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		attempts++
		if attempts < 2 {
			return nil, &net.OpError{Op: "dial", Err: errors.New("no such file or directory")}
		}
		return fenceReply(200, `{"ok":true,"devices":[{"dev_id":3,"dev":"/dev/ublkb3"}]}`), nil
	})
	client.dialRetryBudget = time.Second

	devices, err := client.List(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, attempts)
	require.Len(t, devices, 1)
	require.Equal(t, 3, devices[0].DevID)
}

func TestReleaseNeverRetriesDialError(t *testing.T) {
	attempts := 0
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
		}
		return fenceReply(200, `{"ok":true,"refcount":0}`), nil
	})
	client.dialRetryBudget = time.Second

	err := client.Release(context.Background(), 7)
	require.Error(t, err)
	require.True(t, ublkd.IsDialError(err), "Release must preserve dial error for caller ownership revalidation")
	require.Equal(t, 1, attempts, "Release must never resend a bare dev_id across a daemon restart")
}

func TestDelNeverRetriesDialError(t *testing.T) {
	attempts := 0
	client := acquireClient(t, func(*http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return nil, &net.OpError{Op: "dial", Err: errors.New("no such file or directory")}
		}
		return fenceReply(200, `{"ok":true}`), nil
	})
	client.dialRetryBudget = time.Second

	err := client.Del(context.Background(), 7)
	require.Error(t, err)
	require.True(t, ublkd.IsDialError(err), "Del must preserve dial error for caller ownership revalidation")
	require.Equal(t, 1, attempts, "Del must never resend a bare dev_id across a daemon restart")
}

// Regression test: if ublkd restarts between List and Release and reassigns the
// old dev_id to another sandbox, cleanup must re-list and match by config path
// rather than resending the stale dev_id.
func TestReleaseOwnedDevicesByConfigRevalidatesAfterDialError(t *testing.T) {
	const (
		sbAConfig = "/state/sb-a/rootfs.config.v1.json"
		sbBConfig = "/state/sb-b/rootfs.config.v1.json"
	)
	listCalls := 0
	var releasedIDs []int
	client := acquireClient(t, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/v1/list":
			listCalls++
			switch listCalls {
			case 1:
				return fenceReply(200, `{"ok":true,"devices":[{"dev_id":7,"dev":"/dev/ublkb7","config":"`+sbAConfig+`"}]}`), nil
			case 2:
				return nil, &net.OpError{Op: "dial", Err: errors.New("no such file or directory")}
			default:
				// Replacement daemon reassigned dev_id 7 to sb-b and recovered sb-a as dev_id 11.
				return fenceReply(200, `{"ok":true,"devices":[{"dev_id":7,"dev":"/dev/ublkb7","config":"`+sbBConfig+`"},{"dev_id":11,"dev":"/dev/ublkb11","config":"`+sbAConfig+`"}]}`), nil
			}
		case "/v1/release":
			var body map[string]int
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			if listCalls == 1 {
				return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
			}
			releasedIDs = append(releasedIDs, body["dev_id"])
			return fenceReply(200, `{"ok":true,"refcount":0}`), nil
		default:
			t.Fatalf("unexpected ublkd path %s", r.URL.Path)
			return nil, nil
		}
	})
	client.dialRetryBudget = time.Second

	matches, err := releaseOwnedDevicesByConfig(context.Background(), client, sbAConfig)
	require.NoError(t, err)
	require.Equal(t, 1, matches)
	require.GreaterOrEqual(t, listCalls, 3)
	require.Equal(t, []int{11}, releasedIDs, "fresh ownership lookup must release only sb-a's current dev_id")
}

func TestReleaseSandboxRevalidatesBothDevicesAcrossRestart(t *testing.T) {
	layout, state := newReleaseFixture(t)
	listCalls := 0
	var releasedIDs []int
	client := acquireClient(t, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/v1/list":
			listCalls++
			if listCalls == 1 {
				return fenceReply(200, `{"ok":true,"devices":[{"dev_id":4,"dev":"/dev/ublkb4","config":"`+layout.rootfsConfig+`"},{"dev_id":5,"dev":"/dev/ublkb5","config":"`+layout.snapfilesConfig+`"}]}`), nil
			}
			// Replacement daemon reassigned both 4 and 5 to another sandbox and recovered ours as 14 and 15.
			return fenceReply(200, `{"ok":true,"devices":[{"dev_id":4,"dev":"/dev/ublkb4","config":"/other/rootfs.json"},{"dev_id":5,"dev":"/dev/ublkb5","config":"/other/snap.json"},{"dev_id":14,"dev":"/dev/ublkb14","config":"`+layout.rootfsConfig+`"},{"dev_id":15,"dev":"/dev/ublkb15","config":"`+layout.snapfilesConfig+`"}]}`), nil
		case "/v1/release":
			var body map[string]int
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			if listCalls == 1 {
				return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
			}
			releasedIDs = append(releasedIDs, body["dev_id"])
			return fenceReply(200, `{"ok":true,"refcount":0}`), nil
		default:
			t.Fatalf("unexpected ublkd path %s", r.URL.Path)
			return nil, nil
		}
	})
	client.dialRetryBudget = time.Second

	require.NoError(t, releaseSandbox(context.Background(), client, layout, state))
	require.Equal(t, []int{14, 15}, releasedIDs, "both rootfs and snapfiles must use refreshed post-restart dev_ids")
	require.Nil(t, state.Rootfs)
	require.Nil(t, state.Snapfiles)
}

// Regression test: even if ublkd restarts after /v1/list and the replacement
// daemon has ALREADY rebound ublkd.sock before /v1/release dials, pinning
// Release to the listed socket generation must reject sending the stale dev_id
// to the replacement daemon and re-list first.
func TestReleaseOwnedDevicesByConfigRejectsReboundReplacementDaemon(t *testing.T) {
	const (
		sbAConfig = "/state/sb-a/rootfs.config.v1.json"
		sbBConfig = "/state/sb-b/rootfs.config.v1.json"
	)
	dir, err := os.MkdirTemp("", "u")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	sockLink := filepath.Join(dir, "ublkd.sock")
	boot1 := filepath.Join(dir, "ublkd.b1.sock")
	boot2 := filepath.Join(dir, "ublkd.b2.sock")
	require.NoError(t, os.Symlink("ublkd.b1.sock", sockLink))

	var mu sync.Mutex
	var gen2Released []int

	ln2, err := net.Listen("unix", boot2)
	require.NoError(t, err)
	srv2 := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/list":
			_, _ = w.Write([]byte(`{"ok":true,"devices":[{"dev_id":7,"dev":"/dev/ublkb7","config":"` + sbBConfig + `"},{"dev_id":11,"dev":"/dev/ublkb11","config":"` + sbAConfig + `"}]}`))
		case "/v1/release":
			var body map[string]int
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			gen2Released = append(gen2Released, body["dev_id"])
			mu.Unlock()
			_, _ = w.Write([]byte(`{"ok":true,"refcount":0}`))
		}
	})}
	go func() { _ = srv2.Serve(ln2) }()
	t.Cleanup(func() { _ = srv2.Close() })

	ln1, err := net.Listen("unix", boot1)
	require.NoError(t, err)
	srv1 := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/list":
			_, _ = w.Write([]byte(`{"ok":true,"devices":[{"dev_id":7,"dev":"/dev/ublkb7","config":"` + sbAConfig + `"}]}`))
			// Simulate ublkd restarting and rebinding ublkd.sock BEFORE /v1/release dials.
			// The reply is sent only when this handler returns, so the client cannot
			// release before the rebind. Closing srv1 here could cut that reply short.
			tmpLink := filepath.Join(dir, "ublkd.sock.next")
			_ = os.Symlink("ublkd.b2.sock", tmpLink)
			_ = os.Rename(tmpLink, sockLink)
			_ = os.Remove(boot1)
		case "/v1/release":
			t.Errorf("old daemon received /v1/release after restart")
		}
	})}
	go func() { _ = srv1.Serve(ln1) }()
	t.Cleanup(func() { _ = srv1.Close() })

	client := newUblkdClient(sockLink)
	client.dialRetryBudget = time.Second

	matches, err := releaseOwnedDevicesByConfig(context.Background(), client, sbAConfig)
	require.NoError(t, err)
	require.Equal(t, 1, matches)
	mu.Lock()
	require.Equal(t, []int{11}, gen2Released, "replacement daemon must never receive stale dev_id 7")
	mu.Unlock()

	// Also verify deviceAttachment.detach switches from Del(dev_id) to config
	// recovery if ublkd restarted and rebound ublkd.sock while the device was attached.
	dirAttach, err := os.MkdirTemp("", "u")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dirAttach) })
	attachLink := filepath.Join(dirAttach, "ublkd.sock")
	aBoot1 := filepath.Join(dirAttach, "ublkd.a1.sock")
	aBoot2 := filepath.Join(dirAttach, "ublkd.a2.sock")
	require.NoError(t, os.Symlink("ublkd.a1.sock", attachLink))

	var delGen2 []int
	var relGen2 []int
	lnA2, err := net.Listen("unix", aBoot2)
	require.NoError(t, err)
	srvA2 := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/list":
			_, _ = w.Write([]byte(`{"ok":true,"devices":[{"dev_id":9,"dev":"/dev/ublkb9","config":"` + sbBConfig + `"},{"dev_id":12,"dev":"/dev/ublkb12","config":"` + sbAConfig + `"}]}`))
		case "/v1/del":
			var body map[string]int
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			delGen2 = append(delGen2, body["dev_id"])
			mu.Unlock()
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/release":
			var body map[string]int
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			relGen2 = append(relGen2, body["dev_id"])
			mu.Unlock()
			_, _ = w.Write([]byte(`{"ok":true,"refcount":0}`))
		}
	})}
	go func() { _ = srvA2.Serve(lnA2) }()
	t.Cleanup(func() { _ = srvA2.Close() })

	lnA1, err := net.Listen("unix", aBoot1)
	require.NoError(t, err)
	srvA1 := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"dev_id":9,"dev":"/dev/ublkb9"}`))
	})}
	go func() { _ = srvA1.Serve(lnA1) }()
	t.Cleanup(func() { _ = srvA1.Close() })

	attachClient := newUblkdClient(attachLink)
	attachClient.dialRetryBudget = time.Second
	undo := &rollback{}
	att := trackDevice(sbAConfig, attachClient.Del, func(ctx context.Context, cfg string) (int, error) {
		return releaseOwnedDevicesByConfig(ctx, attachClient, cfg)
	}, undo)
	require.NoError(t, att.add(context.Background(), attachClient.Add))

	// Restart daemon and rebind attachLink before detach runs.
	nextLink := filepath.Join(dirAttach, "ublkd.sock.next")
	require.NoError(t, os.Symlink("ublkd.a2.sock", nextLink))
	require.NoError(t, os.Rename(nextLink, attachLink))
	_ = srvA1.Close()
	_ = os.Remove(aBoot1)

	require.NoError(t, att.detach(context.Background()))
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, delGen2, "replacement daemon must never receive Del with pre-restart dev_id 9")
	require.Equal(t, []int{12}, relGen2, "config recovery must release only sb-a's recovered dev_id 12")
}

func TestReleaseSandboxFastPathSkipsListAndFallsBackOnDaemonRebind(t *testing.T) {
	t.Run("same socket generation releases directly without /v1/list and clears token first", func(t *testing.T) {
		withSandboxRoots(t)
		layout := newSandboxLayout("sb-fast")
		require.NoError(t, claimSandbox(layout, "sb-fast"))

		sockDir, err := os.MkdirTemp("", "u")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
		sockPath := filepath.Join(sockDir, "ublkd.sock")

		state := &sandboxState{
			SandboxID:            "sb-fast",
			Phase:                phaseRunning,
			RootfsMetadataSHA256: "inline-meta-sha",
			APISocket:            layout.apiSocket,
		}
		persist := func() error { return writeState(layout.home, state) }

		var released []int
		ln, err := net.Listen("unix", sockPath)
		require.NoError(t, err)
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/acquire":
				_, _ = w.Write([]byte(`{"ok":true,"dev_id":23,"dev":"/dev/ublkb23","mode":"exclusive","refcount":1}`))
			case "/v1/list":
				t.Errorf("unexpected /v1/list on fast-path sandbox release")
				_, _ = w.Write([]byte(`{"ok":true,"devices":[]}`))
			case "/v1/release":
				onDisk, readErr := readState(layout.home)
				require.NoError(t, readErr)
				require.NotNil(t, onDisk.Rootfs)
				require.Nil(t, onDisk.Rootfs.Socket, "fast-release socket token must be cleared on disk before /v1/release is sent")
				var body map[string]int
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				released = append(released, body["dev_id"])
				_, _ = w.Write([]byte(`{"ok":true,"refcount":0}`))
			}
		})}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close() })

		client := newUblkdClient(sockPath)
		client.dialRetryBudget = time.Second
		_, err = acquireSandboxDevice(context.Background(), client, layout.rootfsConfig, &state.Rootfs, persist, persist)
		require.NoError(t, err)
		require.NotNil(t, state.Rootfs.Socket)

		require.NoError(t, releaseSandbox(context.Background(), client, layout, state))
		require.Equal(t, []int{23}, released)
		require.Nil(t, state.Rootfs)
	})

	t.Run("daemon socket rebind rejects stale dev_id and recovers via /v1/list", func(t *testing.T) {
		withSandboxRoots(t)
		layout := newSandboxLayout("sb-rebind")
		require.NoError(t, claimSandbox(layout, "sb-rebind"))

		sockDir, err := os.MkdirTemp("", "u")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
		sockLink := filepath.Join(sockDir, "ublkd.sock")
		boot1 := filepath.Join(sockDir, "ublkd.1.sock")
		boot2 := filepath.Join(sockDir, "ublkd.2.sock")
		require.NoError(t, os.Symlink("ublkd.1.sock", sockLink))

		state := &sandboxState{
			SandboxID:            "sb-rebind",
			Phase:                phaseRunning,
			RootfsMetadataSHA256: "inline-meta-sha",
			APISocket:            layout.apiSocket,
		}
		persist := func() error { return writeState(layout.home, state) }

		ln1, err := net.Listen("unix", boot1)
		require.NoError(t, err)
		srv1 := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"ok":true,"dev_id":7,"dev":"/dev/ublkb7","mode":"exclusive","refcount":1}`))
		})}
		go func() { _ = srv1.Serve(ln1) }()
		t.Cleanup(func() { _ = srv1.Close() })

		var mu sync.Mutex
		var gen2Released []int
		ln2, err := net.Listen("unix", boot2)
		require.NoError(t, err)
		srv2 := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/list":
				_, _ = w.Write([]byte(`{"ok":true,"devices":[{"dev_id":7,"dev":"/dev/ublkb7","config":"/other/sb/rootfs.config.v1.json"},{"dev_id":42,"dev":"/dev/ublkb42","config":"` + layout.rootfsConfig + `"}]}`))
			case "/v1/release":
				var body map[string]int
				_ = json.NewDecoder(r.Body).Decode(&body)
				mu.Lock()
				gen2Released = append(gen2Released, body["dev_id"])
				mu.Unlock()
				_, _ = w.Write([]byte(`{"ok":true,"refcount":0}`))
			}
		})}
		go func() { _ = srv2.Serve(ln2) }()
		t.Cleanup(func() { _ = srv2.Close() })

		client := newUblkdClient(sockLink)
		client.dialRetryBudget = time.Second
		_, err = acquireSandboxDevice(context.Background(), client, layout.rootfsConfig, &state.Rootfs, persist, persist)
		require.NoError(t, err)

		nextLink := filepath.Join(sockDir, "ublkd.sock.next")
		require.NoError(t, os.Symlink("ublkd.2.sock", nextLink))
		require.NoError(t, os.Rename(nextLink, sockLink))
		_ = srv1.Close()
		_ = os.Remove(boot1)

		require.NoError(t, releaseSandbox(context.Background(), client, layout, state))
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, []int{42}, gen2Released, "replacement daemon must never receive pre-restart dev_id 7")
	})

	t.Run("state write failure aborts before any release so recycled dev_id cannot be released on retry", func(t *testing.T) {
		withSandboxRoots(t)
		layoutA := newSandboxLayout("sb-a")
		require.NoError(t, claimSandbox(layoutA, "sb-a"))
		layoutB := newSandboxLayout("sb-b")

		sockDir, err := os.MkdirTemp("", "u")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
		sockPath := filepath.Join(sockDir, "ublkd.sock")

		stateA := &sandboxState{
			SandboxID:            "sb-a",
			Phase:                phaseRunning,
			RootfsMetadataSHA256: "inline-meta-sha",
			APISocket:            layoutA.apiSocket,
		}
		persistA := func() error { return writeState(layoutA.home, stateA) }

		var (
			mu       sync.Mutex
			ownerOf7 = layoutA.rootfsConfig
			released []int
		)
		ln, err := net.Listen("unix", sockPath)
		require.NoError(t, err)
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch r.URL.Path {
			case "/v1/acquire":
				_, _ = w.Write([]byte(`{"ok":true,"dev_id":7,"dev":"/dev/ublkb7","mode":"exclusive","refcount":1}`))
			case "/v1/list":
				resp := map[string]any{
					"ok": true,
					"devices": []map[string]any{
						{"dev_id": 7, "dev": "/dev/ublkb7", "config": ownerOf7},
					},
				}
				_ = json.NewEncoder(w).Encode(resp)
			case "/v1/release":
				var body map[string]int
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				released = append(released, body["dev_id"])
				if body["dev_id"] == 7 {
					// Simulate ublkd immediately recycling dev_id 7 to live sandbox B.
					ownerOf7 = layoutB.rootfsConfig
				}
				_, _ = w.Write([]byte(`{"ok":true,"refcount":0}`))
			}
		})}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close() })

		client := newUblkdClient(sockPath)
		client.dialRetryBudget = time.Second
		_, err = acquireSandboxDevice(context.Background(), client, layoutA.rootfsConfig, &stateA.Rootfs, persistA, persistA)
		require.NoError(t, err)
		require.NotNil(t, stateA.Rootfs.Socket)

		origPersist := persistDeleteState
		persistDeleteState = func(string, *sandboxState) error {
			return errors.New("injected state write failure")
		}
		t.Cleanup(func() { persistDeleteState = origPersist })

		// First delete attempt fails to clear the fast-release token on disk:
		// it must return a retryable error without releasing dev_id 7 through
		// either the direct path or /v1/list fallback.
		firstState, err := readState(layoutA.home)
		require.NoError(t, err)
		err = releaseSandbox(context.Background(), client, layoutA, &firstState)
		require.ErrorContains(t, err, "injected state write failure")
		mu.Lock()
		require.Empty(t, released, "must not release dev_id 7 while its fast-release token remains on disk")
		require.Equal(t, layoutA.rootfsConfig, ownerOf7)
		mu.Unlock()

		// Once disk writes recover, retrying delete clears the token first and
		// releases dev_id 7 exactly once (allowing ublkd to recycle it to B).
		persistDeleteState = origPersist
		retryState, err := readState(layoutA.home)
		require.NoError(t, err)
		require.NotNil(t, retryState.Rootfs)
		require.NotNil(t, retryState.Rootfs.Socket)
		require.NoError(t, releaseSandbox(context.Background(), client, layoutA, &retryState))

		mu.Lock()
		require.Equal(t, []int{7}, released)
		require.Equal(t, layoutB.rootfsConfig, ownerOf7)
		mu.Unlock()

		// A subsequent idempotent retry for A must never touch B's recycled dev_id 7.
		finalState, err := readState(layoutA.home)
		require.NoError(t, err)
		require.NoError(t, releaseSandbox(context.Background(), client, layoutA, &finalState))
		mu.Lock()
		require.Equal(t, []int{7}, released, "retrying A after B owns dev_id 7 must never send a second release")
		mu.Unlock()
	})

	t.Run("runDelete fails closed on read+write failure and non-ENOENT home Lstat error", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			inject    func(layoutA sandboxLayout) (restore func())
			wantError string
		}{
			{
				name: "read and write state failure",
				inject: func(_ sandboxLayout) func() {
					origRead := readDeleteState
					origPersist := persistDeleteState
					readDeleteState = func(string) (sandboxState, error) {
						return sandboxState{}, errors.New("injected state read failure")
					}
					persistDeleteState = func(string, *sandboxState) error {
						return errors.New("injected state write failure")
					}
					return func() {
						readDeleteState = origRead
						persistDeleteState = origPersist
					}
				},
				wantError: "injected state write failure",
			},
			{
				name: "non-ENOENT home Lstat error after state read",
				inject: func(layoutA sandboxLayout) func() {
					origLstat := lstatDeletePath
					lstatDeletePath = func(path string) (os.FileInfo, error) {
						if path == layoutA.home {
							return nil, &os.PathError{Op: "lstat", Path: path, Err: errors.New("injected home lstat I/O error")}
						}
						return origLstat(path)
					}
					return func() {
						lstatDeletePath = origLstat
					}
				},
				wantError: "injected home lstat I/O error",
			},
			{
				name: "non-ENOENT home Lstat error with unreadable state",
				inject: func(layoutA sandboxLayout) func() {
					origRead := readDeleteState
					origLstat := lstatDeletePath
					readDeleteState = func(string) (sandboxState, error) {
						return sandboxState{}, errors.New("injected state read failure")
					}
					lstatDeletePath = func(path string) (os.FileInfo, error) {
						if path == layoutA.home {
							return nil, &os.PathError{Op: "lstat", Path: path, Err: errors.New("injected home lstat I/O error")}
						}
						return origLstat(path)
					}
					return func() {
						readDeleteState = origRead
						lstatDeletePath = origLstat
					}
				},
				wantError: "injected home lstat I/O error",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				withSandboxRoots(t)
				layoutA := newSandboxLayout("sb-a")
				require.NoError(t, claimSandbox(layoutA, "sb-a"))
				layoutB := newSandboxLayout("sb-b")

				sockDir, err := os.MkdirTemp("", "u")
				require.NoError(t, err)
				t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
				sockPath := filepath.Join(sockDir, "ublkd.sock")

				origSocket := global.ublkdSocket
				global.ublkdSocket = sockPath
				t.Cleanup(func() { global.ublkdSocket = origSocket })

				stateA := &sandboxState{
					SandboxID:            "sb-a",
					Phase:                phaseRunning,
					RootfsMetadataSHA256: "inline-meta-sha",
					APISocket:            layoutA.apiSocket,
				}
				persistA := func() error { return writeState(layoutA.home, stateA) }

				var (
					mu       sync.Mutex
					ownerOf7 = layoutA.rootfsConfig
					released []int
				)
				ln, err := net.Listen("unix", sockPath)
				require.NoError(t, err)
				srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					switch r.URL.Path {
					case "/v1/acquire":
						_, _ = w.Write([]byte(`{"ok":true,"dev_id":7,"dev":"/dev/ublkb7","mode":"exclusive","refcount":1}`))
					case "/v1/list":
						_ = json.NewEncoder(w).Encode(map[string]any{
							"ok": true,
							"devices": []map[string]any{
								{"dev_id": 7, "dev": "/dev/ublkb7", "config": ownerOf7},
							},
						})
					case "/v1/release":
						var body map[string]int
						require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
						released = append(released, body["dev_id"])
						if body["dev_id"] == 7 {
							ownerOf7 = layoutB.rootfsConfig
						}
						_, _ = w.Write([]byte(`{"ok":true,"refcount":0}`))
					}
				})}
				go func() { _ = srv.Serve(ln) }()
				t.Cleanup(func() { _ = srv.Close() })

				client := newUblkdClient(sockPath)
				client.dialRetryBudget = time.Second
				_, err = acquireSandboxDevice(context.Background(), client, layoutA.rootfsConfig, &stateA.Rootfs, persistA, persistA)
				require.NoError(t, err)
				require.NotNil(t, stateA.Rootfs.Socket)

				restore := tc.inject(layoutA)
				t.Cleanup(restore)

				err = runDelete(context.Background(), "sb-a")
				require.ErrorContains(t, err, tc.wantError)
				mu.Lock()
				require.Empty(t, released, "must not release dev_id 7 when on-disk token status is unknown or uncleared")
				require.Equal(t, layoutA.rootfsConfig, ownerOf7)
				mu.Unlock()

				restore()
				require.NoError(t, runDelete(context.Background(), "sb-a"))
				mu.Lock()
				require.Equal(t, []int{7}, released)
				require.Equal(t, layoutB.rootfsConfig, ownerOf7)
				mu.Unlock()

				err = runDelete(context.Background(), "sb-a")
				require.ErrorContains(t, err, "not found")
				mu.Lock()
				require.Equal(t, []int{7}, released, "retrying runDelete after B owns dev_id 7 must never send a second release")
				mu.Unlock()
			})
		}
	})
}
