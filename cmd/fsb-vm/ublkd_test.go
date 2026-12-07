package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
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
