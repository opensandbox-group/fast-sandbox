package ublkd

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestListRejectsHTTPErrorEvenWithSuccessBody(t *testing.T) {
	for _, status := range []int{200, 500} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"ok":true,"devices":[{"dev":"/dev/ublkb0","writable":true}]}`))
		}))
		client := server.Client()
		client.Transport = redirectTransport{server.URL, http.DefaultTransport}
		devices, err := List(t.Context(), client)
		if status == 200 {
			require.NoError(t, err)
			require.Len(t, devices, 1)
		} else {
			require.Error(t, err)
		}
		server.Close()
	}
}

type redirectTransport struct {
	url       string
	transport http.RoundTripper
}

func (r redirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	replacement, err := http.NewRequestWithContext(req.Context(), req.Method, r.url+req.URL.Path, nil)
	if err != nil {
		return nil, err
	}
	return r.transport.RoundTrip(replacement)
}

func TestPingParsesRecoveryAndRejectsErrors(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       int
		body         string
		wantRecovery string
		wantErr      bool
	}{
		{name: "recovery auto", status: 200, body: `{"ok":true,"version":"1.0","recovery":"auto"}`, wantRecovery: "auto"},
		{name: "legacy without recovery", status: 200, body: `{"ok":true,"version":"1.0"}`, wantRecovery: ""},
		{name: "not ok", status: 200, body: `{"ok":false,"error":"not ready"}`, wantErr: true},
		{name: "http error", status: 503, body: `{"ok":true}`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "/v1/ping", r.URL.Path)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			client := server.Client()
			client.Transport = redirectTransport{server.URL, http.DefaultTransport}
			info, err := Ping(t.Context(), client)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.True(t, info.OK)
			require.Equal(t, tc.wantRecovery, info.Recovery)
		})
	}
}

func TestRetryDialRetriesOnlyDialErrors(t *testing.T) {
	attempts := 0
	err := RetryDial(t.Context(), time.Second, func() error {
		attempts++
		if attempts < 3 {
			return &net.OpError{Op: "dial", Err: errors.New("connection refused")}
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, attempts)

	attempts = 0
	postConnect := errors.New("unexpected EOF")
	err = RetryDial(t.Context(), time.Second, func() error {
		attempts++
		return postConnect
	})
	require.ErrorIs(t, err, postConnect)
	require.Equal(t, 1, attempts)
}

func TestRetryDialCancelPreservesContextAndDialErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	dialErr := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancel()
	}()

	err := RetryDial(ctx, time.Second, func() error {
		return dialErr
	})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, IsDialError(err))
}
