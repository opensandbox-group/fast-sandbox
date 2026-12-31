// Package ublkd provides the shared read-only portion of the OverlayBD control protocol.
package ublkd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

// DefaultDialRetryBudget matches overlaybd-node's default startup recovery +
// pool prewarm window (60s recovery timeout + 30s headroom) so node-pinned
// device operations ride out a firecracker-runtime DaemonSet rolling restart.
const DefaultDialRetryBudget = 90 * time.Second

// PingInfo is the response returned by GET /v1/ping.
type PingInfo struct {
	OK       bool   `json:"ok"`
	Version  string `json:"version"`
	Recovery string `json:"recovery"`
	Error    string `json:"error"`
}

// IsDialError reports whether err failed while establishing the Unix socket
// connection, meaning the request never reached overlaybd-ublkd and is safe
// to retry across a daemon restart window.
func IsDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func wrapDialContextErr(ctxErr, dialErr error) error {
	if errors.Is(dialErr, ctxErr) {
		return dialErr
	}
	return fmt.Errorf("%w: %w", ctxErr, dialErr)
}

// RetryDial retries fn only while it fails with a Unix-socket dial error
// (request never sent) until budget or ctx expires.
func RetryDial(ctx context.Context, budget time.Duration, fn func() error) error {
	err := fn()
	if err == nil || budget <= 0 || !IsDialError(err) {
		return err
	}
	deadline := time.Now().Add(budget)
	backoff := 100 * time.Millisecond
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return wrapDialContextErr(ctxErr, err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		wait := backoff
		if wait > remaining {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return wrapDialContextErr(ctx.Err(), err)
		case <-timer.C:
		}
		err = fn()
		if err == nil || !IsDialError(err) {
			return err
		}
		if backoff < 500*time.Millisecond {
			backoff *= 2
			if backoff > 500*time.Millisecond {
				backoff = 500 * time.Millisecond
			}
		}
	}
}

type Device struct {
	DevID    int    `json:"dev_id"`
	Dev      string `json:"dev"`
	Config   string `json:"config"`
	Writable bool   `json:"writable"`
	State    string `json:"state"`
	Mode     string `json:"mode"`
	RefCount int    `json:"refcount"`
}

func List(ctx context.Context, client *http.Client) ([]Device, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://ublkd/v1/list", nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ublkd list HTTP status %d", response.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > 1<<20 {
		return nil, fmt.Errorf("ublkd list exceeds response limit")
	}
	var listing struct {
		OK      bool     `json:"ok"`
		Devices []Device `json:"devices"`
		Error   string   `json:"error"`
	}
	if err := json.Unmarshal(raw, &listing); err != nil {
		return nil, err
	}
	if !listing.OK {
		return nil, fmt.Errorf("ublkd list: %s", listing.Error)
	}
	return listing.Devices, nil
}

func ListSocket(ctx context.Context, socket string) ([]Device, error) {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	var devices []Device
	err := RetryDial(ctx, DefaultDialRetryBudget, func() error {
		var callErr error
		devices, callErr = List(ctx, client)
		return callErr
	})
	return devices, err
}

func Ping(ctx context.Context, client *http.Client) (PingInfo, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://ublkd/v1/ping", nil)
	if err != nil {
		return PingInfo{}, err
	}
	response, err := client.Do(request)
	if err != nil {
		return PingInfo{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return PingInfo{}, fmt.Errorf("ublkd ping HTTP status %d", response.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, (64<<10)+1))
	if err != nil {
		return PingInfo{}, err
	}
	if len(raw) > 64<<10 {
		return PingInfo{}, fmt.Errorf("ublkd ping exceeds response limit")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return PingInfo{OK: true}, nil
	}
	var info PingInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return PingInfo{}, err
	}
	if !info.OK {
		return PingInfo{}, fmt.Errorf("ublkd ping: %s", info.Error)
	}
	return info, nil
}

// PingSocketOnce sends a single fail-fast ping without dial retries so
// periodic health monitors observe a missing or restarting ublkd immediately.
func PingSocketOnce(ctx context.Context, socket string) (PingInfo, error) {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	return Ping(ctx, client)
}

func pingDialRetryBudget(ctx context.Context) time.Duration {
	budget := DefaultDialRetryBudget
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < budget {
			budget = remaining
		}
	}
	return budget
}

func PingSocket(ctx context.Context, socket string) (PingInfo, error) {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	budget := pingDialRetryBudget(ctx)
	var info PingInfo
	err := RetryDial(ctx, budget, func() error {
		var callErr error
		info, callErr = Ping(ctx, client)
		return callErr
	})
	return info, err
}
