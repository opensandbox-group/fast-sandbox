package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"fast-sandbox/internal/ublkd"
)

var errDaemonSocketChanged = errors.New("ublkd socket replaced across restart")

type ublkdSocketStamp struct {
	target string
	dev    uint64
	ino    uint64
	sec    int64
	nsec   int64
}

type (
	socketPinKey     struct{}
	socketCaptureKey struct{}
)

// maxUblkdResponseBytes bounds the control-API responses read from ublkd.
const maxUblkdResponseBytes = 1 << 20

const ublkdConfigKey = "config"

// errAddOutcomeUnknown means the Add request may still be running in ublkd.
// The daemon does not expose in-flight Adds through List, so callers must keep
// the config and its backing files until a later cleanup can confirm the result.
var errAddOutcomeUnknown = errors.New("ublkd add outcome unknown")

type ublkdRequestError struct {
	err error
}

func (err *ublkdRequestError) Error() string { return err.err.Error() }
func (err *ublkdRequestError) Unwrap() error { return err.err }

// definitelyNotSent is true only when connecting to the unix socket failed.
// Every transport failure after a connection was established is ambiguous: the
// daemon may have accepted the request even though no response reached us.
func (err *ublkdRequestError) definitelyNotSent() bool {
	return ublkd.IsDialError(err.err)
}

// ublkdClient talks to overlaybd-ublkd's HTTP-over-unix-socket control API
// (ADR-002): POST /v1/add, POST /v1/del, GET /v1/list, GET /v1/ping.
type ublkdClient struct {
	httpClient      *http.Client
	socket          string
	dialRetryBudget time.Duration
}

// newUblkdClient dials the ublkd control socket. add blocks until the device
// is ready, so the timeout is generous. Transient Unix-socket dial failures
// are retried across an overlaybd-ublkd restart window for read-only and
// config-addressed calls; dev_id-addressed calls (Release, Del) return dial
// errors directly so callers revalidate ownership from /v1/list, and
// post-connect transport errors are never retried.
func newUblkdClient(socket string) *ublkdClient {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialUblkdSocket(ctx, socket)
		},
	}
	return &ublkdClient{
		httpClient:      &http.Client{Transport: transport, Timeout: 5 * time.Minute},
		socket:          socket,
		dialRetryBudget: ublkd.DefaultDialRetryBudget,
	}
}

func dialUnixError(err error) error {
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return err
	}
	return &net.OpError{Op: "dial", Net: "unix", Err: err}
}

func statSocketTarget(path string) (ublkdSocketStamp, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return ublkdSocketStamp{}, dialUnixError(err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return ublkdSocketStamp{}, dialUnixError(fmt.Errorf("%s is not a unix socket", path))
	}
	sec, nsec := statCtime(&st)
	return ublkdSocketStamp{
		target: path,
		dev:    uint64(st.Dev),
		ino:    st.Ino,
		sec:    sec,
		nsec:   nsec,
	}, nil
}

func resolveSocketStamp(socket string) (ublkdSocketStamp, error) {
	target, err := filepath.EvalSymlinks(socket)
	if err != nil {
		return ublkdSocketStamp{}, dialUnixError(err)
	}
	return statSocketTarget(target)
}

// Pinning Release to the exact socket instance (resolved path + dev/ino/ctime)
// observed during List prevents sending a stale dev_id if a replacement daemon
// already rebound ublkd.sock before Release dials.
func dialUblkdSocket(ctx context.Context, socket string) (net.Conn, error) {
	if pinned, ok := ctx.Value(socketPinKey{}).(ublkdSocketStamp); ok && pinned.target != "" {
		current, err := resolveSocketStamp(socket)
		if err != nil {
			return nil, err
		}
		targetStamp, err := statSocketTarget(pinned.target)
		if err != nil {
			return nil, err
		}
		if current != pinned || targetStamp != pinned {
			return nil, dialUnixError(errDaemonSocketChanged)
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, "unix", pinned.target)
		if err != nil {
			return nil, err
		}
		after, err := statSocketTarget(pinned.target)
		if err != nil || after != pinned {
			_ = conn.Close()
			if err != nil {
				return nil, err
			}
			return nil, dialUnixError(errDaemonSocketChanged)
		}
		return conn, nil
	}
	before, err := resolveSocketStamp(socket)
	if err != nil {
		return nil, err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", before.target)
	if err != nil {
		return nil, err
	}
	after, err := statSocketTarget(before.target)
	if err != nil || after != before {
		_ = conn.Close()
		if err != nil {
			return nil, err
		}
		return nil, dialUnixError(errDaemonSocketChanged)
	}
	if out, ok := ctx.Value(socketCaptureKey{}).(*ublkdSocketStamp); ok && out != nil {
		*out = before
	}
	return conn, nil
}

// ublkdDevice is one device entry returned by /v1/list (and the shape shared
// by /v1/add success replies).
type ublkdDevice = ublkd.Device

type ublkdAddResponse struct {
	OK    bool   `json:"ok"`
	DevID int    `json:"dev_id"`
	Dev   string `json:"dev"`
	Error string `json:"error"`
}

// ublkdAcquireResponse is the /v1/acquire reply: an add reply plus the lease
// mode and reference count.
type ublkdAcquireResponse struct {
	OK       bool   `json:"ok"`
	DevID    int    `json:"dev_id"`
	Dev      string `json:"dev"`
	Mode     string `json:"mode"`
	RefCount int    `json:"refcount"`
	Error    string `json:"error"`
}

type ublkdOKResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error"`
}

// Ping verifies the daemon is reachable (GET /v1/ping); it is the startup
// reachability check of ADR-002 (the CLI never launches the daemon itself).
func (c *ublkdClient) Ping(ctx context.Context) error {
	var response ublkdOKResponse
	if err := c.do(ctx, http.MethodGet, "/v1/ping", nil, &response); err != nil {
		return fmt.Errorf("overlaybd-ublkd not reachable on %s: %w", c.socket, err)
	}
	return nil
}

// Add attaches the device described by configPath and returns its dev_id and
// /dev/ublkbN path. The call blocks until the device is usable.
func (c *ublkdClient) Add(ctx context.Context, configPath string) (int, string, error) {
	request := map[string]string{ublkdConfigKey: configPath}
	var response ublkdAddResponse
	if err := c.do(ctx, http.MethodPost, "/v1/add", request, &response); err != nil {
		var requestErr *ublkdRequestError
		if errors.As(err, &requestErr) && !requestErr.definitelyNotSent() {
			return 0, "", fmt.Errorf("%w: %w", errAddOutcomeUnknown, err)
		}
		return 0, "", err
	}
	if !response.OK {
		return 0, "", fmt.Errorf("ublkd add %s: %s", configPath, response.Error)
	}
	return response.DevID, response.Dev, nil
}

// Acquire takes an exclusive lease; the warm pool serves it from a pre-created
// device, so callers must return it with Release rather than Del.
func (c *ublkdClient) Acquire(ctx context.Context, configPath string) (int, string, error) {
	request := map[string]string{ublkdConfigKey: configPath, "mode": "exclusive"}
	var response ublkdAcquireResponse
	if err := c.do(ctx, http.MethodPost, "/v1/acquire", request, &response); err != nil {
		var requestErr *ublkdRequestError
		if errors.As(err, &requestErr) && !requestErr.definitelyNotSent() {
			return 0, "", fmt.Errorf("%w: %w", errAddOutcomeUnknown, err)
		}
		return 0, "", err
	}
	if !response.OK {
		return 0, "", fmt.Errorf("ublkd acquire %s: %s", configPath, response.Error)
	}
	return response.DevID, response.Dev, nil
}

// Del detaches a device by dev_id. It does not retry dial failures internally:
// if ublkd restarted, dev_id may now belong to another Sandbox, so callers must
// re-list and match ownership by config path before retrying.
func (c *ublkdClient) Del(ctx context.Context, devID int) error {
	request := map[string]int{"dev_id": devID}
	var response ublkdOKResponse
	if err := c.doNoDialRetry(ctx, http.MethodPost, "/v1/del", request, &response); err != nil {
		return err
	}
	if !response.OK {
		return fmt.Errorf("ublkd del %d: %s", devID, response.Error)
	}
	return nil
}

// Release drops one lease. A pooled device is parked back in the idle pool;
// any other exclusive device is torn down once its last lease returns, which
// makes Release safe for devices created by Add too. Dial failures are returned
// immediately without retrying the same dev_id so callers revalidate device
// ownership via /v1/list if ublkd restarted and reassigned IDs.
func (c *ublkdClient) Release(ctx context.Context, devID int) error {
	var response ublkdOKResponse
	if err := c.doNoDialRetry(ctx, http.MethodPost, "/v1/release", map[string]int{"dev_id": devID}, &response); err != nil {
		return err
	}
	if !response.OK {
		return fmt.Errorf("ublkd release %d: %s", devID, response.Error)
	}
	return nil
}

// List enumerates the devices currently served by the daemon.
func (c *ublkdClient) List(ctx context.Context) ([]ublkdDevice, error) {
	devices, _, err := c.listGeneration(ctx, c.dialRetryBudget)
	return devices, err
}

func (c *ublkdClient) listGeneration(ctx context.Context, budget time.Duration) ([]ublkdDevice, ublkdSocketStamp, error) {
	var devices []ublkdDevice
	var stamp ublkdSocketStamp
	captureCtx := context.WithValue(ctx, socketCaptureKey{}, &stamp)
	err := ublkd.RetryDial(ctx, budget, func() error {
		stamp = ublkdSocketStamp{}
		var callErr error
		devices, callErr = ublkd.List(captureCtx, c.httpClient)
		return callErr
	})
	return devices, stamp, err
}

func (c *ublkdClient) releaseGeneration(ctx context.Context, devID int, stamp ublkdSocketStamp) error {
	if stamp.target != "" {
		ctx = context.WithValue(ctx, socketPinKey{}, stamp)
	}
	return c.Release(ctx, devID)
}

func (c *ublkdClient) do(ctx context.Context, method, path string, input, output any) error {
	_, err := c.doStatus(ctx, method, path, input, output, true)
	return err
}

func (c *ublkdClient) doNoDialRetry(ctx context.Context, method, path string, input, output any) error {
	_, err := c.doStatus(ctx, method, path, input, output, false)
	return err
}

func (c *ublkdClient) doStatus(ctx context.Context, method, path string, input, output any, retryDial bool) (int, error) {
	var encoded []byte
	if input != nil {
		var err error
		encoded, err = json.Marshal(input)
		if err != nil {
			return 0, err
		}
	}
	var statusCode int
	var status string
	var payload []byte
	var readErr error
	attempt := func() error {
		var body io.Reader
		if encoded != nil {
			body = bytes.NewReader(encoded)
		}
		request, reqErr := http.NewRequestWithContext(ctx, method, "http://ublkd"+path, body)
		if reqErr != nil {
			return reqErr
		}
		if encoded != nil {
			request.Header.Set("Content-Type", "application/json")
		}
		response, doErr := c.httpClient.Do(request)
		if doErr != nil {
			return doErr
		}
		defer response.Body.Close()
		statusCode = response.StatusCode
		status = response.Status
		payload, readErr = io.ReadAll(io.LimitReader(response.Body, maxUblkdResponseBytes))
		return nil
	}
	var err error
	if retryDial {
		err = ublkd.RetryDial(ctx, c.dialRetryBudget, attempt)
	} else {
		err = attempt()
	}
	if err != nil {
		return 0, &ublkdRequestError{err: err}
	}
	if readErr != nil {
		return statusCode, fmt.Errorf("read ublkd response: %w", readErr)
	}
	// The daemon reports failures with a non-2xx status and a JSON body
	// carrying "error"; decode regardless so callers can surface it.
	if output != nil && len(payload) > 0 {
		if err := json.Unmarshal(payload, output); err != nil {
			return statusCode, fmt.Errorf("decode ublkd response (%s): %w", bytes.TrimSpace(payload), err)
		}
	}
	if statusCode < 200 || statusCode >= 300 {
		if output == nil {
			return statusCode, fmt.Errorf("ublkd %s %s: %s: %s", method, path, status, bytes.TrimSpace(payload))
		}
	}
	return statusCode, nil
}

// FenceAdd disables future Adds of a retained pack config and waits for the
// daemon's per-config guard to become free. The pinned ublkd holds that guard
// through start(), including failures. Its 500 start-failure response to this
// invalid config therefore acknowledges that earlier Adds have finished.
// A timeout, disconnect, or unfamiliar response is never treated as success.
func (c *ublkdClient) FenceAdd(ctx context.Context, config string) error {
	if err := writeFileAtomic(config, []byte("fsb-vm: retired pack config\n"), 0600); err != nil {
		return err
	}
	// Allow room for an overlaybd-ublkd rolling recovery window plus the in-flight Add guard.
	ctx, cancel := context.WithTimeout(ctx, ublkd.DefaultDialRetryBudget+30*time.Second)
	defer cancel()
	for {
		var response ublkdAddResponse
		code, err := c.doStatus(ctx, http.MethodPost, "/v1/add", map[string]string{ublkdConfigKey: config}, &response, true)
		if err != nil {
			return fmt.Errorf("fence retained pack add: %w", err)
		}
		if code == http.StatusInternalServerError && !response.OK && response.Error == "device failed to start (see daemon log)" {
			return nil
		}
		if code != http.StatusConflict || response.Error != "an add of this image is already in progress" {
			return fmt.Errorf("ublkd did not acknowledge retired pack config: status %d: %s", code, response.Error)
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
