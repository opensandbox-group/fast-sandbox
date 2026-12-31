package nodecleanup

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

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
)

const (
	// DefaultDialRetryBudget matches the firecracker-runtime DaemonSet restart
	// window because janitor runs as a sidecar in the same Pod.
	DefaultDialRetryBudget      = 90 * time.Second
	defaultAttemptTimeout       = 5 * time.Second
	defaultVolumeAttemptTimeout = 15 * time.Second
	dialRetryInitialDelay       = 100 * time.Millisecond
	dialRetryMaxDelay           = 500 * time.Millisecond
)

type Client struct {
	socketPath      string
	httpClient      *http.Client
	volumeClient    *http.Client
	dialRetryBudget time.Duration
}

var (
	_ RuntimeProcessCleaner = (*Client)(nil)
	_ VolumeReconciler      = (*Client)(nil)
)

func NewClient(socketPath string) *Client {
	if socketPath == "" {
		socketPath = DefaultSocketPath
	}
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		socketPath:      socketPath,
		httpClient:      &http.Client{Transport: transport, Timeout: defaultAttemptTimeout},
		volumeClient:    &http.Client{Transport: transport, Timeout: defaultVolumeAttemptTimeout},
		dialRetryBudget: DefaultDialRetryBudget,
	}
}

func isDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func (c *Client) EnsureRuntimeProcessesAbsent(
	ctx context.Context,
	kind runtimecatalog.ResidualProcessKind,
	sandboxID string,
) error {
	if c == nil || c.httpClient == nil {
		return errors.New("node cleanup client is not configured")
	}
	payload, err := json.Marshal(EnsureAbsentRequest{Kind: kind, SandboxID: sandboxID})
	if err != nil {
		return err
	}
	return retryDial(ctx, c.dialRetryBudget, func() error {
		return c.postOnce(ctx, c.httpClient, EnsureAbsentPath, payload)
	})
}

func (c *Client) ReconcileVolume(ctx context.Context, request ReconcileVolumeRequest) error {
	if c == nil || c.httpClient == nil {
		return errors.New("node cleanup client is not configured")
	}
	if request.Namespace == "" || request.ClaimName == "" {
		return errors.New("namespace and claimName are required")
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	client := c.volumeClient
	if client == nil {
		client = c.httpClient
	}
	return retryDial(ctx, c.dialRetryBudget, func() error {
		return c.postOnce(ctx, client, ReconcileVolumePath, payload)
	})
}

func (c *Client) postOnce(ctx context.Context, httpClient *http.Client, path string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://node-janitor"+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("call NodeJanitor at %s: %w", c.socketPath, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	message, readErr := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if readErr != nil {
		return fmt.Errorf("nodeJanitor returned %s and its response could not be read: %w", resp.Status, readErr)
	}
	return fmt.Errorf("nodeJanitor returned %s: %s", resp.Status, bytes.TrimSpace(message))
}

func retryDial(ctx context.Context, budget time.Duration, fn func() error) error {
	err := fn()
	if err == nil || budget <= 0 || !isDialError(err) {
		return err
	}
	deadline := time.Now().Add(budget)
	backoff := dialRetryInitialDelay
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(err, ctxErr) {
				return err
			}
			return fmt.Errorf("%w: %w", ctxErr, err)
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
			if errors.Is(err, ctx.Err()) {
				return err
			}
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-timer.C:
		}
		err = fn()
		if err == nil || !isDialError(err) {
			return err
		}
		if backoff < dialRetryMaxDelay {
			backoff *= 2
			if backoff > dialRetryMaxDelay {
				backoff = dialRetryMaxDelay
			}
		}
	}
}
