package controllerinternal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"fast-sandbox/internal/controlplane/reconciler"
	"fast-sandbox/internal/fastletauth"
)

var (
	// ErrControllerInternalUnavailable reports a transient transport or auth
	// availability failure talking to the controller internal API.
	ErrControllerInternalUnavailable = errors.New("controller internal endpoint unavailable")
	// ErrControllerInternalDenied reports a non-retryable authentication or
	// authorization rejection (HTTP 401/403) from the controller internal API.
	ErrControllerInternalDenied = errors.New("controller internal request denied")
	// ErrControllerInternalNotFound reports a missing prerequisite resource
	// (such as the Pool's compiled registry Secret) on the controller.
	ErrControllerInternalNotFound = errors.New("controller internal resource not found")
)

const defaultClientTimeout = 60 * time.Second

// Client calls the controller role's internal HTTP API from FastPath so
// FastPath never requires Secret RBAC.
type Client struct {
	BaseURL     string
	HTTPClient  *http.Client
	TokenSource fastletauth.TokenSource
}

// NewClient constructs a client targeting baseURL (for example
// http://fast-sandbox-controller-internal.fast-sandbox-system.svc:9092).
func NewClient(baseURL string, tokenSource fastletauth.TokenSource) *Client {
	return &Client{
		BaseURL:     strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		HTTPClient:  &http.Client{Timeout: defaultClientTimeout},
		TokenSource: tokenSource,
	}
}

// DeleteManifest delegates verified OCI snapshot manifest deletion to the
// controller internal endpoint.
func (c *Client) DeleteManifest(ctx context.Context, raw reconciler.DeleteSnapshotManifestInput) error {
	if c == nil || c.BaseURL == "" {
		return fmt.Errorf("%w: controller internal URL is not configured", ErrControllerInternalUnavailable)
	}
	input, err := reconciler.ValidateDeleteSnapshotManifestInput(raw)
	if err != nil {
		return err
	}
	body, err := json.Marshal(deleteSnapshotManifestRequest{
		Namespace:      input.Namespace,
		PoolRef:        input.PoolRef,
		ManifestRef:    input.ManifestRef,
		SnapshotID:     input.SnapshotID,
		ArtifactDigest: input.ArtifactDigest,
	})
	if err != nil {
		return fmt.Errorf("encode delete snapshot manifest request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+DeleteSnapshotManifestPath, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build controller internal request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.TokenSource != nil {
		token, tokenErr := c.TokenSource.Token(ctx)
		if tokenErr != nil {
			return fmt.Errorf("%w: mint controller internal token: %w", ErrControllerInternalUnavailable, tokenErr)
		}
		req.Header.Set("Authorization", fastletauth.BearerPrefix+token)
	}
	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultClientTimeout}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrControllerInternalUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	rawBody, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	var envelope errorEnvelope
	_ = json.Unmarshal(rawBody, &envelope)
	message := strings.TrimSpace(envelope.Message)
	if message == "" {
		message = strings.TrimSpace(string(rawBody))
	}
	if message == "" {
		message = http.StatusText(resp.StatusCode)
	}
	switch resp.StatusCode {
	case http.StatusConflict:
		return &reconciler.SnapshotManifestInUseError{
			ManifestRef:    input.ManifestRef,
			Sandboxes:      envelope.Sandboxes,
			ChildSnapshots: envelope.ChildSnapshots,
			ActiveOwners:   envelope.ActiveOwners,
		}
	case http.StatusBadRequest:
		return fmt.Errorf("%w: %s", reconciler.ErrInvalidSnapshotManifestDelete, message)
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s", ErrControllerInternalNotFound, message)
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("%w: %s", ErrControllerInternalDenied, message)
	case http.StatusServiceUnavailable:
		return fmt.Errorf("%w: %s", ErrControllerInternalUnavailable, message)
	default:
		return fmt.Errorf("controller internal delete snapshot manifest failed (HTTP %d): %s", resp.StatusCode, message)
	}
}
