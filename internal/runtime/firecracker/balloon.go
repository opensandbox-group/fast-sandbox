package firecracker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

var _ runtimecontract.MemoryBalloonController = (*Driver)(nil)

func (d *Driver) runningSandboxClient(sandboxID string) (*Client, error) {
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	newClient := d.newClient
	d.mu.RUnlock()
	if newClient == nil {
		newClient = NewClient
	}
	directory, err := sandboxDir(stateRoot, sandboxID)
	if err != nil {
		return nil, err
	}
	state, err := loadState(directory)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", runtimecontract.ErrSandboxNotFound, sandboxID)
		}
		return nil, err
	}
	if state.Phase != PhaseRunning || state.APIAddress == "" {
		return nil, fmt.Errorf("%w: sandbox %s is %q without an active API socket", runtimecontract.ErrSandboxNotFound, sandboxID, state.Phase)
	}
	return newClient(state.APIAddress), nil
}

// GetBalloonConfig returns the active virtio-balloon configuration of a running
// Sandbox microVM. VMs booted without a balloon device map 400/404 to
// runtimecontract.ErrBalloonUnsupported.
func (d *Driver) GetBalloonConfig(ctx context.Context, sandboxID string) (runtimecontract.BalloonConfig, error) {
	client, err := d.runningSandboxClient(sandboxID)
	if err != nil {
		return runtimecontract.BalloonConfig{}, err
	}
	defer client.Close()
	cfg, err := client.GetBalloon(ctx)
	if err != nil {
		if isAPIStatus(err, http.StatusBadRequest, http.StatusNotFound) {
			return runtimecontract.BalloonConfig{}, fmt.Errorf("%w: %w", runtimecontract.ErrBalloonUnsupported, err)
		}
		return runtimecontract.BalloonConfig{}, err
	}
	return runtimecontract.BalloonConfig{
		AmountMiB:             cfg.AmountMiB,
		DeflateOnOOM:          cfg.DeflateOnOOM,
		StatsPollingIntervalS: cfg.StatsPollingIntervalS,
		FreePageReporting:     cfg.FreePageReporting,
	}, nil
}

// UpdateBalloon sets the target balloon size in MiB for a running Sandbox.
func (d *Driver) UpdateBalloon(ctx context.Context, sandboxID string, amountMiB int) error {
	if amountMiB < 0 {
		return fmt.Errorf("%w: amountMiB must be non-negative", ErrInvalidConfig)
	}
	client, err := d.runningSandboxClient(sandboxID)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := client.UpdateBalloon(ctx, amountMiB); err != nil {
		if isBalloonDeviceMissingErr(err) {
			return fmt.Errorf("%w: %w", runtimecontract.ErrBalloonUnsupported, err)
		}
		return err
	}
	return nil
}

// isBalloonDeviceMissingErr distinguishes a missing balloon device (404 or
// Firecracker's 400 "device not configured") from other HTTP 400 validation
// failures such as an out-of-range amount_mib.
func isBalloonDeviceMissingErr(err error) bool {
	if isAPIStatus(err, http.StatusNotFound) {
		return true
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest {
		return false
	}
	msg := strings.ToLower(apiErr.Body)
	return strings.Contains(msg, "not configured") ||
		strings.Contains(msg, "not found") ||
		strings.Contains(msg, "no balloon")
}

// UpdateBalloonStatsInterval updates the runtime statistics polling interval in
// seconds. Firecracker rejects 0 <-> non-zero changes with HTTP 400, which maps
// to runtimecontract.ErrBalloonStatsDisabled.
func (d *Driver) UpdateBalloonStatsInterval(ctx context.Context, sandboxID string, intervalSeconds int) error {
	if intervalSeconds < 0 || intervalSeconds > 65535 {
		return fmt.Errorf("%w: intervalSeconds must be in [0, 65535]", ErrInvalidConfig)
	}
	client, err := d.runningSandboxClient(sandboxID)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := client.UpdateBalloonStatsInterval(ctx, intervalSeconds); err != nil {
		if isAPIStatus(err, http.StatusBadRequest, http.StatusNotFound) {
			return fmt.Errorf("%w: %w", runtimecontract.ErrBalloonStatsDisabled, err)
		}
		return err
	}
	return nil
}

// GetBalloonStats fetches the latest guest memory statistics reported by the
// running microVM's virtio-balloon stats queue.
func (d *Driver) GetBalloonStats(ctx context.Context, sandboxID string) (runtimecontract.BalloonStats, error) {
	client, err := d.runningSandboxClient(sandboxID)
	if err != nil {
		return runtimecontract.BalloonStats{}, err
	}
	defer client.Close()
	stats, err := client.GetBalloonStats(ctx)
	if err != nil {
		if isAPIStatus(err, http.StatusBadRequest, http.StatusNotFound) {
			return runtimecontract.BalloonStats{}, fmt.Errorf("%w: %w", runtimecontract.ErrBalloonStatsDisabled, err)
		}
		return runtimecontract.BalloonStats{}, err
	}
	return runtimecontract.BalloonStats{
		TargetPages:          stats.TargetPages,
		ActualPages:          stats.ActualPages,
		TargetMiB:            stats.TargetMiB,
		ActualMiB:            stats.ActualMiB,
		AvailableMemoryBytes: stats.AvailableMemory,
		FreeMemoryBytes:      stats.FreeMemory,
		TotalMemoryBytes:     stats.TotalMemory,
		DiskCachesBytes:      stats.DiskCaches,
		OOMKill:              stats.OOMKill,
		AllocStall:           stats.AllocStall,
	}, nil
}
