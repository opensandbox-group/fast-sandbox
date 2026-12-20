//go:build !linux || (!amd64 && !arm64)

package guestcontrol

import (
	"errors"
	"time"
)

var errOptimizePauseUnsupported = errors.New("guest pause optimization is unsupported on this platform")

func runOptimizePause(PauseOptimizeOptions, time.Time) (*GuestMemoryStats, *GuestMemoryStats, error) {
	return nil, nil, errOptimizePauseUnsupported
}
