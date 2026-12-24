//go:build !linux

package hostmount

import (
	"context"
	"errors"
)

var errUnsupported = errors.New("host mounts are not supported on this platform")

// Sync mirrors the Linux implementation's platform stub.
func Sync(_ string) error {
	return errUnsupported
}

// WaitReleased mirrors Sync's platform stub.
func WaitReleased(_ context.Context, _ string) error {
	return errUnsupported
}
