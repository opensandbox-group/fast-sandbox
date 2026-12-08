//go:build !linux

package firecracker

import (
	"context"
	"errors"
	"os"
)

func captureProcessIdentity(context.Context, string, int) (string, error) {
	return "", errors.New("RootfsOnly capture requires Linux")
}

func captureSocketPID(context.Context, string) (int, error) { return 0, errors.New("requires Linux") }

func capturePIDAbsent(int) (bool, error) { return false, errors.New("requires Linux") }

func stopVerifiedSocketPeer(context.Context, string, int) error { return errors.New("requires Linux") }

func preFlushRootfsSource(context.Context, *os.File, bool, string, string) error {
	return errors.New("rootfs pre-flush requires Linux")
}

func captureRootfsUpper(context.Context, rootfsCapture, *os.File, string, string, string, upperCopyPolicy) error {
	return errors.New("rootfs capture requires Linux")
}

func captureNativeIdentity(*os.File) (uint64, uint64, error) {
	return 0, 0, errors.New("native capture requires Linux")
}
func captureNativeRootfs(context.Context, rootfsCapture, *os.File, string) error {
	return errors.New("native capture requires Linux")
}

func flushCapturedBlock(*os.File) error {
	return errors.New("rootfs capture flush requires Linux")
}
