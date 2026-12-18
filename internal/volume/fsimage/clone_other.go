//go:build !linux

package fsimage

import (
	"errors"
	"os"
)

func tryFICLONE(_, _ *os.File) error {
	return errors.ErrUnsupported
}

func tryCopyFileRange(_, _ *os.File, _ int64) error {
	return errors.ErrUnsupported
}
