//go:build !linux || (!amd64 && !arm64)

package guestcontrol

import (
	"errors"
	"sync"
)

var errOptimizePauseUnsupported = errors.New("guest pause optimization is unsupported on this platform")

type workloadFreezeState struct{}

func newWorkloadFreezeState() *workloadFreezeState { return &workloadFreezeState{} }
func (*workloadFreezeState) unfreeze() error       { return nil }
func (*workloadFreezeState) close()                {}

func runOptimizePause(*workloadFreezeState, PauseOptimizeOptions, *sync.WaitGroup) (optimizePauseResult, error) {
	return optimizePauseResult{}, errOptimizePauseUnsupported
}
