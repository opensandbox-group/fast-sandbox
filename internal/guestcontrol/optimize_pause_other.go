//go:build !linux || (!amd64 && !arm64)

package guestcontrol

import (
	"errors"
	"sync"
)

var errOptimizePauseUnsupported = errors.New("guest pause optimization is unsupported on this platform")

type workloadFreezeState struct{}

func newWorkloadFreezeState() *workloadFreezeState    { return &workloadFreezeState{} }
func (*workloadFreezeState) currentThawEpoch() uint64 { return 0 }
func (*workloadFreezeState) unfreeze(string) error    { return nil }
func (*workloadFreezeState) close()                   {}

func runOptimizePause(*workloadFreezeState, PauseOptimizeOptions, uint64, string, *sync.WaitGroup) (optimizePauseResult, error) {
	return optimizePauseResult{}, errOptimizePauseUnsupported
}
