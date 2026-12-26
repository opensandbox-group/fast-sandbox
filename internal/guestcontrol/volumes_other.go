//go:build !linux || (!amd64 && !arm64)

package guestcontrol

import "errors"

var errVolumesUnsupported = errors.New("guest volume operations are unsupported on this platform")

type volumeState struct{}

func newVolumeState() *volumeState                         { return &volumeState{} }
func (*volumeState) close()                                {}
func (*volumeState) hasFrozenVolumes() bool                { return false }
func (*volumeState) mountVolumes([]VolumeSpec, bool) error { return errVolumesUnsupported }
func (*volumeState) quiesceVolumes(VolumeQuiesceAction, int64, string) (VolumeQuiesceResult, error) {
	return VolumeQuiesceResult{}, errVolumesUnsupported
}
