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
func (*volumeState) quiesceVolumesWithFence(
	action VolumeQuiesceAction,
	_ int64,
	operationID string,
	freezeFence func() error,
	onThaw func(string),
) (VolumeQuiesceResult, error) {
	switch action {
	case VolumeQuiesceFreeze:
		if freezeFence != nil {
			if err := freezeFence(); err != nil {
				return VolumeQuiesceResult{}, err
			}
		}
	case VolumeQuiesceThaw:
		if onThaw != nil {
			onThaw(operationID)
		}
	case VolumeQuiesceUnmount:
		if onThaw != nil {
			onThaw("")
		}
	}
	return VolumeQuiesceResult{}, errVolumesUnsupported
}
