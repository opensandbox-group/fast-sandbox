//go:build !linux

package fsimage

func forceSyncPath(string) error {
	return nil
}
