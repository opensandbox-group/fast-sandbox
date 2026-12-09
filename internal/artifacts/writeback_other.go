//go:build !linux

package artifacts

func kickAsyncWritebackOS(int, int64, int64) {}
