package server

import (
	"io/fs"
	"path/filepath"
	"time"

	"fast-sandbox/internal/artifacts"
)

const cacheBytesTTL = 5 * time.Second

// cacheBytes sums the allocated on-disk bytes of regular files under the image
// cache using WalkDir's DirEntry.Info() without issuing a second os.Stat. It is
// a health metric only: a failure (e.g. the directory is missing) reports zero
// instead of failing the Health RPC.
func cacheBytes(stateRoot string) int64 {
	var total int64
	root := filepath.Join(stateRoot, "images")
	_ = filepath.WalkDir(root, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil //nolint:nilerr // walk failures just skip entries; the health metric is best effort
		}
		info, err := entry.Info()
		if err == nil && info.Mode().IsRegular() {
			_, allocated := artifacts.AllocatedFileInfoBytes(info)
			total += allocated
		}
		return nil
	})
	return total
}
