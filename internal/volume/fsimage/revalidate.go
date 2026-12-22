package fsimage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// revalidateAncestors walks top-down from root to filepath.Dir(target), calling
// syncFn on each directory so network filesystems with negative dentry caching
// (such as Linux NFSv4 with default lookupcache=all and acdirmin=30s) refresh
// parent directory change attributes before retrying an ENOENT lookup.
func revalidateAncestors(root, target string, syncFn func(string) error) {
	if syncFn == nil || root == "" || target == "" {
		return
	}
	cleanRoot := filepath.Clean(root)
	parentDir := filepath.Clean(filepath.Dir(target))
	rel, err := filepath.Rel(cleanRoot, parentDir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return
	}

	if err := syncFn(cleanRoot); errors.Is(err, os.ErrNotExist) {
		return
	}
	if rel == "." {
		return
	}

	cur := cleanRoot
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		if err := syncFn(cur); errors.Is(err, os.ErrNotExist) {
			return
		}
	}
}
