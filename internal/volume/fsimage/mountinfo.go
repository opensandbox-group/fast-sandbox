package fsimage

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const DefaultMountInfoPath = "/proc/self/mountinfo"

// MountInfoEntry captures the parsed fields of a single /proc/self/mountinfo line.
type MountInfoEntry struct {
	Root         string
	MountPoint   string
	MountOptions []string
	FSType       string
	Source       string
	SuperOptions []string
}

// HasOption reports whether opt matches any entry in SuperOptions or MountOptions
// by exact token equality (for example "nocto" or "local_lock=all").
func (e MountInfoEntry) HasOption(opt string) bool {
	for _, v := range e.SuperOptions {
		if v == opt {
			return true
		}
	}
	for _, v := range e.MountOptions {
		if v == opt {
			return true
		}
	}
	return false
}

// OptionValue returns the value for a key=value option, checking SuperOptions
// first and falling back to MountOptions.
func (e MountInfoEntry) OptionValue(key string) (string, bool) {
	prefix := key + "="
	for _, v := range e.SuperOptions {
		if strings.HasPrefix(v, prefix) {
			return strings.TrimPrefix(v, prefix), true
		}
	}
	for _, v := range e.MountOptions {
		if strings.HasPrefix(v, prefix) {
			return strings.TrimPrefix(v, prefix), true
		}
	}
	return "", false
}

// ParseMountInfo parses Linux /proc/self/mountinfo content. Malformed lines are skipped.
func ParseMountInfo(content string) []MountInfoEntry {
	lines := strings.Split(content, "\n")
	entries := make([]MountInfoEntry, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// Optional fields before " - " vary in length, so split on the separator.
		sepIdx := strings.Index(line, " - ")
		if sepIdx < 0 {
			continue
		}
		left := strings.Fields(line[:sepIdx])
		right := strings.Fields(line[sepIdx+3:])
		if len(left) < 6 || len(right) < 3 {
			continue
		}
		entries = append(entries, MountInfoEntry{
			Root:         filepath.Clean(unescapeMountInfoPath(left[3])),
			MountPoint:   filepath.Clean(unescapeMountInfoPath(left[4])),
			MountOptions: splitOptions(left[5]),
			FSType:       right[0],
			Source:       right[1],
			SuperOptions: splitOptions(right[2]),
		})
	}
	return entries
}

// FindMountInfo returns the longest-prefix mountinfo entry covering mountPath.
// When multiple entries share the same MountPoint (stacked mounts), the last
// matching entry wins, matching Linux mount table visibility.
// When reading the live system mountinfo (DefaultMountInfoPath), mountPath is
// resolved with filepath.EvalSymlinks (falling back to the original path) so
// symlinked paths match canonical kernel mountinfo entries.
func FindMountInfo(mountPath, mountInfoPath string) (MountInfoEntry, bool, error) {
	if mountInfoPath == "" {
		mountInfoPath = DefaultMountInfoPath
	}
	target := mountPath
	if mountInfoPath == DefaultMountInfoPath {
		if resolved, err := filepath.EvalSymlinks(mountPath); err == nil {
			target = resolved
		}
	}
	data, err := os.ReadFile(mountInfoPath) //nolint:gosec // configured mountinfo path
	if err != nil {
		return MountInfoEntry{}, false, fmt.Errorf("read mountinfo %q: %w", mountInfoPath, err)
	}
	return MatchMountInfo(target, ParseMountInfo(string(data)))
}

// MatchMountInfo selects the entry with the longest path-boundary-aware prefix
// covering mountPath.
func MatchMountInfo(mountPath string, entries []MountInfoEntry) (MountInfoEntry, bool, error) {
	cleaned := filepath.Clean(mountPath)
	if cleaned == "" {
		return MountInfoEntry{}, false, fmt.Errorf("empty mount path")
	}
	var best MountInfoEntry
	bestLen := -1
	for _, entry := range entries {
		mp := filepath.Clean(entry.MountPoint)
		if !isMountPrefix(mp, cleaned) {
			continue
		}
		// Use >= so a later stacked mount on the identical path overrides earlier ones.
		if len(mp) >= bestLen {
			best = entry
			bestLen = len(mp)
		}
	}
	if bestLen < 0 {
		return MountInfoEntry{}, false, nil
	}
	return best, true, nil
}

func isMountPrefix(mountPoint, target string) bool {
	if mountPoint == target {
		return true
	}
	if mountPoint == "/" {
		return strings.HasPrefix(target, "/")
	}
	return strings.HasPrefix(target, mountPoint+"/")
}

func splitOptions(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// unescapeMountInfoPath decodes \ooo octal escapes emitted by the kernel for
// whitespace, tabs, newlines, and backslashes in /proc/self/mountinfo.
func unescapeMountInfoPath(raw string) string {
	if !strings.ContainsRune(raw, '\\') {
		return raw
	}
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] == '\\' && i+3 < len(raw) {
			if v, err := strconv.ParseUint(raw[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(raw[i])
	}
	return b.String()
}
