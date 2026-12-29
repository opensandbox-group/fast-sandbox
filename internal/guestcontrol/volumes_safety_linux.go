//go:build linux && (amd64 || arm64)

package guestcontrol

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type busyDiagCollector struct {
	entries        []string
	usedBytes      int
	scanTimeout    time.Duration
	scanDeadline   time.Time
	maxSteps       int
	stepsUsed      int
	budgetExceeded bool
}

const (
	execdBinaryPath        = "/opt/opensandbox/execd"
	deletedPathSuffix      = " (deleted)"
	busyDiagnosticEllipsis = "..."
	busyDiagReadDirBatch   = 64
	maxProcAncestorDepth   = 64
)

var reservedGuestPrefixes = []string{"/proc", "/sys", defaultDevDir, "/run", "/opt/opensandbox", "/.fast"}

func validateVolumeSpecs(specs []VolumeSpec) ([]VolumeSpec, error) {
	if len(specs) == 0 {
		return nil, errors.New("at least one volume is required")
	}
	seenID, seenMount := make(map[string]struct{}, len(specs)), make(map[string]struct{})
	out := make([]VolumeSpec, 0, len(specs))
	for _, spec := range specs {
		id, err := normalizeUUID(spec.FSUUID)
		if err != nil {
			return nil, err
		}
		if _, dup := seenID[id]; dup {
			return nil, fmt.Errorf("duplicate fsUuid %q", id)
		}
		seenID[id] = struct{}{}
		if len(spec.Mounts) == 0 {
			return nil, fmt.Errorf("volume %s requires at least one mount", id)
		}
		mounts := make([]VolumeMountTarget, 0, len(spec.Mounts))
		for _, t := range spec.Mounts {
			cleanMount, err := validateRawMountPath(t.MountPath)
			if err != nil {
				return nil, err
			}
			if _, dup := seenMount[cleanMount]; dup {
				return nil, fmt.Errorf("duplicate mountPath %q", cleanMount)
			}
			seenMount[cleanMount] = struct{}{}
			cleanSub, err := validateSubPath(t.SubPath)
			if err != nil {
				return nil, err
			}
			mounts = append(mounts, VolumeMountTarget{MountPath: cleanMount, SubPath: cleanSub, ReadOnly: spec.ReadOnly || t.ReadOnly})
		}
		spec.FSUUID = id
		spec.Mounts = mounts
		out = append(out, spec)
	}
	return out, nil
}

func validateRawMountPath(raw string) (string, error) {
	if strings.ContainsRune(raw, '\x00') || strings.ContainsRune(raw, '\\') || !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("mountPath %q must be absolute", raw)
	}
	if slices.Contains(strings.Split(raw, "/"), "..") {
		return "", fmt.Errorf("mountPath %q must not contain parent traversal", raw)
	}
	cleanMount := filepath.Clean(raw)
	if err := validateGuestMountPath(cleanMount); err != nil {
		return "", err
	}
	return cleanMount, nil
}

func validateSubPath(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if strings.ContainsRune(raw, '\x00') || strings.HasPrefix(raw, "/") || strings.ContainsRune(raw, '\\') || slices.Contains(strings.Split(raw, "/"), "..") {
		return "", fmt.Errorf("invalid subPath %q", raw)
	}
	clean := filepath.Clean(raw)
	if clean == "." || !filepath.IsLocal(clean) {
		return "", fmt.Errorf("invalid subPath %q", raw)
	}
	return clean, nil
}

func normalizeUUID(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) != 36 {
		return "", fmt.Errorf("invalid fsUuid %q", raw)
	}
	for i := range 36 {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return "", fmt.Errorf("invalid fsUuid %q", raw)
			}
			continue
		}
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", fmt.Errorf("invalid fsUuid %q", raw)
		}
	}
	return s, nil
}

func isUnderReservedPrefix(cleanPath string) bool {
	for _, p := range reservedGuestPrefixes {
		if cleanPath == p || strings.HasPrefix(cleanPath, p+"/") {
			return true
		}
	}
	return false
}

func validateGuestMountPath(cleanPath string) error {
	if cleanPath == "" || cleanPath == "/" || !strings.HasPrefix(cleanPath, "/") {
		return fmt.Errorf("mountPath %q cannot target guest root", cleanPath)
	}
	for _, p := range reservedGuestPrefixes {
		if cleanPath == p || strings.HasPrefix(cleanPath, p+"/") || strings.HasPrefix(p, cleanPath+"/") {
			return fmt.Errorf("mountPath %q conflicts with reserved guest path %s", cleanPath, p)
		}
	}
	return nil
}

func canonicalPathUnderRoot(guestRoot, canonicalHost string) (string, error) {
	root, host := filepath.Clean(guestRoot), filepath.Clean(canonicalHost)
	if root == "/" {
		return host, nil
	}
	rel, err := filepath.Rel(root, host)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("%q is outside guest root %q", host, root)
	}
	return "/" + filepath.ToSlash(rel), nil
}

func hostPathUnderRoot(guestRoot, guestPath string) string {
	root, gp := filepath.Clean(guestRoot), filepath.Clean(guestPath)
	if root == "/" {
		return gp
	}
	return filepath.Join(root, strings.TrimPrefix(gp, "/"))
}

func checkMountPathCollisions(procRoot, canonicalTarget string, selfPID int, expectRestart bool) error {
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return fmt.Errorf("scan %s for mountPath collisions: %w", procRoot, err)
	}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		hit := findProcessCollision(filepath.Join(procRoot, entry.Name()), canonicalTarget)
		if hit == "" {
			continue
		}
		if !expectRestart {
			return fmt.Errorf("mountPath %q in use by pid %d (%s)", canonicalTarget, pid, hit)
		}
		if !isSupervisedByExecdInit(procRoot, pid) {
			return fmt.Errorf("mountPath %q in use by pid %d (%s) not supervised by execd --init", canonicalTarget, pid, hit)
		}
	}
	return nil
}

func matchMountPath(p, base string) bool {
	p = strings.TrimSuffix(p, deletedPathSuffix)
	if !strings.HasPrefix(p, "/") {
		return false
	}
	p = filepath.Clean(p)
	return p == base || strings.HasPrefix(p, base+"/")
}

func findProcessCollision(pidDir, base string) string {
	if cwd, err := os.Readlink(filepath.Join(pidDir, "cwd")); err == nil && matchMountPath(cwd, base) {
		return "cwd:" + cwd
	}
	fds, err := os.ReadDir(filepath.Join(pidDir, "fd"))
	if err != nil {
		return ""
	}
	for _, fd := range fds {
		if link, err := os.Readlink(filepath.Join(pidDir, "fd", fd.Name())); err == nil && matchMountPath(link, base) {
			return "fd/" + fd.Name() + ":" + link
		}
	}
	return ""
}

func newBusyDiagCollector(scanTimeout time.Duration, maxSteps int) busyDiagCollector {
	if scanTimeout <= 0 {
		scanTimeout = defaultBusyDiagScanTimeout
	}
	if maxSteps <= 0 {
		maxSteps = defaultBusyDiagScanSteps
	}
	return busyDiagCollector{
		scanTimeout: scanTimeout,
		maxSteps:    maxSteps,
	}
}

func (c *busyDiagCollector) remainingSteps() int {
	return max(0, c.maxSteps-c.stepsUsed)
}

func (c *busyDiagCollector) isScanBudgetExhausted() bool {
	if c.budgetExceeded {
		return true
	}
	if c.stepsUsed >= c.maxSteps || (!c.scanDeadline.IsZero() && time.Now().After(c.scanDeadline)) {
		c.budgetExceeded = true
		return true
	}
	return false
}

func (c *busyDiagCollector) consumeStep() bool {
	if c.isScanBudgetExhausted() {
		return false
	}
	c.stepsUsed++
	return true
}

func (c *busyDiagCollector) findProcessCollisionBounded(pidDir, base string) string {
	if cwd, err := os.Readlink(filepath.Join(pidDir, "cwd")); err == nil && matchMountPath(cwd, base) {
		return "cwd:" + cwd
	}
	fdDir, err := os.Open(filepath.Join(pidDir, "fd")) // #nosec G304 -- scanning /proc/<pid>/fd for busy mount holders
	if err != nil {
		return ""
	}
	defer fdDir.Close()
	for !c.isScanBudgetExhausted() {
		batch := min(busyDiagReadDirBatch, c.remainingSteps())
		fds, readErr := fdDir.ReadDir(batch)
		for _, fd := range fds {
			if !c.consumeStep() {
				return ""
			}
			if link, err := os.Readlink(filepath.Join(pidDir, "fd", fd.Name())); err == nil && matchMountPath(link, base) {
				return "fd/" + fd.Name() + ":" + link
			}
		}
		if readErr != nil {
			return ""
		}
	}
	return ""
}

// appendForMount performs a time- and work-bounded best-effort scan of procRoot
// for processes referencing mountPoint via cwd or open descriptors so host logs
// can attribute persistent EBUSY unmount fallbacks without risking oversized
// responses or overrunning the host quiesce deadline.
func (c *busyDiagCollector) appendForMount(procRoot, mountPoint string, selfPID int) {
	if !c.canAdd() {
		return
	}
	canonical := filepath.Clean(mountPoint)
	if c.scanDeadline.IsZero() {
		c.scanDeadline = time.Now().Add(c.scanTimeout)
	}
	if c.isScanBudgetExhausted() {
		c.add(canonical + ":proc_scan_budget_exceeded")
		return
	}
	procDir, err := os.Open(procRoot) // #nosec G304 -- scanning procRoot for busy mount holders
	if err != nil {
		c.add(fmt.Sprintf("%s:proc_scan_error=%v", canonical, err))
		return
	}
	defer procDir.Close()
	added := 0
	for c.canAdd() && !c.isScanBudgetExhausted() {
		batch := min(busyDiagReadDirBatch, c.remainingSteps())
		entries, readErr := procDir.ReadDir(batch)
		c.scanProcBatch(procRoot, canonical, selfPID, entries, &added)
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			if added == 0 {
				c.add(fmt.Sprintf("%s:proc_scan_error=%v", canonical, readErr))
			}
			return
		}
	}
	if added == 0 {
		if c.budgetExceeded {
			c.add(canonical + ":proc_scan_budget_exceeded")
		} else {
			c.add(canonical + ":no_proc_holder_found")
		}
	}
}

func (c *busyDiagCollector) scanProcBatch(procRoot, canonical string, selfPID int, entries []os.DirEntry, added *int) {
	for _, entry := range entries {
		if !c.canAdd() || !c.consumeStep() {
			return
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		pidDir := filepath.Join(procRoot, entry.Name())
		hit := c.findProcessCollisionBounded(pidDir, canonical)
		if hit == "" {
			continue
		}
		comm := readProcessComm(pidDir)
		if !c.add(fmt.Sprintf("%s:pid=%d(%s):%s", canonical, pid, comm, hit)) {
			return
		}
		*added++
	}
}

func (c *busyDiagCollector) canAdd() bool {
	if len(c.entries) >= maxBusyMountDiagnostics {
		return false
	}
	remaining := maxBusyMountDiagnosticTotalBytes - c.usedBytes
	return min(maxBusyMountDiagnosticEntryBytes, remaining)-1 >= len(busyDiagnosticEllipsis)+2
}

func (c *busyDiagCollector) add(raw string) bool {
	if !c.canAdd() {
		return false
	}
	remaining := maxBusyMountDiagnosticTotalBytes - c.usedBytes
	// Reserve 1 byte for the JSON array comma separator alongside this entry.
	budget := min(maxBusyMountDiagnosticEntryBytes, remaining) - 1
	entry, encodedBytes := boundBusyDiagnosticForJSON(raw, budget)
	if entry == "" {
		return false
	}
	c.entries = append(c.entries, entry)
	c.usedBytes += encodedBytes + 1
	return true
}

func jsonRuneEncodedLen(r rune) int {
	switch r {
	case '"', '\\':
		return 2
	case '<', '>', '&', '\u2028', '\u2029':
		return 6
	default:
		return utf8.RuneLen(r)
	}
}

func sanitizeBusyDiagnostic(raw string) string {
	valid := strings.ToValidUTF8(raw, "?")
	var b strings.Builder
	b.Grow(len(valid))
	for _, r := range valid {
		if r < 0x20 || r == 0x7f {
			b.WriteByte('?')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// boundBusyDiagnosticForJSON sanitizes raw and truncates it on a valid UTF-8
// rune boundary so its encoding/json string representation (including quotes)
// is at most maxJSONBytes bytes.
func boundBusyDiagnosticForJSON(raw string, maxJSONBytes int) (string, int) {
	if maxJSONBytes < len(busyDiagnosticEllipsis)+2 {
		return "", 0
	}
	sanitized := sanitizeBusyDiagnostic(raw)
	encodedBytes := 2 // surrounding JSON quotes
	truncCut := 0
	truncBytes := 2
	maxPrefixBytes := maxJSONBytes - len(busyDiagnosticEllipsis)
	for i, r := range sanitized {
		step := jsonRuneEncodedLen(r)
		if encodedBytes+step <= maxPrefixBytes {
			truncCut = i + utf8.RuneLen(r)
			truncBytes = encodedBytes + step
		}
		encodedBytes += step
	}
	if encodedBytes <= maxJSONBytes {
		return sanitized, encodedBytes
	}
	return sanitized[:truncCut] + busyDiagnosticEllipsis, truncBytes + len(busyDiagnosticEllipsis)
}

func readProcessComm(pidDir string) string {
	raw, err := os.ReadFile(filepath.Join(pidDir, "comm")) // #nosec G304 -- reading /proc/<pid>/comm
	if err != nil {
		return "?"
	}
	comm := strings.TrimSpace(string(raw))
	if comm == "" {
		return "?"
	}
	if len(comm) > 32 {
		comm = comm[:32]
	}
	return comm
}

func isSupervisedByExecdInit(procRoot string, pid int) bool {
	visited := map[int]bool{pid: true}
	cur, ok := readPPid(procRoot, pid)
	for range maxProcAncestorDepth {
		if !ok || cur < 1 || visited[cur] {
			return false
		}
		visited[cur] = true
		if isExecdInitProcess(procRoot, cur) {
			return true
		}
		cur, ok = readPPid(procRoot, cur)
	}
	return false
}

func readPPid(procRoot string, pid int) (int, bool) {
	raw, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "status")) // #nosec G304 -- reading /proc/<pid>/status
	if err != nil {
		return 0, false
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if val, ok := strings.CutPrefix(line, "PPid:"); ok {
			ppid, err := strconv.Atoi(strings.TrimSpace(val))
			return ppid, err == nil
		}
	}
	return 0, false
}

func isExecdInitProcess(procRoot string, pid int) bool {
	pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
	exe, err := os.Readlink(filepath.Join(pidDir, "exe"))
	if err != nil || strings.TrimSuffix(exe, deletedPathSuffix) != execdBinaryPath {
		return false
	}
	// execd only enables init mode via CLI -init/--init (bootstrap.sh consumes
	// EXECD_INIT before execing execd --init); treat readable cmdline as authoritative
	// and fall back to environ only when cmdline cannot be read or is empty.
	if raw, err := os.ReadFile(filepath.Join(pidDir, "cmdline")); err == nil { // #nosec G304 -- reading /proc/<pid>/cmdline
		if trimmed := bytes.TrimRight(raw, "\x00"); len(trimmed) > 0 {
			return parseExecdInitCmdline(trimmed)
		}
	}
	if raw, err := os.ReadFile(filepath.Join(pidDir, "environ")); err == nil { // #nosec G304 -- reading /proc/<pid>/environ
		for entry := range bytes.SplitSeq(raw, []byte{0}) {
			if val, ok := strings.CutPrefix(string(entry), "EXECD_INIT="); ok && isTruthyEnv(val) {
				return true
			}
		}
	}
	return false
}

func parseExecdInitCmdline(trimmed []byte) bool {
	initFlag := false
	args := bytes.Split(trimmed, []byte{0})
	for i := 1; i < len(args); i++ {
		a := string(args[i])
		if a == "--" || a == "-" || !strings.HasPrefix(a, "-") {
			break
		}
		name := strings.TrimPrefix(a, "--")
		if name == a {
			name = strings.TrimPrefix(a, "-")
		}
		flagName, val, hasEq := strings.Cut(name, "=")
		switch flagName {
		case "init":
			if !hasEq {
				initFlag = true
				continue
			}
			b, err := strconv.ParseBool(val)
			if err != nil {
				return false
			}
			initFlag = b
		case "runtime-init", "init-auth":
			// Other boolean execd flags never consume the next argv token.
		default:
			// Value-taking flags without '=' consume the next argv token.
			if !hasEq {
				i++
			}
		}
	}
	return initFlag
}

func isTruthyEnv(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}
