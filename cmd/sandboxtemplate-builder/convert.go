package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/firecrackerconfig"
)

// resolveKernel locates spec.kernel in the shared host kernel directory
// populated by firecracker-runtime, falling back to the legacy embedded
// builder path for backward compatibility. Symlinks (e.g. vmlinux.bin ->
// vmlinux-6.18.36) are resolved so manifest.json records the real version.
func resolveKernel(name string) (string, error) {
	return resolveKernelInDirs(name, kernelSearchDirs())
}

func kernelSearchDirs() []string {
	primary := strings.TrimSpace(os.Getenv(kernelDirEnv))
	if primary == "" {
		primary = defaultKernelDir
	}
	dirs := []string{primary}
	if primary != legacyKernelDir {
		dirs = append(dirs, legacyKernelDir)
	}
	return dirs
}

func resolveKernelInDirs(name string, dirs []string) (string, error) {
	if name == "" {
		return "", errors.New("spec.kernel is required")
	}
	base := filepath.Base(name)
	if base == "." || base == ".." || base != name || strings.ContainsAny(name, "\x00\\/") {
		return "", fmt.Errorf("invalid spec.kernel %q", name)
	}
	candidates := []string{base}
	if base != "vmlinux.bin" && !strings.HasPrefix(base, "vmlinux-") {
		candidates = append(candidates, "vmlinux-"+base)
	}
	var tried []string
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		// Compatibility: when FAST_SANDBOX_KERNEL_DIR is set to a legacy single
		// kernel file path (from firecracker.kernelPath), use that file directly.
		if info, err := os.Stat(dir); err == nil && info.Mode().IsRegular() {
			if resolved, err := filepath.EvalSymlinks(dir); err == nil {
				return resolved, nil
			}
			return dir, nil
		}
		for _, candidate := range candidates {
			path := filepath.Join(dir, candidate)
			tried = append(tried, path)
			info, err := os.Stat(path)
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			if resolved, err := filepath.EvalSymlinks(path); err == nil {
				path = resolved
			}
			path = resolveHardLinkedVersionedKernel(path, info)
			if dir == legacyKernelDir && len(dirs) > 1 && dirs[0] != legacyKernelDir {
				// FIXME(2.x): remove embedded legacyKernelDir fallback once all
				// nodes distribute kernels via firecracker-runtime.
				klog.Warningf("kernel %q not found in %s; falling back to legacy embedded path %s (FIXME(2.x): will fail in 2.x)", name, dirs[0], path)
			}
			return path, nil
		}
	}
	return "", fmt.Errorf("kernel %q not found (checked %s)", name, strings.Join(tried, ", "))
}

// resolveHardLinkedVersionedKernel recovers a versioned sibling filename
// (vmlinux-<version>) when vmlinux.bin is a hard link (used in the 1.x
// embedded fallback so `docker cp` extracts a regular file), allowing
// manifest.json to record the real kernel version instead of "vmlinux.bin".
func resolveHardLinkedVersionedKernel(path string, info os.FileInfo) string {
	if filepath.Base(path) != "vmlinux.bin" || info == nil {
		return path
	}
	matches, err := filepath.Glob(filepath.Join(filepath.Dir(path), "vmlinux-*"))
	if err != nil || len(matches) == 0 {
		return path
	}
	sort.Sort(sort.Reverse(sort.StringSlice(matches)))
	for _, match := range matches {
		if siblingInfo, statErr := os.Stat(match); statErr == nil && os.SameFile(info, siblingInfo) {
			return match
		}
	}
	return path
}

// ensureLoopDevices creates the loop device nodes the rootfs loop mount
// needs. A CRI Pod's /dev is not populated from the host even when
// privileged (unlike docker --privileged), so the builder creates the nodes
// itself with CAP_MKNOD; losetup attaches them through the shared kernel.
// Existing nodes (e.g. mounted via hostPath) are left untouched.
func ensureLoopDevices() error {
	devices := []struct {
		path  string
		kind  string
		major int
		minor int
	}{
		{"/dev/loop-control", "c", 10, 237},
		{"/dev/loop0", "b", 7, 0},
		{"/dev/loop1", "b", 7, 1},
		{"/dev/loop2", "b", 7, 2},
		{"/dev/loop3", "b", 7, 3},
		{"/dev/loop4", "b", 7, 4},
		{"/dev/loop5", "b", 7, 5},
		{"/dev/loop6", "b", 7, 6},
		{"/dev/loop7", "b", 7, 7},
	}
	for _, device := range devices {
		if _, err := os.Stat(device.path); err == nil {
			continue
		}
		// mknod must not fail the build on read-only /dev: the mount below
		// reports the authoritative error if a loop device is missing.
		_ = exec.Command("mknod", device.path, device.kind,
			strconv.Itoa(device.major), strconv.Itoa(device.minor)).Run()
	}
	return nil
}

// stageConvert materializes the OCI layout into a sparse ext4 rootfs and
// injects execd, the optional guest init, envs, and /etc/hosts, returning
// the rootfs path and the baked MITM CA lineage (nil when none).
func stageConvert(spec apiv1alpha2.SandboxTemplateSpec, workdir string) (string, []mitmCALineage, error) {
	rootfs := filepath.Join(workdir, rootfsImageName)
	layoutDir := filepath.Join(workdir, "oci-layout")
	sizeGiB, err := sizeGiB(spec.Output.RootfsSize)
	if err != nil {
		return "", nil, err
	}
	if output, err := exec.Command(oci2rootfsBin, layoutDir, "--output", rootfs,
		"--size", fmt.Sprintf("%dG", sizeGiB), "--platform", "linux/amd64").CombinedOutput(); err != nil {
		return "", nil, fmt.Errorf("oci2rootfs: %w: %s", err, output)
	}
	// e2fsck exit 1 means "errors corrected" (e.g. oci2rootfs writes a low
	// ref count for multi-hardlink inodes) — a repaired rootfs is success.
	if output, err := exec.Command("e2fsck", "-fy", rootfs).CombinedOutput(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
			return "", nil, fmt.Errorf("e2fsck: %w: %s", err, output)
		}
		klog.V(2).InfoS("e2fsck corrected rootfs inconsistencies", "output", strings.TrimSpace(string(output)))
	}
	if err := ensureLoopDevices(); err != nil {
		return "", nil, err
	}

	mountPoint := filepath.Join(workdir, ".rootfs-mount")
	if err := os.MkdirAll(mountPoint, 0o755); err != nil {
		return "", nil, err
	}
	if output, err := exec.Command("mount", "-o", "loop", rootfs, mountPoint).CombinedOutput(); err != nil {
		return "", nil, fmt.Errorf("loop mount rootfs: %w: %s", err, output)
	}
	mitmCA, err := injectRuntime(spec, workdir, mountPoint)
	if err != nil {
		_ = exec.Command("umount", mountPoint).Run()
		_ = os.RemoveAll(mountPoint)
		return "", nil, err
	}
	// Unmount before verifying: e2fsck must never run on a mounted (rw)
	// filesystem.
	if output, err := exec.Command("umount", mountPoint).CombinedOutput(); err != nil {
		return "", nil, fmt.Errorf("umount rootfs: %w: %s", err, output)
	}
	_ = os.RemoveAll(mountPoint)
	if output, err := exec.Command("e2fsck", "-fn", rootfs).CombinedOutput(); err != nil {
		return "", nil, fmt.Errorf("e2fsck verify: %w: %s", err, output)
	}
	return rootfs, mitmCA, nil
}

// defaultGuestInit is injected when spec.init is empty: the readiness
// marker and heartbeat the snapshot stage depends on only exist inside the
// injected init, so every build gets one.
const defaultGuestInit = "/usr/local/sbin/sandbox-init"

func guestInitPath(spec apiv1alpha2.SandboxTemplateSpec) string {
	if spec.Init != "" {
		return spec.Init
	}
	return defaultGuestInit
}

// writeTrustedExecdFile replaces target with payload on a fresh inode: the
// source image may ship its own /opt/opensandbox entry owned by a workload
// UID, hard-linked, or a symlink, and an in-place overwrite would keep that
// inode — leaving a file execd executes writable (or redirectable) by
// unprivileged guests. Removing first makes the fresh file inherit the
// builder's ownership; O_EXCL refuses any surviving link; the explicit
// chmod removes umask dependence.
func writeTrustedExecdFile(root *os.Root, rel string, payload []byte, mode os.FileMode) error {
	info, err := root.Lstat(rel)
	if err == nil && info.IsDir() {
		return fmt.Errorf("guest path /%s is a directory", rel)
	} else if err == nil {
		err = root.Remove(rel)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(rel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode&os.ModePerm)
	if err != nil {
		return err
	}
	if _, err = f.Write(payload); err == nil && os.Geteuid() == 0 {
		err = f.Chown(0, 0)
	}
	if err == nil {
		err = f.Chmod(mode & os.ModePerm)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		_ = root.Remove(rel)
	}
	return err
}

func ensureTrustedDirs(root *os.Root, dir string, hardenExisting bool) error {
	cur, statFn := ".", root.Stat
	if hardenExisting {
		statFn = root.Lstat
	}
	for _, comp := range append([]string{""}, strings.Split(dir, "/")...) {
		if comp != "" {
			cur = strings.TrimPrefix(strings.TrimPrefix(cur, ".")+"/"+comp, "/")
		}
		info, err := statFn(cur)
		created := errors.Is(err, os.ErrNotExist)
		if created {
			err = root.Mkdir(cur, 0o755)
		} else if err == nil && !info.IsDir() {
			err = fmt.Errorf("guest /%s must be a directory, got %s", cur, info.Mode().Type())
		}
		if err == nil && (created || hardenExisting) {
			if os.Geteuid() == 0 {
				err = root.Lchown(cur, 0, 0)
			}
			if err == nil && (created || cur != ".") {
				err = root.Chmod(cur, 0o755)
			} else if err == nil && (info.Mode().Perm()&0o022 != 0 || info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0) {
				err = root.Chmod(cur, info.Mode().Perm()&^0o022)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// ensureTrustedAssetsDir rebuilds /opt/opensandbox so the execd assets land
// on a fresh builder-owned tree inside a non-writable parent: unlink and
// rename are governed by the parent directory's permissions, so a source
// image that bakes /opt/opensandbox (or /opt itself) with a workload UID as
// owner could discard or swap the trusted files no matter how the files
// themselves are protected. Rebuilding also drops any image-baked content
// under the path — everything execd resolves from /opt/opensandbox must
// come from the trusted execd image, never the workload-controlled source
// image. In the builder the fresh tree is root-owned (loop mounts require
// root); the explicit chown only has to repair a baked-in /opt and is
// skipped when unprivileged (unit tests own the fresh tree themselves).
func ensureTrustedAssetsDir(root *os.Root) error {
	if err := ensureTrustedDirs(root, "opt", true); err != nil {
		return err
	}
	if err := root.RemoveAll("opt/opensandbox"); err != nil {
		return err
	}
	return ensureTrustedDirs(root, "opt/opensandbox", true)
}

// injectExecdAssets stages the runtime files extracted from the execd image
// into /opt/opensandbox. A file missing from the image is a warning, not an
// error, so older execd images keep building.
func injectExecdAssets(spec apiv1alpha2.SandboxTemplateSpec, workdir string, root *os.Root) error {
	execdRoot, err := os.OpenRoot(filepath.Join(workdir, "execd-root"))
	if errors.Is(err, os.ErrNotExist) && spec.Execd == "" {
		return nil
	} else if err != nil {
		return err
	}
	defer execdRoot.Close()
	for _, name := range []string{execdAssetName, bootstrapScriptName, prepareScriptName, launcherAssetName, "bwrap"} {
		info, err := execdRoot.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			if spec.Execd != "" && name == execdAssetName {
				return fmt.Errorf("staged execd directory is missing required %q binary", execdAssetName)
			} else if spec.Execd != "" {
				klog.V(2).InfoS("execd file missing from execd image", "file", name, execdAssetName, spec.Execd)
			}
			continue
		} else if err != nil {
			return err
		} else if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxExecdAssetBytes {
			return fmt.Errorf("staged execd asset %q must be a non-empty regular file within %d bytes", name, maxExecdAssetBytes)
		}
		payload, err := execdRoot.ReadFile(name)
		if err != nil {
			return err
		}
		if err := writeTrustedExecdFile(root, "opt/opensandbox/"+name, payload, 0o755); err != nil {
			return err
		}
	}
	return nil
}

// injectRuntime writes the execd files, the rendered guest init, the sandbox
// env, and /etc/hosts into the mounted rootfs, returning the baked MITM CA
// lineage (nil when none).
func injectRuntime(spec apiv1alpha2.SandboxTemplateSpec, workdir, mountPoint string) ([]mitmCALineage, error) {
	workingDir, err := readImageWorkingDir(workdir)
	if err != nil {
		return nil, err
	}
	control, err := injectGuestControl(spec, mountPoint)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(mountPoint)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if err := ensureTrustedAssetsDir(root); err != nil {
		return nil, err
	}
	if err := injectExecdAssets(spec, workdir, root); err != nil {
		return nil, err
	}
	injectStaticBusybox(mountPoint)

	// The guest init is always injected (default path when spec.init is
	// empty) at the exact path the spec declares; the boot args pass the
	// same path to the kernel. The path is validated to stay inside the
	// mount: a crafted "../.." would otherwise escape the rootfs and
	// overwrite build artifacts or container files.
	initPath := guestInitPath(spec)
	relative := filepath.Clean(strings.TrimPrefix(initPath, "/"))
	if !strings.HasPrefix(initPath, "/") || relative == ".." || strings.HasPrefix(relative, "../") {
		return nil, fmt.Errorf("init path %q must be an absolute path inside the rootfs", initPath)
	}
	guestInit := filepath.Join(mountPoint, relative)
	if err := os.MkdirAll(filepath.Dir(guestInit), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(guestInit, []byte(renderGuestInitWithControl(spec, control, workingDir)), 0o755); err != nil { //nolint:gosec // executable guest init inside the built rootfs image
		return nil, err
	}

	envLines := []string{"export ENTRYPOINT=" + shellQuote(entrypointCommand(spec))}
	merged, err := mergeGuestEnvs(spec, workdir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(merged))
	for name := range merged {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		// shellQuote, not %q: the guest init sources this file, and a
		// bare value containing $ or backticks would be expanded by sh.
		envLines = append(envLines, fmt.Sprintf("export %s=%s", name, shellQuote(merged[name])))
	}
	// Bake the egress MITM CA at the bootstrap contract path; the gate and
	// stabilization override follow the merged envs so they win over spec.envs.
	var mitmCA []mitmCALineage
	if spec.EgressMITMCertificate != nil {
		lineage, err := injectEgressMITMCertificate(spec, mountPoint)
		if err != nil {
			return nil, err
		}
		mitmCA = lineage
		envLines = append(envLines,
			"export "+guestMITMTrustGate+"=true",
			"export "+guestMITMStabilizeWindow+"=0",
			"export "+guestMITMWatchInterval+"=0",
		)
	}
	if err := os.WriteFile(filepath.Join(mountPoint, "etc", "sandbox-init.env"),
		[]byte(strings.Join(envLines, "\n")+"\n"), 0o600); err != nil {
		return nil, err
	}

	hosts := filepath.Join(mountPoint, "etc", "hosts")
	if _, err := os.Stat(hosts); err != nil {
		if err := os.WriteFile(hosts, []byte("127.0.0.1 localhost\n127.0.0.1 sandbox\n::1 localhost ip6-localhost ip6-loopback\n"), 0o644); err != nil { //nolint:gosec // guest /etc/hosts, world-readable by design
			return nil, err
		}
	}
	// Guest DNS resolver: the guest network (address/gateway) is baked by
	// this template, and egress-managed pools redirect gateway:53 to the
	// egress DNS proxy — so the resolver is baked alongside the gateway it
	// points at (deterministic; no per-instance rootfs mutation at Create
	// time, which previously corrupted the image on the loop-mount write).
	netCfg, err := resolveBakedGuestNetwork()
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(mountPoint, "etc", "resolv.conf"), //nolint:gosec // guest resolv.conf, world-readable by design
		[]byte("nameserver "+netCfg.Gateway+"\n"), 0o644); err != nil {
		return nil, err
	}
	return mitmCA, nil
}

// injectStaticBusybox copies the builder image's static busybox into the
// rootfs; absence only logs, and the init surfaces the gap at the gate.
func injectStaticBusybox(mountPoint string) {
	_ = injectBusyboxFrom(hostBusyboxCandidates, mountPoint)
}

// injectBusyboxFrom copies the first readable candidate into the rootfs and
// reports whether one was injected.
func injectBusyboxFrom(candidates []string, mountPoint string) bool {
	injected, err := installBusyboxFrom(candidates, mountPoint)
	if err != nil {
		klog.Warningf("failed to inject static busybox into guest rootfs: %v", err)
	} else if !injected {
		klog.V(2).InfoS("no static busybox in the builder image; guest init falls back to image-local ip/ifconfig",
			"candidates", candidates)
	}
	return err == nil && injected
}

func installBusyboxFrom(candidates []string, mountPoint string) (bool, error) {
	for _, candidate := range candidates {
		payload, err := os.ReadFile(candidate)
		if err != nil {
			continue
		}
		root, err := os.OpenRoot(mountPoint)
		if err != nil {
			return false, err
		}
		defer root.Close()
		rel := strings.TrimPrefix(guestBusyboxPath, "/")
		if err = ensureTrustedDirs(root, rel[:strings.LastIndexByte(rel, '/')], false); err == nil {
			err = writeTrustedExecdFile(root, rel, payload, 0o755)
		}
		return err == nil, err
	}
	return false, nil
}

// entrypointCommand renders the spec entrypoint (default tail -f /dev/null)
// as a single quoted shell command.
func entrypointCommand(spec apiv1alpha2.SandboxTemplateSpec) string {
	entrypoint := spec.Entrypoint
	if len(entrypoint) == 0 {
		entrypoint = []string{"tail", "-f", "/dev/null"}
	}
	quoted := make([]string, 0, len(entrypoint))
	for _, argument := range entrypoint {
		quoted = append(quoted, shellQuote(argument))
	}
	return strings.Join(quoted, " ")
}

// validEnvName matches POSIX shell variable names; sandbox envs are
// exported by the guest init, so a crafted name must not break it.
var validEnvName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func readImageWorkingDir(workdir string) (string, error) {
	payload, err := os.ReadFile(filepath.Join(workdir, imageWorkingDirFileName))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read %s: %w", imageWorkingDirFileName, err)
	}
	workingDir := string(payload)
	if workingDir != "" && (!strings.HasPrefix(workingDir, "/") || strings.ContainsRune(workingDir, '\x00')) {
		return "", fmt.Errorf("image WorkingDir %q must be an absolute guest directory without NUL bytes", workingDir)
	}
	return workingDir, nil
}

// readImageEnvs parses the source image's OCI Config.Env persisted by the
// pull stage; a missing file means no inherited env. Entries that are not
// KEY=VALUE with a valid shell variable name are skipped.
func readImageEnvs(workdir string) (map[string]string, error) {
	envs := map[string]string{}
	payload, err := os.ReadFile(filepath.Join(workdir, imageEnvFileName))
	if errors.Is(err, os.ErrNotExist) {
		return envs, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", imageEnvFileName, err)
	}
	for _, line := range strings.Split(string(payload), "\n") {
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if !ok || !validEnvName.MatchString(name) {
			klog.V(2).InfoS("skipping unusable source-image env entry", "entry", line)
			continue
		}
		envs[name] = value
	}
	return envs, nil
}

// mergeGuestEnvs layers the spec envs over the inherited image env; a spec
// env with the same name wins, and duplicate spec names resolve to the last
// entry. Spec envs stay strict: no valueFrom, valid shell names only.
func mergeGuestEnvs(spec apiv1alpha2.SandboxTemplateSpec, workdir string) (map[string]string, error) {
	merged, err := readImageEnvs(workdir)
	if err != nil {
		return nil, err
	}
	for _, entry := range spec.Envs {
		if entry.ValueFrom != nil {
			return nil, fmt.Errorf("env %q: valueFrom is not supported in sandbox envs (only literal values)", entry.Name)
		}
		if !validEnvName.MatchString(entry.Name) {
			return nil, fmt.Errorf("env name %q is not a valid shell variable name", entry.Name)
		}
		merged[entry.Name] = entry.Value
	}
	return merged, nil
}

// startupFailedMarker is the console line the guest init prints before
// exiting on an unusable environment (no loopback tool, nc missing, invalid
// probe); the snapshot stage fails fast on it.
const startupFailedMarker = "SANDBOX_STARTUP_FAILED"

// guestBusyboxPath is where the builder's static busybox lands in the guest
// rootfs, backing loopback setup and TCP readiness checks.
// The filename must stay "busybox": applets dispatch on argv[0].
const guestBusyboxPath = "/usr/local/lib/sandbox-busybox/busybox"

// hostBusyboxCandidates lists where the builder image's busybox-static
// package installs the static binary.
var hostBusyboxCandidates = []string{"/bin/busybox", "/usr/bin/busybox"}

// renderGuestInit renders the in-guest init script: mounts, loopback setup,
// runtime bootstrap (the entrypoint runs as the bootstrap's user command when
// execd is injected), readiness wait (probe > execd ping > warmup +
// healthcheck), the one-shot SANDBOX_READY marker, and a heartbeat loop so
// the host can verify the guest is alive after a snapshot restore (the init
// does not re-run after resume).

func renderGuestInitWithControl(spec apiv1alpha2.SandboxTemplateSpec, control bool, workingDir string) string {
	controlStart := ""
	if control {
		controlStart = "setsid /usr/local/sbin/fsb-guest-control --mount / --port 1234 </dev/null >/dev/console 2>&1 &\n"
	}
	workdirStart := ""
	workdirCommand := ""
	if workingDir != "" {
		// Check in the guest, never create or resolve an image path on the host.
		// Only the user command changes cwd; bootstrap/execd and readiness keep
		// the init's cwd. Check synchronously before any readiness can succeed.
		cd := "cd " + shellQuote(workingDir)
		workdirStart = "(" + cd + `) || {
  echo "SANDBOX_STARTUP_FAILED invalid_workdir"
  exit 1
}
`
		workdirCommand = shellQuote(cd + " || exit 1; ")
	}
	var readiness []string
	if spec.Readiness.Probe != "" {
		readiness = append(readiness, "READINESS_PROBE="+shellQuote(spec.Readiness.Probe))
	}
	// Always render WARMUP_SECONDS (0 included): ${VAR:-60} would otherwise
	// turn an explicit 0 into a 60s sleep, contradicting the CRD's Minimum=0
	// ("no warmup" is expressible). The CRD default of 60 only applies at
	// admission time.
	readiness = append(readiness, fmt.Sprintf("WARMUP_SECONDS=%d", spec.Readiness.WarmupSeconds))
	if spec.Readiness.HealthCheck != "" {
		readiness = append(readiness, "HEALTHCHECK="+shellQuote(spec.Readiness.HealthCheck))
	}
	readinessBlock := ""
	if len(readiness) > 0 {
		readinessBlock = "\n" + strings.Join(readiness, "\n")
	}
	// Gates that dial 127.0.0.1 (execd ping, tcp://127.* probes) need lo UP,
	// which images without ip/ifconfig cannot do alone: fail those builds
	// fast instead of timing out. The injected busybox is the last resort.
	loChain := `ip link set lo up 2>/dev/null || ifconfig lo up 2>/dev/null || ` +
		guestBusyboxPath + ` ip link set lo up 2>/dev/null`
	loGate := loChain + ` || echo "loopback setup skipped: no ip/ifconfig in the guest image"`
	if spec.Execd != "" && spec.Readiness.Probe == "" || strings.HasPrefix(spec.Readiness.Probe, "tcp://127.") {
		loGate = loChain + ` || {
  echo "SANDBOX_STARTUP_FAILED no_loopback_tool"
  exit 1
}`
	}
	// Flush any INCOMPLETE/STALE neighbour entries (e.g. for the baked gateway
	// 172.30.0.1, which has no ARP responder on fc-build-tap during template
	// build) right before SANDBOX_READY so restored snapshots do not inherit a
	// frozen ARP retransmit timer that stalls the first outbound packets.
	neighFlush := `ip neigh flush all >/dev/null 2>&1 || ` + guestBusyboxPath + ` ip neigh flush all >/dev/null 2>&1 || true`
	return `#!/bin/sh
set -eu
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
mountpoint -q /proc || mount -t proc proc /proc
mountpoint -q /sys || mount -t sysfs sysfs /sys
mountpoint -q /dev || mount -t devtmpfs devtmpfs /dev
mkdir -p /dev/pts /dev/shm /run /tmp
mountpoint -q /dev/pts || mount -t devpts devpts /dev/pts
mountpoint -q /run || mount -t tmpfs tmpfs /run
mountpoint -q /tmp || mount -t tmpfs tmpfs /tmp
` + loGate + `
exec </dev/console >/dev/console 2>&1
hostname sandbox
grep -Eq '^[[:space:]]*[^#].*[[:space:]]sandbox([[:space:]]|$)' /etc/hosts 2>/dev/null || echo "127.0.0.1 sandbox" >> /etc/hosts
` + firecrackerconfig.RenderFreePageReportingCheck() + controlStart + `
[ -f /etc/sandbox-init.env ] && . /etc/sandbox-init.env
` + workdirStart + `if [ -x /opt/opensandbox/bootstrap.sh ]; then
  # The entrypoint becomes the bootstrap's user command: bootstrap.sh TERMs
  # execd once its command exits, and its no-command fallback (an
  # interactive shell) exits instantly on the EOF serial console stdin.
  BOOTSTRAP_CMD=` + workdirCommand + `"${ENTRYPOINT:-tail -f /dev/null}" setsid /bin/sh /opt/opensandbox/bootstrap.sh &
elif [ -n "${ENTRYPOINT:-}" ]; then
  setsid /bin/sh -c ` + workdirCommand + `"$ENTRYPOINT" &
fi
` + readinessBlock + `
select_nc() {
  if ` + guestBusyboxPath + ` nc --help >/dev/null 2>&1; then
    guest_nc() { ` + guestBusyboxPath + ` nc "$@"; }
  elif command -v nc >/dev/null 2>&1; then
    guest_nc() { nc "$@"; }
  else
    echo "SANDBOX_STARTUP_FAILED nc_missing"
    exit 1
  fi
}
ready_tcp() { host=${1#tcp://}; host=${host%%:*}; port=${1##*:}; guest_nc -w 1 "$host" "$port" </dev/null >/dev/null 2>&1; }
ready_cmd() { /bin/sh -c "${1#cmd://}" >/dev/null 2>&1; }
ready_execd_ping() { guest_nc -w 1 127.0.0.1 44772 </dev/null >/dev/null 2>&1; }
if [ -n "${READINESS_PROBE:-}" ]; then
  case "$READINESS_PROBE" in
    tcp://*) select_nc; until ready_tcp "$READINESS_PROBE"; do sleep 1; done ;;
    cmd://*) until ready_cmd "$READINESS_PROBE"; do sleep 1; done ;;
    *) echo "SANDBOX_STARTUP_FAILED invalid_probe"; exit 1 ;;
  esac
elif [ -x /opt/opensandbox/execd ]; then
  select_nc
  until ready_execd_ping; do sleep 1; done
else
  sleep "${WARMUP_SECONDS:-60}"
  if [ -n "${HEALTHCHECK:-}" ]; then
    until /bin/sh -c "$HEALTHCHECK" >/dev/null 2>&1; do sleep 1; done
  fi
fi
` + renderMITMCAReadinessGate(spec) + neighFlush + `
echo SANDBOX_READY
while true; do echo SANDBOX_HEARTBEAT; sleep 5; done
`
}

// sizeGiB converts the rootfsSize quantity (e.g. "30Gi") into the GiB value
// passed to oci2rootfs --size. oci2rootfs takes SI units (10^9), so the
// result is rounded UP: the produced rootfs always has at least the declared
// capacity (30Gi declared → 33G passed → ~30.7 GiB actual). Unparsable input
// fails the build instead of silently producing a wrong-size rootfs.
func sizeGiB(quantity string) (int, error) {
	if quantity == "" {
		return 30, nil
	}
	parsed, err := resource.ParseQuantity(quantity)
	if err != nil {
		return 0, fmt.Errorf("invalid rootfsSize %q: %w", quantity, err)
	}
	bytes := parsed.Value()
	if bytes < 1024*1024*1024 {
		return 1, nil
	}
	siGiB := (bytes + 1e9 - 1) / 1e9
	if siGiB > int64(^uint(0)>>1) {
		return 0, fmt.Errorf("rootfsSize %q out of range", quantity)
	}
	return int(siGiB), nil
}
