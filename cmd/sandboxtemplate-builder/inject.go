package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/firecrackerconfig"
)

const (
	defaultGuestInit    = "/usr/local/sbin/sandbox-init"
	readyMarker         = "SANDBOX_READY"
	heartbeatMarker     = "SANDBOX_HEARTBEAT"
	startupFailedMarker = "SANDBOX_STARTUP_FAILED"
	// Must remain named "busybox" because applets dispatch on argv[0].
	guestBusyboxPath = "/usr/local/lib/sandbox-busybox/busybox"
)

var (
	hostBusyboxCandidates = []string{"/bin/busybox", "/usr/bin/busybox"}
	validEnvName          = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func guestInitPath(spec apiv1alpha2.SandboxTemplateSpec) string {
	if spec.Init != "" {
		return spec.Init
	}
	return defaultGuestInit
}

func shellQuote(argument string) string {
	return "'" + strings.ReplaceAll(argument, "'", "'\"'\"'") + "'"
}

type injectSummary struct {
	guestControl    bool
	execdInjected   int
	execdMissing    []string
	busyboxInjected bool
	envCount        int
	envSkipped      int
	hasWorkingDir   bool
	mitmCerts       int
	guestIP         string
	gateway         string
}

func (s injectSummary) log() {
	fields := []any{
		"guestControl", s.guestControl,
		"execdInjected", s.execdInjected,
		"busyboxInjected", s.busyboxInjected,
		"envCount", s.envCount,
		"hasWorkingDir", s.hasWorkingDir,
		"mitmCerts", s.mitmCerts,
		"guestIP", s.guestIP,
		"gateway", s.gateway,
	}
	if len(s.execdMissing) > 0 {
		fields = append(fields, "execdMissing", s.execdMissing)
	}
	if s.envSkipped > 0 {
		fields = append(fields, "envSkipped", s.envSkipped)
	}
	klog.InfoS("runtime injection completed", fields...)
}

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
	busyboxInjected := injectBusyboxFrom(hostBusyboxCandidates, mountPoint)

	if err := writeGuestInit(spec, root, control, workingDir); err != nil {
		return nil, err
	}
	mitmCA, envCount, envSkipped, err := writeGuestEnv(spec, workdir, root)
	if err != nil {
		return nil, err
	}
	netCfg, err := writeGuestNetworkFiles(root)
	if err != nil {
		return nil, err
	}
	execdInjected, execdMissing := countInjectedExecdAssets(spec, root)
	injectSummary{
		guestControl:    control,
		execdInjected:   execdInjected,
		execdMissing:    execdMissing,
		busyboxInjected: busyboxInjected,
		envCount:        envCount,
		envSkipped:      envSkipped,
		hasWorkingDir:   workingDir != "",
		mitmCerts:       len(mitmCA),
		guestIP:         netCfg.IP,
		gateway:         netCfg.Gateway,
	}.log()
	return mitmCA, nil
}

func countInjectedExecdAssets(spec apiv1alpha2.SandboxTemplateSpec, root *os.Root) (int, []string) {
	injected := 0
	var missing []string
	for _, asset := range execdAssets {
		if _, err := root.Lstat("opt/opensandbox/" + asset.destName); err == nil {
			injected++
		} else if spec.Execd != "" {
			missing = append(missing, asset.destName)
		}
	}
	return injected, missing
}

// writeTrustedExecdFile replaces rel inside root on a fresh root-owned inode so
// image-baked symlinks, hard links, or workload-owned files cannot hijack writes.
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

// ensureTrustedDirs creates missing directories under root; when hardenExisting
// is true, every component is checked with Lstat (rejecting symlinks) and hardened.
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

func ensureTrustedAssetsDir(root *os.Root) error {
	if err := ensureTrustedDirs(root, "opt", true); err != nil {
		return err
	}
	if err := root.RemoveAll("opt/opensandbox"); err != nil {
		return err
	}
	return ensureTrustedDirs(root, "opt/opensandbox", true)
}

func injectExecdAssets(spec apiv1alpha2.SandboxTemplateSpec, workdir string, root *os.Root) error {
	execdRoot, err := os.OpenRoot(filepath.Join(workdir, "execd-root"))
	if errors.Is(err, os.ErrNotExist) && spec.Execd == "" {
		return nil
	} else if err != nil {
		return err
	}
	defer execdRoot.Close()
	for _, asset := range execdAssets {
		name := asset.destName
		info, err := execdRoot.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			if spec.Execd != "" && name == execdAssetName {
				return fmt.Errorf("staged execd directory is missing required %q binary", execdAssetName)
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

func writeGuestInit(spec apiv1alpha2.SandboxTemplateSpec, root *os.Root, control bool, workingDir string) error {
	initPath := guestInitPath(spec)
	relative := filepath.Clean(strings.TrimPrefix(initPath, "/"))
	if !strings.HasPrefix(initPath, "/") || strings.HasSuffix(initPath, "/") || relative == "." || !filepath.IsLocal(relative) {
		return fmt.Errorf("init path %q must be an absolute path inside the rootfs", initPath)
	}
	if dir := filepath.Dir(relative); dir != "." {
		if err := ensureTrustedDirs(root, dir, false); err != nil {
			return err
		}
	}
	return writeTrustedExecdFile(root, relative, []byte(renderGuestInitWithControl(spec, control, workingDir)), 0o755)
}

func writeGuestEnv(spec apiv1alpha2.SandboxTemplateSpec, workdir string, root *os.Root) ([]mitmCALineage, int, int, error) {
	envLines := []string{"export ENTRYPOINT=" + shellQuote(entrypointCommand(spec))}
	merged, skipped, err := mergeGuestEnvs(spec, workdir)
	if err != nil {
		return nil, 0, 0, err
	}
	names := make([]string, 0, len(merged))
	for name := range merged {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		// Single-quote so sh sourcing /etc/sandbox-init.env does not expand $ or backticks.
		envLines = append(envLines, fmt.Sprintf("export %s=%s", name, shellQuote(merged[name])))
	}
	var mitmCA []mitmCALineage
	if spec.EgressMITMCertificate != nil {
		lineage, err := injectEgressMITMCertificate(spec, root.Name())
		if err != nil {
			return nil, 0, 0, err
		}
		mitmCA = lineage
		// Appended after spec.envs so baked MITM gates always win.
		envLines = append(envLines,
			"export "+guestMITMTrustGate+"=true",
			"export "+guestMITMStabilizeWindow+"=0",
			"export "+guestMITMWatchInterval+"=0",
		)
	}
	if err := ensureTrustedDirs(root, "etc", false); err != nil {
		return nil, 0, 0, err
	}
	if err := writeTrustedExecdFile(root, "etc/sandbox-init.env",
		[]byte(strings.Join(envLines, "\n")+"\n"), 0o600); err != nil {
		return nil, 0, 0, err
	}
	return mitmCA, len(merged), skipped, nil
}

func writeGuestNetworkFiles(root *os.Root) (bakedGuestNetwork, error) {
	if err := ensureTrustedDirs(root, "etc", false); err != nil {
		return bakedGuestNetwork{}, err
	}
	// Lstat avoids following an image-baked dangling or escaping /etc/hosts symlink.
	if _, err := root.Lstat("etc/hosts"); errors.Is(err, os.ErrNotExist) {
		if err := writeTrustedExecdFile(root, "etc/hosts",
			[]byte("127.0.0.1 localhost\n127.0.0.1 sandbox\n::1 localhost ip6-localhost ip6-loopback\n"), 0o644); err != nil {
			return bakedGuestNetwork{}, err
		}
	} else if err != nil {
		return bakedGuestNetwork{}, err
	}
	netCfg, err := resolveBakedGuestNetwork()
	if err != nil {
		return bakedGuestNetwork{}, err
	}
	// Bake DNS alongside the static gateway so Create never mutates the rootfs.
	if err := writeTrustedExecdFile(root, "etc/resolv.conf",
		[]byte("nameserver "+netCfg.Gateway+"\n"), 0o644); err != nil {
		return bakedGuestNetwork{}, err
	}
	return netCfg, nil
}

func injectBusyboxFrom(candidates []string, mountPoint string) bool {
	injected, err := installBusyboxFrom(candidates, mountPoint)
	if err != nil {
		klog.Warningf("failed to inject static busybox into guest rootfs: %v", err)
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

func readImageEnvs(workdir string) (map[string]string, int, error) {
	envs := map[string]string{}
	payload, err := os.ReadFile(filepath.Join(workdir, imageEnvFileName))
	if errors.Is(err, os.ErrNotExist) {
		return envs, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("read %s: %w", imageEnvFileName, err)
	}
	skipped := 0
	for _, line := range strings.Split(string(payload), "\n") {
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if !ok || !validEnvName.MatchString(name) {
			skipped++
			continue
		}
		envs[name] = value
	}
	return envs, skipped, nil
}

func mergeGuestEnvs(spec apiv1alpha2.SandboxTemplateSpec, workdir string) (map[string]string, int, error) {
	merged, skipped, err := readImageEnvs(workdir)
	if err != nil {
		return nil, 0, err
	}
	for _, entry := range spec.Envs {
		if entry.ValueFrom != nil {
			return nil, 0, fmt.Errorf("env %q: valueFrom is not supported in sandbox envs (only literal values)", entry.Name)
		}
		if !validEnvName.MatchString(entry.Name) {
			return nil, 0, fmt.Errorf("env name %q is not a valid shell variable name", entry.Name)
		}
		merged[entry.Name] = entry.Value
	}
	return merged, skipped, nil
}

func renderGuestInitWithControl(spec apiv1alpha2.SandboxTemplateSpec, control bool, workingDir string) string {
	controlStart := ""
	if control {
		controlStart = fmt.Sprintf("setsid /%s --mount / --port %d </dev/null >/dev/console 2>&1 &\n", guestControlGuestPath, guestControlPort) +
			`case " $(cat /proc/cmdline 2>/dev/null || true) " in
  *" fsb.vol_init=1 "*)
    ms=0; until [ -f /run/fsb-boot-mounts.ready ]; do
      [ "$ms" -lt 30000 ] || { echo "` + startupFailedMarker + ` volume_mount_timeout"; exit 1; }
      if ` + guestBusyboxPath + ` usleep 20000 2>/dev/null || sleep 0.02 2>/dev/null; then ms=$((ms+20)); else sleep 1; ms=$((ms+1000)); fi
    done ;;
esac
`
	}
	workdirStart := ""
	workdirCommand := ""
	if workingDir != "" {
		// Validate cwd inside the guest before readiness; scope cd to the user workload only.
		cd := "cd " + shellQuote(workingDir)
		workdirStart = "(" + cd + `) || {
  echo "` + startupFailedMarker + ` invalid_workdir"
  exit 1
}
`
		workdirCommand = shellQuote(cd + " || exit 1; ")
	}
	var pciCheck string
	if buildPCIEnabled(spec) {
		pciCheck = `
disk=/sys/class/block/vda/device
if ! [ -w /sys/bus/pci/rescan ] ||
   ! [ "$disk/driver" -ef /sys/bus/virtio/drivers/virtio_blk ] ||
   ! [ "$disk/../driver" -ef /sys/bus/pci/drivers/virtio-pci ]; then
  echo "` + startupFailedMarker + ` expected virtio-blk root disk on PCI"
  exit 1
fi
`
	}
	var readiness []string
	if spec.Readiness.Probe != "" {
		readiness = append(readiness, "READINESS_PROBE="+shellQuote(spec.Readiness.Probe))
	}
	// Always emit WARMUP_SECONDS (including 0) so ${WARMUP_SECONDS:-60} does not override 0.
	readiness = append(readiness, fmt.Sprintf("WARMUP_SECONDS=%d", spec.Readiness.WarmupSeconds))
	if spec.Readiness.HealthCheck != "" {
		readiness = append(readiness, "HEALTHCHECK="+shellQuote(spec.Readiness.HealthCheck))
	}
	readinessBlock := "\n" + strings.Join(readiness, "\n")

	loChain := `ip link set lo up 2>/dev/null || ifconfig lo up 2>/dev/null || ` +
		guestBusyboxPath + ` ip link set lo up 2>/dev/null`
	loGate := loChain + ` || echo "loopback setup skipped: no ip/ifconfig in the guest image"`
	if spec.Execd != "" && spec.Readiness.Probe == "" || strings.HasPrefix(spec.Readiness.Probe, "tcp://127.") {
		loGate = loChain + ` || {
  echo "` + startupFailedMarker + ` no_loopback_tool"
  exit 1
}`
	}
	// Flush INCOMPLETE/STALE ARP entries from the build TAP so restored VMs do
	// not inherit a frozen retransmit timer on first outbound traffic.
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
mkdir -p /sys/fs/cgroup 2>/dev/null || true
mountpoint -q /sys/fs/cgroup 2>/dev/null || mount -t cgroup2 -o nosuid,nodev,noexec none /sys/fs/cgroup 2>/dev/null || true
if [ -f /sys/fs/cgroup/cgroup.controllers ]; then
  mkdir -p /sys/fs/cgroup/fsb-system /sys/fs/cgroup/fsb-workload 2>/dev/null || true
  [ -w /sys/fs/cgroup/fsb-system/cgroup.procs ] && { echo "$$" > /sys/fs/cgroup/fsb-system/cgroup.procs; } 2>/dev/null || true
  for ctrl in cpu memory pids; do
    [ -w /sys/fs/cgroup/cgroup.subtree_control ] && { echo "+$ctrl" > /sys/fs/cgroup/cgroup.subtree_control; } 2>/dev/null || true
  done
fi
` + loGate + `
exec </dev/console >/dev/console 2>&1
hostname sandbox
grep -Eq '^[[:space:]]*[^#].*[[:space:]]sandbox([[:space:]]|$)' /etc/hosts 2>/dev/null || echo "127.0.0.1 sandbox" >> /etc/hosts
` + pciCheck + firecrackerconfig.RenderFreePageReportingCheck() + controlStart + `
[ -f /etc/sandbox-init.env ] && . /etc/sandbox-init.env
` + workdirStart + `if [ -x /opt/opensandbox/bootstrap.sh ]; then
  # Pass entrypoint as BOOTSTRAP_CMD: bootstrap.sh stops execd on exit, and its
  # no-command shell exits immediately on the EOF serial console stdin.
  BOOTSTRAP_CMD=` + workdirCommand + `"${ENTRYPOINT:-tail -f /dev/null}" setsid /bin/sh -c '[ -w /sys/fs/cgroup/fsb-workload/cgroup.procs ] && { echo "$$" > /sys/fs/cgroup/fsb-workload/cgroup.procs; } 2>/dev/null || true; exec /bin/sh "$1"' _ /opt/opensandbox/bootstrap.sh &
elif [ -n "${ENTRYPOINT:-}" ]; then
  setsid /bin/sh -c '[ -w /sys/fs/cgroup/fsb-workload/cgroup.procs ] && { echo "$$" > /sys/fs/cgroup/fsb-workload/cgroup.procs; } 2>/dev/null || true; exec /bin/sh -c "$1"' _ ` + workdirCommand + `"$ENTRYPOINT" &
fi
` + readinessBlock + `
select_nc() {
  if ` + guestBusyboxPath + ` nc --help >/dev/null 2>&1; then
    guest_nc() { ` + guestBusyboxPath + ` nc "$@"; }
  elif command -v nc >/dev/null 2>&1; then
    guest_nc() { nc "$@"; }
  else
    echo "` + startupFailedMarker + ` nc_missing"
    exit 1
  fi
}
ready_sleep() { ` + guestBusyboxPath + ` usleep 20000 2>/dev/null || sleep 0.02 2>/dev/null || sleep 1; }
ready_tcp() { host=${1#tcp://}; host=${host%%:*}; port=${1##*:}; guest_nc -w 1 "$host" "$port" </dev/null >/dev/null 2>&1; }
ready_cmd() { /bin/sh -c "${1#cmd://}" >/dev/null 2>&1; }
ready_execd_ping() { guest_nc -w 1 127.0.0.1 44772 </dev/null >/dev/null 2>&1; }
if [ -n "${READINESS_PROBE:-}" ]; then
  case "$READINESS_PROBE" in
    tcp://*) select_nc; until ready_tcp "$READINESS_PROBE"; do ready_sleep; done ;;
    cmd://*) until ready_cmd "$READINESS_PROBE"; do ready_sleep; done ;;
    *) echo "` + startupFailedMarker + ` invalid_probe"; exit 1 ;;
  esac
elif [ -x /opt/opensandbox/execd ]; then
  select_nc
  until ready_execd_ping; do ready_sleep; done
else
  sleep "${WARMUP_SECONDS:-60}"
  if [ -n "${HEALTHCHECK:-}" ]; then
    until /bin/sh -c "$HEALTHCHECK" >/dev/null 2>&1; do sleep 1; done
  fi
fi
` + renderMITMCAReadinessGate(spec) + neighFlush + `
echo ` + readyMarker + `
while true; do echo ` + heartbeatMarker + `; sleep 5; done
`
}
