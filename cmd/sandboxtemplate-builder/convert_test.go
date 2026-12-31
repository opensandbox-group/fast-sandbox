package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	corev1 "k8s.io/api/core/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/firecrackerconfig"
)

func TestWriteImageConfig(t *testing.T) {
	image, err := mutate.Config(empty.Image, v1.Config{Env: []string{"PATH=/usr/bin", "JAVA_HOME=/opt/java"}})
	if err != nil {
		t.Fatalf("mutate config: %v", err)
	}
	workdir := t.TempDir()
	if err := writeImageConfig(image, workdir); err != nil {
		t.Fatalf("writeImageConfig: %v", err)
	}
	payload, err := os.ReadFile(filepath.Join(workdir, imageEnvFileName))
	if err != nil {
		t.Fatalf("read staged env file: %v", err)
	}
	if got, want := string(payload), "PATH=/usr/bin\nJAVA_HOME=/opt/java\n"; got != want {
		t.Fatalf("staged env file = %q, want %q", got, want)
	}
}

func TestMergeGuestEnvs(t *testing.T) {
	tests := []struct {
		name      string
		imageEnvs string
		specEnvs  []corev1.EnvVar
		want      map[string]string
		wantError string
	}{
		{
			name:      "inherits image envs and lets spec envs override",
			imageEnvs: "PATH=/usr/bin\nLANG=C.UTF-8\n",
			specEnvs:  []corev1.EnvVar{{Name: "LANG", Value: "en_US.UTF-8"}, {Name: "EXTRA", Value: "1"}},
			want:      map[string]string{"PATH": "/usr/bin", "LANG": "en_US.UTF-8", "EXTRA": "1"},
		},
		{
			name:      "skips unusable image entries",
			imageEnvs: "GOOD=1\nnoequals\nBAD NAME=x\n",
			specEnvs:  nil,
			want:      map[string]string{"GOOD": "1"},
		},
		{
			name:      "missing image env file inherits nothing",
			imageEnvs: "",
			specEnvs:  []corev1.EnvVar{{Name: "ONLY", Value: "spec"}},
			want:      map[string]string{"ONLY": "spec"},
		},
		{
			name:      "empty image env value is kept",
			imageEnvs: "EMPTY=\n",
			specEnvs:  nil,
			want:      map[string]string{"EMPTY": ""},
		},
		{
			name:      "duplicate spec names resolve to the last entry",
			imageEnvs: "DUP=first\n",
			specEnvs:  []corev1.EnvVar{{Name: "DUP", Value: "a"}, {Name: "DUP", Value: "b"}},
			want:      map[string]string{"DUP": "b"},
		},
		{
			name:      "spec valueFrom fails the build",
			imageEnvs: "A=1\n",
			specEnvs:  []corev1.EnvVar{{Name: "B", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}},
			wantError: "valueFrom is not supported",
		},
		{
			name:      "invalid spec env name fails the build",
			imageEnvs: "A=1\n",
			specEnvs:  []corev1.EnvVar{{Name: "BAD NAME", Value: "x"}},
			wantError: "not a valid shell variable name",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			workdir := t.TempDir()
			if test.imageEnvs != "" {
				if err := os.WriteFile(filepath.Join(workdir, imageEnvFileName), []byte(test.imageEnvs), 0o644); err != nil {
					t.Fatalf("stage image env file: %v", err)
				}
			}
			merged, _, err := mergeGuestEnvs(apiv1alpha2.SandboxTemplateSpec{Envs: test.specEnvs}, workdir)
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("mergeGuestEnvs error = %v, want containing %q", err, test.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("mergeGuestEnvs: %v", err)
			}
			if !reflect.DeepEqual(merged, test.want) {
				t.Fatalf("merged = %v, want %v", merged, test.want)
			}
		})
	}
}

func TestReadImageEnvsMissingFileIsNoInheritance(t *testing.T) {
	envs, _, err := readImageEnvs(t.TempDir())
	if err != nil {
		t.Fatalf("readImageEnvs: %v", err)
	}
	if len(envs) != 0 {
		t.Fatalf("envs = %v, want empty", envs)
	}
}

func TestMergeGuestEnvsNamesAreSorted(t *testing.T) {
	workdir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workdir, imageEnvFileName),
		[]byte("ZEBRA=1\nALPHA=2\n"), 0o644); err != nil {
		t.Fatalf("stage image env file: %v", err)
	}
	merged, _, err := mergeGuestEnvs(apiv1alpha2.SandboxTemplateSpec{}, workdir)
	if err != nil {
		t.Fatalf("mergeGuestEnvs: %v", err)
	}
	names := make([]string, 0, len(merged))
	for name := range merged {
		names = append(names, name)
	}
	sort.Strings(names)
	if !sort.StringsAreSorted(names) {
		t.Fatalf("names not sorted: %v", names)
	}
}

func TestRenderGuestInitLoopbackGate(t *testing.T) {
	tests := []struct {
		name    string
		spec    apiv1alpha2.SandboxTemplateSpec
		wantSub string
		wantNot string
	}{
		{
			name:    "execd gate requires loopback",
			spec:    apiv1alpha2.SandboxTemplateSpec{Execd: "opensandbox/execd:1.1.0"},
			wantSub: `echo "SANDBOX_STARTUP_FAILED no_loopback_tool"`,
		},
		{
			name:    "loopback probe requires loopback",
			spec:    apiv1alpha2.SandboxTemplateSpec{Readiness: apiv1alpha2.ReadinessSpec{Probe: "tcp://127.0.0.1:44772"}},
			wantSub: `echo "SANDBOX_STARTUP_FAILED no_loopback_tool"`,
		},
		{
			name:    "warmup-only readiness keeps loopback best-effort",
			spec:    apiv1alpha2.SandboxTemplateSpec{},
			wantSub: `echo "loopback setup skipped`,
			wantNot: `echo "SANDBOX_STARTUP_FAILED no_loopback_tool"`,
		},
		{
			name:    "remote probe keeps loopback best-effort",
			spec:    apiv1alpha2.SandboxTemplateSpec{Readiness: apiv1alpha2.ReadinessSpec{Probe: "tcp://10.0.0.1:80"}},
			wantSub: `echo "loopback setup skipped`,
			wantNot: `echo "SANDBOX_STARTUP_FAILED no_loopback_tool"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			script := renderGuestInit(test.spec)
			if !strings.Contains(script, "ifconfig lo up 2>/dev/null") {
				t.Fatalf("init lacks the ifconfig fallback for loopback setup")
			}
			if !strings.Contains(script, guestBusyboxPath+" ip link set lo up") {
				t.Fatalf("init lacks the injected-busybox fallback for loopback setup")
			}
			if !strings.Contains(script, test.wantSub) {
				t.Fatalf("init does not contain %q", test.wantSub)
			}
			if test.wantNot != "" && strings.Contains(script, test.wantNot) {
				t.Fatalf("init must not contain %q for this readiness gate", test.wantNot)
			}
		})
	}
}

func TestDefaultGuestReportingInitWiring(t *testing.T) {
	init := renderGuestInit(apiv1alpha2.SandboxTemplateSpec{})
	if !strings.Contains(init, firecrackerconfig.RenderFreePageReportingCheck()) {
		t.Fatalf("init missing free-page reporting check: reporting needs no template configuration")
	}
	if strings.Contains(init, "damon_reclaim") {
		t.Fatalf("init must not contain legacy damon_reclaim")
	}
}

func TestGuestInitPCIGateIsOptIn(t *testing.T) {
	for _, tc := range []struct {
		name      string
		format    apiv1alpha2.ArtifactFormat
		publish   string
		env       string
		nativeEnv string
		wantPCI   bool
	}{
		{name: "native default MMIO", format: apiv1alpha2.ArtifactFormatNative},
		{name: "native PCI opt-in", format: apiv1alpha2.ArtifactFormatNative, nativeEnv: "1", wantPCI: true},
		{name: "native explicit MMIO", format: apiv1alpha2.ArtifactFormatNative, nativeEnv: "0"},
		{name: "native nonnumeric value", format: apiv1alpha2.ArtifactFormatNative, nativeEnv: "true"},
		{name: "overlaybd stays MMIO", format: apiv1alpha2.ArtifactFormatOverlayBD, nativeEnv: "1"},
		{name: "OCI output stays MMIO", format: apiv1alpha2.ArtifactFormatNative, publish: "oci://example.test/image", nativeEnv: "1"},
		{name: "native general opt-in", format: apiv1alpha2.ArtifactFormatNative, env: "1", wantPCI: true},
		{name: "native legacy opt-in with general off", format: apiv1alpha2.ArtifactFormatNative, env: "0", nativeEnv: "1", wantPCI: true},
		{name: "overlaybd default MMIO", format: apiv1alpha2.ArtifactFormatOverlayBD},
		{name: "overlaybd nonnumeric value", format: apiv1alpha2.ArtifactFormatOverlayBD, env: "true"},
		{name: "overlaybd PCI", format: apiv1alpha2.ArtifactFormatOverlayBD, publish: "oci://example.test/image", env: "1", wantPCI: true},
		{name: "OCI output PCI", format: apiv1alpha2.ArtifactFormatNative, publish: "oci://example.test/image", env: "1", wantPCI: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(pciEnv, tc.env)
			t.Setenv(nativePCIEnv, tc.nativeEnv)
			spec := apiv1alpha2.SandboxTemplateSpec{Output: apiv1alpha2.OutputSpec{Format: tc.format, Publish: tc.publish}}
			enabled := buildPCIEnabled(spec)
			if enabled != tc.wantPCI {
				t.Fatalf("PCI enabled = %t; want %t", enabled, tc.wantPCI)
			}
			script := renderGuestInitWithControl(spec, true, "")
			gate := strings.Index(script, "SANDBOX_STARTUP_FAILED expected virtio-blk root disk on PCI")
			if (gate >= 0) != tc.wantPCI {
				t.Fatalf("unexpected PCI gate presence for %s", tc.name)
			}
			hosts := strings.Index(script, `echo "127.0.0.1 sandbox" >> /etc/hosts`)
			control := strings.Index(script, "setsid /usr/local/sbin/fsb-guest-control")
			if hosts < 0 || control <= hosts || tc.wantPCI && !(hosts < gate && gate < control) {
				t.Fatalf("unexpected init order: hosts %d, PCI gate %d, guest control %d", hosts, gate, control)
			}
			args, err := buildGuestBootArgs(spec, enabled)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(args, " pci=off ") == tc.wantPCI {
				t.Fatalf("unexpected boot args: %s", args)
			}
			cmd := exec.Command("sh", "-n")
			cmd.Stdin = strings.NewReader(script)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("invalid guest init: %v: %s", err, out)
			}
		})
	}
}

func TestGuestInitEnsuresSandboxHostsEntry(t *testing.T) {
	script := renderGuestInit(apiv1alpha2.SandboxTemplateSpec{})
	const marker = "hostname sandbox\n"
	idx := strings.Index(script, marker)
	if idx < 0 {
		t.Fatal("rendered init missing hostname sandbox")
	}
	line, _, ok := strings.Cut(script[idx+len(marker):], "\n")
	if !ok || !strings.Contains(line, `echo "127.0.0.1 sandbox" >> /etc/hosts`) {
		t.Fatalf("expected sandbox /etc/hosts line after hostname sandbox, got %q", line)
	}

	tests := []struct {
		name    string
		initial string
		want    string
	}{
		{
			name:    "appends when missing",
			initial: "127.0.0.1 localhost\n::1 localhost ip6-localhost ip6-loopback\n",
			want:    "127.0.0.1 localhost\n::1 localhost ip6-localhost ip6-loopback\n127.0.0.1 sandbox\n",
		},
		{
			name:    "idempotent when already present",
			initial: "127.0.0.1 localhost\n127.0.0.1 sandbox\n",
			want:    "127.0.0.1 localhost\n127.0.0.1 sandbox\n",
		},
		{
			name:    "appends when only comment or substring mentions sandbox",
			initial: "# sandbox\n10.0.0.1 my-sandbox\n127.0.0.1 sandbox.local\n",
			want:    "# sandbox\n10.0.0.1 my-sandbox\n127.0.0.1 sandbox.local\n127.0.0.1 sandbox\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			hosts := filepath.Join(t.TempDir(), "hosts")
			if err := os.WriteFile(hosts, []byte(test.initial), 0o644); err != nil {
				t.Fatal(err)
			}
			cmdLine := strings.ReplaceAll(line, "/etc/hosts", shellQuote(hosts))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if output, err := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", cmdLine).CombinedOutput(); err != nil {
				t.Fatalf("hosts snippet failed: %v: %s", err, output)
			}
			got, err := os.ReadFile(hosts)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != test.want {
				t.Fatalf("hosts = %q, want %q", got, test.want)
			}
		})
	}
}

func TestInjectRuntimeDefaultHostsIncludesSandbox(t *testing.T) {
	workdir := t.TempDir()
	mountPoint := t.TempDir()
	if err := os.MkdirAll(filepath.Join(mountPoint, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, workdir, mountPoint); err != nil {
		t.Fatalf("injectRuntime: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(mountPoint, "etc", "hosts"))
	if err != nil {
		t.Fatalf("read injected /etc/hosts: %v", err)
	}
	if !strings.Contains(string(got), "127.0.0.1 sandbox\n") {
		t.Fatalf("injected /etc/hosts = %q, want 127.0.0.1 sandbox", got)
	}
}

func TestInjectRuntimeLogsAggregatedSummary(t *testing.T) {
	workdir, mountPoint := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(mountPoint, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(workdir, "execd-root"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workdir, "execd-root", execdAssetName), []byte("execd"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workdir, imageEnvFileName), []byte("OK=1\nBAD NAME=x\nnoequals\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	readLogs := captureOCIBuildLogs(t)
	if _, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{Execd: "opensandbox/execd:v1"}, workdir, mountPoint); err != nil {
		t.Fatalf("injectRuntime: %v", err)
	}
	logs := readLogs()
	if !strings.Contains(logs, `"runtime injection completed"`) {
		t.Fatalf("expected aggregated runtime injection log, got:\n%s", logs)
	}
	for _, want := range []string{"envCount=1", "envSkipped=2", "execdInjected=1", "execdMissing=["} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in aggregated log, got:\n%s", want, logs)
		}
	}
}

func TestInjectRuntimeOverwriteNormalizesExecMode(t *testing.T) {
	workdir := t.TempDir()
	mountPoint := t.TempDir()
	opt := filepath.Join(mountPoint, "opt", "opensandbox")
	if err := os.MkdirAll(filepath.Join(mountPoint, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{execdAssetName, bootstrapScriptName, prepareScriptName, launcherAssetName, "bwrap"} {
		source := filepath.Join(workdir, "execd-root", name)
		if err := os.MkdirAll(filepath.Dir(source), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(source, []byte("test-runtime"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(opt, 0o755); err != nil {
			t.Fatal(err)
		}
		// Pre-existing non-executable file the source image baked, with a
		// hard link outside /opt/opensandbox that survives the directory
		// rebuild: after injection it must still see the stale payload,
		// proving the trusted file is a fresh inode rather than an
		// in-place overwrite.
		if err := os.WriteFile(filepath.Join(opt, name), []byte("stale"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(opt, name), filepath.Join(mountPoint, name+".link")); err != nil {
			t.Fatal(err)
		}
	}
	// Extra image-baked content under the trusted path is workload
	// controlled and must not survive the rebuild.
	if err := os.WriteFile(filepath.Join(opt, "extra-tool"), []byte("baked"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, workdir, mountPoint); err != nil {
		t.Fatalf("injectRuntime: %v", err)
	}
	info, err := os.Stat(opt)
	if err != nil {
		t.Fatalf("stat rebuilt %s: %v", opt, err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Fatalf("rebuilt assets dir mode = %o, want 755", info.Mode().Perm())
	}
	if _, err := os.Stat(filepath.Join(opt, "extra-tool")); !os.IsNotExist(err) {
		t.Fatalf("image-baked extra content survived the rebuild: %v", err)
	}
	for _, name := range []string{execdAssetName, bootstrapScriptName, prepareScriptName, launcherAssetName, "bwrap"} {
		info, err := os.Stat(filepath.Join(opt, name))
		if err != nil {
			t.Fatalf("stat injected %s: %v", name, err)
		}
		if info.Mode().Perm() != 0o755 {
			t.Fatalf("injected %s mode = %o, want 755", name, info.Mode().Perm())
		}
		payload, err := os.ReadFile(filepath.Join(opt, name))
		if err != nil {
			t.Fatalf("read injected %s: %v", name, err)
		}
		if string(payload) != "test-runtime" {
			t.Fatalf("injected %s = %q, want the trusted payload", name, payload)
		}
		linked, err := os.ReadFile(filepath.Join(mountPoint, name+".link"))
		if err != nil {
			t.Fatalf("read %s hard link: %v", name, err)
		}
		if string(linked) != "stale" {
			t.Fatalf("injected %s reused the image inode: its old hard link sees %q, want \"stale\"", name, linked)
		}
	}
}

func TestInjectBusyboxFrom(t *testing.T) {
	workdir := t.TempDir()
	source := filepath.Join(workdir, "busybox")
	if err := os.WriteFile(source, []byte("#!elf"), 0o755); err != nil {
		t.Fatalf("stage busybox source: %v", err)
	}
	rootfs := t.TempDir()
	if !injectBusyboxFrom([]string{filepath.Join(workdir, "missing"), source}, rootfs) {
		t.Fatalf("injectBusyboxFrom reported no injection for an existing candidate")
	}
	payload, err := os.ReadFile(filepath.Join(rootfs, guestBusyboxPath))
	if err != nil {
		t.Fatalf("injected busybox missing: %v", err)
	}
	if string(payload) != "#!elf" {
		t.Fatalf("injected busybox = %q, want the source payload", payload)
	}
	if injectBusyboxFrom([]string{filepath.Join(workdir, "missing")}, rootfs) {
		t.Fatalf("injectBusyboxFrom reported injection without a readable candidate")
	}
}

// Execute the rendered readiness shell with an isolated PATH so host tools
// cannot hide a missing guest dependency. No VM or privileged mounts needed.
func TestGuestInitTCPReadinessTools(t *testing.T) {
	tests := []struct {
		name, probe, wantTool                string
		busybox, imageNC, execd, wantFailure bool
	}{
		{name: "tcp uses injected busybox", probe: "tcp://127.0.0.1:8080", busybox: true, wantTool: "busybox"},
		{name: "injected busybox takes precedence", probe: "tcp://127.0.0.1:8080", busybox: true, imageNC: true, wantTool: "busybox"},
		{name: "execd uses injected busybox", busybox: true, execd: true, wantTool: "busybox"},
		{name: "tcp falls back to image nc", probe: "tcp://127.0.0.1:8080", imageNC: true, wantTool: "image"},
		{name: "tcp fails without either tool", probe: "tcp://127.0.0.1:8080", wantFailure: true},
		{name: "execd fails without either tool", execd: true, wantFailure: true},
		{name: "command probe needs no nc", probe: "cmd://true", execd: true},
		{name: "warmup needs no nc"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			writeExecutable := func(name, body string) string {
				t.Helper()
				path := filepath.Join(dir, name)
				if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
					t.Fatal(err)
				}
				return path
			}
			// Model an injected BusyBox that lacks the nc applet by default.
			busybox := writeExecutable("busybox", "exit 1\n")
			if test.busybox {
				writeExecutable("busybox", `
[ "$1" = nc ] || exit 1
shift
[ "$1" = --help ] && exit 0
printf 'busybox %s\n' "$*" >> "$CALLS"
`)
			}
			if test.imageNC {
				writeExecutable("nc", `printf 'image %s\n' "$*" >> "$CALLS"`)
			}
			writeExecutable("sleep", "exit 0\n")
			execd := filepath.Join(dir, "execd")
			if test.execd {
				writeExecutable("execd", "exit 0\n")
			}
			script := renderGuestInit(apiv1alpha2.SandboxTemplateSpec{})
			start := strings.Index(script, "select_nc() {")
			end := strings.Index(script, "echo SANDBOX_READY") + len("echo SANDBOX_READY")
			if start < 0 || end < start {
				t.Fatal("rendered readiness block missing")
			}
			script = strings.ReplaceAll(script[start:end], guestBusyboxPath, shellQuote(busybox))
			script = strings.ReplaceAll(script, "/opt/opensandbox/execd", execd)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", script)
			calls := filepath.Join(dir, "calls")
			cmd.Env = []string{"PATH=" + dir, "CALLS=" + calls, "READINESS_PROBE=" + test.probe, "WARMUP_SECONDS=0"}
			output, err := cmd.CombinedOutput()
			if test.wantFailure {
				if err == nil || !strings.Contains(string(output), "SANDBOX_STARTUP_FAILED nc_missing") || strings.Contains(string(output), "SANDBOX_READY") {
					t.Fatalf("expected nc_missing failure, got %v: %s", err, output)
				}
				return
			}
			if err != nil || !strings.Contains(string(output), "SANDBOX_READY") {
				t.Fatalf("readiness failed: %v: %s", err, output)
			}
			payload, err := os.ReadFile(calls)
			if test.wantTool == "" {
				if !os.IsNotExist(err) {
					t.Fatalf("unexpected TCP check: %q, %v", payload, err)
				}
				return
			}
			port := "8080"
			if test.execd {
				port = "44772"
			}
			want := test.wantTool + " -w 1 127.0.0.1 " + port + "\n"
			if err != nil || string(payload) != want {
				t.Fatalf("TCP calls = %q, %v; want %q", payload, err, want)
			}
		})
	}
}

func TestRenderGuestInitFlushesNeighboursBeforeReady(t *testing.T) {
	script := renderGuestInit(apiv1alpha2.SandboxTemplateSpec{
		Execd: "docker.io/opensandbox/execd:latest",
	})
	readyMarker := "\necho SANDBOX_READY\n"
	readyIdx := strings.Index(script, readyMarker)
	if readyIdx < 0 {
		t.Fatalf("rendered script missing SANDBOX_READY marker:\n%s", script)
	}
	beforeReady := script[:readyIdx]
	lastNL := strings.LastIndex(beforeReady, "\n")
	flushLine := beforeReady[lastNL+1:]
	if !strings.Contains(flushLine, "ip neigh flush all") || !strings.Contains(flushLine, guestBusyboxPath+" ip neigh flush all") {
		t.Fatalf("expected neighbour flush immediately before SANDBOX_READY, got %q", flushLine)
	}

	tests := []struct {
		name     string
		hasIP    bool
		hasBB    bool
		wantCall string
	}{
		{name: "uses image ip when present", hasIP: true, hasBB: true, wantCall: "ip neigh flush all\n"},
		{name: "falls back to injected busybox ip", hasIP: false, hasBB: true, wantCall: "busybox ip neigh flush all\n"},
		{name: "tolerates missing ip and busybox", hasIP: false, hasBB: false, wantCall: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			calls := filepath.Join(dir, "calls")
			writeExec := func(name, body string) string {
				p := filepath.Join(dir, name)
				if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
					t.Fatal(err)
				}
				return p
			}
			if tc.hasIP {
				writeExec("ip", `printf 'ip %s\n' "$*" >> "$CALLS"; echo "noisy stdout"`)
			}
			busybox := filepath.Join(dir, "busybox")
			if tc.hasBB {
				writeExec("busybox", `printf 'busybox %s\n' "$*" >> "$CALLS"; echo "*** Round 1, deleting 1 entries ***"`)
			}
			snippet := strings.ReplaceAll(flushLine, guestBusyboxPath, shellQuote(busybox))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", snippet)
			cmd.Env = []string{"PATH=" + dir, "CALLS=" + calls}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("flush snippet failed: %v: %s", err, out)
			}
			if len(out) != 0 {
				t.Fatalf("expected silenced output, got %q", out)
			}
			got, readErr := os.ReadFile(calls)
			if tc.wantCall == "" {
				if !os.IsNotExist(readErr) {
					t.Fatalf("expected no calls, got %q (%v)", got, readErr)
				}
				return
			}
			if readErr != nil || string(got) != tc.wantCall {
				t.Fatalf("calls = %q (%v), want %q", got, readErr, tc.wantCall)
			}
		})
	}
}

func TestGuestInitColdBootVolumeBarrier(t *testing.T) {
	spec := apiv1alpha2.SandboxTemplateSpec{Execd: "docker.io/opensandbox/execd:latest", Entrypoint: []string{"python3", "app.py"}}

	if without := renderGuestInitWithControl(spec, false, "/workspace"); strings.Contains(without, "fsb.vol_init=1") {
		t.Fatal("volume barrier must not be emitted without guest control")
	}
	script := renderGuestInitWithControl(spec, true, "/workspace")
	cmd := exec.Command("sh", "-n")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("sh -n failed: %v: %s", err, out)
	}

	runIdx := strings.Index(script, "mount -t tmpfs tmpfs /run")
	ctrlIdx := strings.Index(script, "setsid /usr/local/sbin/fsb-guest-control")
	bStart := strings.Index(script, `case " $(cat /proc/cmdline`)
	bLen := strings.Index(script[bStart:], "esac\n")
	if bStart < 0 || bLen < 0 {
		t.Fatal("rendered init missing fsb.vol_init=1 barrier")
	}
	bEnd := bStart + bLen + len("esac\n")
	envIdx := strings.Index(script, "[ -f /etc/sandbox-init.env ]")
	wdIdx := strings.Index(script, "cd '/workspace'")
	bootIdx := strings.Index(script, "BOOTSTRAP_CMD=")
	if !(runIdx >= 0 && runIdx < ctrlIdx && ctrlIdx < bStart && bEnd <= envIdx && envIdx < wdIdx && wdIdx < bootIdx) {
		t.Fatalf("unexpected barrier order: run=%d ctrl=%d barrier=[%d,%d] env=%d wd=%d boot=%d", runIdx, ctrlIdx, bStart, bEnd, envIdx, wdIdx, bootIdx)
	}
	snippet := script[bStart:bEnd]

	for _, tc := range []struct {
		name, cmdline, busybox, sleep, wantCalls, wantErr string
	}{
		{name: "no flag fast path", cmdline: "root=/dev/vda rw\n"},
		{
			name: "busybox usleep unblocks on ready marker", cmdline: "console=ttyS0 fsb.vol_init=1\n",
			busybox: "printf '%s\\n' \"$*\" >> \"$CALLS\"; : > \"$READY\"\n", wantCalls: "usleep 20000\n",
		},
		{
			name: "sleep 1 fallback under set -eu", cmdline: "fsb.vol_init=1\n",
			sleep: "printf '%s\\n' \"$*\" >> \"$CALLS\"; [ \"$1\" = 1 ] || exit 1; : > \"$READY\"\n", wantCalls: "0.02\n1\n",
		},
		{
			name: "timeout emits startup failure", cmdline: "fsb.vol_init=1\n",
			sleep: "[ \"$1\" = 1 ] || exit 1; exit 0\n", wantErr: "SANDBOX_STARTUP_FAILED volume_mount_timeout",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cmdline, ready, calls := filepath.Join(dir, "cmdline"), filepath.Join(dir, "ready"), filepath.Join(dir, "calls")
			if err := os.WriteFile(cmdline, []byte(tc.cmdline), 0o600); err != nil {
				t.Fatal(err)
			}
			busyboxPath := filepath.Join(dir, "missing-busybox")
			if tc.busybox != "" {
				busyboxPath = filepath.Join(dir, "busybox")
				if err := os.WriteFile(busyboxPath, []byte("#!/bin/sh\n"+tc.busybox), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			pathEnv := "/bin:/usr/bin"
			if tc.sleep != "" {
				binDir := filepath.Join(dir, "bin")
				if err := os.MkdirAll(binDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(binDir, "sleep"), []byte("#!/bin/sh\n"+tc.sleep), 0o755); err != nil {
					t.Fatal(err)
				}
				pathEnv = binDir + ":" + pathEnv
			}
			run := strings.ReplaceAll(snippet, "/proc/cmdline", shellQuote(cmdline))
			run = strings.ReplaceAll(run, "/run/fsb-boot-mounts.ready", shellQuote(ready))
			run = strings.ReplaceAll(run, guestBusyboxPath, shellQuote(busyboxPath))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", run)
			c.Env = []string{"PATH=" + pathEnv, "CALLS=" + calls, "READY=" + ready}
			out, err := c.CombinedOutput()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(string(out), tc.wantErr) {
					t.Fatalf("expected %q, got err=%v out=%q", tc.wantErr, err, out)
				}
				return
			}
			if err != nil {
				t.Fatalf("barrier failed: %v: %s", err, out)
			}
			if tc.wantCalls != "" {
				got, readErr := os.ReadFile(calls)
				if readErr != nil || string(got) != tc.wantCalls {
					t.Fatalf("calls = %q (%v), want %q", got, readErr, tc.wantCalls)
				}
			}
		})
	}
}
