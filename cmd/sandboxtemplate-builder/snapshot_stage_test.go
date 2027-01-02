package main

import (
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackerconfig"
	"fast-sandbox/internal/guestnetwork"
)

func TestNativeVMMStartsWithSelectedTransport(t *testing.T) {
	for _, tc := range []struct {
		name string
		pci  bool
	}{{"MMIO", false}, {"PCI", true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stub := filepath.Join(dir, "firecracker")
			require.NoError(t, os.WriteFile(stub, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > args\ntouch \"$2\"\n"), 0755))
			original := firecrackerBin
			firecrackerBin = stub
			t.Cleanup(func() { firecrackerBin = original })
			socket := filepath.Join(dir, "api.sock")
			vm, err := startNativeVMM(t.Context(), socket, filepath.Join(dir, "console"), dir, tc.pci)
			require.NoError(t, err)
			defer vm.stop()
			args, err := os.ReadFile(filepath.Join(dir, "args"))
			require.NoError(t, err)
			want := []string{"--api-sock", socket}
			if tc.pci {
				want = append(want, "--enable-pci")
			}
			require.Equal(t, want, strings.Split(strings.TrimSuffix(string(args), "\n"), "\n"))
		})
	}
}

func TestEnsureBuildTapSetsGatewayMACBeforeLinkUp(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "ip.log")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$TAP_COMMAND_LOG\"\n"
	if err := os.WriteFile(filepath.Join(dir, "ip"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TAP_COMMAND_LOG", logPath)
	if err := ensureBuildTap(); err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	commands := strings.Split(strings.TrimSpace(string(payload)), "\n")
	if len(commands) != 3 || commands[1] != "link set dev "+buildTap+" address "+guestnetwork.GatewayMAC || commands[2] != "link set dev "+buildTap+" up" {
		t.Fatalf("build TAP commands = %q", commands)
	}
}

func TestEnsureBuildTapRejectsGatewayMACFailure(t *testing.T) {
	dir := t.TempDir()
	script := "#!/bin/sh\ncase \"$*\" in *address*) exit 1;; esac\n"
	if err := os.WriteFile(filepath.Join(dir, "ip"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := ensureBuildTap(); err == nil || !strings.Contains(err.Error(), "gateway MAC") {
		t.Fatalf("ensureBuildTap error = %v, want gateway MAC failure", err)
	}
}

func TestWaitForAnyMarkerReturnsTheMatchedMarker(t *testing.T) {
	tests := []struct {
		name    string
		log     string
		want    string
		wantErr string
	}{
		{
			name: "readiness marker matches",
			log:  "kernel boot noise\nSANDBOX_READY\n",
			want: "SANDBOX_READY",
		},
		{
			name: "startup failure marker matches",
			log:  "kernel boot noise\nSANDBOX_STARTUP_FAILED no_loopback_tool\n",
			want: startupFailedMarker,
		},
		{
			name:    "no marker times out with the log tail",
			log:     "kernel boot noise only\n",
			wantErr: "timed out waiting",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logPath := filepath.Join(t.TempDir(), "boot.console.log")
			if err := os.WriteFile(logPath, []byte(test.log), 0o644); err != nil {
				t.Fatalf("stage log: %v", err)
			}
			got, err := waitForAnyMarker(t.Context(), logPath, 200*time.Millisecond, "SANDBOX_READY", startupFailedMarker)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, test.wantErr)
				}
				if got != "" {
					t.Fatalf("marker = %q, want empty on error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("waitForAnyMarker: %v", err)
			}
			if got != test.want {
				t.Fatalf("marker = %q, want %q", got, test.want)
			}
		})
	}
}

func TestWaitForAnyMarkerReadsAppendedBytes(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "boot.console.log")
	if err := os.WriteFile(logPath, []byte("booting\n"), 0o644); err != nil {
		t.Fatalf("stage log: %v", err)
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return
		}
		_, _ = file.WriteString("SANDBOX_READY\n")
		_ = file.Close()
	}()
	got, err := waitForAnyMarker(t.Context(), logPath, 5*time.Second, "SANDBOX_READY")
	if err != nil {
		t.Fatalf("waitForAnyMarker: %v", err)
	}
	if got != "SANDBOX_READY" {
		t.Fatalf("marker = %q, want SANDBOX_READY", got)
	}
}

func TestLastMarkerLineReturnsTheLatestMatch(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "boot.console.log")
	payload := "SANDBOX_STARTUP_FAILED first\nnoise\nSANDBOX_STARTUP_FAILED no_loopback_tool\n"
	if err := os.WriteFile(logPath, []byte(payload), 0o644); err != nil {
		t.Fatalf("stage log: %v", err)
	}
	if got, want := lastMarkerLine(logPath, startupFailedMarker), "SANDBOX_STARTUP_FAILED no_loopback_tool"; got != want {
		t.Fatalf("lastMarkerLine = %q, want %q", got, want)
	}
}

func TestLastMarkerLineMissingLogFallsBackToMarker(t *testing.T) {
	if got := lastMarkerLine(filepath.Join(t.TempDir(), "missing.log"), startupFailedMarker); got != startupFailedMarker {
		t.Fatalf("lastMarkerLine = %q, want %q", got, startupFailedMarker)
	}
}

func TestFormatStartupFailureErrorIncludesConsoleTail(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "boot.console.log")
	content := strings.Repeat("x", consoleLogTailBytes+512) +
		"\nwarning: update-ca-certificates failed\n" +
		"mitm_ca_gate: debian anchor missing\n" +
		"SANDBOX_STARTUP_FAILED mitm_ca_not_installed\n"
	require.NoError(t, os.WriteFile(logPath, []byte(content), 0o644))

	err := formatStartupFailureError(logPath)
	require.Error(t, err)
	msg := err.Error()
	require.Contains(t, msg, "guest init startup failed: SANDBOX_STARTUP_FAILED mitm_ca_not_installed")
	require.Contains(t, msg, "warning: update-ca-certificates failed")
	require.Contains(t, msg, "mitm_ca_gate: debian anchor missing")
	require.LessOrEqual(t, len(readConsoleLogTail(logPath, consoleLogTailBytes)), consoleLogTailBytes)

	// Missing log still degrades cleanly to the marker-only error.
	missingErr := formatStartupFailureError(filepath.Join(dir, "missing.log"))
	require.Equal(t, "guest init startup failed: "+startupFailedMarker, missingErr.Error())
}

func TestCPUTemplateForVendor(t *testing.T) {
	tests := []struct {
		vendor string
		want   string
	}{
		{"GenuineIntel", "T2"},
		{"AuthenticAMD", "T2A"},
		{"unknown", ""},
		{"", ""},
		{"GenuineBochs", ""},
	}
	for _, test := range tests {
		if got := cpuTemplateForVendor(test.vendor); got != test.want {
			t.Fatalf("cpuTemplateForVendor(%q) = %q, want %q", test.vendor, got, test.want)
		}
	}
}

func TestSnapshotStageKeepsPipelineVMMSelection(t *testing.T) {
	previous := firecrackerBin
	t.Cleanup(func() { firecrackerBin = previous })
	t.Setenv("FAST_SANDBOX_VMM_DIR", "/missing-new-inventory")
	t.Setenv("FAST_SANDBOX_SELECTED_FIRECRACKER", "/bundle/versions/1.16.1/firecracker")
	if err := selectBuildVMM(t.Context()); err != nil {
		t.Fatal(err)
	}
	if firecrackerBin != "/bundle/versions/1.16.1/firecracker" {
		t.Fatalf("subprocess reselected VMM: %s", firecrackerBin)
	}
	t.Setenv("FAST_SANDBOX_SELECTED_FIRECRACKER", "")
	if err := selectBuildVMM(t.Context()); err == nil {
		t.Fatal("missing managed inventory must not fall back to PATH")
	}
}

func TestFreePageReportingDeviceConfiguration(t *testing.T) {
	for _, test := range []struct {
		name      string
		rejectAPI bool
	}{
		{name: "enabled by default"},
		{name: "unsupported VMM", rejectAPI: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "fpr-")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			socket := filepath.Join(dir, "api.sock")
			listener, err := net.Listen("unix", socket)
			require.NoError(t, err)
			var mu sync.Mutex
			var paths []string
			var balloon map[string]any
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				paths = append(paths, r.URL.Path)
				if r.URL.Path == "/balloon" {
					_ = json.NewDecoder(r.Body).Decode(&balloon)
					if test.rejectAPI {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
				}
				w.WriteHeader(http.StatusNoContent)
			})}
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(func() { _ = server.Close() })
			spec := apiv1alpha2.SandboxTemplateSpec{Machine: apiv1alpha2.MachineSpec{VCPU: "1", Memory: "1Gi"}}
			err = configureVM(&vmm{socket: socket}, "kernel", "args", spec, "")
			mu.Lock()
			defer mu.Unlock()
			if test.rejectAPI {
				require.ErrorContains(t, err, "configure free-page reporting")
				require.Equal(t, []string{"/machine-config", "/balloon"}, paths)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "/balloon", paths[1], "device must be installed before boot")
			require.Equal(t, map[string]any{"amount_mib": float64(0), "deflate_on_oom": true,
				"stats_polling_interval_s": float64(firecrackerconfig.DefaultBalloonStatsIdleIntervalSeconds), "free_page_reporting": true}, balloon)
		})
	}
}

// Run the production native builder stage against a disposable rootfs whose init
// emits readiness/heartbeat markers and starts the delivered helper.
func TestNativeSnapshotStageIntegration(t *testing.T) {
	testNativeSnapshotStage(t, apiv1alpha2.SandboxSnapshotModeFull)
}

func TestNativeRootfsOnlyTemplateStageIntegration(t *testing.T) {
	testNativeSnapshotStage(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly)
}

func testNativeSnapshotStage(t *testing.T, mode apiv1alpha2.SandboxSnapshotMode) {
	t.Helper()
	rootfs := os.Getenv("FSB_TEST_NATIVE_BUILDER_ROOTFS")
	if rootfs == "" {
		t.Skip("requires disposable KVM builder rootfs")
	}
	kernel := os.Getenv("FC_KERNEL")
	binary := os.Getenv("FC_BINARY")
	require.NotEmpty(t, kernel)
	require.NotEmpty(t, binary)
	work, err := os.MkdirTemp(filepath.Dir(rootfs), "builder-")
	require.NoError(t, err)
	t.Logf("builder evidence: %s", work)
	require.NoError(t, os.Symlink(binary, filepath.Join(work, "firecracker")))
	t.Setenv("PATH", work+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(workDirEnv, work)
	t.Setenv("FSB_GUEST_CONTROL_ENABLED", "1")
	spec := apiv1alpha2.SandboxTemplateSpec{Machine: apiv1alpha2.MachineSpec{VCPU: "1", Memory: "256Mi"}, Output: apiv1alpha2.OutputSpec{Format: apiv1alpha2.ArtifactFormatNative, Mode: mode}, Init: "/init"}
	before, err := artifacts.FileEntry(rootfs, map[string]string{})
	require.NoError(t, err)
	raw, err := json.Marshal(spec)
	require.NoError(t, err)
	t.Setenv(specEnv, string(raw))
	require.NoError(t, runSnapshotStage(t.Context(), []string{kernel, rootfs, filepath.Join(work, "vmstate.snap"), filepath.Join(work, "memory.snap")}))
	raw, err = os.ReadFile(filepath.Join(work, "snapshot-phases.json"))
	require.NoError(t, err)
	var phases snapshotPhaseTimings
	require.NoError(t, json.Unmarshal(raw, &phases))
	require.NotNil(t, phases.GuestControl)
	require.NotEmpty(t, phases.GuestControl.HelperVersion)
	require.NotEmpty(t, phases.KernelSHA256)
	require.Contains(t, phases.KernelCmdline, "root=/dev/vda")
	wantPCI := os.Getenv(pciEnv) == "1" || os.Getenv(nativePCIEnv) == "1"
	require.Equal(t, wantPCI, phases.PCIEnabled)
	require.Equal(t, !wantPCI, strings.Contains(phases.KernelCmdline, "pci=off"))
	if mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		after, err := artifacts.FileEntry(rootfs, map[string]string{})
		require.NoError(t, err)
		require.Equal(t, before, after)
		require.NoFileExists(t, filepath.Join(work, vmstateFileName))
		require.NoFileExists(t, filepath.Join(work, memoryFileName))
	}
}
