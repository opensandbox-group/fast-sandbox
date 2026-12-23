package main

import (
	"bytes"
	"debug/elf"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/guestcontrol"
)

// staticHelperBinary writes a minimal statically linked ELF64 image for the
// current architecture: enough structure to pass injectGuestControl's
// validation (machine match, no PT_INTERP), not a real executable. The raw
// fixed-width mirrors avoid encoding/binary's rejection of debug/elf's
// stringer-typed header structs.
func staticHelperBinary(t *testing.T) string {
	t.Helper()
	machine := uint16(elf.EM_X86_64)
	if runtime.GOARCH == "arm64" {
		machine = uint16(elf.EM_AARCH64)
	}
	type elfHeaderRaw struct {
		Ident     [16]byte
		Type      uint16
		Machine   uint16
		Version   uint32
		Entry     uint64
		Phoff     uint64
		Shoff     uint64
		Flags     uint32
		Ehsize    uint16
		Phentsize uint16
		Phnum     uint16
		Shentsize uint16
		Shnum     uint16
		Shstrndx  uint16
	}
	type progHeaderRaw struct {
		Type   uint32
		Flags  uint32
		Off    uint64
		Vaddr  uint64
		Paddr  uint64
		Filesz uint64
		Memsz  uint64
		Align  uint64
	}
	var buf bytes.Buffer
	require.NoError(t, binary.Write(&buf, binary.LittleEndian, elfHeaderRaw{
		Ident:     [16]byte{0x7f, 'E', 'L', 'F', 2, 1, 1},
		Type:      uint16(elf.ET_EXEC),
		Machine:   machine,
		Version:   uint32(elf.EV_CURRENT),
		Phoff:     64,
		Ehsize:    64,
		Phentsize: 56,
		Phnum:     1,
	}))
	require.NoError(t, binary.Write(&buf, binary.LittleEndian, progHeaderRaw{Type: uint32(elf.PT_LOAD), Flags: uint32(elf.PF_R | elf.PF_X)}))
	path := filepath.Join(t.TempDir(), "fsb-guest-control")
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0o755))
	return path
}

// setGuestControlHelper points injection at path and restores the default
// (the builder image location) when the test finishes.
func setGuestControlHelper(t *testing.T, path string) {
	t.Helper()
	previous := guestControlHelperPath
	guestControlHelperPath = path
	t.Cleanup(func() { guestControlHelperPath = previous })
}

func TestGuestControlInjection(t *testing.T) {
	spec := apiv1alpha2.SandboxTemplateSpec{}
	spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
	setGuestControlHelper(t, filepath.Join(t.TempDir(), "missing"))
	// The retired FSB_GUEST_CONTROL_ENABLED gate has no effect in either
	// direction: a missing helper fails OverlayBD builds with or without it.
	t.Setenv("FSB_GUEST_CONTROL_ENABLED", "0")
	_, err := injectGuestControl(spec, t.TempDir())
	require.Error(t, err)
	t.Setenv("FSB_GUEST_CONTROL_ENABLED", "1")
	_, err = injectGuestControl(spec, t.TempDir())
	require.Error(t, err)
	// Unsupported output formats do not inject a helper.
	enabled, err := injectGuestControl(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir())
	require.NoError(t, err)
	require.False(t, enabled)
	// OverlayBD injection requires a static helper matching the builder arch.
	setGuestControlHelper(t, staticHelperBinary(t))
	root := t.TempDir()
	enabled, err = injectGuestControl(spec, root)
	require.NoError(t, err)
	require.True(t, enabled)
	spec.Output.Format = apiv1alpha2.ArtifactFormatNative
	enabled, err = injectGuestControl(spec, root)
	require.NoError(t, err)
	require.True(t, enabled)
	_, err = os.Stat(filepath.Join(root, "usr/local/sbin/fsb-guest-control"))
	require.NoError(t, err)
}
func TestGuestControlInitOrder(t *testing.T) {
	script := renderGuestInitWithControl(apiv1alpha2.SandboxTemplateSpec{}, true, "")
	require.Less(t, strings.Index(script, "mount -t tmpfs tmpfs /run"), strings.Index(script, "setsid /usr/local/sbin/fsb-guest-control"))
	require.Less(t, strings.Index(script, "setsid /usr/local/sbin/fsb-guest-control"), strings.Index(script, "BOOTSTRAP_CMD="))
	require.NotContains(t, renderGuestInit(apiv1alpha2.SandboxTemplateSpec{}), "fsb-guest-control")
	cmd := exec.Command("sh", "-n")
	cmd.Stdin = strings.NewReader(script)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
}

func TestGuestInitCgroupV2Split(t *testing.T) {
	script := renderGuestInitWithControl(apiv1alpha2.SandboxTemplateSpec{}, true, "/workspace")
	tmpMount := strings.Index(script, "mount -t tmpfs tmpfs /tmp")
	cgMount := strings.Index(script, "mount -t cgroup2 -o nosuid,nodev,noexec none /sys/fs/cgroup")
	sysProcs := strings.Index(script, "/sys/fs/cgroup/fsb-system/cgroup.procs")
	subtree := strings.Index(script, "/sys/fs/cgroup/cgroup.subtree_control")
	gcStart := strings.Index(script, "setsid /usr/local/sbin/fsb-guest-control")
	wlProcs := strings.Index(script, "/sys/fs/cgroup/fsb-workload/cgroup.procs")
	require.Greater(t, tmpMount, 0)
	require.Less(t, tmpMount, cgMount)
	require.Less(t, cgMount, sysProcs)
	require.Less(t, sysProcs, subtree)
	require.Less(t, subtree, gcStart)
	require.Less(t, gcStart, wlProcs)
	// fsb-workload must stay a leaf so bootstrap.sh/ENTRYPOINT can join it before
	// OSEP-0031 execd creates opensandbox-system/opensandbox-workload beneath it.
	require.NotContains(t, script, "fsb-workload/cgroup.subtree_control")

	cgStart := strings.Index(script, "if [ -f /sys/fs/cgroup/cgroup.controllers ]; then")
	cgEnd := strings.Index(script[cgStart:], "\nfi\n")
	require.Greater(t, cgStart, 0)
	require.Greater(t, cgEnd, 0)
	cgBlock := script[cgStart : cgStart+cgEnd+len("\nfi\n")]

	// Fail-open under set -eu when cgroup2 is unavailable.
	missingRoot := filepath.Join(t.TempDir(), "no-cg")
	cmd := exec.Command("/bin/sh", "-eu", "-c", strings.ReplaceAll(cgBlock, "/sys/fs/cgroup", missingRoot))
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)

	// When cgroup2 is available, PID 1 moves to fsb-system and controllers delegate one-by-one.
	cgRoot := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(cgRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(cgRoot, "cgroup.subtree_control"), nil, 0o644))
	for _, sub := range []string{"fsb-system", "fsb-workload"} {
		require.NoError(t, os.MkdirAll(filepath.Join(cgRoot, sub), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(cgRoot, sub, "cgroup.procs"), nil, 0o644))
	}
	testScript := "set -eu\n" +
		strings.ReplaceAll(cgBlock, "/sys/fs/cgroup", cgRoot) +
		"echo $$\n"
	cmd = exec.Command("/bin/sh", "-c", testScript)
	out, err = cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	parentPID := strings.TrimSpace(string(out))
	sysPID, err := os.ReadFile(filepath.Join(cgRoot, "fsb-system", "cgroup.procs"))
	require.NoError(t, err)
	require.Equal(t, parentPID, strings.TrimSpace(string(sysPID)))
	subtreeVal, err := os.ReadFile(filepath.Join(cgRoot, "cgroup.subtree_control"))
	require.NoError(t, err)
	require.Equal(t, "+pids", strings.TrimSpace(string(subtreeVal)))

	// Verify child shell writes its own PID (not parent's $$) into fsb-workload/cgroup.procs.
	_, hasSetsid := exec.LookPath("setsid")
	for _, useBootstrap := range []bool{false, true} {
		t.Run(map[bool]string{false: "entrypoint", true: "bootstrap"}[useBootstrap], func(t *testing.T) {
			runDir := t.TempDir()
			wlProcsFile := filepath.Join(runDir, "fsb-workload", "cgroup.procs")
			require.NoError(t, os.MkdirAll(filepath.Dir(wlProcsFile), 0o755))
			require.NoError(t, os.WriteFile(wlProcsFile, nil, 0o644))
			childPIDFile := filepath.Join(runDir, "child.pid")
			bootPath := filepath.Join(runDir, "bootstrap.sh")
			if useBootstrap {
				require.NoError(t, os.WriteFile(bootPath, []byte("#!/bin/sh\necho $$ > "+shellQuote(childPIDFile)+"\n"), 0o755))
			}
			wlScript := renderGuestInitWithControl(apiv1alpha2.SandboxTemplateSpec{}, true, runDir)
			wlStart := strings.Index(wlScript, "if [ -x /opt/opensandbox/bootstrap.sh ]; then")
			wlEnd := strings.Index(wlScript[wlStart:], "\nfi\n")
			require.Greater(t, wlStart, 0)
			require.Greater(t, wlEnd, 0)
			rendered := wlScript[wlStart : wlStart+wlEnd+len("\nfi\n")]
			rendered = strings.ReplaceAll(rendered, "/sys/fs/cgroup", runDir)
			rendered = strings.ReplaceAll(rendered, "/opt/opensandbox/bootstrap.sh", bootPath)
			if hasSetsid != nil {
				rendered = strings.ReplaceAll(rendered, "setsid ", "")
			}
			full := "set -eu\nENTRYPOINT=" + shellQuote("echo $$ > "+shellQuote(childPIDFile)) + "\n" + rendered + "\nwait\necho $$\n"
			c := exec.Command("/bin/sh", "-c", full)
			cOut, cErr := c.CombinedOutput()
			require.NoError(t, cErr, "%s", cOut)
			outerPID := strings.TrimSpace(string(cOut))
			gotProcsPID, err := os.ReadFile(wlProcsFile)
			require.NoError(t, err)
			gotChildPID, err := os.ReadFile(childPIDFile)
			require.NoError(t, err)
			require.NotEmpty(t, strings.TrimSpace(string(gotProcsPID)))
			require.NotEqual(t, outerPID, strings.TrimSpace(string(gotProcsPID)), "workload launcher must write child PID, never PID 1")
			require.Equal(t, strings.TrimSpace(string(gotProcsPID)), strings.TrimSpace(string(gotChildPID)), "exec must preserve the PID moved into fsb-workload")
		})
	}
}

// On Linux, validate injection using the actual delivery binary; this neither declares template support nor starts the service.
func TestGuestControlBinaryInjectionIntegration(t *testing.T) {
	source := os.Getenv("FSB_TEST_HELPER_BINARY")
	if source == "" {
		t.Skip("requires static Linux helper")
	}
	setGuestControlHelper(t, source)
	root := t.TempDir()
	spec := apiv1alpha2.SandboxTemplateSpec{}
	spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
	enabled, err := injectGuestControl(spec, root)
	require.NoError(t, err)
	require.True(t, enabled)
	want, err := os.ReadFile(source)
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(root, "usr/local/sbin/fsb-guest-control"))
	require.NoError(t, err)
	require.Equal(t, want, got)
	spec.Output.Format = apiv1alpha2.ArtifactFormatNative
	nativeRoot := t.TempDir()
	enabled, err = injectGuestControl(spec, nativeRoot)
	require.NoError(t, err)
	require.True(t, enabled)
	nativePayload, err := os.ReadFile(filepath.Join(nativeRoot, "usr/local/sbin/fsb-guest-control"))
	require.NoError(t, err)
	require.Equal(t, want, nativePayload)
	// Image symlinks must not let injection write outside rootfs.
	root = t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "usr/local"), 0755))
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(root, "usr/local/sbin")))
	_, err = injectGuestControl(spec, root)
	require.Error(t, err)
}

func renderGuestInit(spec apiv1alpha2.SandboxTemplateSpec) string {
	return renderGuestInitWithControl(spec, false, "")
}

func TestNativeBootProvenanceRequiresProbeAndPinnedKernel(t *testing.T) {
	_, kernel, _, _, _ := buildManifestFixture(t)
	entry, err := artifacts.FileEntry(kernel, map[string]string{})
	require.NoError(t, err)
	t.Setenv("FSB_GUEST_CONTROL_ENABLED", "1")
	var document artifacts.VMManifest
	require.ErrorContains(t, applyNativeBootProvenance(&document, snapshotPhaseTimings{}, kernel), "freeze/thaw")
	phases := snapshotPhaseTimings{
		PCIEnabled: true, KernelSHA256: entry.SHA256, KernelCmdline: "root=/dev/vda rw",
		GuestControl: &artifacts.VMGuestControl{Protocol: guestcontrol.Protocol, Transport: "vsock", Port: 1234, HelperVersion: "sha256:" + strings.Repeat("a", 64)},
	}
	require.NoError(t, applyNativeBootProvenance(&document, phases, kernel))
	require.True(t, document.Machine.PCIEnabled)
	require.Equal(t, phases.GuestControl, document.GuestControl)
	require.Equal(t, phases.KernelSHA256, document.Kernel.SHA256)
	require.Equal(t, phases.KernelCmdline, document.Kernel.Cmdline)
	phases.PCIEnabled = false
	phases.KernelCmdline = "pci=off root=/dev/vda rw"
	require.NoError(t, applyNativeBootProvenance(&document, phases, kernel))
	require.False(t, document.Machine.PCIEnabled)
	require.NoError(t, os.WriteFile(kernel, []byte("replaced-kernel"), 0600))
	require.ErrorContains(t, applyNativeBootProvenance(&document, phases, kernel), "changed")
}
