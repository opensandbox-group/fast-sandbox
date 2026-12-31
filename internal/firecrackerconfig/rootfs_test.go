package firecrackerconfig

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
)

func TestRootfsBootUsesWritebackAndNoSavedCPUState(t *testing.T) {
	m := artifacts.VMManifest{Machine: artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 512, RootfsDriveID: "rootfs"}, Kernel: artifacts.VMKernel{Cmdline: "root=/dev/vda rw"}}
	ops, err := RootfsBoot(m, "/kernel", "rootfs.dev", "", "")
	require.NoError(t, err)
	machine, err := json.Marshal(ops[1].Body)
	require.NoError(t, err)
	require.NotContains(t, string(machine), "cpu_template")
	drive, err := json.Marshal(ops[2].Body)
	require.NoError(t, err)
	require.Contains(t, string(drive), `"cache_type":"Writeback"`)
	for _, op := range ops {
		require.NotContains(t, op.Path, "snapshot")
	}
	_, err = RootfsBoot(m, "/kernel", "rootfs.dev", "tap0", "")
	require.Error(t, err)
}

func TestResolveKernelDefaultBuilderFilename(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"vmlinux.bin", "vmlinux-6.1.0", "custom-kernel"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("kernel"), 0600))
	}
	for _, test := range []struct{ version, override, filename string }{
		{"vmlinux.bin", "", "vmlinux.bin"},
		{"6.1.0", "", "vmlinux-6.1.0"},
		{"vmlinux-6.1.0", "", "vmlinux-6.1.0"},
		{"vmlinux.bin", filepath.Join(dir, "custom-kernel"), "custom-kernel"},
	} {
		got, err := ResolveKernel(dir, test.version, test.override)
		require.NoError(t, err)
		require.Equal(t, filepath.Join(dir, test.filename), got)
	}
	_, err := ResolveKernel(t.TempDir(), "vmlinux.bin", "")
	require.ErrorContains(t, err, "not found")
}

func TestResolveKernelMakesRelativeOverrideAbsolute(t *testing.T) {
	dir := t.TempDir()
	relativeDir := filepath.Join(dir, "kernels")
	require.NoError(t, os.MkdirAll(relativeDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(relativeDir, "custom-kernel"), []byte("kernel"), 0o600))

	oldWorkingDir, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { require.NoError(t, os.Chdir(oldWorkingDir)) })

	got, err := ResolveKernel("/unused", "vmlinux.bin", filepath.Join("kernels", "custom-kernel"))
	require.NoError(t, err)
	expected, err := filepath.Abs(filepath.Join("kernels", "custom-kernel"))
	require.NoError(t, err)
	require.Equal(t, expected, got)
	require.True(t, filepath.IsAbs(got))
}

func TestResolveKernelRejectsMetadataTraversal(t *testing.T) {
	for _, version := range []string{"../other", "../../../../etc/passwd", "/etc/passwd", ".", "..", ""} {
		if _, err := ResolveKernel(t.TempDir(), version, ""); err == nil {
			t.Fatalf("accepted kernel version %q", version)
		}
	}
	if _, err := ResolveKernel(t.TempDir(), "6.1.177", t.TempDir()); err == nil {
		t.Fatal("accepted directory as kernel")
	}
}

func TestResolveKernelWithFallback(t *testing.T) {
	shared := t.TempDir()
	legacy := t.TempDir()

	sharedDefault := filepath.Join(shared, "vmlinux-6.18.36")
	require.NoError(t, os.WriteFile(sharedDefault, []byte("6.18.36"), 0o644))
	require.NoError(t, os.Symlink("vmlinux-6.18.36", filepath.Join(shared, "vmlinux.bin")))
	legacyOld := filepath.Join(legacy, "vmlinux-6.1.176")
	require.NoError(t, os.WriteFile(legacyOld, []byte("6.1.176"), 0o644))

	// Exact match in primary dir.
	got, fellBack, err := ResolveKernelWithFallback([]string{shared, legacy}, "6.18.36", "")
	require.NoError(t, err)
	require.False(t, fellBack)
	require.Equal(t, sharedDefault, got)

	// Exact match in secondary legacy dir wins over fallback in primary dir.
	got, fellBack, err = ResolveKernelWithFallback([]string{shared, legacy}, "6.1.176", "")
	require.NoError(t, err)
	require.False(t, fellBack)
	require.Equal(t, legacyOld, got)

	// Bare custom kernel filename matches without triggering fallback and takes
	// precedence over a coexisting vmlinux-prefixed file (matching builder).
	bareKernel := filepath.Join(shared, "custom-kernel")
	prefixedKernel := filepath.Join(shared, "vmlinux-custom-kernel")
	require.NoError(t, os.WriteFile(bareKernel, []byte("custom-bare"), 0o644))
	require.NoError(t, os.WriteFile(prefixedKernel, []byte("custom-prefixed"), 0o644))
	got, fellBack, err = ResolveKernelWithFallback([]string{shared, legacy}, "custom-kernel", "")
	require.NoError(t, err)
	require.False(t, fellBack)
	require.Equal(t, bareKernel, got)

	// Missing version falls back to default vmlinux.bin in primary dir.
	got, fellBack, err = ResolveKernelWithFallback([]string{shared, legacy}, "5.10.0", "")
	require.NoError(t, err)
	require.True(t, fellBack)
	require.Equal(t, filepath.Join(shared, "vmlinux.bin"), got)

	// Invalid/traversal kernel version never falls back.
	_, _, err = ResolveKernelWithFallback([]string{shared, legacy}, "../other", "")
	require.Error(t, err)

	// Explicit override is used strictly without fallback.
	override := filepath.Join(t.TempDir(), "custom-vmlinux")
	require.NoError(t, os.WriteFile(override, []byte("custom"), 0o644))
	got, fellBack, err = ResolveKernelWithFallback([]string{shared, legacy}, "5.10.0", override)
	require.NoError(t, err)
	require.False(t, fellBack)
	require.Equal(t, override, got)
}

func TestPinKernelBindsLoadedBytesAndDoesNotOverwrite(t *testing.T) {
	dir := t.TempDir()
	source, target := filepath.Join(dir, "installed"), filepath.Join(dir, "boot")
	require.NoError(t, os.WriteFile(source, []byte("boot kernel A"), 0600))
	sum, err := PinKernel(source, target)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte("boot kernel A"))), sum)
	// An in-place installation update must not mutate the VMM's boot input.
	require.NoError(t, os.WriteFile(source, []byte("replacement kernel B"), 0600))
	loaded, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "boot kernel A", string(loaded))
	_, err = PinKernel(source, target)
	require.Error(t, err)
	loaded, err = os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "boot kernel A", string(loaded))
	_, err = PinKernel(dir, filepath.Join(dir, "bad"))
	require.Error(t, err)
	require.NoFileExists(t, filepath.Join(dir, "bad"))
}

func TestRootfsBootFreePageReportingBalloon(t *testing.T) {
	base := artifacts.VMManifest{
		Machine: artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 512, RootfsDriveID: "rootfs"},
		Kernel:  artifacts.VMKernel{Cmdline: "root=/dev/vda rw"},
	}
	for _, tc := range []struct {
		name        string
		fpr         *bool
		wantBalloon bool
	}{
		{name: "unset", fpr: nil, wantBalloon: false},
		{name: "false", fpr: new(false), wantBalloon: false},
		{name: "true", fpr: new(true), wantBalloon: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := base
			m.FreePageReporting = tc.fpr
			ops, err := RootfsBoot(m, "/kernel", "rootfs.dev", "", "")
			require.NoError(t, err)
			var balloon any
			for _, op := range ops {
				if op.Path == "/balloon" {
					balloon = op.Body
				}
			}
			if !tc.wantBalloon {
				require.Nil(t, balloon)
				return
			}
			require.Equal(t, FreePageReportingBalloon(), balloon)
		})
	}
}
