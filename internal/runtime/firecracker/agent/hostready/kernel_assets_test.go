package hostready

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInstallKernelBundleInstallsAndLinksDefault(t *testing.T) {
	bundle := t.TempDir()
	dest := t.TempDir()
	srcKernels := filepath.Join(bundle, "kernels")
	require.NoError(t, os.MkdirAll(srcKernels, 0o755))

	payload := []byte("fake-vmlinux-6.18.36-payload")
	sum := sha256.Sum256(payload)
	hexSum := hex.EncodeToString(sum[:])

	require.NoError(t, os.WriteFile(filepath.Join(srcKernels, "vmlinux-6.18.36"), payload, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcKernels, "SHA256SUMS"), []byte(hexSum+"  vmlinux-6.18.36\n"), 0o644))
	require.NoError(t, os.Symlink("vmlinux-6.18.36", filepath.Join(srcKernels, "vmlinux.bin")))

	cfg := AssetConfig{Dir: dest, BundleDir: bundle}
	require.NoError(t, cfg.installKernelBundle(t.Context()))

	got, err := os.ReadFile(filepath.Join(dest, "kernels", "vmlinux-6.18.36"))
	require.NoError(t, err)
	require.Equal(t, payload, got)

	target, err := os.Readlink(filepath.Join(dest, "kernels", "vmlinux.bin"))
	require.NoError(t, err)
	require.Equal(t, "vmlinux-6.18.36", target)

	// Second call is idempotent.
	require.NoError(t, cfg.installKernelBundle(t.Context()))

	// Upgrading to a newer kernel bundle preserves older kernel checksums in SHA256SUMS.
	bundle2 := t.TempDir()
	srcKernels2 := filepath.Join(bundle2, "kernels")
	require.NoError(t, os.MkdirAll(srcKernels2, 0o755))
	payload2 := []byte("fake-vmlinux-6.19.0-payload")
	sum2 := sha256.Sum256(payload2)
	hexSum2 := hex.EncodeToString(sum2[:])
	require.NoError(t, os.WriteFile(filepath.Join(srcKernels2, "vmlinux-6.19.0"), payload2, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcKernels2, "SHA256SUMS"), []byte(hexSum2+"  vmlinux-6.19.0\n"), 0o644))
	require.NoError(t, os.Symlink("vmlinux-6.19.0", filepath.Join(srcKernels2, "vmlinux.bin")))

	cfg2 := AssetConfig{Dir: dest, BundleDir: bundle2}
	require.NoError(t, cfg2.installKernelBundle(t.Context()))
	mergedSums, err := parseSHA256Sums(filepath.Join(dest, "kernels", "SHA256SUMS"))
	require.NoError(t, err)
	require.Equal(t, hexSum, mergedSums["vmlinux-6.18.36"])
	require.Equal(t, hexSum2, mergedSums["vmlinux-6.19.0"])
}

func TestInstallKernelBundleSkipsWhenAbsent(t *testing.T) {
	cfg := AssetConfig{Dir: t.TempDir(), BundleDir: t.TempDir()}
	require.NoError(t, cfg.installKernelBundle(t.Context()))
	require.NoDirExists(t, filepath.Join(cfg.Dir, "kernels"))
}

func TestInstallKernelBundleRejectsTamperedKernel(t *testing.T) {
	bundle := t.TempDir()
	dest := t.TempDir()
	srcKernels := filepath.Join(bundle, "kernels")
	require.NoError(t, os.MkdirAll(srcKernels, 0o755))

	require.NoError(t, os.WriteFile(filepath.Join(srcKernels, "vmlinux-6.18.36"), []byte("tampered"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcKernels, "SHA256SUMS"), []byte("0000000000000000000000000000000000000000000000000000000000000000  vmlinux-6.18.36\n"), 0o644))

	cfg := AssetConfig{Dir: dest, BundleDir: bundle}
	require.ErrorContains(t, cfg.installKernelBundle(t.Context()), "sha256 mismatch")
}
