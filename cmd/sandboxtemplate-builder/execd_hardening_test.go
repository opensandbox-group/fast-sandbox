package main

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

type testTarEntry struct {
	name     string
	typeflag byte
	body     string
	linkname string
}

func buildExecdTestLayer(t *testing.T, entries []testTarEntry) v1.Layer {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{Name: e.name, Typeflag: tf, Mode: 0o755, Linkname: e.linkname}
		if tf == tar.TypeReg {
			hdr.Size = int64(len(e.body))
		}
		require.NoError(t, tw.WriteHeader(hdr))
		if tf == tar.TypeReg && len(e.body) > 0 {
			_, err := tw.Write([]byte(e.body))
			require.NoError(t, err)
		}
	}
	require.NoError(t, tw.Close())
	raw := buf.Bytes()
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	})
	require.NoError(t, err)
	return layer
}

func withLinuxAMD64(t *testing.T, layers ...v1.Layer) v1.Image {
	t.Helper()
	img, err := mutate.AppendLayers(empty.Image, layers...)
	require.NoError(t, err)
	cfg, err := img.ConfigFile()
	require.NoError(t, err)
	cfg.OS, cfg.Architecture = "linux", "amd64"
	img, err = mutate.ConfigFile(img, cfg)
	require.NoError(t, err)
	return img
}

func buildSparseExecdImage(t *testing.T) v1.Image {
	t.Helper()
	rawBlock := func(name string, tf byte, body []byte) []byte {
		var blk [512]byte
		copy(blk[0:], name)
		copy(blk[100:], "0000755\x00")
		copy(blk[108:], "0000000\x00")
		copy(blk[116:], "0000000\x00")
		copy(blk[124:], fmt.Sprintf("%011o\x00", len(body)))
		copy(blk[136:], "00000000000\x00")
		copy(blk[148:], "        ")
		blk[156] = tf
		copy(blk[257:], "ustar\x0000")
		var sum int64
		for _, b := range blk {
			sum += int64(b)
		}
		copy(blk[148:], fmt.Sprintf("%06o\x00 ", sum))
		pad := (512 - len(body)%512) % 512
		return append(append(blk[:], body...), make([]byte, pad)...)
	}
	pax := []byte("22 GNU.sparse.major=1\n22 GNU.sparse.minor=0\n25 GNU.sparse.name=execd\n29 GNU.sparse.realsize=65536\n")
	raw := append(rawBlock("PaxHeaders/execd", tar.TypeXHeader, pax), rawBlock("GNUSparseFile.0/execd", tar.TypeReg, append([]byte("0\n"), make([]byte, 510)...))...)
	raw = append(raw, make([]byte, 1024)...)
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil })
	require.NoError(t, err)
	return withLinuxAMD64(t, layer)
}

func buildExecdTestImage(t *testing.T, layers ...[]testTarEntry) v1.Image {
	t.Helper()
	out := make([]v1.Layer, 0, len(layers))
	for _, l := range layers {
		out = append(out, buildExecdTestLayer(t, l))
	}
	return withLinuxAMD64(t, out...)
}

func TestRootedGuestInstallPreventsSymlinkEscape(t *testing.T) {
	mustRead := func(t *testing.T, p string) string {
		t.Helper()
		b, err := os.ReadFile(p)
		require.NoError(t, err)
		return string(b)
	}
	t.Run("rejects absolute and relative /opt symlinks without touching target", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target func(outside, mountPoint string) string
		}{
			{"absolute", func(outside, _ string) string { return outside }},
			{"relative-escape", func(outside, mountPoint string) string {
				rel, err := filepath.Rel(mountPoint, outside)
				require.NoError(t, err)
				return rel
			}},
			{"in-root-relative", func(_, _ string) string { return "tmp" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				outside := t.TempDir()
				victimFile := filepath.Join(outside, "opensandbox", "victim")
				require.NoError(t, os.MkdirAll(filepath.Dir(victimFile), 0o700))
				require.NoError(t, os.WriteFile(victimFile, []byte("keep"), 0o600))
				require.NoError(t, os.Chmod(outside, 0o700))

				mountPoint := t.TempDir()
				require.NoError(t, os.MkdirAll(filepath.Join(mountPoint, "etc"), 0o755))
				require.NoError(t, os.MkdirAll(filepath.Join(mountPoint, "tmp", "opensandbox"), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(mountPoint, "tmp", "opensandbox", "keep"), []byte("stay"), 0o600))
				require.NoError(t, os.Symlink(tc.target(outside, mountPoint), filepath.Join(mountPoint, "opt")))

				_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir(), mountPoint)
				require.ErrorContains(t, err, "guest /opt must be a directory")
				require.Equal(t, "keep", mustRead(t, victimFile))
				info, err := os.Stat(outside)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
				require.Equal(t, "stay", mustRead(t, filepath.Join(mountPoint, "tmp", "opensandbox", "keep")))
			})
		}
	})

	t.Run("replaces escaping /opt/opensandbox and file symlinks without touching host", func(t *testing.T) {
		outside := t.TempDir()
		victim := filepath.Join(outside, "victim")
		require.NoError(t, os.WriteFile(victim, []byte("host-data"), 0o600))

		mountPoint := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(mountPoint, "opt"), 0o777))
		require.NoError(t, os.Chmod(filepath.Join(mountPoint, "opt"), 0o777))
		rel, err := filepath.Rel(filepath.Join(mountPoint, "opt"), outside)
		require.NoError(t, err)
		require.NoError(t, os.Symlink(rel, filepath.Join(mountPoint, "opt", "opensandbox")))

		root, err := os.OpenRoot(mountPoint)
		require.NoError(t, err)
		defer root.Close()
		require.NoError(t, ensureTrustedAssetsDir(root))
		require.NoError(t, os.Symlink(victim, filepath.Join(mountPoint, "opt", "opensandbox", "execd")))
		require.NoError(t, writeTrustedExecdFile(root, "opt/opensandbox/execd", []byte("trusted"), 0o755))

		require.Equal(t, "host-data", mustRead(t, victim))
		require.Equal(t, "trusted", mustRead(t, filepath.Join(mountPoint, "opt", "opensandbox", "execd")))
		require.NoFileExists(t, filepath.Join(outside, "execd"))
		for _, relPath := range []string{"opt", "opt/opensandbox"} {
			info, err := os.Lstat(filepath.Join(mountPoint, relPath))
			require.NoError(t, err)
			require.True(t, info.IsDir())
			require.Equal(t, os.FileMode(0o755), info.Mode().Perm())
		}
	})

	t.Run("injectBusyboxFrom preserves shared dir perms, allows in-root symlink, and blocks escapes", func(t *testing.T) {
		outside, src := t.TempDir(), filepath.Join(t.TempDir(), "busybox")
		require.NoError(t, os.WriteFile(src, []byte("bb"), 0o755))
		wantMode := os.ModeSetgid | 0o775

		sharedRoot := t.TempDir()
		sharedLib := filepath.Join(sharedRoot, "usr", "local", "lib")
		require.NoError(t, os.MkdirAll(sharedLib, 0o755))
		require.NoError(t, os.Chmod(sharedLib, wantMode))
		require.True(t, injectBusyboxFrom([]string{src}, sharedRoot))
		info, err := os.Lstat(sharedLib)
		require.NoError(t, err)
		require.Equal(t, wantMode, info.Mode()&(os.ModeSetgid|os.ModePerm))
		require.Equal(t, "bb", mustRead(t, filepath.Join(sharedRoot, guestBusyboxPath)))

		// In-rootfs directory symlink (/usr/local/lib -> lib64) succeeds and preserves lib64 perms.
		inRoot := t.TempDir()
		lib64 := filepath.Join(inRoot, "usr", "local", "lib64")
		require.NoError(t, os.MkdirAll(lib64, 0o755))
		require.NoError(t, os.Chmod(lib64, wantMode))
		require.NoError(t, os.Symlink("lib64", filepath.Join(inRoot, "usr", "local", "lib")))
		require.True(t, injectBusyboxFrom([]string{src}, inRoot))
		require.Equal(t, "bb", mustRead(t, filepath.Join(lib64, "sandbox-busybox", "busybox")))
		info, err = os.Lstat(lib64)
		require.NoError(t, err)
		require.Equal(t, wantMode, info.Mode()&(os.ModeSetgid|os.ModePerm))

		for _, linkPath := range []string{"usr/local/lib", "usr/local/lib/sandbox-busybox"} {
			rootfs := t.TempDir()
			parent := filepath.Dir(filepath.Join(rootfs, linkPath))
			require.NoError(t, os.MkdirAll(parent, 0o755))
			relEsc, err := filepath.Rel(parent, outside)
			require.NoError(t, err)
			require.NoError(t, os.Symlink(relEsc, filepath.Join(rootfs, linkPath)))
			injected, err := installBusyboxFrom([]string{src}, rootfs)
			require.False(t, injected)
			require.Error(t, err)
			require.NoFileExists(t, filepath.Join(outside, "busybox"))
		}
		injected, err := installBusyboxFrom([]string{filepath.Join(t.TempDir(), "missing")}, inRoot)
		require.False(t, injected)
		require.NoError(t, err)

		stageMitmCertificate(t, testCACertificatePEM(t))
		for _, tc := range []struct{ linkPath, target string }{{"opt", outside}, {"opt", "tmp"}, {"opt/opensandbox", "tmp"}} {
			mitmRoot := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(mitmRoot, "tmp"), 0o755))
			require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(mitmRoot, tc.linkPath)), 0o755))
			require.NoError(t, os.Symlink(tc.target, filepath.Join(mitmRoot, tc.linkPath)))
			_, err := injectEgressMITMCertificate(apiv1alpha2.SandboxTemplateSpec{Execd: "execd:v1"}, mitmRoot)
			require.ErrorContains(t, err, "must be a directory")
		}
		require.NoFileExists(t, filepath.Join(outside, "opensandbox", "mitmproxy-ca-cert.pem"))
	})

	t.Run("confines guest init writes, preserves shared dir perms, and rejects invalid init paths", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			linkPath string
			specInit string
			relative bool
		}{
			{"absolute-default-dir", "usr/local/sbin", "", false},
			{"relative-default-dir", "usr/local/sbin", "", true},
			{"absolute-ancestor-dir", "usr/local", "", false},
			{"relative-custom-dir", "custom/bin", "/custom/bin/init", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				outside, mountPoint := t.TempDir(), t.TempDir()
				parent := filepath.Dir(filepath.Join(mountPoint, tc.linkPath))
				require.NoError(t, os.MkdirAll(parent, 0o755))
				target := outside
				if tc.relative {
					var err error
					target, err = filepath.Rel(parent, outside)
					require.NoError(t, err)
				}
				require.NoError(t, os.Symlink(target, filepath.Join(mountPoint, tc.linkPath)))

				_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{Init: tc.specInit}, t.TempDir(), mountPoint)
				require.Error(t, err)
				entries, err := os.ReadDir(outside)
				require.NoError(t, err)
				require.Empty(t, entries)
			})
		}

		// File-level symlinks (existing or dangling) and hard links must be replaced on a fresh inode.
		outside, mountPoint := t.TempDir(), t.TempDir()
		existingVictim := filepath.Join(outside, "existing-init")
		danglingVictim := filepath.Join(outside, "dangling-init")
		require.NoError(t, os.WriteFile(existingVictim, []byte("host-init"), 0o600))
		sbin := filepath.Join(mountPoint, "usr", "local", "sbin")
		wantMode := os.ModeSetgid | 0o775
		require.NoError(t, os.MkdirAll(sbin, 0o755))
		require.NoError(t, os.Chmod(sbin, wantMode))
		require.NoError(t, os.Symlink(existingVictim, filepath.Join(sbin, "sandbox-init")))

		_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir(), mountPoint)
		require.NoError(t, err)
		require.Equal(t, "host-init", mustRead(t, existingVictim))
		info, err := os.Lstat(filepath.Join(sbin, "sandbox-init"))
		require.NoError(t, err)
		require.True(t, info.Mode().IsRegular())
		require.Equal(t, os.FileMode(0o755), info.Mode().Perm())
		dirInfo, err := os.Lstat(sbin)
		require.NoError(t, err)
		require.Equal(t, wantMode, dirInfo.Mode()&(os.ModeSetgid|os.ModePerm))

		// Dangling symlink at root-level custom init path.
		require.NoError(t, os.Symlink(danglingVictim, filepath.Join(mountPoint, "init")))
		_, err = injectRuntime(apiv1alpha2.SandboxTemplateSpec{Init: "/init"}, t.TempDir(), mountPoint)
		require.NoError(t, err)
		require.NoFileExists(t, danglingVictim)
		info, err = os.Lstat(filepath.Join(mountPoint, "init"))
		require.NoError(t, err)
		require.True(t, info.Mode().IsRegular())
		require.Equal(t, os.FileMode(0o755), info.Mode().Perm())

		// Hard link at init path must not be overwritten in place.
		hardLink := filepath.Join(mountPoint, "init.hardlink")
		require.NoError(t, os.WriteFile(filepath.Join(sbin, "sandbox-init"), []byte("stale-init"), 0o644))
		require.NoError(t, os.Link(filepath.Join(sbin, "sandbox-init"), hardLink))
		_, err = injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir(), mountPoint)
		require.NoError(t, err)
		require.Equal(t, "stale-init", mustRead(t, hardLink))

		// In-rootfs directory symlink (e.g. usrmerge /sbin -> usr/sbin) stays allowed and preserves target perms.
		inRoot := t.TempDir()
		usrSbin := filepath.Join(inRoot, "usr", "sbin")
		require.NoError(t, os.MkdirAll(usrSbin, 0o755))
		require.NoError(t, os.Chmod(usrSbin, wantMode))
		require.NoError(t, os.Symlink("usr/sbin", filepath.Join(inRoot, "sbin")))
		_, err = injectRuntime(apiv1alpha2.SandboxTemplateSpec{Init: "/sbin/sandbox-init"}, t.TempDir(), inRoot)
		require.NoError(t, err)
		require.Contains(t, mustRead(t, filepath.Join(usrSbin, "sandbox-init")), "#!/bin/sh")
		dirInfo, err = os.Lstat(usrSbin)
		require.NoError(t, err)
		require.Equal(t, wantMode, dirInfo.Mode()&(os.ModeSetgid|os.ModePerm))

		// Lexical path validation rejects relative, root, trailing-slash, and traversal paths.
		for _, badInit := range []string{"relative/init", "/../outside", "/a/../../outside", "/", "/.", "//../outside", "/usr/local/sbin/"} {
			_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{Init: badInit}, t.TempDir(), t.TempDir())
			require.ErrorContains(t, err, "must be an absolute path inside the rootfs", "init=%q", badInit)
		}
	})

	t.Run("confines /etc writes, preserves /etc perms and existing hosts, and blocks symlink escapes", func(t *testing.T) {
		for _, relative := range []bool{false, true} {
			name := "absolute-etc-symlink"
			if relative {
				name = "relative-etc-symlink"
			}
			t.Run(name, func(t *testing.T) {
				outside, mountPoint := t.TempDir(), t.TempDir()
				target := outside
				if relative {
					var err error
					target, err = filepath.Rel(mountPoint, outside)
					require.NoError(t, err)
				}
				require.NoError(t, os.Symlink(target, filepath.Join(mountPoint, "etc")))

				_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{
					Envs: []corev1.EnvVar{{Name: "TENANT", Value: "x"}},
				}, t.TempDir(), mountPoint)
				require.Error(t, err)
				entries, err := os.ReadDir(outside)
				require.NoError(t, err)
				require.Empty(t, entries)
			})
		}

		// File-level symlinks under /etc (existing and dangling) must never write outside rootfs.
		outside, mountPoint := t.TempDir(), t.TempDir()
		etcDir := filepath.Join(mountPoint, "etc")
		wantMode := os.ModeSetgid | 0o775
		require.NoError(t, os.MkdirAll(etcDir, 0o755))
		require.NoError(t, os.Chmod(etcDir, wantMode))

		envVictim := filepath.Join(outside, "victim-env")
		resolvVictim := filepath.Join(outside, "victim-resolv")
		hostsDangling := filepath.Join(outside, "dangling-hosts")
		require.NoError(t, os.WriteFile(envVictim, []byte("host-env"), 0o600))
		require.NoError(t, os.WriteFile(resolvVictim, []byte("host-resolv"), 0o600))
		require.NoError(t, os.Symlink(envVictim, filepath.Join(etcDir, "sandbox-init.env")))
		require.NoError(t, os.Symlink(resolvVictim, filepath.Join(etcDir, "resolv.conf")))
		require.NoError(t, os.Symlink(hostsDangling, filepath.Join(etcDir, "hosts")))

		_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{
			Envs: []corev1.EnvVar{{Name: "TENANT", Value: "x"}},
		}, t.TempDir(), mountPoint)
		require.NoError(t, err)
		require.Equal(t, "host-env", mustRead(t, envVictim))
		require.Equal(t, "host-resolv", mustRead(t, resolvVictim))
		require.NoFileExists(t, hostsDangling)

		envInfo, err := os.Lstat(filepath.Join(etcDir, "sandbox-init.env"))
		require.NoError(t, err)
		require.True(t, envInfo.Mode().IsRegular())
		require.Equal(t, os.FileMode(0o600), envInfo.Mode().Perm())
		require.Contains(t, mustRead(t, filepath.Join(etcDir, "sandbox-init.env")), "export TENANT='x'")

		resolvInfo, err := os.Lstat(filepath.Join(etcDir, "resolv.conf"))
		require.NoError(t, err)
		require.True(t, resolvInfo.Mode().IsRegular())
		require.Equal(t, os.FileMode(0o644), resolvInfo.Mode().Perm())
		require.Contains(t, mustRead(t, filepath.Join(etcDir, "resolv.conf")), "nameserver ")

		// Dangling /etc/hosts symlink is skipped rather than followed or clobbered.
		hostsInfo, err := os.Lstat(filepath.Join(etcDir, "hosts"))
		require.NoError(t, err)
		require.NotZero(t, hostsInfo.Mode()&os.ModeSymlink)

		// Existing /etc permissions are preserved.
		etcInfo, err := os.Lstat(etcDir)
		require.NoError(t, err)
		require.Equal(t, wantMode, etcInfo.Mode()&(os.ModeSetgid|os.ModePerm))

		// Hard links on /etc/sandbox-init.env and /etc/resolv.conf must not be overwritten in place.
		envLink := filepath.Join(mountPoint, "env.hardlink")
		resolvLink := filepath.Join(mountPoint, "resolv.hardlink")
		require.NoError(t, os.WriteFile(filepath.Join(etcDir, "sandbox-init.env"), []byte("stale-env"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(etcDir, "resolv.conf"), []byte("stale-resolv"), 0o644))
		require.NoError(t, os.Link(filepath.Join(etcDir, "sandbox-init.env"), envLink))
		require.NoError(t, os.Link(filepath.Join(etcDir, "resolv.conf"), resolvLink))
		_, err = injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir(), mountPoint)
		require.NoError(t, err)
		require.Equal(t, "stale-env", mustRead(t, envLink))
		require.Equal(t, "stale-resolv", mustRead(t, resolvLink))

		// Missing /etc is created inside rootfs and populated with default hosts, env, and resolv.conf.
		minimalRoot := t.TempDir()
		_, err = injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir(), minimalRoot)
		require.NoError(t, err)
		require.Contains(t, mustRead(t, filepath.Join(minimalRoot, "etc", "hosts")), "127.0.0.1 sandbox\n")
		require.Contains(t, mustRead(t, filepath.Join(minimalRoot, "etc", "resolv.conf")), "nameserver ")
		require.Contains(t, mustRead(t, filepath.Join(minimalRoot, "etc", "sandbox-init.env")), "export ENTRYPOINT=")

		// In-rootfs /etc symlink stays allowed and writes inside rootfs.
		inRoot := t.TempDir()
		altEtc := filepath.Join(inRoot, "alt-etc")
		require.NoError(t, os.MkdirAll(altEtc, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(altEtc, "hosts"), []byte("127.0.0.1 custom\n"), 0o644))
		require.NoError(t, os.Symlink("alt-etc", filepath.Join(inRoot, "etc")))
		_, err = injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, t.TempDir(), inRoot)
		require.NoError(t, err)
		require.Equal(t, "127.0.0.1 custom\n", mustRead(t, filepath.Join(altEtc, "hosts")))
		require.Contains(t, mustRead(t, filepath.Join(altEtc, "resolv.conf")), "nameserver ")
		require.Contains(t, mustRead(t, filepath.Join(altEtc, "sandbox-init.env")), "export ENTRYPOINT=")
	})
}

func TestInjectExecdAssetsValidation(t *testing.T) {
	setup := func(t *testing.T) (string, *os.Root) {
		t.Helper()
		mountPoint := t.TempDir()
		root, err := os.OpenRoot(mountPoint)
		require.NoError(t, err)
		t.Cleanup(func() { _ = root.Close() })
		require.NoError(t, ensureTrustedAssetsDir(root))
		return t.TempDir(), root
	}
	spec := apiv1alpha2.SandboxTemplateSpec{Execd: "registry.example/execd:v1"}

	t.Run("allows missing optional files when valid execd is staged", func(t *testing.T) {
		workdir, root := setup(t)
		staging := filepath.Join(workdir, "execd-root")
		require.NoError(t, os.MkdirAll(staging, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(staging, execdAssetName), []byte("elf"), 0o755))
		require.NoError(t, injectExecdAssets(spec, workdir, root))
		got, err := root.ReadFile("opt/opensandbox/execd")
		require.NoError(t, err)
		require.Equal(t, "elf", string(got))
	})

	t.Run("fails closed on missing dir, missing, empty, or symlinked staged execd", func(t *testing.T) {
		for _, kind := range []string{"missing-dir", "missing", "empty", "symlink"} {
			t.Run(kind, func(t *testing.T) {
				workdir, root := setup(t)
				if kind != "missing-dir" {
					staging := filepath.Join(workdir, "execd-root")
					require.NoError(t, os.MkdirAll(staging, 0o755))
					require.NoError(t, os.WriteFile(filepath.Join(staging, bootstrapScriptName), []byte("#!/bin/sh\n"), 0o755))
					switch kind {
					case "empty":
						require.NoError(t, os.WriteFile(filepath.Join(staging, execdAssetName), nil, 0o755))
					case "symlink":
						require.NoError(t, os.Symlink(filepath.Join(staging, bootstrapScriptName), filepath.Join(staging, execdAssetName)))
					}
				}
				require.Error(t, injectExecdAssets(spec, workdir, root))
			})
		}
	})
}

func TestExtractExecdImageWhiteoutsAndValidation(t *testing.T) {
	t.Run("extracts valid regular files and ignores unrelated entries", func(t *testing.T) {
		img := buildExecdTestImage(t, []testTarEntry{
			{name: "./execd", body: "execd-bin"},
			{name: "/bootstrap.sh", body: "#!/bin/sh\n"},
			{name: "usr/local/libexec/opensandbox-launcher", body: "launcher-bin"},
			{name: "usr/local/bin/bwrap", body: "bwrap-bin"},
			{name: "bin/sh", typeflag: tar.TypeSymlink, linkname: "/bin/busybox"},
			{name: "etc/extra", body: "ignored"},
		})
		dest := filepath.Join(t.TempDir(), "execd-root")
		require.NoError(t, extractExecdImage(img, dest))
		for name, want := range map[string]string{
			execdAssetName:      "execd-bin",
			bootstrapScriptName: "#!/bin/sh\n",
			launcherAssetName:   "launcher-bin",
			"bwrap":             "bwrap-bin",
		} {
			got, err := os.ReadFile(filepath.Join(dest, name))
			require.NoError(t, err)
			require.Equal(t, want, string(got))
			info, err := os.Stat(filepath.Join(dest, name))
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o755), info.Mode().Perm())
		}
		require.NoFileExists(t, filepath.Join(dest, prepareScriptName))
		require.NoFileExists(t, filepath.Join(dest, "extra"))
	})

	t.Run("respects explicit, ancestor, and opaque OCI whiteouts across layers", func(t *testing.T) {
		img := buildExecdTestImage(t,
			[]testTarEntry{{name: "execd", body: "execd-v1"}, {name: "bootstrap.sh", body: "boot-v1"}, {name: "usr/local/bin/bwrap", body: "bwrap-v1"}, {name: "usr/local/libexec/opensandbox-launcher", body: "launcher-v1"}},
			[]testTarEntry{{name: ".wh.bootstrap.sh"}, {name: "usr/local/libexec/opensandbox-launcher", body: "launcher-v2"}, {name: "usr/local/.wh..wh..opq"}},
		)
		dest := filepath.Join(t.TempDir(), "execd-root")
		require.NoError(t, extractExecdImage(img, dest))
		require.FileExists(t, filepath.Join(dest, execdAssetName))
		require.NoFileExists(t, filepath.Join(dest, bootstrapScriptName))
		require.NoFileExists(t, filepath.Join(dest, "bwrap"))
		gotLauncher, err := os.ReadFile(filepath.Join(dest, launcherAssetName))
		require.NoError(t, err)
		require.Equal(t, "launcher-v2", string(gotLauncher))

		whitedOut := buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "v1"}}, []testTarEntry{{name: ".wh.execd"}})
		require.ErrorContains(t, extractExecdImage(whitedOut, dest), "missing required \"/execd\" binary")
		require.NoDirExists(t, dest)

		ancWh := buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "ok"}, {name: "usr/local/bin/bwrap", body: "bwrap"}}, []testTarEntry{{name: "usr/.wh.local"}})
		require.NoError(t, extractExecdImage(ancWh, dest))
		require.NoFileExists(t, filepath.Join(dest, "bwrap"))
	})

	t.Run("resolves intra-whitelist symlink and hardlink aliases as regular files", func(t *testing.T) {
		for _, target := range []string{"bootstrap.sh", "./bootstrap.sh", "/bootstrap.sh"} {
			img := buildExecdTestImage(t, []testTarEntry{
				{name: "execd", body: "execd-bin"}, {name: "bootstrap.sh", body: "#!/bin/sh\n"},
				{name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: target},
				{name: "usr/local/bin/bwrap", typeflag: tar.TypeSymlink, linkname: "../../../execd"},
			})
			dest := filepath.Join(t.TempDir(), "out")
			require.NoError(t, extractExecdImage(img, dest))
			for file, wantBody := range map[string]string{prepareScriptName: "#!/bin/sh\n", "bwrap": "execd-bin"} {
				info, err := os.Lstat(filepath.Join(dest, file))
				require.NoError(t, err)
				require.True(t, info.Mode().IsRegular())
				got, err := os.ReadFile(filepath.Join(dest, file))
				require.NoError(t, err)
				require.Equal(t, wantBody, string(got))
			}
		}
		dest := filepath.Join(t.TempDir(), "hl")
		require.NoError(t, extractExecdImage(buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "ok"}, {name: "bootstrap.sh", body: "boot"}, {name: "prepare.sh", typeflag: tar.TypeLink, linkname: "./bootstrap.sh"}}), dest))
		got, err := os.ReadFile(filepath.Join(dest, prepareScriptName))
		require.NoError(t, err)
		require.Equal(t, "boot", string(got))
	})

	t.Run("rejects invalid asset types, bad symlinks, empty files, traversal, bad ancestors, and wrong platform", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			layers  [][]testTarEntry
			wantErr string
		}{
			{"missing execd", [][]testTarEntry{{{name: "bootstrap.sh", body: "ok"}}}, "missing required"},
			{"outside symlink", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}}}, "non-empty regular file"},
			{"escaping symlink", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: "../host"}}}, "non-empty regular file"},
			{"mid-path dotdot symlink", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "usr/local/libexec/opensandbox-launcher", body: "l"}, {name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: "usr/local/bin/../libexec/opensandbox-launcher"}}}, "non-empty regular file"},
			{"symlink cycle", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: "bootstrap.sh"}, {name: "bootstrap.sh", typeflag: tar.TypeSymlink, linkname: "prepare.sh"}}}, "invalid symlink target"},
			{"whited-out symlink target", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "bootstrap.sh", body: "b"}, {name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: "bootstrap.sh"}}, {{name: ".wh.bootstrap.sh"}}}, "invalid symlink target"},
			{"hardlink outside whitelist", [][]testTarEntry{{{name: "other", body: "ok"}, {name: "execd", typeflag: tar.TypeLink, linkname: "other"}}}, "non-empty regular file"},
			{"char device bwrap", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "usr/local/bin/bwrap", typeflag: tar.TypeChar}}}, "non-empty regular file"},
			{"fifo prepare.sh", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "prepare.sh", typeflag: tar.TypeFifo}}}, "non-empty regular file"},
			{"empty execd", [][]testTarEntry{{{name: "execd", body: ""}}}, "non-empty regular file"},
			{"empty optional file", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "bootstrap.sh", body: ""}}}, "non-empty regular file"},
			{"path traversal", [][]testTarEntry{{{name: "../execd", body: "ok"}}}, "invalid tar path"},
			{"non-regular whiteout", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: ".wh.prepare.sh", typeflag: tar.TypeSymlink, linkname: "x"}}}, "invalid whiteout"},
			{"non-empty whiteout", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: ".wh.prepare.sh", body: "x"}}}, "invalid whiteout"},
			{"non-empty opaque whiteout", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "usr/local/.wh..wh..opq", body: "x"}}}, "invalid whiteout"},
			{"symlink ancestor", [][]testTarEntry{{{name: "execd", body: "ok"}, {name: "usr/local", typeflag: tar.TypeSymlink, linkname: "/tmp"}, {name: "usr/local/bin/bwrap", body: "bwrap"}}}, "non-directory ancestor"},
			{"implied dir child", [][]testTarEntry{{{name: "execd", body: "ok"}}, {{name: "execd/sub", body: "x"}}}, "implied directory"},
			{"implied dir whiteout", [][]testTarEntry{{{name: "execd", body: "ok"}}, {{name: "execd/.wh..wh..opq"}}}, "implied directory"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				require.ErrorContains(t, extractExecdImage(buildExecdTestImage(t, tc.layers...), filepath.Join(t.TempDir(), "out")), tc.wantErr)
			})
		}

		for _, arch := range []string{"arm64", ""} {
			badImg := buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "ok"}})
			cfg, err := badImg.ConfigFile()
			require.NoError(t, err)
			cfg.Architecture = arch
			badImg, err = mutate.ConfigFile(badImg, cfg)
			require.NoError(t, err)
			require.ErrorContains(t, extractExecdImage(badImg, filepath.Join(t.TempDir(), "out")), "platform")
		}
	})

	t.Run("enforces asset, sparse logical, uncompressed, config, and entry limits", func(t *testing.T) {
		origAsset, origUncomp, origCfg, origEntries := maxExecdAssetBytes, maxExecdUncompressedBytes, maxExecdConfigBytes, maxExecdTarEntries
		t.Cleanup(func() {
			maxExecdAssetBytes, maxExecdUncompressedBytes, maxExecdConfigBytes, maxExecdTarEntries = origAsset, origUncomp, origCfg, origEntries
		})

		maxExecdAssetBytes = 8
		require.ErrorContains(t, extractExecdImage(buildExecdTestImage(t, []testTarEntry{{name: "execd", body: strings.Repeat("a", 16)}}), filepath.Join(t.TempDir(), "out")), "exceeds limit")
		maxExecdAssetBytes = origAsset

		// PAX 1.0 sparse entry declares 65536 logical bytes while occupying <4KB physical tar bytes.
		maxExecdUncompressedBytes = 8192
		require.ErrorContains(t, extractExecdImage(buildSparseExecdImage(t), filepath.Join(t.TempDir(), "out")), "exceeds limit")
		fanOutDest := filepath.Join(t.TempDir(), "fanout")
		fanOutImg := buildExecdTestImage(t, []testTarEntry{
			{name: "execd", body: strings.Repeat("a", 2048)},
			{name: "bootstrap.sh", typeflag: tar.TypeSymlink, linkname: "/execd"},
			{name: "prepare.sh", typeflag: tar.TypeSymlink, linkname: "/execd"},
			{name: "usr/local/libexec/opensandbox-launcher", typeflag: tar.TypeSymlink, linkname: "/execd"},
			{name: "usr/local/bin/bwrap", typeflag: tar.TypeSymlink, linkname: "/execd"},
		})
		require.ErrorContains(t, extractExecdImage(fanOutImg, fanOutDest), "extracted assets exceed limit")
		require.NoDirExists(t, fanOutDest)
		maxExecdUncompressedBytes = 1024
		require.ErrorContains(t, extractExecdImage(buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "ok"}, {name: "junk.bin", body: strings.Repeat("x", 2048)}}), filepath.Join(t.TempDir(), "out")), "exceeds limit")
		maxExecdUncompressedBytes = origUncomp

		maxExecdConfigBytes = 16
		require.ErrorContains(t, extractExecdImage(buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "ok"}}), filepath.Join(t.TempDir(), "out")), "exceeds limits")
		maxExecdConfigBytes = origCfg

		maxExecdTarEntries = 2
		require.ErrorContains(t, extractExecdImage(buildExecdTestImage(t, []testTarEntry{{name: "execd", body: "ok"}, {name: "a", body: "1"}, {name: "b", body: "2"}}), filepath.Join(t.TempDir(), "out")), "tar entries")
	})

	t.Run("extractExecdWithPlainHTTP fails closed over registry when execd is whited out", func(t *testing.T) {
		srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
		defer srv.Close()
		t.Setenv("DOCKER_CONFIG", t.TempDir())
		host := strings.TrimPrefix(srv.URL, "http://")

		badTag, err := name.NewTag(host + "/execd:bad")
		require.NoError(t, err)
		require.NoError(t, remote.Write(badTag, buildExecdTestImage(t,
			[]testTarEntry{{name: "execd", body: "bin"}},
			[]testTarEntry{{name: ".wh..wh..opq"}},
		)))
		require.ErrorContains(t, extractExecdWithPlainHTTP(context.Background(), badTag.String(), filepath.Join(t.TempDir(), "out"), true), "missing required")
	})

	t.Run("extractExecdWithPlainHTTP rejects oversized manifest and multi-arch index during streaming fetch", func(t *testing.T) {
		t.Setenv("DOCKER_CONFIG", t.TempDir())
		pad, childDigest := strings.Repeat(" ", int(maxExecdConfigBytes)+64), "sha256:"+strings.Repeat("a", 64)
		var childFetched atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v2/":
				w.WriteHeader(http.StatusOK)
			case "/v2/big-manifest/manifests/latest":
				w.Header().Set("Content-Type", string(types.OCIManifestSchema1))
				_, _ = w.Write([]byte(`{"schemaVersion":2,"mediaType":"` + string(types.OCIManifestSchema1) + `",`))
				w.(http.Flusher).Flush()
				_, _ = w.Write([]byte(pad + `}`))
			case "/v2/big-index/manifests/latest":
				body := `{"schemaVersion":2,"mediaType":"` + string(types.OCIImageIndex) + `","manifests":[{"mediaType":"` + string(types.OCIManifestSchema1) + `","digest":"` + childDigest + `","size":128,"platform":{"os":"linux","architecture":"amd64"}}]` + pad + `}`
				w.Header().Set("Content-Type", string(types.OCIImageIndex))
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				_, _ = w.Write([]byte(body))
			case "/v2/big-index/manifests/" + childDigest:
				childFetched.Store(true)
				w.Header().Set("Content-Type", string(types.OCIManifestSchema1))
				_, _ = w.Write([]byte(`{"schemaVersion":2,"mediaType":"` + string(types.OCIManifestSchema1) + `","config":{"mediaType":"` + string(types.OCIConfigJSON) + `","digest":"` + childDigest + `","size":2},"layers":[]}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()
		host := strings.TrimPrefix(srv.URL, "http://")

		require.ErrorContains(t, extractExecdWithPlainHTTP(context.Background(), host+"/big-manifest:latest", filepath.Join(t.TempDir(), "m"), true), "request body too large")
		require.ErrorContains(t, extractExecdWithPlainHTTP(context.Background(), host+"/big-index:latest", filepath.Join(t.TempDir(), "idx"), true), "exceeds limit")
		require.False(t, childFetched.Load(), "oversized OCI index must fail before fetching child manifest")
	})
}
