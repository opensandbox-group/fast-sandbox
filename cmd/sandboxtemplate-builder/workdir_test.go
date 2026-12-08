package main

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"log"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestImageWorkingDirExecution(t *testing.T) {
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("requires setsid")
	}
	for _, bootstrap := range []bool{false, true} {
		for _, test := range []struct {
			name    string
			dir     string
			missing bool
			command string
		}{
			{name: "relative command and resource", dir: "app"},
			{name: "empty keeps default cwd"},
			{name: "shell metacharacters", dir: "app space ' \" $HOME $(touch injected) `touch injected` ;\nend\n"},
			{name: "missing directory", dir: "missing", missing: true},
			{name: "default command", dir: "app", command: "default"},
			{name: "environment command", dir: "app", command: "environment"},
			{name: "empty environment command", dir: "app", command: "empty"},
		} {
			t.Run(test.name+map[bool]string{false: "/direct", true: "/bootstrap"}[bootstrap], func(t *testing.T) {
				parent := t.TempDir()
				workingDir := ""
				if test.dir != "" {
					workingDir = filepath.Join(parent, test.dir)
				}
				writeWorkdirFixture(t, parent, "default")
				if workingDir != "" && !test.missing {
					writeWorkdirFixture(t, workingDir, "image workdir")
				}
				image, err := mutate.Config(empty.Image, v1.Config{
					WorkingDir: workingDir,
					Entrypoint: []string{"/must-not-inherit"}, Cmd: []string{"/must-not-inherit"},
				})
				require.NoError(t, err)
				workdir, rootfs := t.TempDir(), t.TempDir()
				require.NoError(t, writeImageConfig(image, workdir))
				require.NoError(t, os.MkdirAll(filepath.Join(rootfs, "etc"), 0755))
				if bootstrap {
					assets := filepath.Join(workdir, "execd-root")
					require.NoError(t, os.MkdirAll(assets, 0755))
					require.NoError(t, os.WriteFile(filepath.Join(assets, bootstrapScriptName), []byte("#!/bin/sh\npwd > infra-cwd\n/bin/sh -c \"$BOOTSTRAP_CMD\"\n"), 0755))
				}
				spec := apiv1alpha2.SandboxTemplateSpec{Entrypoint: []string{"./start.sh"}, Envs: []corev1.EnvVar{{Name: "WORKLOAD_RESULT", Value: filepath.Join(parent, "result")}}}
				switch test.command {
				case "default", "empty":
					// Replace the long-running default with a cwd-sensitive command.
					bin := filepath.Join(parent, "bin")
					require.NoError(t, os.Mkdir(bin, 0755))
					require.NoError(t, os.WriteFile(filepath.Join(bin, "tail"), []byte("#!/bin/sh\n[ \"$*\" = '-f /dev/null' ] || exit 1\nexec ./start.sh\n"), 0755))
					spec.Entrypoint = nil
					spec.Envs = append(spec.Envs, corev1.EnvVar{Name: "PATH", Value: bin + ":" + os.Getenv("PATH")})
					if test.command == "empty" {
						spec.Envs = append(spec.Envs, corev1.EnvVar{Name: "ENTRYPOINT", Value: ""})
					}
				case "environment":
					spec.Entrypoint = []string{"/must-not-run"}
					spec.Envs = append(spec.Envs, corev1.EnvVar{Name: "ENTRYPOINT", Value: "./start.sh"})
				}
				_, err = injectRuntime(spec, workdir, rootfs)
				require.NoError(t, err)
				if test.missing {
					require.NoDirExists(t, workingDir, "injection must not create a guest directory on the host")
				}
				startup := injectedWorkloadStartup(t, rootfs)
				startup = strings.ReplaceAll(startup, "/etc/sandbox-init.env", shellQuote(filepath.Join(rootfs, "etc/sandbox-init.env")))
				startup = strings.ReplaceAll(startup, "/opt/opensandbox/bootstrap.sh", shellQuote(filepath.Join(rootfs, "opt/opensandbox/bootstrap.sh")))
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", startup+"\nwait\npwd\n")
				cmd.Dir = parent
				out, err := cmd.CombinedOutput()
				if test.missing {
					require.Error(t, err, "%s", out)
					require.Contains(t, string(out), "SANDBOX_STARTUP_FAILED invalid_workdir")
					require.NoFileExists(t, filepath.Join(parent, "result"))
					require.NoFileExists(t, filepath.Join(parent, "infra-cwd"))
					return
				}
				require.NoError(t, err, "%s", out)
				require.Equal(t, parent+"\n", string(out), "init must keep its own cwd")
				if test.command == "empty" && !bootstrap {
					require.NoFileExists(t, filepath.Join(parent, "result"))
					return
				}
				result, err := os.ReadFile(filepath.Join(parent, "result"))
				require.NoError(t, err)
				want := "image workdir"
				if workingDir == "" {
					want = "default"
				}
				require.Equal(t, want, string(result))
				require.NoFileExists(t, filepath.Join(parent, "injected"))
				if bootstrap {
					cwd, err := os.ReadFile(filepath.Join(parent, "infra-cwd"))
					require.NoError(t, err)
					require.Equal(t, parent+"\n", string(cwd), "bootstrap must keep its own cwd")
				}
			})
		}
	}
}

func TestImageWorkingDirSources(t *testing.T) {
	image, err := mutate.Config(empty.Image, v1.Config{WorkingDir: "/app space\n", Env: []string{"IMAGE_ENV=value"}})
	require.NoError(t, err)
	server := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(server.Close)
	tag, err := name.NewTag(strings.TrimPrefix(server.URL, "http://") + "/source:build")
	require.NoError(t, err)
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	require.NoError(t, remote.Write(tag, image))
	for _, source := range []string{"native-registry", "native-tar", "oci-registry"} {
		t.Run(source, func(t *testing.T) {
			workdir := t.TempDir()
			t.Setenv("SANDBOX_TEMPLATE_IMAGE_TAR", "")
			spec := apiv1alpha2.SandboxTemplateSpec{Image: tag.String()}
			if source == "native-tar" {
				archive := filepath.Join(workdir, "source.tar")
				require.NoError(t, tarball.WriteToFile(archive, tag, image))
				t.Setenv("SANDBOX_TEMPLATE_IMAGE_TAR", archive)
			}
			if source == "oci-registry" {
				_, _, err = prepareOverlayBDSource(context.Background(), spec, workdir, builderRegistryPolicy{})
			} else {
				_, _, err = pullOCILayout(context.Background(), spec, workdir)
			}
			require.NoError(t, err)
			workingDir, err := readImageWorkingDir(workdir)
			require.NoError(t, err)
			require.Equal(t, "/app space\n", workingDir)
			// Reusing a staging directory must not retain the previous image's cwd.
			require.NoError(t, writeImageConfig(empty.Image, workdir))
			workingDir, err = readImageWorkingDir(workdir)
			require.NoError(t, err)
			require.Empty(t, workingDir)
		})
	}
}

func TestImageWorkingDirInvalidMetadata(t *testing.T) {
	for _, value := range []string{"app", "../outside", "/app\x00suffix"} {
		t.Run(value, func(t *testing.T) {
			workdir, rootfs := t.TempDir(), t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(workdir, imageWorkingDirFileName), []byte(value), 0600))
			_, err := injectRuntime(apiv1alpha2.SandboxTemplateSpec{}, workdir, rootfs)
			require.ErrorContains(t, err, "must be an absolute guest directory without NUL bytes")
			entries, err := os.ReadDir(rootfs)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
	workdir := t.TempDir()
	value, err := readImageWorkingDir(workdir)
	require.NoError(t, err)
	require.Empty(t, value)
	require.NoError(t, os.Mkdir(filepath.Join(workdir, imageWorkingDirFileName), 0755))
	_, err = readImageWorkingDir(workdir)
	require.ErrorContains(t, err, "read "+imageWorkingDirFileName)
}

// This executes the /app image fixture in a real guest-shaped filesystem, without KVM.
func TestImageWorkingDirChroot(t *testing.T) {
	busyboxPath := os.Getenv("FSB_TEST_CHROOT_BUSYBOX")
	if busyboxPath == "" || os.Geteuid() != 0 {
		t.Skip("requires root and FSB_TEST_CHROOT_BUSYBOX pointing to a static Linux busybox")
	}
	busybox, err := os.ReadFile(busyboxPath)
	require.NoError(t, err)
	for _, bootstrap := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "bootstrap"}[bootstrap], func(t *testing.T) {
			var buf bytes.Buffer
			tw := tar.NewWriter(&buf)
			for file, payload := range map[string]string{
				"app/start.sh":     "#!/bin/sh\ncat resource.txt > /result\n",
				"app/resource.txt": "from /app",
			} {
				require.NoError(t, tw.WriteHeader(&tar.Header{Name: file, Mode: 0755, Size: int64(len(payload))}))
				_, err := tw.Write([]byte(payload))
				require.NoError(t, err)
			}
			require.NoError(t, tw.Close())
			layer, err := tarball.LayerFromReader(&buf)
			require.NoError(t, err)
			image, err := mutate.AppendLayers(empty.Image, layer)
			require.NoError(t, err)
			image, err = mutate.Config(image, v1.Config{WorkingDir: "/app"})
			require.NoError(t, err)
			workdir, rootfs := t.TempDir(), t.TempDir()
			tag, err := name.NewTag("fixture.invalid/workdir:build")
			require.NoError(t, err)
			archive := filepath.Join(workdir, "image.tar")
			require.NoError(t, tarball.WriteToFile(archive, tag, image))
			t.Setenv("SANDBOX_TEMPLATE_IMAGE_TAR", archive)
			spec := apiv1alpha2.SandboxTemplateSpec{Image: tag.String(), Entrypoint: []string{"./start.sh"}}
			_, _, err = pullOCILayout(context.Background(), spec, workdir)
			require.NoError(t, err)
			reader := mutate.Extract(image)
			defer reader.Close()
			unpack := exec.Command("tar", "-xf", "-", "-C", rootfs)
			unpack.Stdin = reader
			out, err := unpack.CombinedOutput()
			require.NoError(t, err, "%s", out)
			for _, dir := range []string{"etc", "bin", "dev"} {
				require.NoError(t, os.MkdirAll(filepath.Join(rootfs, dir), 0755))
			}
			require.NoError(t, os.WriteFile(filepath.Join(rootfs, "dev/null"), nil, 0666))
			require.NoError(t, os.WriteFile(filepath.Join(rootfs, "bin/busybox"), busybox, 0755))
			for _, applet := range []string{"sh", "cat", "setsid"} {
				require.NoError(t, os.Symlink("busybox", filepath.Join(rootfs, "bin", applet)))
			}
			if bootstrap {
				assets := filepath.Join(workdir, "execd-root")
				require.NoError(t, os.MkdirAll(assets, 0755))
				require.NoError(t, os.WriteFile(filepath.Join(assets, bootstrapScriptName), []byte("#!/bin/sh\npwd > /infra-cwd\n/bin/sh -c \"$BOOTSTRAP_CMD\"\n"), 0755))
			}
			_, err = injectRuntime(spec, workdir, rootfs)
			require.NoError(t, err)
			startup := injectedWorkloadStartup(t, rootfs)
			require.NoError(t, os.WriteFile(filepath.Join(rootfs, "startup.sh"), []byte(startup+"\nwait\npwd\n"), 0755))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "chroot", rootfs, "/bin/sh", "-eu", "/startup.sh")
			cmd.Env = []string{"PATH=/bin"}
			out, err = cmd.CombinedOutput()
			require.NoError(t, err, "%s", out)
			require.Equal(t, "/\n", string(out))
			result, err := os.ReadFile(filepath.Join(rootfs, "result"))
			require.NoError(t, err)
			require.Equal(t, "from /app", string(result))
			if bootstrap {
				cwd, err := os.ReadFile(filepath.Join(rootfs, "infra-cwd"))
				require.NoError(t, err)
				require.Equal(t, "/\n", string(cwd))
			}
		})
	}
}

func writeWorkdirFixture(t *testing.T, dir, value string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "start.sh"), []byte("#!/bin/sh\ncat resource.txt > \"$WORKLOAD_RESULT\"\n"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "resource.txt"), []byte(value), 0644))
}

// Execute the injected startup block without host mounts or the heartbeat loop.
func injectedWorkloadStartup(t *testing.T, rootfs string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(rootfs, defaultGuestInit))
	require.NoError(t, err)
	start := strings.Index(string(raw), "[ -f /etc/sandbox-init.env ]")
	end := strings.Index(string(raw), "\nselect_nc()")
	require.GreaterOrEqual(t, start, 0)
	require.Greater(t, end, start)
	return string(raw[start:end])
}
