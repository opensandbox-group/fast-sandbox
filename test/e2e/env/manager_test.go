package env

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type recordedCommand struct {
	dir  string
	name string
	args []string
}

type fakeRunner struct {
	outputs  map[string]string
	errs     map[string]error
	commands []recordedCommand
}

type retryRolloutRunner struct {
	calls int
}

func (r *retryRolloutRunner) Run(
	_ context.Context,
	_ string,
	_ string,
	_ ...string,
) ([]byte, error) {
	r.calls++
	if r.calls == 1 {
		return []byte("restart has already been triggered within the past second"), errors.New("exit status 1")
	}
	return nil, nil
}

func (r *fakeRunner) Run(_ context.Context, dir, name string, args ...string) ([]byte, error) {
	r.commands = append(r.commands, recordedCommand{
		dir:  dir,
		name: name,
		args: append([]string(nil), args...),
	})
	key := commandKey(name, args...)
	if err := r.errs[key]; err != nil {
		return nil, err
	}
	return []byte(r.outputs[key]), nil
}

func TestManagerEnsureBasicCreatesMissingClusterAndDeploys(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "other-cluster\n",
		},
		errs: map[string]error{},
	}

	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommand(t, runner.commands, "kind", "create", "cluster", "--name", "fsb-e2e-basic", "--image", "kindest/node:v1.27.3")
	assertCommand(t, runner.commands, "kubectl", "config", "use-context", "kind-fsb-e2e-basic")
	assertCommand(t, runner.commands, "make", "images", "COMPONENT=core")
	assertCommand(t, runner.commands, "make", "images", "COMPONENT=sandbox-action-fixture")
	assertCommand(t, runner.commands, "kind", "load", "docker-image", "fast-sandbox/controller:dev", "--name", "fsb-e2e-basic")
	assertCommand(t, runner.commands, "kind", "load", "docker-image", "fast-sandbox/sandbox-action-fixture:dev", "--name", "fsb-e2e-basic")
	assertCommand(t, runner.commands, "kubectl", "apply", "-k", "config/namespaces")
	assertCommand(t, runner.commands,
		"kubectl", "delete",
		"deployment/fast-sandbox-controller",
		"deployment/fast-sandbox-fastpath",
		"deployment/fast-sandbox-proxy",
		"daemonset/fast-sandbox-janitor",
		"service/fast-sandbox-fastpath",
		"service/fast-sandbox-proxy",
		"horizontalpodautoscaler/fast-sandbox-fastpath",
		"poddisruptionbudget/fast-sandbox-controller",
		"poddisruptionbudget/fast-sandbox-fastpath",
		"poddisruptionbudget/fast-sandbox-proxy",
		"-n", "default", "--ignore-not-found=true", "--wait=true",
	)
	assertCommand(t, runner.commands, "kubectl", "apply", "-k", "config/crd")
	assertCommand(t, runner.commands, "kubectl", "apply", "-k", "config/runtime-environments")
	assertCommand(t, runner.commands, "kubectl", "rollout", "restart", "deployment/fast-sandbox-controller", "-n", "fast-sandbox-system")
	assertCommand(t, runner.commands, "kubectl", "rollout", "status", "deployment/fast-sandbox-controller", "-n", "fast-sandbox-system", "--timeout=120s")
	assertCommand(t, runner.commands, "kubectl", "rollout", "restart", "deployment/fast-sandbox-fastpath", "-n", "fast-sandbox-system")
	assertCommand(t, runner.commands, "kubectl", "rollout", "status", "deployment/fast-sandbox-fastpath", "-n", "fast-sandbox-system", "--timeout=120s")
	assertCommand(t, runner.commands, "kubectl", "rollout", "status", "deployment/fast-sandbox-proxy", "-n", "fast-sandbox-system", "--timeout=120s")
	assertCommand(t, runner.commands, "kubectl", "rollout", "restart", "ds/fast-sandbox-janitor", "-n", "fast-sandbox-system")
	assertCommand(t, runner.commands, "kubectl", "rollout", "status", "ds/fast-sandbox-janitor", "-n", "fast-sandbox-system", "--timeout=120s")
}

func TestManagerEnsureBasicReusesExistingCluster(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
		},
		errs: map[string]error{},
	}

	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	if hasCommand(runner.commands, "kind", "create", "cluster") {
		t.Fatalf("expected existing cluster to be reused, commands: %#v", runner.commands)
	}
	assertCommand(t, runner.commands, "kubectl", "config", "use-context", "kind-fsb-e2e-basic")
}

func TestManagerEnsureReportsProgress(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
		},
		errs: map[string]error{},
	}
	var progress bytes.Buffer
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
		WithProgressWriter(&progress),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	output := progress.String()
	for _, want := range []string{
		"[environment 1/6] Checking host prerequisites...",
		"[environment 2/6] Preparing kind cluster fsb-e2e-basic...",
		"[environment 4/6] Preparing runtime container...",
		"[environment 6/6] Building and deploying Fast Sandbox...",
		"[1/27] Building core development images",
		"[10/27] Removing legacy default-namespace components",
		"[11/27] Checking alpha CRD compatibility",
		"[27/27] Waiting for NodeJanitor",
		"Environment ready: context=kind-fsb-e2e-basic",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("progress output missing %q:\n%s", want, output)
		}
	}
}

func TestManagerEnsureResetsOnlyIncompatibleAlphaCRDs(t *testing.T) {
	sandboxCRDVersionCommand := commandKey(
		"kubectl", "get", "crd", "sandboxes.sandbox.fast.io",
		"-o", "jsonpath={.status.storedVersions}",
	)
	poolCRDVersionCommand := commandKey(
		"kubectl", "get", "crd", "sandboxpools.sandbox.fast.io",
		"-o", "jsonpath={.status.storedVersions}",
	)
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
			sandboxCRDVersionCommand:              "[v1alpha1]",
			poolCRDVersionCommand:                 "[v1alpha2]",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommand(t, runner.commands,
		"kubectl", "delete", "crd", "sandboxes.sandbox.fast.io", "--wait=true")
	if hasCommand(runner.commands,
		"kubectl", "delete", "crd", "sandboxpools.sandbox.fast.io", "--wait=true") {
		t.Fatalf("v1alpha2 Pool CRD must not be reset: %#v", runner.commands)
	}
	deleteIndex := commandIndex(
		runner.commands,
		"kubectl", "delete", "crd", "sandboxes.sandbox.fast.io", "--wait=true",
	)
	applyIndex := commandIndex(runner.commands, "kubectl", "apply", "-k", "config/crd")
	if deleteIndex == -1 || applyIndex == -1 || deleteIndex > applyIndex {
		t.Fatalf("expected incompatible CRD reset before apply: %#v", runner.commands)
	}
}

func TestRolloutRestartRetriesKubectlTimestampCollision(t *testing.T) {
	runner := &retryRolloutRunner{}
	manager := &Manager{
		rootDir: "/repo",
		runner:  runner,
	}
	if err := manager.rolloutRestart(
		context.Background(),
		"deployment/fast-sandbox-proxy",
	); err != nil {
		t.Fatalf("rolloutRestart returned error: %v", err)
	}
	if runner.calls != 2 {
		t.Fatalf("rollout restart calls = %d, want 2", runner.calls)
	}
}

func TestExecRunnerStreamsAndCapturesOutput(t *testing.T) {
	var streamed bytes.Buffer
	output, err := (execRunner{}).RunStreaming(
		context.Background(),
		t.TempDir(),
		&streamed,
		"sh", "-c", "printf 'live output'",
	)
	if err != nil {
		t.Fatalf("RunStreaming returned error: %v", err)
	}
	if got, want := string(output), "live output"; got != want {
		t.Fatalf("captured output = %q, want %q", got, want)
	}
	if got, want := streamed.String(), "live output"; got != want {
		t.Fatalf("streamed output = %q, want %q", got, want)
	}
}

func TestManagerEnsureWaitsForKubeSystemBeforeDeploy(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	kubeProxyIndex := commandIndex(runner.commands, "kubectl", "rollout", "status", "ds/kube-proxy", "-n", "kube-system", "--timeout=120s")
	buildIndex := commandIndex(runner.commands, "make", "images", "COMPONENT=core")
	if kubeProxyIndex == -1 {
		t.Fatalf("missing kube-proxy rollout wait: %#v", runner.commands)
	}
	if buildIndex == -1 {
		t.Fatalf("missing docker build command: %#v", runner.commands)
	}
	if kubeProxyIndex > buildIndex {
		t.Fatalf("expected kube-system wait before deploy, commands: %#v", runner.commands)
	}
	assertCommand(t, runner.commands, "kubectl", "rollout", "status", "deployment/coredns", "-n", "kube-system", "--timeout=120s")
}

func TestManagerEnsureLoadsAlpineBaseImageBeforeDeploy(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	loadAlpineIndex := commandIndex(runner.commands, "kind", "load", "docker-image", "alpine:latest", "--name", "fsb-e2e-basic")
	applyIndex := commandIndex(runner.commands, "kubectl", "apply", "-k", "config/crd")
	if loadAlpineIndex == -1 {
		t.Fatalf("missing alpine kind load command: %#v", runner.commands)
	}
	if applyIndex == -1 {
		t.Fatalf("missing CRD apply command: %#v", runner.commands)
	}
	if loadAlpineIndex > applyIndex {
		t.Fatalf("expected alpine image load before fast-sandbox deploy, commands: %#v", runner.commands)
	}
}

func TestManagerEnsureRendersGVisorKindConfigTemplate(t *testing.T) {
	t.Setenv("GVISOR_RUNSC_BIN", "/opt/gvisor/runsc")
	t.Setenv("GVISOR_SHIM_BIN", "/opt/gvisor/containerd-shim-runsc-v1")

	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                    "other-cluster\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-gvisor-", "--format", "{{.Names}}"): "fsb-e2e-gvisor-control-plane\n",
		},
		errs: map[string]error{},
	}
	tempDir := t.TempDir()
	manager, err := NewManager(ProfileGVisor,
		WithRunner(runner),
		WithHostOS("linux"),
		WithTempDir(tempDir),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	configPath := filepath.Join(tempDir, "fsb-e2e-gvisor-kind.yaml")
	assertCommand(t, runner.commands, "kind", "create", "cluster", "--name", "fsb-e2e-gvisor", "--image", "kindest/node:v1.31.0", "--config", configPath)

	data, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read rendered config: %v", err)
	}
	rendered := string(data)
	for _, want := range []string{
		"name: fsb-e2e-gvisor",
		"image: kindest/node:v1.31.0",
		"hostPath: /opt/gvisor/runsc",
		"hostPath: /opt/gvisor/containerd-shim-runsc-v1",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered config missing %q:\n%s", want, rendered)
		}
	}
	if strings.Contains(rendered, "${") {
		t.Fatalf("rendered config still contains template variables:\n%s", rendered)
	}
}

func TestManagerDownloadsAndVerifiesGVisorBinariesWhenMissing(t *testing.T) {
	t.Setenv("HOME", "/home/test")
	t.Setenv("GVISOR_RELEASE", "20260713")
	t.Setenv("GVISOR_ARCH", "x86_64")
	runsc := "/home/test/.cache/fast-sandbox/gvisor/20260713/x86_64/runsc"
	shim := "/home/test/.cache/fast-sandbox/gvisor/20260713/x86_64/containerd-shim-runsc-v1"
	runner := &fakeRunner{
		outputs: map[string]string{},
		errs: map[string]error{
			commandKey("sh", "-c", "test -x "+runsc+" -a -x "+shim): errors.New("missing"),
		},
	}
	manager, err := NewManager(ProfileGVisor, WithRunner(runner), WithRootDir("/repo"), WithHostOS("linux"))
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}
	if err := manager.ensureGVisorHostBinaries(context.Background()); err != nil {
		t.Fatalf("ensureGVisorHostBinaries returned error: %v", err)
	}

	baseURL := "https://storage.googleapis.com/gvisor/releases/release/20260713/x86_64"
	assertCommand(t, runner.commands, "wget", "-q", "--show-progress", baseURL+"/runsc", "-O", runsc)
	assertCommand(t, runner.commands, "wget", "-q", "--show-progress", baseURL+"/containerd-shim-runsc-v1.sha512", "-O", shim+".sha512")
	assertCommandContaining(t, runner.commands, "sh -c", "sha512sum -c runsc.sha512 -c containerd-shim-runsc-v1.sha512")
	assertCommand(t, runner.commands, "chmod", "a+rx", runsc, shim)
}

func TestGVisorReleaseIsPinnedByDefault(t *testing.T) {
	t.Setenv("GVISOR_RELEASE", "")
	if got, want := gvisorRelease(), "20260714"; got != want {
		t.Fatalf("gvisor release = %q, want %q", got, want)
	}
}

func TestManagerEnsureGVisorConfiguresRuntimeOnKindNodes(t *testing.T) {
	t.Setenv("GVISOR_RUNSC_BIN", "/opt/gvisor/runsc")
	t.Setenv("GVISOR_SHIM_BIN", "/opt/gvisor/containerd-shim-runsc-v1")

	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                    "fsb-e2e-gvisor\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-gvisor-", "--format", "{{.Names}}"): "fsb-e2e-gvisor-control-plane\n",
		},
		errs: map[string]error{
			commandKey("docker", "exec", "fsb-e2e-gvisor-control-plane", "sh", "-c", gvisorRunscTomlMatchesScript()): errors.New("runsc.toml differs"),
		},
	}
	manager, err := NewManager(ProfileGVisor,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommand(t, runner.commands, "sh", "-c", "test -x /opt/gvisor/runsc")
	assertCommand(t, runner.commands, "sh", "-c", "test -x /opt/gvisor/containerd-shim-runsc-v1")
	assertCommand(t, runner.commands, "docker", "ps", "--filter", "name=fsb-e2e-gvisor-", "--format", "{{.Names}}")
	assertCommandContaining(t, runner.commands, "docker exec fsb-e2e-gvisor-control-plane sh -c", "platform = \"ptrace\"")
	assertCommand(t, runner.commands, "docker", "exec", "fsb-e2e-gvisor-control-plane", "pkill", "-HUP", "containerd")
	assertCommandContaining(t, runner.commands, "docker exec fsb-e2e-gvisor-control-plane sh -c", "ctr version")
	assertCommandContaining(t, runner.commands, "sh -c", "kubectl wait --for=condition=Available --all deployments -n kube-system")
	assertCommand(t, runner.commands, "kubectl", "apply", "-f", "test/e2e/manifests/runtimeclass/gvisor.yaml")

	runtimeClassIndex := commandIndex(runner.commands, "kubectl", "apply", "-f", "test/e2e/manifests/runtimeclass/gvisor.yaml")
	deployIndex := commandIndex(runner.commands, "kubectl", "apply", "-k", "config/crd")
	if runtimeClassIndex == -1 || deployIndex == -1 {
		t.Fatalf("missing expected apply commands: %#v", runner.commands)
	}
	if runtimeClassIndex > deployIndex {
		t.Fatalf("expected RuntimeClass to be applied before fast-sandbox deployment, commands: %#v", runner.commands)
	}
}

func TestManagerEnsureGVisorSkipsContainerdRestartWhenRunscTomlAlreadyMatches(t *testing.T) {
	t.Setenv("GVISOR_RUNSC_BIN", "/opt/gvisor/runsc")
	t.Setenv("GVISOR_SHIM_BIN", "/opt/gvisor/containerd-shim-runsc-v1")

	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                    "fsb-e2e-gvisor\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-gvisor-", "--format", "{{.Names}}"): "fsb-e2e-gvisor-control-plane\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileGVisor,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	if hasCommand(runner.commands, "docker", "exec", "fsb-e2e-gvisor-control-plane", "pkill", "-HUP", "containerd") {
		t.Fatalf("expected matching runsc.toml to skip containerd restart, commands: %#v", runner.commands)
	}
	assertCommand(t, runner.commands, "kubectl", "apply", "-f", "test/e2e/manifests/runtimeclass/gvisor.yaml")
}

func TestManagerEnsureKataInstallsRuntimeAndAppliesRuntimeClasses(t *testing.T) {
	t.Setenv("KATA_VERSION", "3.27.0")

	const node = "fsb-e2e-kata-control-plane"
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                  "fsb-e2e-kata\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-kata-", "--format", "{{.Names}}"): node + "\n",
		},
		errs: map[string]error{
			commandKey("docker", "exec", node, "bash", "-c", kataInstalledScript()):                          errors.New("kata missing"),
			commandKey("docker", "container", "inspect", kataArtifactContainerName()):                        errors.New("artifact container missing"),
			commandKey("docker", "exec", node, "bash", "-c", kataContainerdConfiguredScript(RuntimeKataClh)): errors.New("kata runtime missing"),
		},
	}
	manager, err := NewManager(ProfileKataClh,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommand(t, runner.commands, "sh", "-c", "test -e /dev/kvm")
	assertCommand(t, runner.commands, "sh", "-c", "test -e /dev/vhost-vsock")
	assertCommand(t, runner.commands, "sh", "-c", "test -e /dev/net/tun")
	assertCommand(t, runner.commands, "docker", "pull", "quay.io/kata-containers/kata-deploy:3.27.0")
	assertCommand(t, runner.commands, "docker", "create", "--name", kataArtifactContainerName(), "quay.io/kata-containers/kata-deploy:3.27.0")
	assertCommand(t, runner.commands, "sh", "-c", kataPayloadCopyScript(node))
	assertCommand(t, runner.commands, "docker", "exec", node, "bash", "-c", kataPayloadVerificationScript())
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "sandbox_cgroup_only = true")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "runtimes.kata-clh")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "systemctl restart containerd")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "ctr -n k8s.io image tag")
	assertCommand(t, runner.commands, "kubectl", "apply", "-f", "test/e2e/manifests/runtimeclass/kata.yaml")
}

func TestManagerEnsureKataFirecrackerPreparesKernelBlockfileAndLoopDevices(t *testing.T) {
	const node = "fsb-e2e-kata-control-plane"
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                  "fsb-e2e-kata\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-kata-", "--format", "{{.Names}}"): node + "\n",
		},
		errs: map[string]error{
			commandKey("docker", "exec", node, "bash", "-c", kataContainerdConfiguredScript(RuntimeKataFc)): errors.New("firecracker storage missing"),
		},
	}
	manager, err := NewManager(ProfileKataFc,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "CONFIG_VIRTIO_MMIO=y")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "configuration-fc-fast-sandbox.toml")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "truncate -s 512M")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "mknod -m 0660")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "snapshotter = \"blockfile\"")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "snapshotter.v1.blockfile")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "systemctl restart containerd")
}

func TestKataContainerdConfigIncludesDragonballRustRuntime(t *testing.T) {
	config := kataContainerdConfig()
	for _, expected := range []string{
		`runtimes.kata-dragonball`,
		`runtime_path = "/opt/kata/runtime-rs/bin/containerd-shim-kata-v2"`,
		`ConfigPath = "/opt/kata/share/defaults/kata-containers/runtime-rs/configuration-dragonball-fast-sandbox.toml"`,
	} {
		if !strings.Contains(config, expected) {
			t.Fatalf("Kata containerd config missing %q:\n%s", expected, config)
		}
	}
}

func TestManagerEnsureKataDragonballPreparesCompatibleConfig(t *testing.T) {
	const node = "fsb-e2e-kata-control-plane"
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                  "fsb-e2e-kata\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-kata-", "--format", "{{.Names}}"): node + "\n",
		},
		errs: map[string]error{
			commandKey("docker", "exec", node, "bash", "-c", kataContainerdConfiguredScript(RuntimeKataDragonball)): errors.New("dragonball compatibility config missing"),
		},
	}
	manager, err := NewManager(ProfileKataDragonball,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "configuration-dragonball-fast-sandbox.toml")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "vmlinux.container")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "static_sandbox_resource_mgmt = true")
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "default_vcpus = 2")
}

func TestKataContainerdUpgradeAddsMissingHandlersIndependently(t *testing.T) {
	script := kataConfigureContainerdScript(RuntimeKataDragonball)
	for _, runtimeName := range []RuntimeKind{RuntimeKataClh, RuntimeKataQemu, RuntimeKataFc, RuntimeKataDragonball} {
		expected := "if ! grep -q 'runtimes." + string(runtimeName) + "' /etc/containerd/config.toml; then"
		if !strings.Contains(script, expected) {
			t.Fatalf("Kata upgrade script missing independent guard for %s:\n%s", runtimeName, script)
		}
	}
	if strings.Contains(script, "if ! ("+kataBaseContainerdConfiguredScript()+")") {
		t.Fatalf("Kata upgrade must not append duplicate existing runtime tables:\n%s", script)
	}
}

func TestManagerEnsureKataSkipsInstallAndRestartWhenAlreadyConfigured(t *testing.T) {
	const node = "fsb-e2e-kata-control-plane"
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"):                                                  "fsb-e2e-kata\n",
			commandKey("docker", "ps", "--filter", "name=fsb-e2e-kata-", "--format", "{{.Names}}"): node + "\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileKataQemu,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	if hasCommand(runner.commands, "docker", "cp") {
		t.Fatalf("expected existing Kata installation to skip tarball copy, commands: %#v", runner.commands)
	}
	if hasCommand(runner.commands, "docker", "exec", node, "bash", "-c", kataRestartContainerdScript()) {
		t.Fatalf("expected existing Kata containerd config to skip restart, commands: %#v", runner.commands)
	}
	assertCommandContaining(t, runner.commands, "docker exec "+node+" bash -c", "sandbox_cgroup_only = true")
	assertCommand(t, runner.commands, "kubectl", "apply", "-f", "test/e2e/manifests/runtimeclass/kata.yaml")
}

func TestKataPayloadCopyUsesPinnedOfficialDeployImage(t *testing.T) {
	t.Setenv("KATA_VERSION", "")
	t.Setenv("KATA_DEPLOY_IMAGE", "")
	requireContains := func(value, expected string) {
		t.Helper()
		if !strings.Contains(value, expected) {
			t.Fatalf("%q does not contain %q", value, expected)
		}
	}
	requireContains(kataDeployImage(), "quay.io/kata-containers/kata-deploy:3.31.0@sha256:")
	requireContains(kataPayloadCopyScript("kind-control-plane"), kataArtifactContainerName()+":/opt/kata-artifacts/opt/kata")
	requireContains(kataPayloadCopyScript("kind-control-plane"), "kind-control-plane:/opt")
}

func TestManagerBuildFastctlInvokesGoBuild(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{},
		errs:    map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	binaryPath, err := manager.BuildFastctl(context.Background())
	if err != nil {
		t.Fatalf("BuildFastctl returned error: %v", err)
	}
	if binaryPath != "/repo/bin/fastctl" {
		t.Fatalf("binary path = %q, want /repo/bin/fastctl", binaryPath)
	}

	assertCommand(t, runner.commands, "go", "build", "-o", "/repo/bin/fastctl", "./cmd/fastctl")
}

func TestManagerEnsureRejectsNonLinuxHost(t *testing.T) {
	manager, err := NewManager(ProfileBasic, WithRunner(&fakeRunner{}), WithHostOS("darwin"))
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	err = manager.Ensure(context.Background())
	if err == nil {
		t.Fatal("expected non-Linux host error")
	}
	if !strings.Contains(err.Error(), "requires a Linux host") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestManagerPreflightUsesShellCommandLookup(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}

	assertCommand(t, runner.commands, "sh", "-c", "command -v docker")
	assertCommand(t, runner.commands, "sh", "-c", "command -v kind")
	assertCommand(t, runner.commands, "sh", "-c", "command -v kubectl")
}

func TestManagerEnsureRejectsLowInotifyInstanceLimit(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("cat", "/proc/sys/fs/inotify/max_user_instances"): "128\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	err = manager.Ensure(context.Background())
	if err == nil {
		t.Fatal("expected low inotify instance limit error")
	}
	if !strings.Contains(err.Error(), "fs.inotify.max_user_instances=128") {
		t.Fatalf("unexpected error: %v", err)
	}
	if hasCommand(runner.commands, "kind", "get", "clusters") {
		t.Fatalf("expected inotify preflight to fail before kind commands: %#v", runner.commands)
	}
}

func TestManagerEnsureWrapsCommandFailure(t *testing.T) {
	runner := &fakeRunner{
		outputs: map[string]string{},
		errs: map[string]error{
			commandKey("kind", "get", "clusters"): errors.New("kind unavailable"),
		},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}

	err = manager.Ensure(context.Background())
	if err == nil {
		t.Fatal("expected command failure")
	}
	if !strings.Contains(err.Error(), "kind get clusters") {
		t.Fatalf("expected command in error, got: %v", err)
	}
}

func TestManagerEnsureIgnoresSkipEnsureEnvVar(t *testing.T) {
	t.Setenv(skipEnsureEnvVar, "1")
	runner := &fakeRunner{
		outputs: map[string]string{
			commandKey("kind", "get", "clusters"): "fsb-e2e-basic\n",
		},
		errs: map[string]error{},
	}
	manager, err := NewManager(ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if err != nil {
		t.Fatalf("NewManager returned error: %v", err)
	}
	if err := manager.Ensure(context.Background()); err != nil {
		t.Fatalf("Ensure returned error: %v", err)
	}
	assertCommand(t, runner.commands, "make", "images", "COMPONENT=core")
	assertCommand(t, runner.commands, "kubectl", "apply", "-k", "config/crd")
}

func TestRequireSkipsProvisioningWhenConfigured(t *testing.T) {
	t.Setenv(skipEnsureEnvVar, "1")
	requiredEnvMu.Lock()
	saved := requiredEnvByProf
	requiredEnvByProf = map[Profile]*Manager{}
	requiredEnvMu.Unlock()
	t.Cleanup(func() {
		requiredEnvMu.Lock()
		requiredEnvByProf = saved
		requiredEnvMu.Unlock()
	})

	runner := &fakeRunner{
		outputs: map[string]string{},
		errs:    map[string]error{},
	}
	requireWithOptions(t, ProfileBasic,
		WithRunner(runner),
		WithRootDir("/repo"),
		WithHostOS("linux"),
	)
	if len(runner.commands) != 1 {
		t.Fatalf("expected only kubectl use-context command, got %#v", runner.commands)
	}
	assertCommand(t, runner.commands, "kubectl", "config", "use-context", "kind-fsb-e2e-basic")
}

func TestRequireCachedProfileReselectsKubeContext(t *testing.T) {
	t.Setenv(skipEnsureEnvVar, "1")
	requiredEnvMu.Lock()
	saved := requiredEnvByProf
	requiredEnvByProf = map[Profile]*Manager{}
	requiredEnvMu.Unlock()
	t.Cleanup(func() {
		requiredEnvMu.Lock()
		requiredEnvByProf = saved
		requiredEnvMu.Unlock()
	})

	runner := &fakeRunner{outputs: map[string]string{}, errs: map[string]error{}}
	opts := []Option{WithRunner(runner), WithRootDir("/repo"), WithHostOS("linux")}

	requireWithOptions(t, ProfileGVisor, opts...)
	requireWithOptions(t, ProfileBasic, opts...)
	requireWithOptions(t, ProfileGVisor, opts...)

	if len(runner.commands) != 3 {
		t.Fatalf("expected 3 context selections across interleaved Require calls, got %#v", runner.commands)
	}
	want := []string{
		commandKey("kubectl", "config", "use-context", "kind-fsb-e2e-gvisor"),
		commandKey("kubectl", "config", "use-context", "kind-fsb-e2e-basic"),
		commandKey("kubectl", "config", "use-context", "kind-fsb-e2e-gvisor"),
	}
	for i, wantCmd := range want {
		gotCmd := commandKey(runner.commands[i].name, runner.commands[i].args...)
		if gotCmd != wantCmd {
			t.Fatalf("command[%d] = %q, want %q", i, gotCmd, wantCmd)
		}
	}
}

func commandKey(name string, args ...string) string {
	return strings.Join(append([]string{name}, args...), " ")
}

func assertCommand(t *testing.T, commands []recordedCommand, name string, args ...string) {
	t.Helper()
	if !hasCommand(commands, name, args...) {
		t.Fatalf("missing command %q; got %#v", commandKey(name, args...), commands)
	}
}

func assertCommandContaining(t *testing.T, commands []recordedCommand, prefix, contains string) {
	t.Helper()
	for _, command := range commands {
		joined := commandString(command.name, command.args...)
		if strings.HasPrefix(joined, prefix) && strings.Contains(joined, contains) {
			return
		}
	}
	t.Fatalf("missing command with prefix %q containing %q; got %#v", prefix, contains, commands)
}

func hasCommand(commands []recordedCommand, name string, args ...string) bool {
	return commandIndex(commands, name, args...) != -1
}

func commandIndex(commands []recordedCommand, name string, args ...string) int {
	want := commandKey(name, args...)
	for i, command := range commands {
		if commandKey(command.name, command.args...) == want {
			return i
		}
	}
	return -1
}
