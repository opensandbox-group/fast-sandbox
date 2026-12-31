// Command sandboxtemplate-builder builds and publishes Firecracker golden
// images from a SandboxTemplate spec (native object-store or OverlayBD OCI).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/componentlog"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
)

const (
	specEnv                  = "SANDBOX_TEMPLATE_SPEC"
	workDirEnv               = "SANDBOX_TEMPLATE_WORKDIR"
	pciEnv                   = "FSB_PCI_ENABLED"
	nativePCIEnv             = "FSB_NATIVE_PCI_ENABLED"
	defaultWorkdir           = "/build"
	publishCredentialsDirEnv = "SANDBOX_TEMPLATE_PUBLISH_SECRET_DIR"
	allowNoPublishEnv        = "SANDBOX_TEMPLATE_ALLOW_NO_PUBLISH"
	imageTarEnv              = "SANDBOX_TEMPLATE_IMAGE_TAR"
	manifestRefAnnotation    = "sandbox.fast.io/manifest-ref"
	digestAnnotation         = "sandbox.fast.io/artifact-digest"

	// Firecracker MAX_SUPPORTED_VCPUS limit.
	firecrackerMaxVCPUs = 32
	minMemoryMiB        = 128
	defaultMemoryMiB    = 2048
)

var firecrackerBin = "firecracker"

func buildPCIEnabled(spec apiv1alpha2.SandboxTemplateSpec) bool {
	if os.Getenv(pciEnv) == "1" {
		return true
	}
	// Existing native-only deployments must not opt OCI builds into PCI.
	return os.Getenv(nativePCIEnv) == "1" && spec.Output.Format == apiv1alpha2.ArtifactFormatNative &&
		!strings.HasPrefix(spec.Output.Publish, ocitemplate.Prefix)
}

func selectBuildVMM(ctx context.Context) error {
	if binary := os.Getenv("FAST_SANDBOX_SELECTED_FIRECRACKER"); binary != "" {
		firecrackerBin = binary
		return nil
	}
	directory := os.Getenv("FAST_SANDBOX_VMM_DIR")
	if directory == "" {
		return nil
	}
	selected, err := firecrackervmm.Resolve(ctx, directory, os.Getenv("FAST_SANDBOX_FIRECRACKER_VERSION"), false)
	if err != nil {
		return err
	}
	firecrackerBin = selected.BinaryPath
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if stageArgs, ok := snapshotStageArgs(os.Args); ok {
		if err := runSnapshotStage(ctx, stageArgs); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, "snapshot stage failed:", err)
			os.Exit(1)
		}
		return
	}
	componentlog.InitFlags(nil)
	flag.Parse()
	closeLogs, err := componentlog.Configure("sandboxtemplate-builder")
	if err != nil {
		klog.ErrorS(err, "configure component logging")
		klog.Flush()
		os.Exit(1)
	}
	defer closeLogs()
	if err := run(ctx); err != nil {
		klog.ErrorS(err, "sandbox template build failed")
		klog.Flush()
		os.Exit(1)
	}
}

func snapshotStageArgs(args []string) ([]string, bool) {
	if len(args) > 0 && filepath.Base(args[0]) == "sandbox-snapshot-stage" {
		return args[1:], true
	}
	if len(args) > 1 && args[1] == "snapshot-stage" {
		return args[2:], true
	}
	return nil, false
}

func run(ctx context.Context) error {
	if err := selectBuildVMM(ctx); err != nil {
		return err
	}
	spec, workdir, err := loadSpecAndWorkdir()
	if err != nil {
		return err
	}
	isOCI := strings.HasPrefix(spec.Output.Publish, ocitemplate.Prefix)
	if !isOCI && spec.Output.Format != apiv1alpha2.ArtifactFormatNative {
		return fmt.Errorf("object-store templates require output.format=native; overlaybd requires output.publish=oci://...")
	}
	if isOCI && spec.Output.Mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		return errors.New("RootfsOnly template builds require native object storage")
	}
	kernel, err := resolveKernel(spec.Kernel)
	if err != nil {
		return err
	}
	pipeline := "native"
	if isOCI {
		pipeline = "oci"
	}
	klog.InfoS("sandbox template build started",
		"pipeline", pipeline,
		"format", spec.Output.Format,
		"mode", effectiveSnapshotMode(spec.Output.Mode),
		"image", spec.Image,
		"kernel", kernelVersion(kernel),
		"vcpu", spec.Machine.VCPU,
		"memory", spec.Machine.Memory,
		"rootfsSize", spec.Output.RootfsSize,
		"vmm", filepath.Base(firecrackerBin),
		"execd", spec.Execd != "",
		"mitmCA", spec.EgressMITMCertificate != nil,
		"publishConfigured", spec.Output.Publish != "")
	if isOCI {
		return buildOCITemplate(ctx, spec, workdir, kernel)
	}
	return buildNativeTemplate(ctx, spec, workdir, kernel)
}

func effectiveSnapshotMode(mode apiv1alpha2.SandboxSnapshotMode) apiv1alpha2.SandboxSnapshotMode {
	if mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		return mode
	}
	return apiv1alpha2.SandboxSnapshotModeFull
}

func loadSpec() (apiv1alpha2.SandboxTemplateSpec, error) {
	payload := os.Getenv(specEnv)
	if payload == "" {
		return apiv1alpha2.SandboxTemplateSpec{}, errors.New("SANDBOX_TEMPLATE_SPEC is required")
	}
	var spec apiv1alpha2.SandboxTemplateSpec
	if err := json.Unmarshal([]byte(payload), &spec); err != nil {
		return apiv1alpha2.SandboxTemplateSpec{}, fmt.Errorf("parse template spec: %w", err)
	}
	return spec, nil
}

func resolveWorkdir() string {
	if dir := os.Getenv(workDirEnv); dir != "" {
		return dir
	}
	return defaultWorkdir
}

func loadSpecAndWorkdir() (apiv1alpha2.SandboxTemplateSpec, string, error) {
	spec, err := loadSpec()
	if err != nil {
		return apiv1alpha2.SandboxTemplateSpec{}, "", err
	}
	workdir := resolveWorkdir()
	if err := os.MkdirAll(workdir, 0o750); err != nil {
		return apiv1alpha2.SandboxTemplateSpec{}, "", err
	}
	return spec, workdir, nil
}

func parseMachineResources(machine apiv1alpha2.MachineSpec) (int, int64, error) {
	vcpuCount, err := parseVCPUs(machine.VCPU)
	if err != nil {
		return 0, 0, err
	}
	memMiB, err := parseMemoryMiB(machine.Memory)
	if err != nil {
		return 0, 0, err
	}
	return vcpuCount, memMiB, nil
}

func parseVCPUs(quantity string) (int, error) {
	if quantity == "" {
		return 1, nil
	}
	parsed, err := resource.ParseQuantity(quantity)
	if err != nil {
		return 0, fmt.Errorf("invalid vcpu quantity %q: %w", quantity, err)
	}
	cores := parsed.Value()
	if cores < 1 || cores > firecrackerMaxVCPUs {
		return 0, fmt.Errorf("vcpu quantity %q out of range [1,%d]", quantity, firecrackerMaxVCPUs)
	}
	return int(cores), nil
}

func parseMemoryMiB(quantity string) (int64, error) {
	if quantity == "" {
		return defaultMemoryMiB, nil
	}
	parsed, err := resource.ParseQuantity(quantity)
	if err != nil {
		return 0, fmt.Errorf("invalid memory quantity %q: %w", quantity, err)
	}
	miB := (parsed.Value() + (1 << 20) - 1) >> 20
	if miB < minMemoryMiB {
		return minMemoryMiB, nil
	}
	return miB, nil
}

func runCmd(name string, args ...string) error {
	return runCmdContext(context.Background(), name, args...)
}

func runCmdContext(ctx context.Context, name string, args ...string) error {
	if output, err := exec.CommandContext(ctx, name, args...).CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

// patchPodAnnotations uses a merge patch on annotations only so it never races
// kubelet's status updates; standalone non-cluster runs skip it.
func patchPodAnnotations(ctx context.Context, manifestRef, digest string, mode apiv1alpha2.SandboxSnapshotMode) error {
	config, err := rest.InClusterConfig()
	if err != nil {
		klog.V(2).InfoS("skipping pod annotation update (not running in a cluster)", "err", err)
		return nil
	}
	clientSet, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		namespace = serviceAccountNamespace()
	}
	name := os.Getenv("POD_NAME")
	if name == "" {
		return errors.New("POD_NAME is required to report build results")
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{
				apiv1alpha2.SandboxTemplateArtifactModeAnnotation: string(mode),
				manifestRefAnnotation:                             manifestRef,
				digestAnnotation:                                  digest,
			},
		},
	})
	if err != nil {
		return err
	}
	_, err = clientSet.CoreV1().Pods(namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

func serviceAccountNamespace() string {
	return parseServiceAccountNamespace(os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"))
}

func parseServiceAccountNamespace(payload []byte, err error) string {
	if err != nil {
		return "default"
	}
	if ns := strings.TrimSpace(string(payload)); ns != "" {
		return ns
	}
	return "default"
}
