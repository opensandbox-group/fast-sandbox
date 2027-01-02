package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
)

const buildIDEnvName = "SANDBOX_TEMPLATE_BUILD_ID"

type ociBuildProgress struct {
	started      time.Time
	phaseStarted time.Time
	phase        string
}

func (p *ociBuildProgress) start(phase string) {
	p.finish(nil)
	p.phase = phase
	p.phaseStarted = time.Now()
	klog.InfoS("OCI template build stage", "phase", p.phase, "status", "started",
		"elapsedMs", p.phaseStarted.Sub(p.started).Milliseconds(), "durationMs", int64(0))
}

func (p *ociBuildProgress) finish(err error) {
	if p.phase == "" {
		return
	}
	now := time.Now()
	status := "completed"
	if err != nil {
		status = "failed"
	}
	fields := []any{
		"phase", p.phase,
		"status", status,
		"elapsedMs", now.Sub(p.started).Milliseconds(),
		"durationMs", now.Sub(p.phaseStarted).Milliseconds(),
	}
	if err != nil {
		klog.ErrorS(err, "OCI template build stage", fields...)
	} else {
		klog.InfoS("OCI template build stage", fields...)
	}
	p.phase = ""
}

func buildOCITemplate(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir, kernel string) (err error) {
	progress := ociBuildProgress{started: time.Now()}
	defer func() { progress.finish(err) }()

	progress.start("validate-output")
	destination, policy, err := validateOCIBuild(spec)
	if err != nil {
		return err
	}

	progress.start("prepare-credentials")
	authFile, err := prepareOCICredentials(spec, workdir)
	if err != nil {
		return err
	}

	progress.start("prepare-source")
	source, sourceDigest, err := prepareOCISource(ctx, spec, workdir, policy)
	if err != nil {
		return err
	}

	progress.start("inject-runtime")
	inject := filepath.Join(workdir, "inject")
	if err := os.MkdirAll(filepath.Join(inject, "etc"), 0o755); err != nil {
		return err
	}
	ca, err := injectRuntime(spec, workdir, inject)
	if err != nil {
		return err
	}

	progress.start("prepare-build")
	buildArgs, err := prepareFSBVMBuildArgs(spec, workdir, kernel, source, sourceDigest, inject, authFile, ca, policy)
	if err != nil {
		return err
	}
	if err := ensureBuildTap(); err != nil {
		return err
	}
	defer deleteBuildTap()

	progress.start("build")
	if err := runFSBVMBuild(ctx, buildArgs); err != nil {
		return err
	}

	progress.start("push")
	manifestRef, artifactDigest, err := runFSBVMPush(ctx, workdir, destination, authFile, policy.plainHTTP(destination))
	if err != nil {
		return err
	}

	progress.start("patch-annotations")
	if err := patchPodAnnotations(ctx, manifestRef, artifactDigest, apiv1alpha2.SandboxSnapshotModeFull); err != nil {
		return err
	}
	progress.finish(nil)
	klog.InfoS("OCI template build summary",
		"format", spec.Output.Format,
		"kernel", kernelVersion(kernel),
		"vcpu", spec.Machine.VCPU,
		"memory", spec.Machine.Memory,
		"rootfsSize", spec.Output.RootfsSize,
		"execd", spec.Execd != "",
		"mitmCerts", len(ca),
		"artifactDigest", artifactDigest,
		"totalMs", time.Since(progress.started).Milliseconds())
	return nil
}

func validateOCIBuild(spec apiv1alpha2.SandboxTemplateSpec) (string, builderRegistryPolicy, error) {
	if spec.Output.Format != apiv1alpha2.ArtifactFormatOverlayBD {
		return "", builderRegistryPolicy{}, fmt.Errorf("OCI templates require output.format=overlaybd")
	}
	if os.Getenv(imageTarEnv) != "" {
		return "", builderRegistryPolicy{}, fmt.Errorf("SANDBOX_TEMPLATE_IMAGE_TAR is supported only for object-store output; OCI templates require a registry source")
	}
	destination, err := ociBuildDestination(spec.Output.Publish, os.Getenv(buildIDEnvName))
	if err != nil {
		return "", builderRegistryPolicy{}, err
	}
	policy, err := loadBuilderRegistryPolicy()
	if err != nil {
		return "", builderRegistryPolicy{}, err
	}
	return destination, policy, nil
}

func prepareOCICredentials(spec apiv1alpha2.SandboxTemplateSpec, workdir string) (string, error) {
	authFile := filepath.Join(os.Getenv(publishCredentialsDirEnv), ".dockerconfigjson")
	if _, err := os.Stat(authFile); err != nil {
		return "", fmt.Errorf("OCI publishSecretRef must contain .dockerconfigjson: %w", err)
	}
	dockerDir := filepath.Join(workdir, "docker-auth")
	if err := os.MkdirAll(dockerDir, 0o700); err != nil {
		return "", err
	}
	data, err := os.ReadFile(authFile)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dockerDir, "config.json"), data, 0o600); err != nil {
		return "", err
	}
	if err := os.Setenv("DOCKER_CONFIG", dockerDir); err != nil {
		return "", err
	}
	if err := stageOCICredentials(spec, dockerDir); err != nil {
		return "", err
	}
	return authFile, nil
}

func prepareFSBVMBuildArgs(
	spec apiv1alpha2.SandboxTemplateSpec,
	workdir, kernel, source, sourceDigest, inject, authFile string,
	ca []mitmCALineage,
	policy builderRegistryPolicy,
) ([]string, error) {
	vcpuCount, memMiB, err := parseMachineResources(spec.Machine)
	if err != nil {
		return nil, err
	}
	rootfsSize := strings.TrimSpace(spec.Output.RootfsSize)
	if rootfsSize == "" {
		rootfsSize = "30Gi"
	}
	sizeQuantity, err := resource.ParseQuantity(rootfsSize)
	if err != nil || sizeQuantity.Sign() <= 0 {
		return nil, fmt.Errorf("rootfsSize must be a positive resource quantity")
	}
	pciEnabled := buildPCIEnabled(spec)
	bootArgs, err := buildGuestBootArgs(spec, pciEnabled)
	if err != nil {
		return nil, err
	}
	extraFile, err := writeOCIManifestExtra(spec, workdir, sourceDigest, ca)
	if err != nil {
		return nil, err
	}

	initPath := guestInitPath(spec)
	args := []string{
		"--firecracker", firecrackerBin,
		"--overlaybd-convertor", "/usr/local/bin/convertor",
		"--build-work-dir", filepath.Join(workdir, "builds"),
		"--build-output-dir", filepath.Join(workdir, "artifacts"),
		"build",
		"--source", source,
		"--output", "template:build",
		"--kernel", kernel,
		"--kernel-version", kernelVersion(kernel),
		"--vcpu", strconv.Itoa(vcpuCount),
		"--memory-mb", strconv.FormatInt(memMiB, 10),
		"--disk-size-gb", strconv.Itoa(artifacts.SizeGiB(sizeQuantity.Value())),
		"--inject-dir", inject,
		"--init-path", initPath,
		"--init-script-file", filepath.Join(inject, strings.TrimPrefix(initPath, "/")),
		"--boot-args", bootArgs,
		"--tap-name", buildTap,
		"--guest-mac", bakedGuestMAC,
		"--ready-pattern", readyMarker,
		"--ready-timeout", readinessTimeout(spec).String(),
		"--auth-file", authFile,
		"--guest-control-port", strconv.Itoa(guestControlPort),
		"--manifest-extra-file", extraFile,
	}
	if pciEnabled {
		args = append(args, "--enable-pci")
	}
	if policy.plainHTTP(spec.Image) {
		args = append([]string{"--plain-http"}, args...)
	}
	return args, nil
}

func writeOCIManifestExtra(spec apiv1alpha2.SandboxTemplateSpec, workdir, sourceDigest string, ca []mitmCALineage) (string, error) {
	netCfg, err := resolveBakedGuestNetwork()
	if err != nil {
		return "", err
	}
	extra := struct {
		Lineage      *artifacts.VMLineage  `json:"lineage"`
		GuestNetwork map[string]any        `json:"guestNetwork"`
		Platform     *artifacts.VMPlatform `json:"platform"`
	}{
		Lineage: &artifacts.VMLineage{Image: spec.Image, ImageDigest: sourceDigest},
		GuestNetwork: map[string]any{
			"ip":      netCfg.IP,
			"gateway": netCfg.Gateway,
			"netmask": netCfg.Netmask,
			"mtu":     netCfg.MTU,
		},
		Platform: templatePlatform(spec, ca),
	}
	raw, err := json.Marshal(extra)
	if err != nil {
		return "", err
	}
	extraFile := filepath.Join(workdir, "manifest-extra.json")
	if err := os.WriteFile(extraFile, raw, 0o600); err != nil {
		return "", err
	}
	return extraFile, nil
}

func runFSBVMBuild(ctx context.Context, args []string) error {
	cmd := exec.CommandContext(ctx, "fsb-vm", args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("fsb-vm build: %w", err)
	}
	return nil
}

func runFSBVMPush(ctx context.Context, workdir, destination, authFile string, plainHTTP bool) (string, string, error) {
	pushArgs := []string{
		"push",
		"--artifact-dir", filepath.Join(workdir, "artifacts", "template_build"),
		"--destination", destination,
		"--auth-file", authFile,
	}
	if plainHTTP {
		pushArgs = append(pushArgs, "--plain-http")
	}
	cmd := exec.CommandContext(ctx, "fsb-vm", pushArgs...)
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		return "", "", fmt.Errorf("fsb-vm push: %w", err)
	}
	var result struct {
		ManifestRef    string `json:"manifestRef"`
		ArtifactDigest string `json:"artifactDigest"`
	}
	if err := json.Unmarshal(output, &result); err != nil {
		return "", "", err
	}
	if result.ManifestRef == "" || result.ArtifactDigest == "" {
		return "", "", fmt.Errorf("fsb-vm push returned incomplete publication")
	}
	return result.ManifestRef, result.ArtifactDigest, nil
}

// Controller pins buildID in the Pod so retries reuse the same UUID; local runs get a fresh one.
func ociBuildDestination(repository, buildID string) (string, error) {
	if err := ocitemplate.ValidatePublishRepository(repository); err != nil {
		return "", err
	}
	if buildID == "" {
		buildID = uuid.NewString()
	}
	id, err := uuid.Parse(buildID)
	if err != nil {
		return "", fmt.Errorf("invalid OCI build UUID: %w", err)
	}
	return strings.TrimPrefix(repository, ocitemplate.Prefix) + ":" + id.String(), nil
}

// Rewrite the private Docker config to basic-only auth so go-containerregistry
// does not prefer identity tokens over username/password credentials.
func stageOCICredentials(spec apiv1alpha2.SandboxTemplateSpec, dockerDir string) error {
	config := struct {
		Auths map[string]authn.AuthConfig `json:"auths"`
	}{Auths: map[string]authn.AuthConfig{}}
	for _, value := range []string{spec.Image, spec.Execd, strings.TrimPrefix(spec.Output.Publish, ocitemplate.Prefix)} {
		if value == "" {
			continue
		}
		ref, err := name.ParseReference(value)
		if err != nil {
			return err
		}
		authenticator, err := authn.DefaultKeychain.Resolve(ref.Context())
		if err != nil {
			return err
		}
		credential, err := authenticator.Authorization()
		if err != nil {
			return err
		}
		basic, err := ocitemplate.BasicCredential(credential.Username, credential.Password, credential.IdentityToken)
		if err != nil {
			return fmt.Errorf("OCI credentials for %s: %w", ref.Context(), err)
		}
		if basic.Username == "" && basic.Password == "" {
			continue
		}
		config.Auths[ref.Context().String()] = authn.AuthConfig{Username: basic.Username, Password: basic.Password}
	}
	raw, err := json.Marshal(config)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dockerDir, "config.json"), raw, 0o600)
}
