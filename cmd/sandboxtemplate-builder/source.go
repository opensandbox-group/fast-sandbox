package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/overlaybdtemplate"
	"fast-sandbox/internal/registryconfig"
)

const (
	registryConfigFileEnv   = "SANDBOX_TEMPLATE_REGISTRY_CONFIG"
	imageEnvFileName        = "image-config.env"
	imageWorkingDirFileName = "image-config.workdir"

	execdAssetName      = "execd"
	bootstrapScriptName = "bootstrap.sh"
	prepareScriptName   = "prepare.sh"
	// execd trusts opensandbox-launcher only at /opt/opensandbox/opensandbox-launcher.
	launcherAssetName = "opensandbox-launcher"
	bwrapAssetName    = "bwrap"
)

type execdAsset struct {
	imagePath string
	destName  string
}

var (
	// Pin platform so multi-arch indices always resolve to the Firecracker target.
	linuxAMD64 = v1.Platform{OS: "linux", Architecture: "amd64"}

	execdAssets = []execdAsset{
		{execdAssetName, execdAssetName},
		{bootstrapScriptName, bootstrapScriptName},
		{prepareScriptName, prepareScriptName},
		{"usr/local/libexec/opensandbox-launcher", launcherAssetName},
		{"usr/local/bin/bwrap", bwrapAssetName},
	}
)

type builderRegistryPolicy struct {
	config registryconfig.Config
}

func loadBuilderRegistryPolicy() (builderRegistryPolicy, error) {
	var policy builderRegistryPolicy
	if path := strings.TrimSpace(os.Getenv(registryConfigFileEnv)); path != "" {
		cfg, err := registryconfig.LoadConfig(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return policy, fmt.Errorf("load registry config %s: %w", path, err)
		}
		policy.config = cfg
	}
	return policy, nil
}

func (p builderRegistryPolicy) plainHTTP(reference string) bool {
	if strings.TrimSpace(reference) == "" {
		return false
	}
	rule, found := p.config.Match(strings.TrimPrefix(reference, overlaybdtemplate.Prefix))
	return found && rule.PlainHTTP
}

func parseOverlayBDReference(reference string, plainHTTP bool) (name.Reference, error) {
	if plainHTTP {
		return name.ParseReference(reference, name.Insecure)
	}
	return name.ParseReference(reference)
}

func fetchRemoteImage(ctx context.Context, rawRef string, policy builderRegistryPolicy) (name.Reference, *remote.Descriptor, v1.Image, error) {
	ref, err := parseOverlayBDReference(rawRef, policy.plainHTTP(rawRef))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("parse image %q: %w", rawRef, err)
	}
	descriptor, err := remote.Get(ref, remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain), remote.WithPlatform(linuxAMD64))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("pull %q: %w", rawRef, err)
	}
	image, err := descriptor.Image()
	if err != nil {
		return nil, nil, nil, err
	}
	return ref, descriptor, image, nil
}

func writeImageConfig(image v1.Image, workdir string) error {
	config, err := image.ConfigFile()
	if err != nil {
		return fmt.Errorf("read image config: %w", err)
	}
	if err := os.WriteFile(filepath.Join(workdir, imageEnvFileName),
		[]byte(strings.Join(config.Config.Env, "\n")+"\n"), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", imageEnvFileName, err)
	}
	if err := os.WriteFile(filepath.Join(workdir, imageWorkingDirFileName),
		[]byte(config.Config.WorkingDir), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", imageWorkingDirFileName, err)
	}
	return nil
}

func stageSourceMetadata(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, image v1.Image, workdir string, policy builderRegistryPolicy) error {
	if err := writeImageConfig(image, workdir); err != nil {
		return err
	}
	if spec.Execd != "" {
		return extractExecdWithPlainHTTP(ctx, spec.Execd, filepath.Join(workdir, "execd-root"), policy.plainHTTP(spec.Execd))
	}
	return nil
}

func pullOCILayout(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir string) (string, string, error) {
	policy, err := loadBuilderRegistryPolicy()
	if err != nil {
		return "", "", err
	}
	var (
		image  v1.Image
		digest string
		source string
	)
	if tarPath := os.Getenv(imageTarEnv); tarPath != "" {
		source = "tarball"
		image, err = tarball.ImageFromPath(tarPath, nil)
		if err != nil {
			return "", "", fmt.Errorf("load image tarball: %w", err)
		}
		sum, err := image.Digest()
		if err != nil {
			return "", "", err
		}
		digest = sum.String()
	} else {
		source = "registry"
		_, descriptor, remoteImg, err := fetchRemoteImage(ctx, spec.Image, policy)
		if err != nil {
			return "", "", err
		}
		image = remoteImg
		digest = descriptor.Digest.String()
	}
	if err := writeOCILayout(image, workdir); err != nil {
		return "", "", err
	}
	if err := stageSourceMetadata(ctx, spec, image, workdir, policy); err != nil {
		return "", "", err
	}
	return digest, source, nil
}

// prepareOverlayBDSource reads only source metadata so fsb-vm pulls layers directly
// from the pinned platform digest without staging a local OCI layout.
func prepareOverlayBDSource(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir string, policy builderRegistryPolicy) (string, string, error) {
	ref, _, image, err := fetchRemoteImage(ctx, spec.Image, policy)
	if err != nil {
		return "", "", err
	}
	sum, err := image.Digest()
	if err != nil {
		return "", "", err
	}
	if err := stageSourceMetadata(ctx, spec, image, workdir, policy); err != nil {
		return "", "", err
	}
	return ref.Context().Digest(sum.String()).Name(), sum.String(), nil
}

func writeOCILayout(image v1.Image, workdir string) error {
	index := mutate.AppendManifests(empty.Index, mutate.IndexAddendum{Add: image})
	layoutDir := filepath.Join(workdir, "oci-layout")
	if err := os.RemoveAll(layoutDir); err != nil {
		return err
	}
	if _, err := layout.Write(layoutDir, index); err != nil {
		return fmt.Errorf("write OCI layout: %w", err)
	}
	return nil
}
