package firecracker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/overlaybdenv"
	"fast-sandbox/internal/overlaybdtemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	overlaybdEnabled                  = "true"
	overlaybdPrewarmTimeout           = 30 * time.Second
	fsbLocalArtifactUnavailableMarker = "local artifact unavailable"
)

func validateOverlayBDSupport(image string) error {
	if !strings.HasPrefix(image, overlaybdtemplate.Prefix) {
		return nil
	}
	switch overlaybdenv.Get("FAST_SANDBOX_OVERLAYBD_ENABLED", "") {
	case overlaybdEnabled:
	case "", "false":
		return fmt.Errorf("%w: OverlayBD templates and checkpoints require FAST_SANDBOX_OVERLAYBD_ENABLED=true", ErrInvalidConfig)
	default:
		return fmt.Errorf("%w: FAST_SANDBOX_OVERLAYBD_ENABLED must be true or false", ErrInvalidConfig)
	}
	switch strings.TrimSpace(overlaybdenv.Get("FAST_SANDBOX_OVERLAYBD_PLAIN_HTTP", "")) {
	case "", "false", "0", overlaybdEnabled, "1":
	default:
		return fmt.Errorf("%w: FAST_SANDBOX_OVERLAYBD_PLAIN_HTTP must be true or false", ErrInvalidConfig)
	}
	return nil
}

func validateOverlayBDReference(image string) error {
	ref, err := registry.ParseReference(strings.TrimPrefix(image, overlaybdtemplate.Prefix))
	if err != nil || ref.Reference == "" {
		return fmt.Errorf("%w: OverlayBD template requires a registry reference with a tag or digest", ErrInvalidConfig)
	}
	return nil
}

// overlaybdRoot separates Pod-private backing files while the daemon/cache are shared.
func (d *Driver) overlaybdRoot() string {
	return overlaybdRootForPod(d.config.StateRoot, d.podUID)
}

func overlaybdRootForPod(stateRoot, podUID string) string {
	root := filepath.Join(stateRoot, "oci")
	if podUID != "" {
		root = filepath.Join(root, "pods", podUID)
	}
	return root
}

// overlaybdPlainHTTP reports whether the registries speak plain HTTP; it flows
// into fsb-vm (ORAS pulls and repoBlobUrl) and OverlayBD publication.
func overlaybdPlainHTTP() bool {
	value := strings.TrimSpace(overlaybdenv.Get("FAST_SANDBOX_OVERLAYBD_PLAIN_HTTP", ""))
	return value == "1" || strings.EqualFold(value, "true")
}

func (d *Driver) fsbArgs() []string {
	return d.fsbArgsWithPlainHTTP(overlaybdPlainHTTP())
}

func (d *Driver) fsbArgsWithPlainHTTP(plainHTTP bool) []string {
	return buildFSBArgs(d.config.StateRoot, d.overlaybdRoot(), d.config.VMMDir, d.config.BinaryPath, plainHTTP)
}

func buildFSBArgs(stateRoot, overlaybdRoot, vmmDir, binaryPath string, plainHTTP bool) []string {
	tools := filepath.Join(runtimecatalog.OverlayBDToolsDir, "current", "bin")
	if resolved, err := filepath.EvalSymlinks(tools); err == nil {
		tools = resolved
	}
	args := []string{
		"--state-dir", filepath.Join(overlaybdRoot, "sandboxes"),
		"--manifest-cache-dir", filepath.Join(stateRoot, "oci/manifest-cache"),
		"--blob-cache-dir", filepath.Join(stateRoot, "oci/blobs"),
		"--runtime-dir", filepath.Join(overlaybdRoot, "runtime"),
		"--build-work-dir", filepath.Join(overlaybdRoot, "builds"),
		"--build-output-dir", filepath.Join(overlaybdRoot, "artifacts"),
		"--ublkd-socket", filepath.Join(runtimecatalog.OverlayBDSocketDir, "ublkd.sock"),
		"--cred-file", filepath.Join(runtimecatalog.OverlayBDSocketDir, "cred.json"),
		"--reject-credential-conflicts",
		"--overlaybd-create", filepath.Join(tools, "overlaybd-create"),
		"--overlaybd-commit", filepath.Join(tools, "overlaybd-commit"),
		"--overlaybd-merge", filepath.Join(tools, "overlaybd-merge"),
		"--overlaybd-resize", filepath.Join(tools, "overlaybd-resize"),
	}
	if vmmDir != "" {
		args = append(args, "--vmm-dir", vmmDir)
	} else {
		args = append(args, "--firecracker", binaryPath)
	}
	if plainHTTP {
		args = append(args, "--plain-http")
	}
	for _, entry := range []struct {
		env  string
		flag string
	}{
		{"FAST_SANDBOX_OVERLAYBD_BLOB_CACHE_SIZE_BYTES", "--blob-cache-max-bytes"},
		{"FAST_SANDBOX_OVERLAYBD_SNAPFILES_COMMIT_BS", "--overlaybd-snapfiles-commit-bs"},
		{"FAST_SANDBOX_OVERLAYBD_ROOTFS_COMMIT_BS", "--overlaybd-rootfs-commit-bs"},
		{"FAST_SANDBOX_OVERLAYBD_COMMIT_THREADS", "--overlaybd-commit-threads"},
	} {
		if value := strings.TrimSpace(overlaybdenv.Get(entry.env, "")); value != "" {
			args = append(args, entry.flag, value)
		}
	}
	return args
}

func defaultRegistryProvider() registryconfig.Provider {
	registryPath := os.Getenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH")
	if registryPath == "" {
		registryPath = registryconfig.MountPath
	}
	return registryconfig.NewFileProvider(registryPath)
}

type overlaybdTemplateInvocation struct {
	args       []string
	input      []byte
	credential registryconfig.Credential
}

func (d *Driver) overlaybdTemplateInput(image, id string) (overlaybdTemplateInvocation, error) {
	return buildOverlayBDTemplateInput(d.config.StateRoot, d.overlaybdRoot(), d.config.VMMDir, d.config.BinaryPath, image, id, nil)
}

func marshalRegistryDockerAuth(key, username, password string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"auths": map[string]any{
			key: map[string]string{
				"username": username,
				"password": password,
			},
		},
	})
}

func buildOverlayBDTemplateInput(stateRoot, overlaybdRoot, vmmDir, binaryPath, image, id string, provider registryconfig.Provider) (overlaybdTemplateInvocation, error) {
	if err := validateOverlayBDReference(image); err != nil {
		return overlaybdTemplateInvocation{}, err
	}
	if provider == nil {
		provider = defaultRegistryProvider()
	}
	credential, _, err := provider.Credentials(strings.TrimPrefix(image, overlaybdtemplate.Prefix))
	if err != nil {
		return overlaybdTemplateInvocation{}, fmt.Errorf("load Pool registry credentials: %w", err)
	}
	if _, err := overlaybdtemplate.BasicCredential(credential.Username, credential.Password, credential.IdentityToken); err != nil {
		return overlaybdTemplateInvocation{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	key := credential.Host
	if credential.RepositoryPrefix != "" {
		key += "/" + strings.Trim(credential.RepositoryPrefix, "/")
	}
	auth, err := marshalRegistryDockerAuth(key, credential.Username, credential.Password)
	if err != nil {
		return overlaybdTemplateInvocation{}, err
	}
	document := map[string]any{"template": map[string]any{"reference": image, "auth": map[string]string{"dockerAuth": string(auth)}}}
	if id != "" {
		document["sandbox_id"] = id
	}
	raw, err := json.Marshal(document)
	if err != nil {
		return overlaybdTemplateInvocation{}, err
	}
	return overlaybdTemplateInvocation{
		args:       buildFSBArgs(stateRoot, overlaybdRoot, vmmDir, binaryPath, overlaybdPlainHTTP() || credential.PlainHTTP),
		input:      raw,
		credential: credential,
	}, nil
}

func (d *Driver) prewarmOverlayBD(ctx context.Context, image string) error {
	ctx, cancel := context.WithTimeout(ctx, overlaybdPrewarmTimeout)
	defer cancel()
	invocation, err := d.overlaybdTemplateInput(image, "")
	if err != nil {
		return fmt.Errorf("configure OverlayBD prewarm: %w", err)
	}
	cmd := exec.CommandContext(ctx, "fsb-vm", append(invocation.args, "prewarm")...)
	cmd.Stdin = bytes.NewReader(invocation.input)
	output, err := cmd.CombinedOutput()
	return overlaybdPrewarmError(ctx, err, output, invocation.credential)
}

func overlaybdPrewarmError(ctx context.Context, err error, output []byte, credential registryconfig.Credential) error {
	if err == nil {
		return nil
	}
	if cause := ctx.Err(); cause != nil {
		err = cause
	}
	detail := redactOverlayBDRegistryCredential(strings.TrimSpace(string(output)), credential)
	if detail != "" {
		return fmt.Errorf("prewarm OverlayBD template: %w: %s", err, detail)
	}
	return fmt.Errorf("prewarm OverlayBD template: %w", err)
}

func redactOverlayBDRegistryCredential(message string, credential registryconfig.Credential) string {
	var secrets []string
	for _, value := range []string{credential.Username, credential.Password, credential.IdentityToken} {
		if value == "" {
			continue
		}
		jsonValue, _ := json.Marshal(value)
		jsonString := string(jsonValue[1 : len(jsonValue)-1])
		nested, _ := json.Marshal(jsonString)
		goString := strconv.Quote(value)
		secrets = append(secrets, value, url.QueryEscape(value), url.PathEscape(value),
			jsonString, string(nested[1:len(nested)-1]), goString[1:len(goString)-1])
	}
	if credential.Username != "" || credential.Password != "" {
		basic := base64.StdEncoding.EncodeToString([]byte(credential.Username + ":" + credential.Password))
		secrets = append(secrets, strings.TrimRight(basic, "="), basic)
	}
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	replacements := make([]string, 0, 2*len(secrets))
	for _, secret := range secrets {
		replacements = append(replacements, secret, "[redacted]")
	}
	return strings.NewReplacer(replacements...).Replace(message)
}

func (d *Driver) attachOverlayBDInNamespace(ctx context.Context, id, image string, localOnly bool, namespace string) (rootfs, vmstate, memory string, resultErr error) {
	invocation, err := d.overlaybdTemplateInput(image, id)
	if err != nil {
		return "", "", "", err
	}
	dir := filepath.Join(d.overlaybdRoot(), "inputs")
	if err = os.MkdirAll(dir, 0700); err != nil {
		return "", "", "", err
	}
	file := filepath.Join(dir, id+".json")
	if err = os.WriteFile(file, invocation.input, 0600); err != nil {
		return "", "", "", err
	}
	defer os.Remove(file)
	home := filepath.Join(d.overlaybdRoot(), "sandboxes", id)
	if _, err = os.Stat(home); !errors.Is(err, os.ErrNotExist) {
		return "", "", "", fmt.Errorf("OverlayBD sandbox home already exists or is inaccessible: %s", home)
	}
	// fsb-vm rolls back normal failures. Retry teardown if it retained resources,
	// or if attachment succeeded but reading the resulting state fails.
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, d.releaseOverlayBD(context.Background(), id))
		}
	}()
	args := append(invocation.args, "create", "--prepare-only")
	if localOnly {
		args = append(args, "--local-manifest-only")
		if namespace != "" {
			args = append(args, "--namespace", namespace)
		}
	}
	args = append(args, "-f", file)
	output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput()
	if err != nil {
		if localOnly && strings.Contains(string(output), fsbLocalArtifactUnavailableMarker) {
			detail := redactOverlayBDRegistryCredential(strings.TrimSpace(string(output)), invocation.credential)
			return "", "", "", fmt.Errorf("%w: %w: %s", runtimecontract.ErrLocalArtifactUnavailable, err, detail)
		}
		return "", "", "", fmt.Errorf("attach OverlayBD template: %w: %s", err, output)
	}
	if trimmed := strings.TrimSpace(string(output)); trimmed != "" {
		klog.V(2).InfoS("firecracker oci cli timing", "sandboxID", id, "output", trimmed)
	}
	var state struct {
		Rootfs struct {
			Path string `json:"dev_path"`
		} `json:"rootfs_device"`
	}
	raw, err := os.ReadFile(filepath.Join(home, "state.json"))
	if err != nil {
		return "", "", "", err
	}
	if err = json.Unmarshal(raw, &state); err != nil {
		return "", "", "", err
	}
	if state.Rootfs.Path == "" {
		return "", "", "", fmt.Errorf("OverlayBD attachment state has no rootfs device")
	}
	return state.Rootfs.Path, filepath.Join(home, "mnt/vmstate.bin"), filepath.Join(home, "mnt/memfile"), nil
}

// Platform metadata comes from the prepared files, backed by the OCI config
// for single-image RootfsOnly artifacts or snapfiles for legacy pairs.
type overlaybdRestoreMetadata = artifacts.VMManifest

type overlaybdAttachment struct {
	vmm                     *firecrackervmm.Selection
	rootfs, vmstate, memory string
	metadata                overlaybdRestoreMetadata
	duration                time.Duration
}

func (d *Driver) prepareOverlayBDRestore(ctx context.Context, directory, reference string, config *fastletapi.RuntimeSandboxConfig) (attachment overlaybdAttachment, resultErr error) {
	started := time.Now()
	ctx, span := observability.Start(ctx, "fastlet.firecracker.overlaybd.prepare")
	defer func() {
		attachment.duration = time.Since(started)
		observability.End(span, resultErr)
	}()
	id := config.Identity.SandboxUID
	// Record ownership before CLI side effects for crash recovery.
	if err := saveStateAtomic(directory, &SandboxState{Config: *config, Phase: PhaseStarting}); err != nil {
		return attachment, err
	}
	var err error
	attachment.rootfs, attachment.vmstate, attachment.memory, err = d.attachOverlayBDInNamespace(ctx, id, reference, config.Desired.LocalOnly, config.Identity.Namespace)
	if err != nil {
		return attachment, err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, d.releaseOverlayBD(context.Background(), id))
		}
	}()
	attachment.metadata, err = readPreparedOverlayBDMetadata(d.overlaybdRoot(), id)
	if err != nil {
		return attachment, err
	}
	metadata := attachment.metadata
	attachment.vmm, err = d.preparedVMM(ctx, id, metadata)
	if err != nil {
		return attachment, err
	}

	if err := validateOverlayBDResumeOwner(metadata, config); err != nil {
		return attachment, err
	}
	hasMachine := metadata.Machine.VCPUCount > 0 && metadata.Machine.MemoryMiB > 0
	if config.Desired.RootfsBootDigest == "" {
		if err := validateRestoreMachine(config.Limits, d.config, metadata.Machine, hasMachine); err != nil {
			return attachment, err
		}
	}
	if metadata.IsRootfsOnly() {
		if err := checkRootfsBootCompatibility(metadata, d.selectionVersion(attachment.vmm)); err != nil {
			return attachment, err
		}
	} else {
		if err := checkRestoreCompatibility(metadata.Compatibility, artifacts.HostCPUIdentity(), d.selectionVersion(attachment.vmm), reference); err != nil {
			return attachment, err
		}
	}
	return attachment, nil
}

func readPreparedOverlayBDMetadata(overlaybdRoot, id string) (overlaybdRestoreMetadata, error) {
	var metadata overlaybdRestoreMetadata
	raw, err := readPreparedOverlayBDManifest(overlaybdRoot, id)
	if err != nil {
		return metadata, err
	}
	metadata, err = artifacts.DecodeVMManifest(raw)
	if err != nil {
		return metadata, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if err := requireStaticGuestNetwork(metadata.GuestNetwork); err != nil {
		return metadata, err
	}
	// Pair resolution authenticates checkpoint ownership through the OCI
	// manifest. The embedded platform manifest must agree before admission.
	stateRaw, err := os.ReadFile(filepath.Join(overlaybdRoot, "sandboxes", id, "state.json"))
	if err != nil {
		return metadata, err
	}
	var state struct {
		Metadata             json.RawMessage `json:"template_metadata"`
		RootfsMetadataSHA256 string          `json:"rootfs_metadata_sha256"`
	}
	if err := json.Unmarshal(stateRaw, &state); err != nil {
		return metadata, err
	}
	if state.RootfsMetadataSHA256 != "" {
		if !metadata.IsRootfsOnly() || artifacts.SHA256Of(raw) != state.RootfsMetadataSHA256 {
			return metadata, fmt.Errorf("%w: prepared RootfsOnly VM manifest disagrees with OverlayBD metadata", ErrInvalidConfig)
		}
		return metadata, nil
	}
	pair, err := overlaybdtemplate.Decode(state.Metadata)
	if err != nil || pair == nil || pair.Metadata != nil {
		return metadata, fmt.Errorf("%w: fsb-vm prepared state has no valid OCI artifact", ErrInvalidConfig)
	}
	var envelope struct {
		Checkpoint *artifacts.CheckpointOwner `json:"checkpoint"`
	}
	if err := json.Unmarshal(state.Metadata, &envelope); err != nil {
		return metadata, err
	}
	owner := envelope.Checkpoint
	var embedded *artifacts.CheckpointOwner
	if metadata.Platform != nil {
		embedded = metadata.Platform.Checkpoint
	}
	if (owner == nil) != (embedded == nil) || (owner != nil && *owner != *embedded) {
		return metadata, fmt.Errorf("%w: snapfiles checkpoint owner disagrees with OCI manifest", ErrInvalidConfig)
	}
	return metadata, nil
}

func readPreparedOverlayBDManifest(overlaybdRoot, id string) ([]byte, error) {
	return os.ReadFile(filepath.Join(overlaybdRoot, "sandboxes", id, "mnt", snapshotManifestName))
}
func (d *Driver) releaseOverlayBD(ctx context.Context, id string) error {
	home := filepath.Join(d.overlaybdRoot(), "sandboxes", id)
	if _, err := os.Stat(home); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	args := append(d.fsbArgs(), "delete", id)
	output, err := exec.CommandContext(ctx, "fsb-vm", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("release OverlayBD template devices: %w: %s", err, output)
	}
	return nil
}
func (d *Driver) prepareOverlayBDInstance(id, directory, rootfs, vmstate, memory string) (string, string, string, error) {
	if d.config.JailerPath == "" {
		if err := os.Symlink(rootfs, filepath.Join(directory, rootfsDeviceName)); err != nil {
			return "", "", "", err
		}
		return rootfs, "", filepath.Join(directory, "api.sock"), nil
	}
	root := jailerRoot(filepath.Join(d.config.StateRoot, jailerChrootBaseDir), filepath.Base(d.config.BinaryPath), truncatedSandboxID(id))
	if err := os.MkdirAll(filepath.Join(root, jailerChrootSnapshotsDir), 0750); err != nil {
		return "", "", "", err
	}
	for _, entry := range []struct{ source, target string }{{rootfs, rootfsDeviceName}, {vmstate, filepath.Join(jailerChrootSnapshotsDir, vmstateSnapshotName)}, {memory, filepath.Join(jailerChrootSnapshotsDir, memorySnapshotName)}} {
		target := filepath.Join(root, entry.target)
		file, err := os.OpenFile(target, os.O_CREATE|os.O_RDWR, 0640)
		if err != nil {
			return "", "", "", err
		}
		file.Close()
		if err = bindMount(entry.source, target); err != nil {
			return "", "", "", err
		}
	}
	d.prepareSnapshotSpill(root)
	return filepath.Join(root, rootfsDeviceName), root, filepath.Join(root, "api.sock"), nil
}
