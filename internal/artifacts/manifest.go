package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	VMManifestVersion            = 1
	VMManifestName               = "manifest.json"
	VMRootfsDrivePath            = "rootfs.dev"
	MemorySnapshotTypeFull       = "Full"
	MemorySnapshotTypeDiff       = "Diff"
	snapshotModeRootfsOnly       = "rootfsOnly"
	DisableDiffMemorySnapshotEnv = "FAST_SANDBOX_DISABLE_DIFF_MEMORY_SNAPSHOT"
)

func ParseDiffMemoryDisabled(raw string) (disabled, valid bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false, true
	}
	switch strings.ToLower(trimmed) {
	case "yes", "on":
		return true, true
	case "no", "off":
		return false, true
	}
	parsed, err := strconv.ParseBool(trimmed)
	if err != nil {
		return false, false
	}
	return parsed, true
}

func DiffMemorySnapshotEnabled(warn func(string)) bool {
	raw := os.Getenv(DisableDiffMemorySnapshotEnv)
	disabled, valid := ParseDiffMemoryDisabled(raw)
	if !valid {
		if warn != nil {
			warn(fmt.Sprintf("ignoring invalid %s=%q (expected boolean)", DisableDiffMemorySnapshotEnv, raw))
		}
		return true
	}
	return !disabled
}

// VMManifest is the shared snapshot contract for OCI and object storage.
// Platform is optional for standalone fsb-vm use. Files lists native VM
// artifacts only; platform state is described once in Platform.StateFiles.
type VMManifest struct {
	GuestControl  *VMGuestControl         `json:"guestControl,omitempty"`
	SchemaVersion int                     `json:"schemaVersion"`
	Runtime       string                  `json:"runtime"`
	Machine       VMMachine               `json:"machine"`
	Kernel        VMKernel                `json:"kernel"`
	Compatibility SnapshotCompatibility   `json:"compatibility"`
	GuestNetwork  *VMGuestNetwork         `json:"guestNetwork,omitempty"`
	Lineage       *VMLineage              `json:"lineage,omitempty"`
	Platform      *VMPlatform             `json:"platform,omitempty"`
	Files         map[string]ManifestFile `json:"files,omitempty"`

	// FreePageReporting records guest support detected for the builder's
	// configured FPR device. Nil means unrecorded, not disabled. It is
	// capture-time provenance, not a runtime switch or admission condition.
	FreePageReporting *bool             `json:"freePageReporting,omitempty"`
	MemorySnapshot    *VMMemorySnapshot `json:"memorySnapshot,omitempty"`
}

// VMMemorySnapshot records observational dump metrics; AllocatedBytes uses
// st_blocks*512 and may reflect cluster or speculative preallocation rounding.
type VMMemorySnapshot struct {
	Type           string `json:"type"`
	LogicalBytes   int64  `json:"logicalBytes"`
	AllocatedBytes int64  `json:"allocatedBytes"`
}

type VMMachine struct {
	// PCIEnabled selects VirtIO-PCI for native and OCI artifacts. Older artifacts used MMIO.
	PCIEnabled      bool   `json:"pciEnabled,omitempty"`
	VCPUCount       int    `json:"vcpuCount"`
	MemoryMiB       int64  `json:"memoryMiB"`
	RootfsSizeMiB   int64  `json:"rootfsSizeMiB"`
	RootfsDriveID   string `json:"rootfsDriveID"`
	RootfsDrivePath string `json:"rootfsDrivePath"`
}

type VMKernel struct {
	// SHA256 identifies the kernel used at cold boot, including the kernel in Full RAM state.
	SHA256  string `json:"sha256,omitempty"`
	Cmdline string `json:"cmdline,omitempty"`
	Version string `json:"version"`
}

type VMGuestNetwork struct {
	Iface   string `json:"iface"`
	MAC     string `json:"mac"`
	IP      string `json:"ip,omitempty"`
	Gateway string `json:"gateway,omitempty"`
	Netmask string `json:"netmask,omitempty"`
	MTU     int    `json:"mtu,omitempty"`
}

type VMLineage struct {
	Image       string `json:"image,omitempty"`
	ImageDigest string `json:"imageDigest,omitempty"`
	CreatedAt   string `json:"createdAt,omitempty"`
}

type CheckpointOwner struct {
	SandboxUID string `json:"sandboxUID"`
	Namespace  string `json:"namespace"`
}

// PausedVolumeHandle records the durable identity and epoch of one virtio-blk
// volume captured during a checkpoint pause and verified on restore.
type PausedVolumeHandle struct {
	ClaimName   string `json:"claimName"`
	FSUUID      string `json:"fsUuid"`
	ReadOnly    bool   `json:"readOnly,omitempty"`
	CacheType   string `json:"cacheType,omitempty"`
	VolumeEpoch uint64 `json:"volumeEpoch"`
}

type ManifestFile struct {
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"sizeBytes"`
}

type VMGuestControl struct {
	Protocol      string `json:"protocol"`
	Transport     string `json:"transport"`
	Port          uint32 `json:"port"`
	HelperVersion string `json:"helperVersion"`
}

type VMPlatform struct {
	ResourceLimits *VMResourceLimits       `json:"resourceLimits,omitempty"`
	SnapshotMode   string                  `json:"snapshotMode,omitempty"`
	Execd          string                  `json:"execd,omitempty"`
	Entrypoint     []string                `json:"entrypoint,omitempty"`
	Init           string                  `json:"init,omitempty"`
	Envs           map[string]string       `json:"envs,omitempty"`
	EgressMitmCA   *MITMCALineage          `json:"egressMitmCA,omitempty"`
	Checkpoint     *CheckpointOwner        `json:"checkpoint,omitempty"`
	PausedVolumes  []PausedVolumeHandle    `json:"pausedVolumes,omitempty"`
	StateFiles     map[string]ManifestFile `json:"stateFiles,omitempty"`
}

// VMResourceLimits records admitted quotas independently of the guest machine.
type VMResourceLimits struct {
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
}

type MITMCALineage struct {
	Certificates []CertificateFingerprint `json:"certificates"`
}

type CertificateFingerprint struct {
	CertSHA256 string `json:"certSha256"`
	SPKISHA256 string `json:"spkiSha256"`
	NotAfter   string `json:"notAfter"`
}

// DecodeVMManifest rejects unsupported versions before interpreting their
// fields. Callers that repackage a manifest retain the original JSON bytes so
// unknown optional extensions survive older readers.
func DecodeVMManifest(raw []byte) (VMManifest, error) {
	var document VMManifest
	var version struct {
		SchemaVersion int `json:"schemaVersion"`
	}
	if err := json.Unmarshal(raw, &version); err != nil {
		return document, fmt.Errorf("decode VM manifest: %w", err)
	}
	if version.SchemaVersion != VMManifestVersion {
		return document, fmt.Errorf("unsupported VM manifest schemaVersion %d (want %d); rebuild legacy templates with the matching Builder/fsb-vm", version.SchemaVersion, VMManifestVersion)
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		return document, fmt.Errorf("decode VM manifest: %w", err)
	}
	return document, document.Validate()
}

func (m VMManifest) Validate() error {
	if m.Kernel.SHA256 != "" {
		decoded, err := hex.DecodeString(m.Kernel.SHA256)
		if err != nil || len(decoded) != sha256.Size {
			return errors.New("invalid kernel.sha256")
		}
	}
	if c := m.GuestControl; c != nil {
		if c.Protocol != "fsb-freeze-v1" || c.Transport != "vsock" || c.Port == 0 || c.Port == 4294967295 || strings.TrimSpace(c.HelperVersion) == "" || len(c.HelperVersion) > 128 {
			return errors.New("unsupported guestControl capability")
		}
	}
	if m.SchemaVersion != VMManifestVersion || m.Runtime != "firecracker" {
		return fmt.Errorf("unsupported VM manifest version/runtime: %d/%q", m.SchemaVersion, m.Runtime)
	}
	if m.Machine.VCPUCount < 1 || m.Machine.MemoryMiB < 1 || m.Machine.MemoryMiB > math.MaxInt64>>20 || m.Machine.RootfsSizeMiB < 1 || m.Machine.RootfsSizeMiB > math.MaxInt64>>20 {
		return fmt.Errorf("VM manifest requires positive, representable machine sizes")
	}
	if m.Machine.RootfsDrivePath != VMRootfsDrivePath && m.Machine.RootfsDrivePath != "rootfs.img" {
		return fmt.Errorf("unsupported rootfsDrivePath %q (want %q); rebuild the template", m.Machine.RootfsDrivePath, VMRootfsDrivePath)
	}
	if m.Kernel.Version == "" || m.Compatibility.CPUArch == "" || !KnownFirecrackerVersion(m.Compatibility.FirecrackerVersion) {
		return fmt.Errorf("VM manifest requires kernel.version, compatibility.cpuArch and a known firecrackerVersion")
	}
	if err := m.validateSnapshotMode(); err != nil {
		return err
	}
	if mem := m.MemorySnapshot; mem != nil {
		if m.IsRootfsOnly() {
			return errors.New("rootfsOnly must not contain memorySnapshot")
		}
		if (mem.Type != MemorySnapshotTypeFull && mem.Type != MemorySnapshotTypeDiff) || mem.LogicalBytes < 1 || mem.AllocatedBytes < 0 || mem.AllocatedBytes > mem.LogicalBytes {
			return errors.New("invalid memorySnapshot provenance")
		}
	}
	if network := m.GuestNetwork; network != nil {
		if _, err := net.ParseMAC(network.MAC); err != nil || network.Iface == "" {
			return fmt.Errorf("guestNetwork requires an interface and valid MAC")
		}
	}
	return validateVMPlatform(m.Platform)
}

// IsRootfsOnly recognizes only the explicit mode; legacy manifests retain Full semantics.
func (m VMManifest) IsRootfsOnly() bool {
	return m.Platform != nil && m.Platform.SnapshotMode == snapshotModeRootfsOnly
}

func validateVMPlatform(platform *VMPlatform) error {
	if platform == nil {
		return nil
	}
	if platform.SnapshotMode != "" && platform.SnapshotMode != snapshotModeRootfsOnly {
		return errors.New("unsupported snapshotMode")
	}
	if owner := platform.Checkpoint; owner != nil && (strings.TrimSpace(owner.SandboxUID) == "" || strings.TrimSpace(owner.Namespace) == "") {
		return fmt.Errorf("checkpoint requires sandboxUID and namespace")
	}
	if err := validatePausedVolumes(platform); err != nil {
		return err
	}
	for name, file := range platform.StateFiles {
		if name != "policy.json" && name != "vault.json" {
			return fmt.Errorf("unsupported platform state file %q", name)
		}
		decoded, err := hex.DecodeString(file.SHA256)
		if err != nil || len(decoded) != sha256.Size || strings.ToLower(file.SHA256) != file.SHA256 || file.SizeBytes < 1 {
			return fmt.Errorf("invalid platform state file %q", name)
		}
	}
	return nil
}

func validatePausedVolumes(platform *VMPlatform) error {
	if len(platform.PausedVolumes) == 0 {
		return nil
	}
	if platform.Checkpoint == nil {
		return errors.New("pausedVolumes are only valid on checkpoint manifests")
	}
	if platform.SnapshotMode == snapshotModeRootfsOnly {
		return errors.New("pausedVolumes are not valid on rootfsOnly manifests")
	}
	seenClaims := make(map[string]struct{}, len(platform.PausedVolumes))
	for _, h := range platform.PausedVolumes {
		if strings.TrimSpace(h.ClaimName) == "" || strings.TrimSpace(h.FSUUID) == "" || h.VolumeEpoch == 0 {
			return fmt.Errorf("invalid paused volume handle %q: claimName, fsUuid, and positive volumeEpoch are required", h.ClaimName)
		}
		if _, dup := seenClaims[h.ClaimName]; dup {
			return fmt.Errorf("duplicate paused volume handle %q", h.ClaimName)
		}
		seenClaims[h.ClaimName] = struct{}{}
	}
	return nil
}

// NewVMManifest records the actual capture environment for every producer.
func NewVMManifest(machine VMMachine, kernelVersion, binary, cpuTemplate string) VMManifest {
	identity := HostCPUIdentity()
	return VMManifest{
		SchemaVersion: VMManifestVersion, Runtime: "firecracker", Machine: machine,
		Kernel:        VMKernel{Version: kernelVersion},
		Compatibility: SnapshotCompatibility{CPUArch: HostCPUArch(), Vendor: identity.Vendor, CPUFamily: identity.Family, CPUModel: identity.Model, CPUStepping: identity.Stepping, CPUModelName: identity.ModelName, CPUTemplate: cpuTemplate, FirecrackerVersion: FirecrackerVersion(binary), HostKernel: HostKernelRelease()},
	}
}

func HostCPUArch() string {
	switch runtime.GOARCH {
	case "amd64":
		return "x86_64"
	case "arm64":
		return "aarch64"
	default:
		return runtime.GOARCH
	}
}

// MarshalVMManifest validates and serializes the shared contract with two-space
// indentation and a trailing newline. Its exact bytes determine the artifact digest.
func MarshalVMManifest(document VMManifest) ([]byte, error) {
	if err := document.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// SHA256Of returns the lowercase hex SHA-256 of a byte slice.
func SHA256Of(payload []byte) string {
	digest := sha256Sum(payload)
	return digest
}

// Digest16 returns the first 16 hex characters of a manifest document's
// SHA-256: the per-build namespace of one artifact set in the store
// (<storeRoot>/<digest16>/...).
func Digest16(manifestBytes []byte) string {
	return SHA256Of(manifestBytes)[:16]
}

// FileEntry describes one artifact in a manifest: a sparse-aware sha256 and
// the logical (sparse) size. cache memoizes checksums across the manifest
// and SHA256SUMS of one artifact set; it may be nil.
func FileEntry(path string, cache map[string]string) (ManifestFile, error) {
	info, err := os.Stat(path)
	if err != nil {
		return ManifestFile{}, err
	}
	sum, err := SHA256FileCached(path, cache)
	if err != nil {
		return ManifestFile{}, err
	}
	return ManifestFile{
		SHA256:    sum,
		SizeBytes: info.Size(),
	}, nil
}

// SHA256SUMSName is the checksum manifest file of an artifact set.
const SHA256SUMSName = "SHA256SUMS"

// unknownProvenanceValue is the placeholder manifest value for host
// metadata fields (firecracker version, kernel release, CPU model) that
// cannot be detected when the artifact set is produced.
const unknownProvenanceValue = "unknown"

// WriteSHA256SUMS writes SHA256SUMS covering the given artifact set
// (relative names), reusing the memoized checksums already computed for the
// manifest. Lines are "<sha256>  <relative-path>" joined with newlines plus
// one trailing newline.
func WriteSHA256SUMS(workdir string, artifacts []string, cache map[string]string) error {
	lines := make([]string, 0, len(artifacts))
	for _, relative := range artifacts {
		sum, err := SHA256FileCached(filepath.Join(workdir, relative), cache)
		if err != nil {
			return err
		}
		lines = append(lines, sum+"  "+relative)
	}
	return os.WriteFile(filepath.Join(workdir, SHA256SUMSName), []byte(strings.Join(lines, "\n")+"\n"), 0o644) //nolint:gosec // published artifact-set member; kept world-readable like every other staged artifact file
}

// SHA256FileCached returns the checksum of path, memoized in cache.
func SHA256FileCached(path string, cache map[string]string) (string, error) {
	if cache == nil {
		cache = map[string]string{}
	}
	if sum, ok := cache[path]; ok {
		return sum, nil
	}
	sum, err := SHA256File(path)
	if err != nil {
		return "", err
	}
	cache[path] = sum
	return sum, nil
}

// ImageIndexKey derives the content-addressed index key of an image or
// template-name reference. It matches the consumer-side cache key, so a
// consumer can resolve the latest published manifest without control-plane
// coordination. The key must be byte-identical across producers and
// consumers: no normalization.
func ImageIndexKey(reference string) string {
	return SHA256Of([]byte(reference))
}

// CheckpointReference returns the canonical cache reference of a checkpoint
// artifact set. A checkpoint is instance-private: it publishes no image
// index and is never addressable as a CreateSandbox image. Producers and
// consumers (the node cache and the driver restore path) therefore agree on
// this synthetic reference derived from the immutable manifest digest, so
// the standard image cache layout keyed by imageKey(reference) is reused
// unchanged across hosts.
func CheckpointReference(artifactDigest string) string {
	return "checkpoint:sha256:" + artifactDigest
}

// ImageIndexPayload builds the image index document pointing at a published
// manifest. The image field equals the key the document is written under so
// pull-side byte matching works unchanged.
func ImageIndexPayload(image, manifestURI, artifactDigest string, now time.Time) ([]byte, error) {
	document := struct {
		Image          string `json:"image"`
		ManifestRef    string `json:"manifestRef"`
		ArtifactDigest string `json:"artifactDigest"`
		UpdatedAt      string `json:"updatedAt"`
	}{
		Image:          image,
		ManifestRef:    manifestURI,
		ArtifactDigest: artifactDigest,
		UpdatedAt:      now.UTC().Format(time.RFC3339),
	}
	return json.MarshalIndent(document, "", "  ")
}

const (
	firecrackerVersionTimeout          = 5 * time.Second
	maxFirecrackerVersionCacheCapacity = 64
)

type firecrackerBinaryKey struct {
	path      string
	dev       uint64
	ino       uint64
	size      int64
	mtimeNano int64
}

var (
	firecrackerVersionMu    sync.RWMutex
	firecrackerVersionCache = make(map[firecrackerBinaryKey]string)
)

// FirecrackerVersion reads a Firecracker binary's version (e.g. "1.16.1"),
// falling back to "unknown". Resolved versions are cached by the binary's stat
// identity so repeated manifest builds do not fork on the hot path.
func FirecrackerVersion(binary string) string {
	return firecrackerVersionWithTimeout(binary, firecrackerVersionTimeout)
}

func firecrackerVersionWithTimeout(binary string, timeout time.Duration) string {
	if strings.TrimSpace(binary) == "" {
		return unknownProvenanceValue
	}
	resolved, err := exec.LookPath(binary)
	if err != nil {
		return unknownProvenanceValue
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return unknownProvenanceValue
	}
	key, hasKey := firecrackerBinaryStatKey(resolved, info)
	if hasKey {
		firecrackerVersionMu.RLock()
		cached, ok := firecrackerVersionCache[key]
		firecrackerVersionMu.RUnlock()
		if ok {
			return cached
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	output, err := exec.CommandContext(ctx, resolved, "--version").CombinedOutput()
	if err != nil {
		return unknownProvenanceValue
	}
	version := parseFirecrackerVersion(string(output))
	if version == unknownProvenanceValue || !hasKey {
		return version
	}
	if afterInfo, statErr := os.Stat(resolved); statErr == nil {
		if afterKey, ok := firecrackerBinaryStatKey(resolved, afterInfo); ok && afterKey == key {
			firecrackerVersionMu.Lock()
			if len(firecrackerVersionCache) >= maxFirecrackerVersionCacheCapacity {
				for victim := range firecrackerVersionCache {
					delete(firecrackerVersionCache, victim)
					break
				}
			}
			firecrackerVersionCache[key] = version
			firecrackerVersionMu.Unlock()
		}
	}
	return version
}

func firecrackerBinaryStatKey(path string, info os.FileInfo) (firecrackerBinaryKey, bool) {
	key := firecrackerBinaryKey{
		path:      filepath.Clean(path),
		size:      info.Size(),
		mtimeNano: info.ModTime().UnixNano(),
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		key.dev = uint64(stat.Dev) //nolint:unconvert // int32 on darwin, uint64 on linux
		key.ino = uint64(stat.Ino) //nolint:unconvert // uint64 across platforms
	}
	return key, true
}

// parseFirecrackerVersion extracts the version from `firecracker --version`
// output ("Firecracker v1.16.1"): the first field carrying a v-prefixed
// version token. Older releases printed the bare "v" as a separate token
// with the version following; both forms parse identically.
func parseFirecrackerVersion(output string) string {
	fields := strings.Fields(output)
	for index, field := range fields {
		version, ok := strings.CutPrefix(field, "v")
		if !ok {
			continue
		}
		if version != "" {
			return version
		}
		if index+1 < len(fields) {
			return strings.TrimPrefix(fields[index+1], "v")
		}
	}
	return unknownProvenanceValue
}

// HostKernelRelease returns the host kernel release (uname -r).
func HostKernelRelease() string {
	output, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return unknownProvenanceValue
	}
	return strings.TrimSpace(string(output))
}

// CPU vendors as they appear in /proc/cpuinfo vendor_id.
const (
	VendorGenuineIntel = "GenuineIntel"
	VendorAuthenticAMD = "AuthenticAMD"
)

// CPUIdentity is the host's CPUID identity from /proc/cpuinfo (the model
// name is display-only).
type CPUIdentity struct {
	Vendor    string `json:"vendor"`
	Family    int    `json:"cpuFamily"`
	Model     int    `json:"cpuModel"`
	Stepping  int    `json:"cpuStepping"`
	ModelName string `json:"cpuModelName"`
}

// HostCPUIdentity returns the CPU identity of the first /proc/cpuinfo
// processor.
func HostCPUIdentity() CPUIdentity {
	payload, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return CPUIdentity{Vendor: unknownProvenanceValue}
	}
	return parseCPUIdentity(payload)
}

// parseCPUIdentity parses the first processor block of /proc/cpuinfo
// content; unparsable fields stay 0 / "unknown".
func parseCPUIdentity(payload []byte) CPUIdentity {
	state := cpuIdentityParseState{
		identity: CPUIdentity{Vendor: unknownProvenanceValue},
	}
	for _, line := range strings.Split(string(payload), "\n") {
		if strings.TrimSpace(line) == "" {
			if state.seenAny {
				break
			}
			continue
		}
		name, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		if state.consumeField(strings.TrimSpace(name), strings.TrimSpace(value)) {
			break
		}
	}
	return state.identity
}

type cpuIdentityParseState struct {
	identity     CPUIdentity
	seenAny      bool
	seenFamily   bool
	seenModel    bool
	seenStepping bool
}

func (s *cpuIdentityParseState) consumeField(name, value string) (stop bool) {
	switch name {
	case "processor":
		if s.seenAny {
			return true
		}
		s.seenAny = true
	case "vendor_id":
		s.seenAny = true
		if s.identity.Vendor == unknownProvenanceValue && value != "" {
			s.identity.Vendor = value
		}
	case "cpu family":
		parseOnceCPUInt(&s.identity.Family, &s.seenFamily, &s.seenAny, value)
	case "model":
		parseOnceCPUInt(&s.identity.Model, &s.seenModel, &s.seenAny, value)
	case "stepping":
		parseOnceCPUInt(&s.identity.Stepping, &s.seenStepping, &s.seenAny, value)
	case "model name":
		s.seenAny = true
		if s.identity.ModelName == "" {
			s.identity.ModelName = value
		}
	}
	return false
}

func parseOnceCPUInt(dst *int, seenField, seenAny *bool, value string) {
	if *seenField {
		return
	}
	if parsed, err := strconv.Atoi(value); err == nil {
		*dst = parsed
		*seenField = true
		*seenAny = true
	}
}

// SnapshotCompatibility mirrors the manifest compatibility block. Zero
// Vendor and CPUTemplate means a pre-structured (legacy) manifest.
type SnapshotCompatibility struct {
	CPUArch            string `json:"cpuArch,omitempty"`
	Vendor             string `json:"vendor"`
	CPUFamily          int    `json:"cpuFamily"`
	CPUModel           int    `json:"cpuModel"`
	CPUStepping        int    `json:"cpuStepping"`
	CPUModelName       string `json:"cpuModelName"`
	CPUTemplate        string `json:"cpuTemplate"`
	FirecrackerVersion string `json:"firecrackerVersion"`
	HostKernel         string `json:"hostKernel"`
}

// Snapshot CPU template tiers — the manifest cpuTemplate vocabulary.
const (
	CPUTemplateT2   = "T2"
	CPUTemplateT2A  = "T2A"
	CPUTemplateNone = "none"
)

// KnownFirecrackerVersion reports whether the version is a resolved value
// rather than the unknown sentinel.
func KnownFirecrackerVersion(version string) bool {
	return version != "" && version != unknownProvenanceValue
}

// fms is one allowlist entry: an exact vendor/family/model/stepping
// identity.
type fms struct {
	vendor   string
	family   int
	model    int
	stepping int
}

func (m fms) String() string {
	return fmt.Sprintf("%s family %d model %d stepping %d", m.vendor, m.family, m.model, m.stepping)
}

// cpuTemplateAllowlists pins, per Firecracker release, the CPUs each static
// template permits (mirrors upstream static_cpu_templates).
var cpuTemplateAllowlists = map[string]map[string][]fms{
	"1.16.1": {
		CPUTemplateT2: {
			{vendor: VendorGenuineIntel, family: 6, model: 85, stepping: 4},  // Skylake-SP
			{vendor: VendorGenuineIntel, family: 6, model: 85, stepping: 7},  // Cascade Lake-SP
			{vendor: VendorGenuineIntel, family: 6, model: 106, stepping: 6}, // Ice Lake-SP
		},
		CPUTemplateT2A: {
			{vendor: VendorAuthenticAMD, family: 25, model: 1, stepping: 1}, // EPYC Milan
		},
	},
	// T2 and T2A are unchanged between upstream v1.16.1 and v1.17.0.
	"1.17.0": {
		CPUTemplateT2: {
			{vendor: VendorGenuineIntel, family: 6, model: 85, stepping: 4},  // Skylake-SP
			{vendor: VendorGenuineIntel, family: 6, model: 85, stepping: 7},  // Cascade Lake-SP
			{vendor: VendorGenuineIntel, family: 6, model: 106, stepping: 6}, // Ice Lake-SP
		},
		CPUTemplateT2A: {
			{vendor: VendorAuthenticAMD, family: 25, model: 1, stepping: 1}, // EPYC Milan
		},
	},
}

// CompatibilityCPUTemplate reports which template tier the identity
// supports under the given Firecracker version: "T2", "T2A", or "none"
// (only identity-matched unmasked snapshots). An unknown version yields
// "none".
func CompatibilityCPUTemplate(version string, identity CPUIdentity) string {
	entry := fms{vendor: identity.Vendor, family: identity.Family, model: identity.Model, stepping: identity.Stepping}
	for template, allowlist := range cpuTemplateAllowlists[version] {
		for _, candidate := range allowlist {
			if candidate == entry {
				return template
			}
		}
	}
	return CPUTemplateNone
}

// CPUIdentityLabel renders the identity for a node scheduling label
// ("vendor-family-model"; with CPUSteppingLabel, the none-tier match key);
// empty when the vendor is unknown.
func CPUIdentityLabel(identity CPUIdentity) string {
	if identity.Vendor == "" || identity.Vendor == unknownProvenanceValue {
		return ""
	}
	return fmt.Sprintf("%s-%d-%d", identity.Vendor, identity.Family, identity.Model)
}

// CPUSteppingLabel renders the stepping for a node scheduling label (the
// decimal stepping, which none-tier restore admission matches exactly);
// empty when the vendor is unknown, as for CPUIdentityLabel.
func CPUSteppingLabel(identity CPUIdentity) string {
	if identity.Vendor == "" || identity.Vendor == unknownProvenanceValue {
		return ""
	}
	return strconv.Itoa(identity.Stepping)
}

// Admission errors from MatchRestoreCompatibility: legacy is admitted with
// a warning by the caller, the rest reject the restore.
var (
	ErrLegacyCompatibility        = errors.New("manifest carries no structured compatibility")
	ErrFirecrackerVersionMismatch = errors.New("firecracker version mismatch")
	ErrUnknownCPUTemplate         = errors.New("unknown cpu template")
	ErrCPUIncompatible            = errors.New("snapshot CPU incompatible with this node")
)

// MatchRestoreCompatibility decides whether a node may restore a snapshot
// with the given compatibility block:
//
//   - "T2"/"T2A": node CPU must be in that template's per-version allowlist
//     (the mask normalizes the guest CPUID, so build-host identity does not
//     matter);
//   - "none": node vendor/family/model/stepping must equal the snapshot
//     identity (exact FMS — steppings within one model can differ in CPUID
//     features); an unresolved identity on either side fails closed;
//   - legacy block: ErrLegacyCompatibility, the caller may admit with a
//     warning.
//
// Manifest and node Firecracker versions must be equal in every tier.
func MatchRestoreCompatibility(compat SnapshotCompatibility, local CPUIdentity, localFirecrackerVersion string) error {
	if compat.CPUTemplate == "" && compat.Vendor == "" {
		return ErrLegacyCompatibility
	}
	if compat.FirecrackerVersion != localFirecrackerVersion {
		return fmt.Errorf("%w: snapshot built with %q, node runs %q", ErrFirecrackerVersionMismatch, compat.FirecrackerVersion, localFirecrackerVersion)
	}
	switch compat.CPUTemplate {
	case CPUTemplateT2, CPUTemplateT2A:
		allowlist, ok := cpuTemplateAllowlists[compat.FirecrackerVersion][compat.CPUTemplate]
		if !ok {
			return fmt.Errorf("%w: %q has no %q allowlist row", ErrUnknownCPUTemplate, compat.FirecrackerVersion, compat.CPUTemplate)
		}
		localFMS := fms{vendor: local.Vendor, family: local.Family, model: local.Model, stepping: local.Stepping}
		for _, entry := range allowlist {
			if entry == localFMS {
				return nil
			}
		}
		return fmt.Errorf("%w: template %q permits %v, node is %s", ErrCPUIncompatible, compat.CPUTemplate, allowlist, localFMS)
	case "", CPUTemplateNone:
		// Exact FMS equality: steppings within one model can differ in CPUID
		// features (Skylake-SP vs Cascade Lake-SP AVX512_VNNI), and an
		// unresolved identity on either side must fail closed rather than
		// match vacuously.
		if compat.Vendor == "" || compat.Vendor == unknownProvenanceValue || local.Vendor == "" || local.Vendor == unknownProvenanceValue {
			return fmt.Errorf("%w: unresolved CPU identity (snapshot vendor %q, node vendor %q)", ErrCPUIncompatible, compat.Vendor, local.Vendor)
		}
		if compat.Vendor == local.Vendor && compat.CPUFamily == local.Family && compat.CPUModel == local.Model && compat.CPUStepping == local.Stepping {
			return nil
		}
		return fmt.Errorf("%w: unmasked snapshot identity is %s family %d model %d stepping %d, node is %s family %d model %d stepping %d",
			ErrCPUIncompatible, compat.Vendor, compat.CPUFamily, compat.CPUModel, compat.CPUStepping, local.Vendor, local.Family, local.Model, local.Stepping)
	default:
		return fmt.Errorf("%w: %q", ErrUnknownCPUTemplate, compat.CPUTemplate)
	}
}

// SizeGiB rounds a byte size up to whole GiB, minimum one. It matches the
// builder's machine.rootfs convention ("<N>Gi" of the rounded artifact size).
func SizeGiB(sizeBytes int64) int {
	gib := (sizeBytes + (1 << 30) - 1) >> 30
	if gib < 1 {
		return 1
	}
	return int(gib)
}

func sha256Sum(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

func (m VMManifest) validateSnapshotMode() error {
	if m.IsRootfsOnly() {
		if strings.TrimSpace(m.Kernel.Cmdline) == "" || strings.ContainsAny(m.Kernel.Cmdline, "\x00\n\r") {
			return errors.New("rootfsOnly requires a valid kernel.cmdline")
		}
		if m.Platform.Checkpoint != nil {
			return errors.New("rootfsOnly is a template, not a checkpoint")
		}
		if m.Compatibility.CPUArch != "x86_64" && m.Compatibility.CPUArch != "aarch64" {
			return errors.New("unsupported rootfsOnly CPU architecture")
		}
		for _, name := range []string{"vmstate.snap", "memory.snap"} {
			if _, ok := m.Files[name]; ok {
				return errors.New("rootfsOnly must not contain VM state or RAM")
			}
		}
	} else {
		switch m.Compatibility.CPUTemplate {
		case CPUTemplateNone:
			if m.Compatibility.Vendor == "" || m.Compatibility.Vendor == unknownProvenanceValue || m.Compatibility.CPUFamily < 1 || m.Compatibility.CPUModel < 1 || m.Compatibility.CPUStepping < 0 {
				return fmt.Errorf("unmasked VM manifest requires a resolved CPU identity")
			}
		case CPUTemplateT2, CPUTemplateT2A:
			if len(cpuTemplateAllowlists[m.Compatibility.FirecrackerVersion][m.Compatibility.CPUTemplate]) == 0 {
				return fmt.Errorf("unsupported CPU template/version %s/%s", m.Compatibility.CPUTemplate, m.Compatibility.FirecrackerVersion)
			}
		default:
			return fmt.Errorf("unsupported cpuTemplate %q", m.Compatibility.CPUTemplate)
		}
	}
	return nil
}
