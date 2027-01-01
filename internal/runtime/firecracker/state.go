package firecracker

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	oci "github.com/opencontainers/image-spec/specs-go/v1"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
	infracontract "fast-sandbox/internal/infra/contract"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
)

// sandboxStateDir holds one directory per managed Sandbox under the runtime
// StateRoot. Layout:
//
//	<StateRoot>/sandboxes/<sandboxID>/meta.json
//	<StateRoot>/sandboxes/<sandboxID>/api.sock
//
// The directory is the durable anchor for Fastlet restart recovery.
const sandboxStateDir = "sandboxes"

// sandboxMetaName is the persisted runtime state of one Sandbox.
const sandboxMetaName = "meta.json"

// processLogName receives the firecracker process stdout/stderr of a Sandbox.
const processLogName = "firecracker.log"

// VMPhase mirrors the Firecracker machine state tracked by the driver.
type VMPhase string

const (
	PhaseStarting VMPhase = "Starting"
	PhaseRunning  VMPhase = vmRunning
	PhaseStopped  VMPhase = "Stopped"
	// PhaseFailed is a durable terminal observation. Physical resources may
	// already be reclaimed, but the identity remains until Controller ACK.
	PhaseFailed VMPhase = "runtime-failed"
)

// SandboxState is the durable per-Sandbox record stored in meta.json. It keeps
// stable runtime configuration separate from allocation state so restart
// recovery preserves both authority boundaries.
//
// When persisted through FileInstanceStore, Direct carries the complete
// directvm.InstanceRecord extension while top-level fields stay populated for
// backward-compatible readers (such as image GC and in-place Pod upgrades).
type SandboxState struct {
	BootPCIEnabled    bool                                       `json:"bootPCIEnabled,omitempty"`
	BootRecoveryError string                                     `json:"bootRecoveryError,omitempty"`
	BootMachine       *artifacts.VMMachine                       `json:"bootMachine,omitempty"`
	VMM               *firecrackervmm.Selection                  `json:"vmm,omitempty"`
	BootKernelSHA256  string                                     `json:"bootKernelSHA256,omitempty"`
	BootCompatibility *artifacts.SnapshotCompatibility           `json:"bootCompatibility,omitempty"`
	Config            fastletapi.RuntimeSandboxConfig            `json:"config"`
	Allocation        fastletapi.RuntimeAllocation               `json:"allocation"`
	Phase             VMPhase                                    `json:"phase"`
	DirtyPagesTracked bool                                       `json:"dirtyPagesTracked,omitempty"`
	DirtyBaseline     *DirtySnapshotBaseline                     `json:"dirtyBaseline,omitempty"`
	PID               int                                        `json:"pid,omitempty"`
	APIAddress        string                                     `json:"apiAddress,omitempty"`
	CreatedAt         int64                                      `json:"createdAt"`
	FailureMessage    string                                     `json:"failureMessage,omitempty"`
	InfraServices     []infracontract.ServiceEndpoint            `json:"infraServices,omitempty"`
	InfraDiagnostics  []infracontract.ComponentDiagnostic        `json:"infraDiagnostics,omitempty"`
	Volumes           []volumecontract.PersistedVolumeAttachment `json:"volumes,omitempty"`
	// StageDurations records per-stage create timing (acquire/rootfs/infra/
	// launch/configure/boot) for load bottleneck analysis.
	StageDurations map[string]time.Duration `json:"stageDurations,omitempty"`
	// Direct stores directvm.InstanceRecord fields that do not have a 1:1
	// legacy SandboxState top-level field. Nil indicates a legacy record.
	Direct *directInstanceEnvelope `json:"direct,omitempty"`
}

func (state *SandboxState) bootKernelCmdline() string {
	if state.Direct == nil || state.Direct.Prepared == nil {
		return ""
	}
	return state.Direct.Prepared.Boot.KernelCmdline
}

// directInstanceEnvelope carries directvm-specific per-attempt state alongside
// the legacy top-level SandboxState fields so Commit/Read round-trips remain
// lossless without breaking older readers of meta.json.
type directInstanceEnvelope struct {
	Attempt                    directvm.VMRef                      `json:"attempt"`
	Phase                      directvm.InstancePhase              `json:"phase"`
	Source                     directvm.ArtifactRef                `json:"source"`
	Prepared                   *directvm.PreparedBoot              `json:"prepared,omitempty"`
	SeparateDisk               *directvm.DiskAttachment            `json:"separateDisk,omitempty"`
	CgroupPath                 string                              `json:"cgroupPath,omitempty"`
	UserProcessStartedAt       time.Time                           `json:"userProcessStartedAt,omitempty"`
	UserProcessStartSource     fastletapi.UserProcessStartSource   `json:"userProcessStartSource,omitempty"`
	PendingPlatformStateImport bool                                `json:"pendingPlatformStateImport,omitempty"`
	RecoveryRequired           bool                                `json:"recoveryRequired,omitempty"`
	BootRecoveryPending        bool                                `json:"bootRecoveryPending,omitempty"`
	CaptureFenced              bool                                `json:"captureFenced,omitempty"`
	PendingCheckpointExport    *runtimecontract.CheckpointExport   `json:"pendingCheckpointExport,omitempty"`
	PausedForCheckpoint        string                              `json:"pausedForCheckpoint,omitempty"`
	PausedVolumes              []volumecontract.PausedVolumeHandle `json:"pausedVolumes,omitempty"`
	RollbackCheckpointVolumes  bool                                `json:"rollbackCheckpointVolumes,omitempty"`
	RWORecoveryAll             bool                                `json:"rwoRecoveryAll,omitempty"`
	RWORecoveryClaims          []string                            `json:"rwoRecoveryClaims,omitempty"`
	ResourcesReleased          bool                                `json:"resourcesReleased,omitempty"`
}

// DirtySnapshotBaseline tracks the live VM's KVM dirty-page epoch and the OCI
// snapfiles parent stack corresponding to the current KVM dirty bitmap.
// Every CreateSnapshot call bumps Epoch and clears Ready before invoking
// Firecracker; only a snapshot matching Epoch may re-arm Ready with its packed
// snapfiles layer stack.
type DirtySnapshotBaseline struct {
	TrackingEnabled  bool                         `json:"trackingEnabled,omitempty"`
	Epoch            uint64                       `json:"epoch,omitempty"`
	Ready            bool                         `json:"ready,omitempty"`
	Parent           *ocitemplate.SnapfilesParent `json:"parent,omitempty"`
	RemoteConfirmed  bool                         `json:"remoteConfirmed,omitempty"`
	LocalOnlyDigests []string                     `json:"localOnlyDigests,omitempty"`
	SnapshotID       string                       `json:"snapshotId,omitempty"`
}

func cloneSnapfilesParent(src *ocitemplate.SnapfilesParent) *ocitemplate.SnapfilesParent {
	if src == nil {
		return nil
	}
	copied := *src
	if src.Lowers != nil {
		copied.Lowers = append([]oci.Descriptor(nil), src.Lowers...)
	}
	return &copied
}

func cloneDirtySnapshotBaseline(src *DirtySnapshotBaseline) *DirtySnapshotBaseline {
	if src == nil {
		return nil
	}
	copied := *src
	copied.Parent = cloneSnapfilesParent(src.Parent)
	if src.LocalOnlyDigests != nil {
		copied.LocalOnlyDigests = append([]string(nil), src.LocalOnlyDigests...)
	}
	return &copied
}

// validateSandboxID rejects identities that could escape the StateRoot or
// contain characters unsafe for host paths and Firecracker ids.
func validateSandboxID(sandboxID string) error {
	if sandboxID == "" || sandboxID == "." || sandboxID == ".." {
		return fmt.Errorf("%w: invalid sandbox id %q", ErrInvalidConfig, sandboxID)
	}
	for _, character := range sandboxID {
		if !isSafeIDCharacter(character) {
			return fmt.Errorf("%w: invalid sandbox id %q", ErrInvalidConfig, sandboxID)
		}
	}
	return nil
}

// isSafeIDCharacter allows the DNS-style identifier set plus underscore and
// dot, matching what firecracker --id accepts.
func isSafeIDCharacter(character rune) bool {
	return (character >= 'a' && character <= 'z') ||
		(character >= 'A' && character <= 'Z') ||
		(character >= '0' && character <= '9') ||
		character == '-' || character == '_' || character == '.'
}

// sandboxDir returns the per-Sandbox state directory under stateRoot.
func sandboxDir(stateRoot, sandboxID string) (string, error) {
	if err := validateSandboxID(sandboxID); err != nil {
		return "", err
	}
	return filepath.Join(stateRoot, sandboxStateDir, sandboxID), nil
}

// ensureSandboxDir creates the per-Sandbox state directory.
func ensureSandboxDir(stateRoot, sandboxID string) (string, error) {
	directory, err := sandboxDir(stateRoot, sandboxID)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return "", err
	}
	return directory, nil
}

// metaPath returns the meta file path for a Sandbox state directory.
func metaPath(directory string) string {
	return filepath.Join(directory, sandboxMetaName)
}

// saveStateAtomic replaces meta.json atomically (temp + rename) without fsync
// for intermediate PhaseStarting progress records on the create hot path.
func saveStateAtomic(directory string, state *SandboxState) error {
	return writeSandboxState(directory, state, false)
}

func writeSandboxState(directory string, state *SandboxState, syncDisk bool) error {
	if state == nil {
		return fmt.Errorf("%w: sandbox state is required", ErrInvalidConfig)
	}
	payload, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(directory, ".meta-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(payload); err != nil {
		file.Close()
		return err
	}
	if syncDisk {
		if err := file.Sync(); err != nil {
			file.Close()
			return err
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), metaPath(directory)); err != nil {
		return err
	}
	if syncDisk {
		return syncCaptureDirectory(directory)
	}
	return nil
}

// loadState reads the Sandbox state; os.ErrNotExist means the Sandbox is not
// managed by this Fastlet.
func loadState(directory string) (*SandboxState, error) {
	payload, err := os.ReadFile(metaPath(directory))
	if err != nil {
		return nil, err
	}
	var state SandboxState
	if err := json.Unmarshal(payload, &state); err != nil {
		return nil, fmt.Errorf("decode sandbox state %s: %w", directory, err)
	}
	if state.Config.Identity.SandboxUID == "" || state.Phase == "" {
		return nil, fmt.Errorf("%w: incomplete sandbox state in %s", ErrInvalidConfig, directory)
	}
	return &state, nil
}

const (
	removingSandboxDirPrefix     = ".removing@"
	staleRemovingSandboxDirGrace = 5 * time.Minute
)

// removeSandboxDir atomically hides the Sandbox state directory under a
// dot-prefixed sibling tombstone before removing its contents so a crash midway
// through os.RemoveAll never leaves a half-deleted <uid> directory without
// meta.json alongside surviving rootfs files. Retries reap any leftover
// tombstones for the same sandbox ID so transient removal failures recover once
// the underlying error clears.
func removeSandboxDir(directory string) error {
	cleaned := filepath.Clean(directory)
	if directory == "" || cleaned == "." || cleaned == string(filepath.Separator) || filepath.Base(cleaned) == sandboxStateDir {
		return fmt.Errorf("%w: refusing to remove %q", ErrInvalidConfig, directory)
	}
	parent := filepath.Dir(cleaned)
	base := filepath.Base(cleaned)
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return fmt.Errorf("generate sandbox removal suffix: %w", err)
	}
	trashPath := filepath.Join(
		parent,
		fmt.Sprintf("%s%s@%s", removingSandboxDirPrefix, base, hex.EncodeToString(nonce[:])),
	)
	if err := os.Rename(cleaned, trashPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return reapRemovingSandboxDirs(parent, base)
		}
		return errors.Join(os.RemoveAll(cleaned), reapRemovingSandboxDirs(parent, base))
	}
	return reapRemovingSandboxDirs(parent, base)
}

func reapRemovingSandboxDirs(parent, sandboxID string) error {
	entries, err := os.ReadDir(parent)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	prefix := removingSandboxDirPrefix + sandboxID + "@"
	var errs []error
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}
		if rmErr := os.RemoveAll(filepath.Join(parent, entry.Name())); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			errs = append(errs, rmErr)
		}
	}
	return errors.Join(errs...)
}

// reapStaleRemovingSandboxDirs sweeps abandoned .removing@* tombstones left
// behind by a Fastlet crash between rename and os.RemoveAll after minAge has
// elapsed, avoiding races with active deletions from peer Fastlet Pods on the
// shared StateRoot.
func reapStaleRemovingSandboxDirs(stateRoot string, minAge time.Duration) {
	base := filepath.Join(stateRoot, sandboxStateDir)
	entries, err := os.ReadDir(base)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-minAge)
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), removingSandboxDirPrefix) {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			continue
		}
		if minAge > 0 && info.ModTime().After(cutoff) {
			continue
		}
		_ = os.RemoveAll(filepath.Join(base, entry.Name()))
	}
}

// listSandboxDirs returns the managed Sandbox state directories, skipping
// hidden staging/removal directories and entries that fail to parse as Sandbox IDs.
func listSandboxDirs(stateRoot string) ([]string, error) {
	base := filepath.Join(stateRoot, sandboxStateDir)
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	directories := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		if err := validateSandboxID(entry.Name()); err != nil {
			continue
		}
		directories = append(directories, filepath.Join(base, entry.Name()))
	}
	return directories, nil
}
