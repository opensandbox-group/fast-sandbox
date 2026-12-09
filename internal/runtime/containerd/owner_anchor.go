package containerd

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// ownerAnchorPhase is the durable lifecycle stage of one Sandbox attempt's
// UID-keyed resources. Creating is committed before the first external side
// effect (network slot acquisition); Active commits the acquired allocation
// before container creation; Deleting marks a requested teardown and survives
// until every UID-keyed resource is verified gone.
type ownerAnchorPhase string

const (
	ownerAnchorPhaseCreating ownerAnchorPhase = "Creating"
	ownerAnchorPhaseActive   ownerAnchorPhase = "Active"
	ownerAnchorPhaseDeleting ownerAnchorPhase = "Deleting"
)

const ownerAnchorVersion = 1

// defaultOwnerAnchorRoot lives inside the network state root because that
// directory is the only host-backed mount every containerd profile receives
// today (the shared catalog's fast-sandbox-network HostPath), so anchors
// survive a Fastlet Pod restart without changing any profile hash. The
// network FileStateStore reads only top-level *.json files of its own
// <StateRoot>/<podUID> directory, so this sibling subtree cannot collide.
// Deployments that override FAST_SANDBOX_NETWORK_STATE_ROOT must override
// BackendConfig.OwnerAnchorRoot to stay on the mounted path.
const defaultOwnerAnchorRoot = "/run/fast-sandbox/network/owner-anchors"

// ownerAnchor is the durable ownership record of one Sandbox attempt's
// UID-keyed runtime resources (containerd container/snapshot, residual
// process, pod cgroup, Infra instances, and the bound network slot).
type ownerAnchor struct {
	Version    int                          `json:"version"`
	Phase      ownerAnchorPhase             `json:"phase"`
	Identity   fastletapi.SandboxIdentity   `json:"identity"`
	Allocation fastletapi.RuntimeAllocation `json:"allocation,omitempty"`
}

type ownerAnchorStore struct {
	root          string
	fastletPodUID string
}

// scopeDir isolates anchors per Fastlet Pod incarnation sharing a host state
// directory: an anchor from a retired Pod must never fence a newer one.
func (s *ownerAnchorStore) scopeDir() string {
	if s.fastletPodUID == "" {
		return "default"
	}
	return s.fastletPodUID
}

func (s *ownerAnchorStore) anchorPath(sandboxUID string) (string, error) {
	if !safeAnchorSegment(sandboxUID) {
		return "", fmt.Errorf("sandbox UID %q is not a valid owner anchor file name", sandboxUID)
	}
	return filepath.Join(s.root, s.scopeDir(), sandboxUID+".json"), nil
}

func safeAnchorSegment(value string) bool {
	if value == "" || value == "." || value == ".." {
		return false
	}
	return !strings.ContainsRune(value, os.PathSeparator) && !strings.ContainsRune(value, '/')
}

func (s *ownerAnchorStore) load(sandboxUID string) (*ownerAnchor, error) {
	path, err := s.anchorPath(sandboxUID)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil //nolint:nilnil // an absent anchor is a valid read, not an observation failure
	}
	if err != nil {
		return nil, fmt.Errorf("read owner anchor for sandbox %q: %w", sandboxUID, err)
	}
	var anchor ownerAnchor
	if err := json.Unmarshal(data, &anchor); err != nil {
		return nil, fmt.Errorf("parse owner anchor %q: %w", path, err)
	}
	if anchor.Version != ownerAnchorVersion {
		return nil, fmt.Errorf("owner anchor %q has unsupported version %d", path, anchor.Version)
	}
	if anchor.Identity.SandboxUID != sandboxUID {
		return nil, fmt.Errorf("owner anchor %q records sandbox %q", path, anchor.Identity.SandboxUID)
	}
	return &anchor, nil
}

func (s *ownerAnchorStore) save(anchor *ownerAnchor) error {
	path, err := s.anchorPath(anchor.Identity.SandboxUID)
	if err != nil {
		return err
	}
	data, err := json.Marshal(anchor)
	if err != nil {
		return fmt.Errorf("encode owner anchor for sandbox %q: %w", anchor.Identity.SandboxUID, err)
	}
	return atomicWriteFile(path, data, 0600)
}

func (s *ownerAnchorStore) remove(sandboxUID string) error {
	path, err := s.anchorPath(sandboxUID)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove owner anchor for sandbox %q: %w", sandboxUID, err)
	}
	return nil
}

// list reads every anchor in the Fastlet Pod scope. One unreadable or corrupt
// record fails the whole listing: recovery must not run destructive slot
// reconciliation while ownership evidence is incomplete.
func (s *ownerAnchorStore) list() ([]*ownerAnchor, error) {
	dir := filepath.Join(s.root, s.scopeDir())
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list owner anchors: %w", err)
	}
	anchors := make([]*ownerAnchor, 0, len(entries))
	for _, entry := range entries {
		// .partial-* files are staging leftovers of an interrupted atomic
		// write; rename never committed them, so they carry no ownership.
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") || strings.HasPrefix(entry.Name(), ".partial-") {
			continue
		}
		anchor, err := s.load(strings.TrimSuffix(entry.Name(), ".json"))
		if err != nil {
			return nil, err
		}
		anchors = append(anchors, anchor)
	}
	return anchors, nil
}

// atomicWriteFile replaces path through a fsynced temp file and rename so a
// crash never leaves a half-written anchor that fail-closed recovery would
// have to treat as corruption.
func atomicWriteFile(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("create owner anchor directory: %w", err)
	}
	temp, err := os.CreateTemp(dir, ".partial-*")
	if err != nil {
		return fmt.Errorf("stage owner anchor: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return fmt.Errorf("write owner anchor: %w", err)
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return fmt.Errorf("fsync owner anchor: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close owner anchor: %w", err)
	}
	if err := os.Chmod(tempPath, mode); err != nil {
		return fmt.Errorf("chmod owner anchor: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("commit owner anchor: %w", err)
	}
	return nil
}

// sameAnchorAttempt compares the attempt-fencing identity fields shared by
// container labels, slot owners, and anchors. RouteGeneration and placement
// fields are deliberately excluded: a slot-derived anchor cannot carry them.
func sameAnchorAttempt(a, b fastletapi.SandboxIdentity) bool {
	return a.SandboxUID == b.SandboxUID &&
		a.InstanceGeneration == b.InstanceGeneration &&
		a.RuntimeInstanceID == b.RuntimeInstanceID &&
		a.AssignmentAttempt == b.AssignmentAttempt
}

// anchorIdentityOlder reports whether recorded is a strictly earlier attempt
// than live. Replacement advances the instance generation or, within one
// generation, the assignment attempt.
func anchorIdentityOlder(recorded, live fastletapi.SandboxIdentity) bool {
	if recorded.InstanceGeneration != live.InstanceGeneration {
		return recorded.InstanceGeneration < live.InstanceGeneration
	}
	return recorded.AssignmentAttempt < live.AssignmentAttempt
}

func identityFromOwner(owner fastletnetwork.Owner, fastletPodUID string) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID: owner.SandboxUID, Namespace: owner.SandboxNamespace, Name: owner.SandboxName,
		InstanceGeneration: owner.InstanceGeneration, RuntimeInstanceID: owner.RuntimeInstanceID,
		AssignmentAttempt: owner.AssignmentAttempt, FastletPodUID: fastletPodUID,
	}
}

func allocationFromSlot(slot *fastletnetwork.Slot) fastletapi.RuntimeAllocation {
	return fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
		SlotID: slot.ID, NamespacePath: slot.HostNetNSPath, IP: slot.IP,
		Gateway: slot.Gateway, DNSPath: slot.DNSPath, PrivateCIDR: slot.PrivateCIDR, HostVeth: slot.HostVeth,
	}}
}
