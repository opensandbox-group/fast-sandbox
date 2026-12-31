package janitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// OCIBackend reuses fsb-vm teardown for resources left by a vanished Fastlet.
// Pod-scoped paths prevent an old cleanup from releasing a replacement's devices.
type OCIBackend struct {
	stateRoot string
	run       func(context.Context, ...string) error
}

func NewOCIBackend(stateRoot string) *OCIBackend {
	return &OCIBackend{stateRoot: stateRoot, run: func(ctx context.Context, args ...string) error {
		command := exec.CommandContext(ctx, filepath.Join(runtimecatalog.OCIToolsDir, "current/bin/fsb-vm"), args...)
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("fsb-vm cleanup: %w: %s", err, output)
		}
		return nil
	}}
}

func (*OCIBackend) Name() ResourceBackend { return BackendOCI }

func (b *OCIBackend) Scan(_ context.Context) ([]ResourceIdentity, error) {
	homes, err := b.scanSandboxHomes()
	if err != nil {
		return nil, err
	}
	caches, err := b.scanSnapfilesCaches()
	if err != nil {
		return nil, err
	}
	packs, err := b.scanPackStaging()
	if err != nil {
		return nil, err
	}
	result := make([]ResourceIdentity, 0, len(homes)+len(caches)+len(packs))
	result = append(result, homes...)
	result = append(result, caches...)
	result = append(result, packs...)
	return result, nil
}

func (b *OCIBackend) scanSandboxHomes() ([]ResourceIdentity, error) {
	homes, err := filepath.Glob(filepath.Join(b.stateRoot, "oci/pods/*/sandboxes/*"))
	if err != nil {
		return nil, err
	}
	var result []ResourceIdentity
	for _, home := range homes {
		info, err := os.Lstat(home)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() || strings.HasPrefix(filepath.Base(home), ".") {
			continue
		}
		pod := filepath.Base(filepath.Dir(filepath.Dir(home)))
		result = append(result, ResourceIdentity{Backend: BackendOCI, ResourceID: "sandbox/" + pod + "/" + filepath.Base(home), FastletPodUID: pod, CreatedAt: info.ModTime()})
	}
	return result, nil
}

func (b *OCIBackend) scanSnapfilesCaches() ([]ResourceIdentity, error) {
	caches, err := filepath.Glob(filepath.Join(b.stateRoot, "oci/pods/*/sandboxes/.snapfiles"))
	if err != nil {
		return nil, err
	}
	var result []ResourceIdentity
	for _, path := range caches {
		pod := filepath.Base(filepath.Dir(filepath.Dir(path)))
		info, err := os.Stat(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		result = append(result, ResourceIdentity{Backend: BackendOCI, ResourceID: "snapfiles/" + pod, FastletPodUID: pod, CreatedAt: info.ModTime()})
	}
	return result, nil
}

func (b *OCIBackend) scanPackStaging() ([]ResourceIdentity, error) {
	owners, err := filepath.Glob(filepath.Join(b.stateRoot, "snapshots/*/*/.pack-owner.json"))
	if err != nil {
		return nil, err
	}
	var result []ResourceIdentity
	for _, path := range owners {
		identity, found, err := inspectPackOwnerFile(path, filepath.Base(filepath.Dir(filepath.Dir(path))), filepath.Base(filepath.Dir(path)))
		if err != nil {
			return nil, err
		}
		if found {
			result = append(result, identity)
		}
	}
	return result, nil
}

func (b *OCIBackend) Cleanup(ctx context.Context, expected ResourceIdentity) error {
	// Recheck the exact on-disk target after Janitor revalidates Pod absence.
	current, found, err := b.inspectTarget(expected.ResourceID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if !sameResourceFence(expected, current) {
		return errors.New("OCI resource ownership changed before cleanup")
	}
	parts := strings.Split(expected.ResourceID, "/")
	socket := filepath.Join(runtimecatalog.OCISocketDir, "ublkd.sock")
	switch {
	case len(parts) == 3 && parts[0] == "sandbox":
		root := filepath.Join(b.stateRoot, "oci/pods", parts[1])
		if err := b.run(ctx, "--ublkd-socket", socket, "--state-dir", filepath.Join(root, "sandboxes"), "--runtime-dir", filepath.Join(root, "runtime"), "delete", parts[2]); err != nil {
			return err
		}
		cleanupEmptyOCIPodRoot(root)
	case len(parts) == 2 && parts[0] == "snapfiles":
		root := filepath.Join(b.stateRoot, "oci/pods", parts[1])
		if err := b.run(ctx, "--ublkd-socket", socket, "--state-dir", filepath.Join(root, "sandboxes"), "cleanup-snapfiles"); err != nil {
			return err
		}
		cache := filepath.Join(root, "sandboxes/.snapfiles")
		entries, err := os.ReadDir(cache)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		for _, entry := range entries {
			if entry.Name() != ".locks" {
				return fmt.Errorf("shared snapfiles cleanup retained %s", filepath.Join(cache, entry.Name()))
			}
		}
		// Janitor has confirmed this Pod is gone; no live CLI can hold these locks.
		if err := os.RemoveAll(cache); err != nil {
			return err
		}
		cleanupEmptyOCIPodRoot(root)
	case len(parts) == 3 && parts[0] == "pack":
		staging := filepath.Join(b.stateRoot, "snapshots", parts[1], parts[2])
		if err := b.run(ctx, "--ublkd-socket", socket, "--build-work-dir", filepath.Join(staging, "pack-work"), "cleanup-pack", "--bundle-dir", staging); err != nil {
			return err
		}
		if err := os.RemoveAll(staging); err != nil {
			return err
		}
		_ = os.Remove(filepath.Join(b.stateRoot, "snapshots", parts[1]))
	default:
		return errors.New("invalid OCI cleanup identity")
	}
	return nil
}

func (b *OCIBackend) inspectTarget(resourceID string) (ResourceIdentity, bool, error) {
	parts := strings.Split(resourceID, "/")
	switch {
	case len(parts) == 3 && parts[0] == "sandbox":
		return b.inspectSandboxHomeTarget(resourceID, parts[1], parts[2])
	case len(parts) == 2 && parts[0] == "snapfiles":
		return b.inspectSnapfilesTarget(resourceID, parts[1])
	case len(parts) == 3 && parts[0] == "pack":
		if !validOCIPathSegment(parts[1]) || !validOCIPathSegment(parts[2]) {
			return ResourceIdentity{}, false, errors.New("invalid OCI cleanup identity")
		}
		ownerPath := filepath.Join(b.stateRoot, "snapshots", parts[1], parts[2], ".pack-owner.json")
		return inspectPackOwnerFile(ownerPath, parts[1], parts[2])
	default:
		return ResourceIdentity{}, false, errors.New("invalid OCI cleanup identity")
	}
}

func (b *OCIBackend) inspectSandboxHomeTarget(resourceID, pod, sandboxID string) (ResourceIdentity, bool, error) {
	if !validOCIPathSegment(pod) || !validOCIPathSegment(sandboxID) || strings.HasPrefix(sandboxID, ".") {
		return ResourceIdentity{}, false, errors.New("invalid OCI cleanup identity")
	}
	home := filepath.Join(b.stateRoot, "oci/pods", pod, "sandboxes", sandboxID)
	info, err := os.Lstat(home)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ResourceIdentity{}, false, nil
		}
		return ResourceIdentity{}, false, err
	}
	if !info.IsDir() {
		return ResourceIdentity{}, false, nil
	}
	return ResourceIdentity{
		Backend:       BackendOCI,
		ResourceID:    resourceID,
		FastletPodUID: pod,
		CreatedAt:     info.ModTime(),
	}, true, nil
}

func (b *OCIBackend) inspectSnapfilesTarget(resourceID, pod string) (ResourceIdentity, bool, error) {
	if !validOCIPathSegment(pod) {
		return ResourceIdentity{}, false, errors.New("invalid OCI cleanup identity")
	}
	cache := filepath.Join(b.stateRoot, "oci/pods", pod, "sandboxes/.snapfiles")
	info, err := os.Stat(cache)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ResourceIdentity{}, false, nil
		}
		return ResourceIdentity{}, false, err
	}
	return ResourceIdentity{
		Backend:       BackendOCI,
		ResourceID:    resourceID,
		FastletPodUID: pod,
		CreatedAt:     info.ModTime(),
	}, true, nil
}

func inspectPackOwnerFile(ownerPath, expectedPod, snapshotID string) (ResourceIdentity, bool, error) {
	raw, err := os.ReadFile(ownerPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ResourceIdentity{}, false, nil
		}
		return ResourceIdentity{}, false, err
	}
	var owner fastletapi.SandboxIdentity
	if err := json.Unmarshal(raw, &owner); err != nil {
		return ResourceIdentity{}, false, err
	}
	if owner.FastletPodUID == "" || owner.FastletPodUID != expectedPod {
		return ResourceIdentity{}, false, errors.New("pack ownership does not match its Pod directory")
	}
	info, err := os.Stat(ownerPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ResourceIdentity{}, false, nil
		}
		return ResourceIdentity{}, false, err
	}
	return ResourceIdentity{
		Backend:       BackendOCI,
		ResourceID:    "pack/" + owner.FastletPodUID + "/" + snapshotID,
		FastletPodUID: owner.FastletPodUID,
		CreatedAt:     info.ModTime(),
	}, true, nil
}

func validOCIPathSegment(segment string) bool {
	return segment != "" && segment != "." && segment != ".." &&
		filepath.Base(segment) == segment && !strings.ContainsAny(segment, `/\`)
}

// cleanupEmptyOCIPodRoot removes empty sandboxes/runtime directories and, once
// both are gone for a confirmed-lost Pod, removes attempts/inputs fences so the
// empty Pod directory itself can be removed without os.RemoveAll on root.
func cleanupEmptyOCIPodRoot(root string) {
	sandboxesDir := filepath.Join(root, "sandboxes")
	runtimeDir := filepath.Join(root, "runtime")
	_ = os.Remove(sandboxesDir)
	_ = os.Remove(runtimeDir)
	if _, err := os.Lstat(sandboxesDir); !errors.Is(err, os.ErrNotExist) {
		return
	}
	if _, err := os.Lstat(runtimeDir); !errors.Is(err, os.ErrNotExist) {
		return
	}
	_ = os.RemoveAll(filepath.Join(root, "attempts"))
	_ = os.RemoveAll(filepath.Join(root, "inputs"))
	_ = os.Remove(root)
}
