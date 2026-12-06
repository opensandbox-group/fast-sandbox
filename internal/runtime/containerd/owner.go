package containerd

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// ownerRecord outlives containerd labels when an interrupted delete is still
// responsible for UID-keyed snapshots, cgroups, Infra or a network slot.
type ownerRecord struct {
	Identity          fastletapi.SandboxIdentity
	ActionsAPIVersion string
	Deleting          bool
}

func (r *Driver) ownerPath(id string) string {
	return filepath.Join(r.ownerDir, fmt.Sprintf("%x.json", sha256.Sum256([]byte(id))))
}

func readOwner(path string) (ownerRecord, error) {
	payload, err := os.ReadFile(path)
	if err != nil {
		return ownerRecord{}, err
	}
	var record ownerRecord
	if err = json.Unmarshal(payload, &record); err != nil {
		return ownerRecord{}, fmt.Errorf("decode runtime owner %s: %w", path, err)
	}
	if record.Identity.SandboxUID == "" {
		return ownerRecord{}, fmt.Errorf("owner file %s has no Sandbox UID", path)
	}
	return record, nil
}

func (r *Driver) readOwner(id string) (*ownerRecord, error) {
	if r.ownerDir == "" {
		return nil, nil //nolint:nilnil // The durable owner record is optional.
	}
	record, err := readOwner(r.ownerPath(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil //nolint:nilnil // The durable owner record is optional.
	}
	if err != nil {
		return nil, err
	}
	if record.Identity.SandboxUID != id || record.Identity.FastletPodUID != r.fastletPodUID {
		return nil, fmt.Errorf("runtime owner file for %q conflicts with the Fastlet", id)
	}
	return &record, nil
}

func (r *Driver) writeOwner(record ownerRecord) error {
	if r.ownerDir == "" {
		return nil
	}
	if err := os.MkdirAll(r.ownerDir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(r.ownerDir, ".owner-")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	err = json.NewEncoder(tmp).Encode(&record)
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), r.ownerPath(record.Identity.SandboxUID)); err != nil {
		return err
	}
	return syncOwnerDirectory(r.ownerDir)
}

func (r *Driver) forgetOwner(id string) error {
	if r.ownerDir == "" {
		return nil
	}
	if err := os.Remove(r.ownerPath(id)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncOwnerDirectory(r.ownerDir)
}

func (r *Driver) listOwners() ([]ownerRecord, error) {
	if r.ownerDir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(r.ownerDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var records []ownerRecord
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		record, err := readOwner(filepath.Join(r.ownerDir, entry.Name()))
		if err != nil {
			return nil, err
		}
		if filepath.Base(r.ownerPath(record.Identity.SandboxUID)) != entry.Name() || record.Identity.FastletPodUID != r.fastletPodUID {
			return nil, fmt.Errorf("invalid durable owner record %s", entry.Name())
		}
		records = append(records, record)
	}
	return records, nil
}

func syncOwnerDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
