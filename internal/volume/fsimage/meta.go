package fsimage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const MetaSchemaVersion = 1

// ClaimMeta is the durable v1 metadata persisted in claims/<ns>/<claim>/meta.json.
// FSUUID is authoritative on all attachments after initial creation.
type ClaimMeta struct {
	SchemaVersion       int       `json:"schemaVersion"`
	FSUUID              string    `json:"fsUuid"`
	SizeBytes           int64     `json:"sizeBytes"`
	VolumeEpoch         uint64    `json:"volumeEpoch"`
	CreatedAt           time.Time `json:"createdAt"`
	CreatedBySandboxUID string    `json:"createdBySandboxUID"`
	AutoDelete          bool      `json:"autoDelete"`
	NeedsRecovery       bool      `json:"needsRecovery"`
}

type LeaseState string

const (
	LeaseStateRunning LeaseState = "Running"
	LeaseStatePaused  LeaseState = "Paused"
)

// LeaseRecord is persisted in leases/rw.json or leases/ro-<sandboxUID>.json.
type LeaseRecord struct {
	SandboxUID         string     `json:"sandboxUID"`
	SandboxName        string     `json:"sandboxName"`
	InstanceGeneration int64      `json:"instanceGeneration,omitempty"`
	AssignmentAttempt  int64      `json:"assignmentAttempt,omitempty"`
	RuntimeInstanceID  string     `json:"runtimeInstanceId,omitempty"`
	FastletPodUID      string     `json:"fastletPodUid,omitempty"`
	Node               string     `json:"node,omitempty"`
	CacheType          string     `json:"cacheType,omitempty"`
	State              LeaseState `json:"state"`
	Epoch              uint64     `json:"epoch"`
	UpdatedAt          time.Time  `json:"updatedAt"`
}

func ReadMeta(path string) (ClaimMeta, error) {
	raw, err := readFileNoFollow(path)
	if err != nil {
		return ClaimMeta{}, err
	}
	var meta ClaimMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return ClaimMeta{}, fmt.Errorf("unmarshal claim meta %q: %w", path, err)
	}
	if meta.SchemaVersion != MetaSchemaVersion {
		return ClaimMeta{}, fmt.Errorf("unsupported claim meta schemaVersion %d in %q", meta.SchemaVersion, path)
	}
	if meta.FSUUID == "" {
		return ClaimMeta{}, fmt.Errorf("claim meta %q missing fsUuid", path)
	}
	if meta.SizeBytes <= 0 {
		return ClaimMeta{}, fmt.Errorf("claim meta %q has non-positive sizeBytes %d", path, meta.SizeBytes)
	}
	return meta, nil
}

func marshalMeta(meta ClaimMeta) ([]byte, error) {
	if meta.SchemaVersion == 0 {
		meta.SchemaVersion = MetaSchemaVersion
	}
	if meta.SchemaVersion != MetaSchemaVersion {
		return nil, fmt.Errorf("unsupported claim meta schemaVersion %d", meta.SchemaVersion)
	}
	if meta.FSUUID == "" {
		return nil, fmt.Errorf("claim meta requires non-empty fsUuid")
	}
	if meta.SizeBytes <= 0 {
		return nil, fmt.Errorf("claim meta requires positive sizeBytes")
	}
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal claim meta: %w", err)
	}
	return append(data, '\n'), nil
}

func WriteMeta(path string, meta ClaimMeta) error {
	data, err := marshalMeta(meta)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, filePerm)
}

func ReadLease(path string) (LeaseRecord, error) {
	raw, err := readFileNoFollow(path)
	if err != nil {
		return LeaseRecord{}, err
	}
	var rec LeaseRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return LeaseRecord{}, fmt.Errorf("unmarshal lease %q: %w", path, err)
	}
	return rec, nil
}

func marshalLease(rec LeaseRecord) ([]byte, error) {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal lease: %w", err)
	}
	return append(data, '\n'), nil
}

func WriteLease(path string, rec LeaseRecord) error {
	data, err := marshalLease(rec)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, filePerm)
}

func WriteLeaseExclusive(path string, rec LeaseRecord) error {
	data, err := marshalLease(rec)
	if err != nil {
		return err
	}
	return writeFileExclusive(path, data, filePerm)
}

// readOptionalLeaseFile reads a single lease file when it exists as a
// non-directory entry, matching ReadLeaseInventory's treatment of missing
// files and directories without scanning unrelated lease files.
func readOptionalLeaseFile(path string) (LeaseRecord, bool, error) {
	f, err := openNoFollow(path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return LeaseRecord{}, false, nil
		}
		return LeaseRecord{}, false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if info.IsDir() {
		return LeaseRecord{}, false, nil
	}
	if !info.Mode().IsRegular() {
		return LeaseRecord{}, false, fmt.Errorf("%q is not a regular file", path)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	var rec LeaseRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return LeaseRecord{}, false, fmt.Errorf("unmarshal lease %q: %w", path, err)
	}
	return rec, true, nil
}

// countROLeaseFiles counts non-directory ro-*.json entries in leasesDir without
// opening individual lease files. When excludeSandboxUID is non-empty, that
// sandbox's own ro-<uid>.json entry is excluded.
func countROLeaseFiles(leasesDir, excludeSandboxUID string) (int, error) {
	entries, err := os.ReadDir(leasesDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	excluded := ""
	if excludeSandboxUID != "" {
		excluded = roLeaseFileName(excludeSandboxUID)
	}
	count := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == excluded {
			continue
		}
		if _, ok := parseROLeaseFileName(name); ok {
			count++
		}
	}
	return count, nil
}

type LeaseInventory struct {
	RW *LeaseRecord
	RO map[string]LeaseRecord
}

// ReadLeaseInventory reads rw.json and all ro-*.json files in leasesDir.
func ReadLeaseInventory(leasesDir string) (LeaseInventory, error) {
	inv := LeaseInventory{
		RO: make(map[string]LeaseRecord),
	}
	entries, err := os.ReadDir(leasesDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return inv, nil
		}
		return LeaseInventory{}, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		fullPath := filepath.Join(leasesDir, name)
		if name == rwLeaseFileName {
			rec, err := ReadLease(fullPath)
			if err != nil {
				return LeaseInventory{}, err
			}
			inv.RW = &rec
			continue
		}
		if uid, ok := parseROLeaseFileName(name); ok {
			rec, err := ReadLease(fullPath)
			if err != nil {
				return LeaseInventory{}, err
			}
			if rec.SandboxUID != "" {
				uid = rec.SandboxUID
			}
			inv.RO[uid] = rec
		}
	}
	return inv, nil
}

func (inv LeaseInventory) Empty() bool {
	return inv.RW == nil && len(inv.RO) == 0
}
