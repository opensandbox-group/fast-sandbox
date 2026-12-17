package dragonball

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type instanceStore struct {
	root      string
	podUID    string
	namespace string
	mu        sync.Mutex
}

var _ directvm.InstanceStore = (*instanceStore)(nil)

func (s *instanceStore) recordsDir() string {
	return filepath.Join(s.root, "records")
}

func (s *instanceStore) recordPath(uid string) (string, error) {
	if !filepath.IsLocal(uid) || uid == "." || filepath.Base(uid) != uid {
		return "", fmt.Errorf("%w: invalid sandbox UID %q", runtimecontract.ErrInvalidConfig, uid)
	}
	return filepath.Join(s.recordsDir(), uid+".json"), nil
}

func (s *instanceStore) validate(record directvm.InstanceRecord, uid string) error {
	id := record.Config.Identity
	if id.SandboxUID != uid || id.FastletPodUID != s.podUID || id.Namespace != s.namespace ||
		id.Name == "" || id.RuntimeInstanceID == "" || id.InstanceGeneration <= 0 ||
		id.AssignmentAttempt <= 0 || id.RouteGeneration <= 0 ||
		!runtimecontract.SameRuntimeIdentity(id, record.Attempt.Identity) {
		return fmt.Errorf("%w: invalid Dragonball record identity for %q", directvm.ErrIdentityMismatch, uid)
	}
	dir := filepath.Join(s.root, "sandboxes", uid)
	if record.Attempt.Dir != dir || record.Attempt.ControlEndpoint != filepath.Join(dir, "vmm.sock") ||
		record.Attempt.ContainerID != id.RuntimeInstanceID {
		return fmt.Errorf("invalid Dragonball VM paths for %q", uid)
	}
	if disk := record.SeparateDisk; disk != nil && (disk.Ref.Path != filepath.Join(dir, "rootfs.img") ||
		!runtimecontract.SameRuntimeIdentity(disk.Ref.Identity, id) || (disk.Path != "" && disk.Path != disk.Ref.Path)) {
		return fmt.Errorf("invalid Dragonball disk ownership for %q", uid)
	}
	switch record.Phase {
	case directvm.InstancePhasePreparing, directvm.InstancePhaseReaping, directvm.InstancePhaseTerminalFailed:
	case directvm.InstancePhaseStarting, directvm.InstancePhaseRunning:
		if record.Prepared == nil || record.Prepared.Boot.Kind != directvm.BootKindCold ||
			record.SeparateDisk == nil || record.CgroupPath == "" {
			return fmt.Errorf("incomplete Dragonball boot record for %q", uid)
		}
	default:
		return fmt.Errorf("invalid Dragonball record phase %q for %q", record.Phase, uid)
	}
	return nil
}

func (s *instanceStore) read(uid string) (*directvm.InstanceRecord, error) {
	path, err := s.recordPath(uid)
	if err != nil {
		return nil, err
	}
	var record directvm.InstanceRecord
	if err := readJSON(path, &record); errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", runtimecontract.ErrSandboxNotFound, uid)
	} else if err != nil {
		return nil, err
	}
	if err := s.validate(record, uid); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return &record, nil
}

func (s *instanceStore) List(ctx context.Context) ([]directvm.InstanceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.recordsDir())
	if err != nil {
		return nil, err
	}
	var records []directvm.InstanceRecord
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		uid, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok {
			continue
		}
		record, err := s.read(uid)
		if err != nil {
			return nil, fmt.Errorf("list Dragonball record %q: %w", uid, err)
		}
		records = append(records, *record)
	}
	return records, nil
}

func (s *instanceStore) Current(ctx context.Context, uid string) (*directvm.InstanceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read(uid)
}

func (s *instanceStore) FindExact(ctx context.Context, id fastletapi.SandboxIdentity) (*directvm.InstanceRecord, error) {
	record, err := s.Current(ctx, id.SandboxUID)
	if err == nil && !runtimecontract.SameRuntimeIdentity(record.Config.Identity, id) {
		return nil, directvm.ErrIdentityMismatch
	}
	return record, err
}

func (s *instanceStore) Commit(ctx context.Context, record directvm.InstanceRecord) error {
	err := s.commit(ctx, record)
	if err != nil && record.Phase == directvm.InstancePhaseRunning {
		return fmt.Errorf("%w: persist Dragonball Running state: %w", directvm.ErrBootRecoveryPending, err)
	}
	return err
}

func (s *instanceStore) commit(ctx context.Context, record directvm.InstanceRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := record.Config.Identity
	path, err := s.recordPath(id.SandboxUID)
	if err != nil {
		return err
	}
	if err := s.validate(record, id.SandboxUID); err != nil {
		return err
	}
	current, err := s.read(id.SandboxUID)
	if err != nil && !errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return err
	}
	if current != nil && !runtimecontract.SameRuntimeIdentity(current.Config.Identity, id) {
		return directvm.ErrIdentityMismatch
	}
	return writeJSON(path, record)
}

func (s *instanceStore) Forget(ctx context.Context, id fastletapi.SandboxIdentity) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	record, err := s.read(id.SandboxUID)
	if errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, id) {
		return directvm.ErrIdentityMismatch
	}
	path, err := s.recordPath(id.SandboxUID)
	if err != nil {
		return err
	}
	if err := os.Remove(record.Attempt.Dir); err == nil {
		if err := syncDir(filepath.Dir(record.Attempt.Dir)); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return syncDir(s.recordsDir())
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

func writeJSON(path string, value any) error {
	temp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if err := json.NewEncoder(temp).Encode(value); err != nil {
		_ = temp.Close()
		return err
	}
	if err := errors.Join(temp.Sync(), temp.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
