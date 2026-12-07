package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type instanceStore struct{ driver *Driver }

var _ directvm.InstanceStore[*SandboxState] = instanceStore{}

func (s instanceStore) LockLifecycle(ctx context.Context, identity fastletapi.SandboxIdentity) (func(), error) {
	if s.driver.podUID != "" && identity.FastletPodUID != s.driver.podUID {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	return lockSandboxLifecycle(ctx, s.driver.config.StateRoot, identity.SandboxUID)
}

func (s instanceStore) List(ctx context.Context) ([]*SandboxState, error) {
	d := s.driver
	d.mu.RLock()
	root, namespace, podUID := d.config.StateRoot, d.namespace, d.podUID
	d.mu.RUnlock()
	directories, err := listSandboxDirs(root)
	if err != nil {
		return nil, err
	}
	records := make([]*SandboxState, 0, len(directories))
	for _, directory := range directories {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state, err := loadState(directory)
		if err != nil {
			return nil, fmt.Errorf("Firecracker inventory is incomplete at %s: %w", directory, err)
		}
		id := state.Config.Identity
		if id.SandboxUID != filepath.Base(directory) {
			return nil, fmt.Errorf("%w: record in %s", runtimecontract.ErrSandboxIdentityMismatch, directory)
		}
		if (namespace != "" && id.Namespace != namespace) || (podUID != "" && id.FastletPodUID != podUID) {
			continue
		}
		records = append(records, state)
	}
	return records, nil
}

func (s instanceStore) Current(_ context.Context, id string) (*SandboxState, error) {
	dir, err := sandboxDir(s.driver.config.StateRoot, id)
	if err != nil {
		return nil, err
	}
	state, err := loadState(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrSandboxNotFound
	}
	return state, err
}

func (s instanceStore) FindExact(ctx context.Context, id fastletapi.SandboxIdentity) (*SandboxState, error) {
	state, err := s.Current(ctx, id.SandboxUID)
	if err != nil {
		return nil, err
	}
	if (s.driver.podUID != "" && id.FastletPodUID != s.driver.podUID) ||
		(s.driver.namespace != "" && id.Namespace != s.driver.namespace) ||
		!runtimecontract.SameRuntimeIdentity(state.Config.Identity, id) {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	return state, nil
}

// Commit and Forget require the instance lifecycle lock.
func (s instanceStore) Commit(ctx context.Context, state *SandboxState) error {
	id := state.Config.Identity
	if existing, err := s.Current(ctx, id.SandboxUID); err == nil {
		if !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, id) {
			return runtimecontract.ErrSandboxIdentityMismatch
		}
	} else if !errors.Is(err, ErrSandboxNotFound) {
		return err
	}
	dir, err := sandboxDir(s.driver.config.StateRoot, id.SandboxUID)
	if err != nil {
		return err
	}
	if state.Phase == PhasePreparing {
		if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			return publishPreparingState(dir, state)
		} else if err != nil {
			return err
		}
	}
	if state.Phase == PhaseStarting {
		return saveStateAtomic(dir, state)
	}
	return saveState(dir, state)
}

// Publish the first record and its directory together. The staging name cannot be a Sandbox ID.
// Another attempt for this UID holds the same lifecycle lock and may reuse its interrupted staging directory.
func publishPreparingState(dir string, state *SandboxState) error {
	parent := filepath.Dir(dir)
	stage := filepath.Join(parent, "!preparing-"+filepath.Base(dir))
	if err := os.MkdirAll(stage, 0750); err != nil {
		return err
	}
	if err := saveState(stage, state); err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return err
	}
	return syncCaptureDirectory(parent)
}

func (s instanceStore) Forget(ctx context.Context, id fastletapi.SandboxIdentity) error {
	state, err := s.Current(ctx, id.SandboxUID)
	if errors.Is(err, ErrSandboxNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(state.Config.Identity, id) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	dir, err := sandboxDir(s.driver.config.StateRoot, id.SandboxUID)
	if err != nil {
		return err
	}
	return removeSandboxDir(dir)
}
