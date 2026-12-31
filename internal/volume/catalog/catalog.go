// Package catalog owns the platform-defined built-in volume driver
// identifiers and driver: auto matcher registry. Keeping concrete driver names
// here mirrors internal/catalog/runtime and leaves internal/volume/contract
// strictly backend-neutral.
package catalog

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	volumecontract "fast-sandbox/internal/volume/contract"
)

const (
	DriverKindPOSIX   volumecontract.DriverKind = "posix"
	DriverKindNFS4    volumecontract.DriverKind = "nfs4"
	DriverKindJuiceFS volumecontract.DriverKind = "juicefs"
	DriverKindCephFS  volumecontract.DriverKind = "cephfs"
)

const (
	// Linux statfs.Type magic numbers used by driver: auto matchers and probes.
	NFSSuperMagic  int64 = 0x6969
	FUSESuperMagic int64 = 0x65735546
	CephSuperMagic int64 = 0x00c36400
)

const (
	DeliveryModeHostPath = "hostpath"
	DeliveryModeCSIPVC   = "csi-pvc"
)

// JuiceFSConfigFiles lists the metadata config filenames exposed at the root
// of host-mounted JuiceFS EE (.jfs.config) and CE (.config) filesystems.
var JuiceFSConfigFiles = []string{".jfs.config", ".config"}

const (
	// DefaultPrioritySpecialized is the recommended matcher priority for
	// specialized shared-filesystem drivers (nfs4, juicefs, cephfs) so they
	// match ahead of the generic posix fallback.
	DefaultPrioritySpecialized = 100
	// DefaultPriorityPOSIXFallback is the low matcher priority for the generic
	// local POSIX driver under driver: auto.
	DefaultPriorityPOSIXFallback = 10
)

// ProbeInput carries filesystem detection inputs inspected by AutoMatcher
// implementations during driver: auto resolution.
type ProbeInput struct {
	MountPath    string
	FSType       int64
	DeliveryMode string
}

// AutoMatcher reports whether a driver claims the target mount under
// driver: auto resolution.
type AutoMatcher func(ctx context.Context, input ProbeInput) (bool, error)

// DriverDefinition describes one registered volume driver in a Catalog.
type DriverDefinition struct {
	Kind      volumecontract.DriverKind
	Priority  int
	MatchAuto AutoMatcher
}

// Catalog holds registered volume drivers and resolves both explicit driver
// names and driver: auto matchers deterministically.
type Catalog struct {
	mu      sync.RWMutex
	drivers map[volumecontract.DriverKind]DriverDefinition
}

// New builds a Catalog from the provided driver definitions.
func New(defs ...DriverDefinition) (*Catalog, error) {
	c := &Catalog{
		drivers: make(map[volumecontract.DriverKind]DriverDefinition, len(defs)),
	}
	for _, def := range defs {
		if err := c.Register(def); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Builtin returns a fresh Catalog populated with the built-in drivers shipped
// in this binary. Callers may register additional drivers on the returned
// instance without mutating other catalogs.
func Builtin() *Catalog {
	c, err := New(
		DriverDefinition{
			Kind:     DriverKindNFS4,
			Priority: DefaultPrioritySpecialized,
			MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
				// Match all NFS magic mounts so NFSv3 enters nfs4.Probe and
				// fails closed rather than silently falling back to posix.
				return input.FSType == NFSSuperMagic, nil
			},
		},
		DriverDefinition{
			Kind:     DriverKindJuiceFS,
			Priority: DefaultPrioritySpecialized,
			MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
				if input.FSType != FUSESuperMagic || input.MountPath == "" {
					return false, nil
				}
				_, found, err := FindJuiceFSConfig(input.MountPath)
				return found, err
			},
		},
		DriverDefinition{
			Kind:     DriverKindCephFS,
			Priority: DefaultPrioritySpecialized,
			MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
				return input.FSType == CephSuperMagic, nil
			},
		},
		DriverDefinition{
			Kind:     DriverKindPOSIX,
			Priority: DefaultPriorityPOSIXFallback,
			MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
				return input.MountPath != "", nil
			},
		},
	)
	if err != nil {
		panic(fmt.Sprintf("build builtin volume catalog: %v", err))
	}
	return c
}

// FindJuiceFSConfig returns the first existing JuiceFS config file under
// mountPath (.jfs.config or .config). Non-ENOENT stat errors fail closed so
// disconnected FUSE mounts do not silently fall back to posix.
func FindJuiceFSConfig(mountPath string) (string, bool, error) {
	for _, name := range JuiceFSConfigFiles {
		candidate := filepath.Join(mountPath, name)
		_, err := os.Stat(candidate)
		if err == nil {
			return candidate, true, nil
		}
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		return "", false, fmt.Errorf("stat juicefs config %q: %w", candidate, err)
	}
	return "", false, nil
}

// Register adds a concrete driver definition to the catalog.
func (c *Catalog) Register(def DriverDefinition) error {
	if def.Kind == "" || def.Kind == volumecontract.DriverKindAuto {
		return fmt.Errorf("%w: invalid concrete driver kind %q", volumecontract.ErrUnsupportedDriver, def.Kind)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.drivers[def.Kind]; exists {
		return fmt.Errorf("%w: volume driver %q is already registered", volumecontract.ErrUnsupportedDriver, def.Kind)
	}
	c.drivers[def.Kind] = def
	return nil
}

// Resolve looks up a concrete driver definition by kind.
func (c *Catalog) Resolve(kind volumecontract.DriverKind) (DriverDefinition, error) {
	c.mu.RLock()
	def, ok := c.drivers[kind]
	c.mu.RUnlock()
	if !ok {
		return DriverDefinition{}, fmt.Errorf("%w: %q", volumecontract.ErrUnsupportedDriver, kind)
	}
	return def, nil
}

// MatchAuto evaluates registered auto matchers in descending Priority order
// (breaking ties lexicographically by Kind) and returns the first match.
func (c *Catalog) MatchAuto(ctx context.Context, input ProbeInput) (DriverDefinition, error) {
	c.mu.RLock()
	candidates := make([]DriverDefinition, 0, len(c.drivers))
	for _, def := range c.drivers {
		if def.MatchAuto != nil {
			candidates = append(candidates, def)
		}
	}
	c.mu.RUnlock()
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority > candidates[j].Priority
		}
		return candidates[i].Kind < candidates[j].Kind
	})

	for _, candidate := range candidates {
		matched, err := candidate.MatchAuto(ctx, input)
		if err != nil {
			return DriverDefinition{}, fmt.Errorf("match volume driver %q: %w", candidate.Kind, err)
		}
		if matched {
			return candidate, nil
		}
	}
	return DriverDefinition{}, fmt.Errorf("%w: no driver matched mount %q (fsType=0x%x)", volumecontract.ErrUnsupportedDriver, input.MountPath, input.FSType)
}

// Names returns all registered driver kinds in sorted order.
func (c *Catalog) Names() []volumecontract.DriverKind {
	c.mu.RLock()
	names := make([]volumecontract.DriverKind, 0, len(c.drivers))
	for kind := range c.drivers {
		names = append(names, kind)
	}
	c.mu.RUnlock()
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	return names
}
