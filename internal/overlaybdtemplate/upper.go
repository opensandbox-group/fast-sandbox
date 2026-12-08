package overlaybdtemplate

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/registry"
)

const (
	RootfsUpperName         = "rootfs-upper.json"
	SnapfilesParentName     = "snapfiles-parent.json"
	UpperDataName           = "rootfs.upper.data"
	UpperIndexName          = "rootfs.upper.index"
	RemoteSourcesName       = "remote-sources.json"
	OverlayBDLayerMediaType = "application/vnd.containerd.overlaybd.image.layer.v1.zfile"
)

// RootfsUpper describes a frozen private upper and its immutable parent stack.
// It contains no credentials and never requires reading the lower data blocks.
type RootfsUpper struct {
	Repository       string           `json:"repository"`
	VirtualSizeBytes int64            `json:"virtualSizeBytes"`
	Lowers           []oci.Descriptor `json:"lowers"`
	// BaseLayers is the number of bottom Lowers that belong to the immutable
	// template base and must stay shared across sandboxes. Zero means the
	// boundary is unknown (legacy captures); the squash policy then falls
	// back to the positional tail rule.
	BaseLayers int `json:"baseLayers,omitempty"`
}

func (u RootfsUpper) Validate() error {
	return validateLayerStack(u.Repository, u.VirtualSizeBytes, u.Lowers, u.BaseLayers, "rootfs")
}

// SnapfilesParent describes the immutable parent snapfiles stack that a diff
// memory snapshot patches onto during pack.
type SnapfilesParent struct {
	Repository       string           `json:"repository"`
	VirtualSizeBytes int64            `json:"virtualSizeBytes"`
	Lowers           []oci.Descriptor `json:"lowers"`
	BaseLayers       int              `json:"baseLayers,omitempty"`
}

func (p SnapfilesParent) Validate() error {
	return validateLayerStack(p.Repository, p.VirtualSizeBytes, p.Lowers, p.BaseLayers, "snapfiles")
}

func validateLayerStack(repository string, virtualSizeBytes int64, lowers []oci.Descriptor, baseLayers int, role string) error {
	ref, err := registry.ParseReference(repository)
	if err != nil || ref.Reference != "" {
		return fmt.Errorf("invalid %s parent repository", role)
	}
	if virtualSizeBytes <= 0 || len(lowers) == 0 {
		return fmt.Errorf("invalid %s upper size or empty parent stack", role)
	}
	if baseLayers < 0 || baseLayers > len(lowers) {
		return fmt.Errorf("invalid %s base layer count %d for %d parent layers", role, baseLayers, len(lowers))
	}
	for _, d := range lowers {
		if d.Digest.Algorithm() != digest.SHA256 || d.Digest.Validate() != nil || d.Size <= 0 || d.MediaType != OverlayBDLayerMediaType {
			return fmt.Errorf("invalid OverlayBD parent descriptor")
		}
	}
	return nil
}

func ReadRootfsUpper(dir string) (*RootfsUpper, error) {
	raw, err := os.ReadFile(filepath.Join(dir, RootfsUpperName))
	if err != nil {
		return nil, err
	}
	var upper RootfsUpper
	if err = json.Unmarshal(raw, &upper); err != nil {
		return nil, err
	}
	if err = upper.Validate(); err != nil {
		return nil, err
	}
	return &upper, nil
}

func ReadSnapfilesParent(dir string) (*SnapfilesParent, error) {
	raw, err := os.ReadFile(filepath.Join(dir, SnapfilesParentName))
	if err != nil {
		return nil, err
	}
	var parent SnapfilesParent
	if err = json.Unmarshal(raw, &parent); err != nil {
		return nil, err
	}
	if err = parent.Validate(); err != nil {
		return nil, err
	}
	return &parent, nil
}
