package overlaybdtemplate

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

func TestRootfsUpperValidateBaseLayers(t *testing.T) {
	lower := oci.Descriptor{MediaType: OverlayBDLayerMediaType, Digest: digest.FromString("layer"), Size: 10}
	valid := RootfsUpper{Repository: "r.example/templates/base", VirtualSizeBytes: 1 << 30, Lowers: []oci.Descriptor{lower, lower}}
	require.NoError(t, valid.Validate())
	legacy := valid
	require.NoError(t, legacy.Validate(), "zero means unknown base boundary")

	negative := valid
	negative.BaseLayers = -1
	require.Error(t, negative.Validate())

	beyond := valid
	beyond.BaseLayers = 3
	require.Error(t, beyond.Validate())

	exact := valid
	exact.BaseLayers = 2
	require.NoError(t, exact.Validate())
}

func TestSnapfilesParentValidateAndRead(t *testing.T) {
	dir := t.TempDir()
	_, err := ReadSnapfilesParent(dir)
	require.ErrorIs(t, err, os.ErrNotExist)

	lower := oci.Descriptor{
		MediaType: OverlayBDLayerMediaType,
		Digest:    digest.FromString("snapfiles-base"),
		Size:      4096,
	}
	valid := SnapfilesParent{
		Repository:       "r.example/templates/base",
		VirtualSizeBytes: 2 << 30,
		Lowers:           []oci.Descriptor{lower, lower},
		BaseLayers:       1,
	}
	require.NoError(t, valid.Validate())

	raw, err := json.Marshal(valid)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, SnapfilesParentName), raw, 0o600))

	got, err := ReadSnapfilesParent(dir)
	require.NoError(t, err)
	require.Equal(t, valid, *got)

	for _, tc := range []struct {
		name   string
		mutate func(*SnapfilesParent)
	}{
		{"tagged-repo", func(p *SnapfilesParent) { p.Repository = "r.example/templates/base:v1" }},
		{"zero-vsize", func(p *SnapfilesParent) { p.VirtualSizeBytes = 0 }},
		{"empty-lowers", func(p *SnapfilesParent) { p.Lowers = nil }},
		{"negative-base", func(p *SnapfilesParent) { p.BaseLayers = -1 }},
		{"base-exceeds-lowers", func(p *SnapfilesParent) { p.BaseLayers = 3 }},
		{"wrong-mediatype", func(p *SnapfilesParent) {
			p.Lowers = []oci.Descriptor{{MediaType: oci.MediaTypeImageLayerGzip, Digest: lower.Digest, Size: lower.Size}}
		}},
		{"zero-layer-size", func(p *SnapfilesParent) {
			p.Lowers = []oci.Descriptor{{MediaType: OverlayBDLayerMediaType, Digest: lower.Digest, Size: 0}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := valid
			tc.mutate(&bad)
			require.Error(t, bad.Validate())
		})
	}
}
