package catalog

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecontract "fast-sandbox/internal/volume/contract"
)

func TestBuiltinCatalogResolvesAllDriversAndAutoPriority(t *testing.T) {
	c := Builtin()

	assert.Equal(t, []volumecontract.DriverKind{
		DriverKindCephFS,
		DriverKindJuiceFS,
		DriverKindNFS4,
		DriverKindPOSIX,
	}, c.Names())

	ctx := context.Background()
	nfsMatch, err := c.MatchAuto(ctx, ProbeInput{MountPath: "/mnt/nfs", FSType: NFSSuperMagic})
	require.NoError(t, err)
	assert.Equal(t, DriverKindNFS4, nfsMatch.Kind)

	cephMatch, err := c.MatchAuto(ctx, ProbeInput{MountPath: "/mnt/ceph", FSType: CephSuperMagic})
	require.NoError(t, err)
	assert.Equal(t, DriverKindCephFS, cephMatch.Kind)

	jfsDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(jfsDir, ".config"), []byte(`{}`), 0o600))
	jfsMatch, err := c.MatchAuto(ctx, ProbeInput{MountPath: jfsDir, FSType: FUSESuperMagic})
	require.NoError(t, err)
	assert.Equal(t, DriverKindJuiceFS, jfsMatch.Kind)

	// FUSE without .jfs.config/.config falls through to posix fallback.
	plainFuseMatch, err := c.MatchAuto(ctx, ProbeInput{MountPath: t.TempDir(), FSType: FUSESuperMagic})
	require.NoError(t, err)
	assert.Equal(t, DriverKindPOSIX, plainFuseMatch.Kind)

	fallbackMatch, err := c.MatchAuto(ctx, ProbeInput{
		MountPath: "/var/lib/fast-sandbox/volumes",
		FSType:    0x58465342, // XFS
	})
	require.NoError(t, err)
	assert.Equal(t, DriverKindPOSIX, fallbackMatch.Kind)
}

func TestCatalogMatchAutoPrefersHigherPrioritySpecializedDriver(t *testing.T) {
	c, err := New(DriverDefinition{
		Kind:     DriverKindPOSIX,
		Priority: DefaultPriorityPOSIXFallback,
		MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
			return input.MountPath != "", nil
		},
	})
	require.NoError(t, err)

	require.NoError(t, c.Register(DriverDefinition{
		Kind:     DriverKindNFS4,
		Priority: DefaultPrioritySpecialized,
		MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
			return input.FSType == NFSSuperMagic, nil
		},
	}))

	nfsMatch, err := c.MatchAuto(context.Background(), ProbeInput{
		MountPath: "/var/lib/fast-sandbox/volumes",
		FSType:    NFSSuperMagic,
	})
	require.NoError(t, err)
	assert.Equal(t, DriverKindNFS4, nfsMatch.Kind)

	fallbackMatch, err := c.MatchAuto(context.Background(), ProbeInput{
		MountPath: "/var/lib/fast-sandbox/volumes",
		FSType:    0xEF53,
	})
	require.NoError(t, err)
	assert.Equal(t, DriverKindPOSIX, fallbackMatch.Kind)
}

func TestCatalogValidationAndErrors(t *testing.T) {
	c, err := New()
	require.NoError(t, err)

	err = c.Register(DriverDefinition{Kind: volumecontract.DriverKindAuto})
	require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)

	err = c.Register(DriverDefinition{Kind: ""})
	require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)

	require.NoError(t, c.Register(DriverDefinition{Kind: DriverKindPOSIX}))
	err = c.Register(DriverDefinition{Kind: DriverKindPOSIX})
	require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)

	_, err = c.Resolve(DriverKindJuiceFS)
	require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)

	_, err = c.MatchAuto(context.Background(), ProbeInput{MountPath: "/mnt"})
	require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)

	matcherErr := errors.New("mountinfo unreadable")
	require.NoError(t, c.Register(DriverDefinition{
		Kind:     DriverKindNFS4,
		Priority: DefaultPrioritySpecialized,
		MatchAuto: func(context.Context, ProbeInput) (bool, error) {
			return false, matcherErr
		},
	}))
	_, err = c.MatchAuto(context.Background(), ProbeInput{MountPath: "/mnt"})
	require.ErrorIs(t, err, matcherErr)
}
