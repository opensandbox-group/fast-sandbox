package catalog

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecontract "fast-sandbox/internal/volume/contract"
)

func TestBuiltinCatalogResolvesPOSIXAndMatchesAutoFallback(t *testing.T) {
	c := Builtin()

	def, err := c.Resolve(DriverKindPOSIX)
	require.NoError(t, err)
	assert.Equal(t, DriverKindPOSIX, def.Kind)
	assert.Equal(t, []volumecontract.DriverKind{DriverKindPOSIX}, c.Names())

	matched, err := c.MatchAuto(context.Background(), ProbeInput{
		MountPath: "/var/lib/fast-sandbox/volumes",
		FSType:    0x58465342, // XFS
	})
	require.NoError(t, err)
	assert.Equal(t, DriverKindPOSIX, matched.Kind)
}

func TestCatalogMatchAutoPrefersHigherPrioritySpecializedDriver(t *testing.T) {
	c := Builtin()
	const nfsSuperMagic int64 = 0x6969

	require.NoError(t, c.Register(DriverDefinition{
		Kind:     DriverKindNFS4,
		Priority: DefaultPrioritySpecialized,
		MatchAuto: func(_ context.Context, input ProbeInput) (bool, error) {
			return input.FSType == nfsSuperMagic, nil
		},
	}))

	nfsMatch, err := c.MatchAuto(context.Background(), ProbeInput{
		MountPath: "/var/lib/fast-sandbox/volumes",
		FSType:    nfsSuperMagic,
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
