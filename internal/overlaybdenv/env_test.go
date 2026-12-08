package overlaybdenv

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLookupPrefersCurrentNameAndFallsBackToLegacy(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OVERLAYBD_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "1")

	value, ok := Lookup("FAST_SANDBOX_OVERLAYBD_ENABLED")
	require.True(t, ok)
	require.Equal(t, "true", value)

	// The deprecated FAST_SANDBOX_OCI_* spelling still resolves for names
	// that are unset under the current prefix.
	value, ok = Lookup("FAST_SANDBOX_OVERLAYBD_PLAIN_HTTP")
	require.True(t, ok)
	require.Equal(t, "1", value)

	_, ok = Lookup("FAST_SANDBOX_OVERLAYBD_SNAPSHOT_REPOSITORY")
	require.False(t, ok)
}

func TestGetReturnsFallbackWhenUnset(t *testing.T) {
	require.Equal(t, "false", Get("FAST_SANDBOX_OVERLAYBD_ENABLED", "false"))
}

func TestLookupIgnoresLegacyNameForUnrelatedPrefixes(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	_, ok := Lookup("FAST_SANDBOX_OTHER_ENABLED")
	require.False(t, ok)
}
