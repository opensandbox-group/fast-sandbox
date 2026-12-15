package controllerinternal

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"fast-sandbox/internal/controlplane/reconciler"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/fastletauth/fastletauthtest"
)

type fakeManifestDeleter struct {
	err   error
	calls []reconciler.DeleteSnapshotManifestInput
}

func (f *fakeManifestDeleter) DeleteManifest(_ context.Context, input reconciler.DeleteSnapshotManifestInput) error {
	f.calls = append(f.calls, input)
	return f.err
}

type staticTokenSource string

func (s staticTokenSource) Token(context.Context) (string, error) {
	return string(s), nil
}

func TestServerAndClientAuthenticatedDeleteManifest(t *testing.T) {
	issuer := fastletauthtest.NewIssuer(t)
	allowedSubject := "system:serviceaccount:fast-sandbox-system:fast-sandbox-fastpath"
	auth, err := fastletauth.NewAuthenticator(issuer.URL(), Audience, []string{allowedSubject}, &http.Client{Timeout: time.Second}, fastletauth.WithRefreshInterval(time.Millisecond))
	require.NoError(t, err)

	deleter := &fakeManifestDeleter{}
	httpServer := httptest.NewServer(NewServer(deleter, auth))
	defer httpServer.Close()

	validDigest := strings.Repeat("a", 64)
	validRef := "oci://registry.example.com/snapshots/demo@sha256:" + validDigest
	input := reconciler.DeleteSnapshotManifestInput{
		Namespace:   "tenant-a",
		PoolRef:     "pool-a",
		ManifestRef: validRef,
		SnapshotID:  "snap-123",
	}

	// Valid subject + audience succeeds.
	validToken := issuer.Mint(fastletauthtest.MintOptions{Subject: allowedSubject, Audience: Audience})
	cli := NewClient(httpServer.URL, staticTokenSource(validToken))
	require.NoError(t, cli.DeleteManifest(t.Context(), input))
	require.Len(t, deleter.calls, 1)
	require.Equal(t, validDigest, deleter.calls[0].ArtifactDigest)

	// Missing token is rejected with non-retryable ErrControllerInternalDenied.
	noAuthCli := NewClient(httpServer.URL, nil)
	err = noAuthCli.DeleteManifest(t.Context(), input)
	require.ErrorIs(t, err, ErrControllerInternalDenied)

	// Wrong audience (Fastlet audience cannot replay against controller internal).
	wrongAudToken := issuer.Mint(fastletauthtest.MintOptions{Subject: allowedSubject, Audience: fastletauth.Audience})
	err = NewClient(httpServer.URL, staticTokenSource(wrongAudToken)).DeleteManifest(t.Context(), input)
	require.ErrorIs(t, err, ErrControllerInternalDenied)

	// Wrong subject is rejected with non-retryable ErrControllerInternalDenied.
	wrongSubToken := issuer.Mint(fastletauthtest.MintOptions{Subject: "system:serviceaccount:default:other", Audience: Audience})
	err = NewClient(httpServer.URL, staticTokenSource(wrongSubToken)).DeleteManifest(t.Context(), input)
	require.ErrorIs(t, err, ErrControllerInternalDenied)
}

func TestServerFailsClosedWhenAuthenticatorNil(t *testing.T) {
	validDigest := strings.Repeat("9", 64)
	validRef := "oci://registry.example.com/snapshots/demo@sha256:" + validDigest
	deleter := &fakeManifestDeleter{}
	httpServer := httptest.NewServer(NewServer(deleter, nil))
	defer httpServer.Close()

	err := NewClient(httpServer.URL, nil).DeleteManifest(t.Context(), reconciler.DeleteSnapshotManifestInput{
		Namespace:   "tenant-a",
		PoolRef:     "pool-a",
		ManifestRef: validRef,
		SnapshotID:  "snap-nil-auth",
	})
	require.ErrorIs(t, err, ErrControllerInternalUnavailable)
	require.Empty(t, deleter.calls)
}

func newUnauthenticatedTestServer(deleter ManifestDeleter) *Server {
	s := NewServer(deleter, nil)
	s.allowUnauthenticated = true
	return s
}

func TestServerAndClientErrorMapping(t *testing.T) {
	validDigest := strings.Repeat("b", 64)
	validRef := "oci://registry.example.com/snapshots/demo@sha256:" + validDigest
	input := reconciler.DeleteSnapshotManifestInput{
		Namespace:   "tenant-a",
		PoolRef:     "pool-a",
		ManifestRef: validRef,
		SnapshotID:  "snap-456",
	}

	t.Run("in-use conflict preserves counts", func(t *testing.T) {
		deleter := &fakeManifestDeleter{
			err: &reconciler.SnapshotManifestInUseError{
				ManifestRef:    validRef,
				Sandboxes:      2,
				ChildSnapshots: 1,
				ActiveOwners:   0,
			},
		}
		httpServer := httptest.NewServer(newUnauthenticatedTestServer(deleter))
		defer httpServer.Close()

		err := NewClient(httpServer.URL, nil).DeleteManifest(t.Context(), input)
		require.ErrorIs(t, err, reconciler.ErrSnapshotManifestInUse)
		var inUse *reconciler.SnapshotManifestInUseError
		require.ErrorAs(t, err, &inUse)
		require.Equal(t, 2, inUse.Sandboxes)
		require.Equal(t, 1, inUse.ChildSnapshots)
	})

	t.Run("not found secret maps to ErrControllerInternalNotFound without leaking secret name", func(t *testing.T) {
		deleter := &fakeManifestDeleter{
			err: apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "pool-a-registry"),
		}
		httpServer := httptest.NewServer(newUnauthenticatedTestServer(deleter))
		defer httpServer.Close()

		err := NewClient(httpServer.URL, nil).DeleteManifest(t.Context(), input)
		require.ErrorIs(t, err, ErrControllerInternalNotFound)
		require.NotContains(t, err.Error(), "pool-a-registry")
	})

	t.Run("internal error is sanitized", func(t *testing.T) {
		deleter := &fakeManifestDeleter{err: errors.New("internal rbac secret leak")}
		httpServer := httptest.NewServer(newUnauthenticatedTestServer(deleter))
		defer httpServer.Close()

		err := NewClient(httpServer.URL, nil).DeleteManifest(t.Context(), input)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "rbac secret leak")
		require.ErrorContains(t, err, "internal error deleting snapshot manifest")
	})

	t.Run("method not allowed", func(t *testing.T) {
		httpServer := httptest.NewServer(newUnauthenticatedTestServer(&fakeManifestDeleter{}))
		defer httpServer.Close()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, httpServer.URL+DeleteSnapshotManifestPath, nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
	})
}
