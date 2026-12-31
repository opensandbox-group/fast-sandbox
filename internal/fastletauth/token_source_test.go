package fastletauth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fast-sandbox/internal/fastletauth/fastletauthtest"
)

func TestResolvePodServiceAccountIdentityPrefersEnvironment(t *testing.T) {
	identity, err := ResolvePodServiceAccountIdentity("ctrl-ns", "ctrl-sa")
	require.NoError(t, err)
	require.Equal(t, PodServiceAccountIdentity{Namespace: "ctrl-ns", ServiceAccount: "ctrl-sa"}, identity)
}

func TestResolvePodServiceAccountIdentityRejectsIncompleteIdentity(t *testing.T) {
	dir := t.TempDir()
	nsFile := filepath.Join(dir, "namespace")
	tokFile := filepath.Join(dir, "token")
	issuer := fastletauthtest.NewIssuer(t)
	require.NoError(t, os.WriteFile(nsFile, []byte("pod-ns\n"), 0o600))
	require.NoError(t, os.WriteFile(tokFile, []byte(issuer.Mint(fastletauthtest.MintOptions{
		Subject: "system:serviceaccount:pod-ns:pod-sa",
	})), 0o600))

	_, err := resolvePodServiceAccountIdentity("ctrl-ns", "", nsFile, tokFile)
	require.ErrorContains(t, err, "incomplete", "partial namespaceEnv override must fail even when in-pod files exist")

	_, err = resolvePodServiceAccountIdentity("", "ctrl-sa", nsFile, tokFile)
	require.ErrorContains(t, err, "incomplete", "partial serviceAccountEnv override must fail even when in-pod files exist")

	resolved, err := resolvePodServiceAccountIdentity("", "", nsFile, tokFile)
	require.NoError(t, err)
	require.Equal(t, PodServiceAccountIdentity{Namespace: "pod-ns", ServiceAccount: "pod-sa"}, resolved)

	require.NoError(t, os.WriteFile(nsFile, []byte("other-ns\n"), 0o600))
	_, err = resolvePodServiceAccountIdentity("", "", nsFile, tokFile)
	require.ErrorContains(t, err, "does not match pod namespace")
}

func TestResolvePodIssuerPrefersEnvironment(t *testing.T) {
	issuer, err := ResolvePodIssuer("https://issuer.example")
	require.NoError(t, err)
	require.Equal(t, "https://issuer.example", issuer)
}

func TestTokenRequestSourceMintsOnceAndRefreshes(t *testing.T) {
	var mintCalls int
	source := NewTokenRequestSource(func(ctx context.Context, namespace, name string, request *authenticationv1.TokenRequest) (*authenticationv1.TokenRequest, error) {
		mintCalls++
		require.Equal(t, "ctrl-ns", namespace)
		require.Equal(t, "ctrl-sa", name)
		require.Equal(t, []string{Audience}, request.Spec.Audiences)
		require.NotNil(t, request.Spec.ExpirationSeconds)
		require.Equal(t, int64(DefaultExpirationSeconds), *request.Spec.ExpirationSeconds)
		return &authenticationv1.TokenRequest{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Status: authenticationv1.TokenRequestStatus{
				Token:               "token-" + string(rune('a'+mintCalls)),
				ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Duration(*request.Spec.ExpirationSeconds) * time.Second)),
			},
		}, nil
	}, PodServiceAccountIdentity{Namespace: "ctrl-ns", ServiceAccount: "ctrl-sa"}, Audience)

	first, err := source.Token(t.Context())
	require.NoError(t, err)
	second, err := source.Token(t.Context())
	require.NoError(t, err)
	require.Equal(t, first, second, "the cached token must be reused before the refresh margin")
	require.Equal(t, 1, mintCalls)

	// Advance past the refresh margin (TTL 1h, margin 20min): the next call
	// mints a new token.
	later := time.Now().Add(DefaultExpirationSeconds*time.Second - DefaultRefreshBefore + 5*time.Minute)
	source.now = func() time.Time { return later }
	third, err := source.Token(t.Context())
	require.NoError(t, err)
	require.NotEqual(t, first, third)
	require.Equal(t, 2, mintCalls)
}

func TestTokenRequestSourceClampsRefreshMarginToShortLifetimes(t *testing.T) {
	var mintCalls int
	base := time.Now()
	now := base
	source := NewTokenRequestSource(func(ctx context.Context, namespace, name string, request *authenticationv1.TokenRequest) (*authenticationv1.TokenRequest, error) {
		mintCalls++
		// The cluster granted a lifetime shorter than the refresh margin (as
		// when --service-account-max-token-expiration clamps the request).
		return &authenticationv1.TokenRequest{Status: authenticationv1.TokenRequestStatus{
			Token:               "token-" + strconv.Itoa(mintCalls),
			ExpirationTimestamp: metav1.NewTime(base.Add(time.Second)),
		}}, nil
	}, PodServiceAccountIdentity{Namespace: "ns", ServiceAccount: "sa"}, Audience)
	source.RefreshBefore = time.Minute

	_, err := source.Token(t.Context())
	require.NoError(t, err)
	_, err = source.Token(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, mintCalls, "the margin must clamp to half the granted lifetime instead of re-minting per call")
	// Past the clamped horizon (lifetime/2 = 0.5s) the source re-mints.
	now = base.Add(600 * time.Millisecond)
	source.now = func() time.Time { return now }
	_, err = source.Token(t.Context())
	require.NoError(t, err)
	require.Equal(t, 2, mintCalls)
}

func TestTokenRequestSourceWrapsFailuresAsUnavailable(t *testing.T) {
	source := NewTokenRequestSource(func(ctx context.Context, namespace, name string, request *authenticationv1.TokenRequest) (*authenticationv1.TokenRequest, error) {
		return nil, errors.New("forbidden: no serviceaccounts/token grant")
	}, PodServiceAccountIdentity{Namespace: "ns", ServiceAccount: "sa"}, Audience)
	_, err := source.Token(t.Context())
	require.ErrorIs(t, err, ErrUnavailable)
	require.True(t, strings.Contains(err.Error(), "forbidden"), "the underlying RBAC error must stay visible for diagnosis")
}

func TestTokenRequestSourceDefaultsAudience(t *testing.T) {
	var audiences []string
	source := NewTokenRequestSource(func(ctx context.Context, namespace, name string, request *authenticationv1.TokenRequest) (*authenticationv1.TokenRequest, error) {
		audiences = request.Spec.Audiences
		return &authenticationv1.TokenRequest{Status: authenticationv1.TokenRequestStatus{
			Token:               "token",
			ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour)),
		}}, nil
	}, PodServiceAccountIdentity{Namespace: "ns", ServiceAccount: "sa"}, "")
	_, err := source.Token(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{Audience}, audiences)
}

// TestTokenRequestSourceSingleFlightsConcurrentMints proves concurrent
// callers share one TokenRequest: the mint runs outside the source lock, and
// followers await its single outcome instead of queueing sequential network
// calls.
func TestTokenRequestSourceSingleFlightsConcurrentMints(t *testing.T) {
	var mintCalls atomic.Int32
	release := make(chan struct{})
	source := NewTokenRequestSource(func(ctx context.Context, namespace, name string, request *authenticationv1.TokenRequest) (*authenticationv1.TokenRequest, error) {
		<-release
		mintCalls.Add(1)
		return &authenticationv1.TokenRequest{Status: authenticationv1.TokenRequestStatus{
			Token:               "shared-token",
			ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour)),
		}}, nil
	}, PodServiceAccountIdentity{Namespace: "ns", ServiceAccount: "sa"}, Audience)

	const callers = 8
	results := make(chan string, callers)
	for range callers {
		go func() {
			token, err := source.Token(t.Context())
			require.NoError(t, err)
			results <- token
		}()
	}
	// Let every caller join the in-flight mint before the leader proceeds;
	// stragglers that arrive after completion simply read the cached token,
	// so the assertions below hold either way.
	time.Sleep(50 * time.Millisecond)
	close(release)
	for range callers {
		require.Equal(t, "shared-token", <-results, "every concurrent caller must share the minted token")
	}
	require.Equal(t, int32(1), mintCalls.Load(), "a concurrent stampede must cost exactly one TokenRequest")
}

func TestTokenRequestSourceSingleFlightsFailures(t *testing.T) {
	var mintCalls atomic.Int32
	release := make(chan struct{})
	source := NewTokenRequestSource(func(ctx context.Context, namespace, name string, request *authenticationv1.TokenRequest) (*authenticationv1.TokenRequest, error) {
		<-release
		mintCalls.Add(1)
		return nil, errors.New("forbidden: no serviceaccounts/token grant")
	}, PodServiceAccountIdentity{Namespace: "ns", ServiceAccount: "sa"}, Audience)

	const callers = 4
	errs := make(chan error, callers)
	for range callers {
		go func() {
			_, err := source.Token(t.Context())
			errs <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	for range callers {
		err := <-errs
		require.ErrorIs(t, err, ErrUnavailable, "every joined caller must share the failed mint's outcome")
	}
	require.Equal(t, int32(1), mintCalls.Load(), "a failed mint must not trigger back-to-back TokenRequests from queued callers")
}
