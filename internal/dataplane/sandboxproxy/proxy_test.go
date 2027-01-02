package sandboxproxy

import (
	"context"
	"crypto/ed25519"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	routeauth "fast-sandbox/internal/dataplane/auth"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/dataplane/fastletproxy"
)

type fakeResolver struct {
	cached     Route
	fresh      Route
	err        error
	freshCalls int
}

func (r *fakeResolver) Resolve(context.Context, string) (Route, error) {
	if r.err != nil {
		return Route{}, r.err
	}
	return r.cached, nil
}

func (r *fakeResolver) ResolveFresh(context.Context, string) (Route, error) {
	r.freshCalls++
	if r.err != nil {
		return Route{}, r.err
	}
	return r.fresh, nil
}

func TestDefaultTransportPoolSizing(t *testing.T) {
	require.GreaterOrEqual(t, defaultTransport.MaxIdleConns, 4096)
	require.GreaterOrEqual(t, defaultTransport.MaxIdleConnsPerHost, 64)
}

func TestSandboxProxyFallsBackOnStaleWatchAndForwardsToAssignedFastlet(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "/health", request.URL.Path)
		require.Contains(t, request.Header.Get("traceparent"), "4bf92f3577b34da6a3ce929d0e0e4736")
		_, _ = io.WriteString(writer, "ready")
	}))
	defer backend.Close()
	backendURL, err := url.Parse(backend.URL)
	require.NoError(t, err)
	backendPort, err := strconv.ParseUint(backendURL.Port(), 10, 16)
	require.NoError(t, err)

	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	store := fastletproxy.NewStore()
	localRoute := fastletproxy.Route{
		RouteKey: fastletproxy.RouteKey{SandboxUID: "uid-a", RouteGeneration: 2},
		RouteSpec: fastletproxy.RouteSpec{
			Namespace: "default", FastletPodUID: "pod-new", AssignmentAttempt: 2,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: backendURL.Hostname()}, State: fastletproxy.RouteReady,
		},
	}
	_, err = store.Apply(localRoute)
	require.NoError(t, err)
	var connections atomic.Int32
	fastlet := httptest.NewUnstartedServer(&fastletproxy.Proxy{Store: store, Verifier: verifier})
	fastlet.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	fastlet.Start()
	defer fastlet.Close()
	fastletURL, err := url.Parse(fastlet.URL)
	require.NoError(t, err)
	fastletPort, err := strconv.Atoi(fastletURL.Port())
	require.NoError(t, err)

	current := Route{
		Namespace: "default", SandboxUID: "uid-a", FastletPodUID: "pod-new", FastletPodIP: fastletURL.Hostname(),
		AssignmentAttempt: 2, RouteGeneration: 2,
	}
	resolver := &fakeResolver{cached: Route{
		Namespace: "default", SandboxUID: "uid-a", FastletPodUID: "pod-old", FastletPodIP: fastletURL.Hostname(),
		AssignmentAttempt: 1, RouteGeneration: 1,
	}, fresh: current}
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: "default", SandboxUID: "uid-a", TargetKind: routeauth.TargetKindPort,
		Protocol: "HTTP", TargetPort: uint32(backendPort), FastletPodUID: "pod-new",
		AssignmentAttempt: 2, RouteGeneration: 2,
	})
	require.NoError(t, err)

	server := httptest.NewServer(&Proxy{Resolver: resolver, Verifier: verifier, FastletPort: fastletPort})
	defer server.Close()
	request, err := http.NewRequest(http.MethodGet, server.URL+dataplane.RoutePath("uid-a", uint32(backendPort))+"/health", nil)
	require.NoError(t, err)
	request.Header.Set(dataplane.HeaderRouteCredential, token)
	request.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	request.Header.Set(dataplane.HeaderFastletPodUID, "attacker-value")
	for range 2 {
		response, err := http.DefaultClient.Do(request.Clone(request.Context()))
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, "ready", string(body))
	}
	require.Equal(t, int32(1), connections.Load())
	require.Equal(t, 2, resolver.freshCalls)
}

func TestSandboxProxyForwardsQueryUnchanged(t *testing.T) {
	// The capture server stands in for the assigned Fastlet Proxy.
	observed := make(chan string, 1)
	fastlet := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		observed <- request.RequestURI
	}))
	defer fastlet.Close()
	fastletURL, err := url.Parse(fastlet.URL)
	require.NoError(t, err)
	fastletPort, err := strconv.Atoi(fastletURL.Port())
	require.NoError(t, err)

	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	route := Route{
		Namespace: "default", SandboxUID: "uid-a", FastletPodUID: "pod-a", FastletPodIP: fastletURL.Hostname(),
		AssignmentAttempt: 1, RouteGeneration: 1,
	}
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: "default", SandboxUID: "uid-a", TargetKind: routeauth.TargetKindPort,
		Protocol: "HTTP", TargetPort: 8080, FastletPodUID: "pod-a",
		AssignmentAttempt: 1, RouteGeneration: 1,
	})
	require.NoError(t, err)
	server := httptest.NewServer(&Proxy{Resolver: &fakeResolver{cached: route, fresh: route}, Verifier: verifier, FastletPort: fastletPort})
	defer server.Close()

	for _, suffix := range []string{"/search?b=2&a=1", "/search?filter=a;b&limit=10", "/search?q=100%&limit=10"} {
		t.Run(suffix, func(t *testing.T) {
			path := dataplane.RoutePath("uid-a", 8080) + suffix
			request, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
			require.NoError(t, err)
			request.Header.Set(dataplane.HeaderRouteCredential, token)
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.Equal(t, path, <-observed)
		})
	}
}

func TestSandboxProxyReportsRetryableNotReady(t *testing.T) {
	publicKey, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodGet, dataplane.RoutePath("uid-a", 8080), nil)
	request.Header.Set(dataplane.HeaderRouteCredential, "invalid")
	response := httptest.NewRecorder()
	(&Proxy{Resolver: &fakeResolver{err: ErrSandboxNotReady}, Verifier: verifier}).ServeHTTP(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Equal(t, "1", response.Header().Get("Retry-After"))
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestSandboxProxyForwardsIPv6FastletAddressAndEscapedPath(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)

	route := Route{
		Namespace: "default", SandboxUID: "uid-v6", FastletPodUID: "pod-v6",
		FastletPodIP: "2001:db8::10", AssignmentAttempt: 1, RouteGeneration: 2,
	}
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: "default", SandboxUID: "uid-v6", TargetKind: routeauth.TargetKindComponent,
		ComponentName: "execd", Protocol: "HTTP", TargetPort: 44772,
		FastletPodUID: "pod-v6", AssignmentAttempt: 1, RouteGeneration: 2,
	})
	require.NoError(t, err)

	var gotScheme, gotHost, gotEscapedPath string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotScheme = req.URL.Scheme
		gotHost = req.URL.Host
		gotEscapedPath = req.URL.EscapedPath()
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("ipv6-ok")),
		}, nil
	})
	resolver := &fakeResolver{
		cached: Route{
			Namespace: "default", SandboxUID: "uid-v6", FastletPodUID: "pod-old",
			FastletPodIP: "2001:db8::9", AssignmentAttempt: 1, RouteGeneration: 1,
		},
		fresh: route,
	}
	proxy := &Proxy{Resolver: resolver, Verifier: verifier, Transport: transport, FastletPort: 5780}
	target := dataplane.ComponentRoutePath("uid-v6", "execd") + "/files/team%2Freport"
	request := httptest.NewRequest(http.MethodGet, target, nil)
	request.Header.Set(dataplane.HeaderRouteCredential, token)
	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, "ipv6-ok", recorder.Body.String())
	require.Equal(t, "http", gotScheme)
	require.Equal(t, "[2001:db8::10]:5780", gotHost)
	require.Equal(t, target, gotEscapedPath)
	require.Equal(t, 1, resolver.freshCalls)
}
