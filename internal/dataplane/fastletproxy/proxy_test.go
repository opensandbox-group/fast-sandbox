package fastletproxy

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
)

func TestProxyForwardsArbitraryPortPreservesApplicationAuthorizationAndStripsRouteAuthority(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "/command/run", request.URL.Path)
		require.Equal(t, "large=true", request.URL.RawQuery)
		require.Equal(t, "Bearer application-token", request.Header.Get("Authorization"))
		require.Empty(t, request.Header.Get(dataplane.HeaderRouteCredential))
		require.Empty(t, request.Header.Get(dataplane.HeaderRouteGeneration))
		require.Contains(t, request.Header.Get("traceparent"), "4bf92f3577b34da6a3ce929d0e0e4736")
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: ready\n\n")
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)
	portNumber, err := parseTestPort(upstreamURL.Port())
	require.NoError(t, err)

	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	route := Route{
		RouteKey: RouteKey{SandboxUID: "uid-a", RouteGeneration: 7},
		RouteSpec: RouteSpec{
			Namespace: "default", FastletPodUID: "pod-a", AssignmentAttempt: 4,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: upstreamURL.Hostname()}, State: RouteReady,
		},
	}
	store := NewStore()
	_, err = store.Apply(route)
	require.NoError(t, err)
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: route.Namespace, SandboxUID: route.SandboxUID, TargetKind: routeauth.TargetKindPort,
		Protocol: "HTTP", TargetPort: portNumber,
		FastletPodUID: route.FastletPodUID, AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration,
	})
	require.NoError(t, err)

	proxy := httptest.NewServer(&Proxy{Store: store, Verifier: verifier})
	defer proxy.Close()
	request, err := http.NewRequest(http.MethodPost, proxy.URL+dataplane.RoutePath("uid-a", portNumber)+"/command/run?large=true", strings.NewReader("payload"))
	require.NoError(t, err)
	request.Header.Set(dataplane.HeaderRouteCredential, token)
	request.Header.Set("Authorization", "Bearer application-token")
	request.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	setTestRouteHeaders(request.Header, route)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "data: ready\n\n", string(body))
}

func TestProxyDoesNotTreatCallerAuthorizationAsRouteCredential(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "Bearer application-token", request.Header.Get("Authorization"))
		writer.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)
	userPort, err := parseTestPort(upstreamURL.Port())
	require.NoError(t, err)

	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	route := Route{
		RouteKey: RouteKey{SandboxUID: "uid-a", RouteGeneration: 7},
		RouteSpec: RouteSpec{
			Namespace: "default", FastletPodUID: "pod-a", AssignmentAttempt: 4,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: upstreamURL.Hostname()}, State: RouteReady,
		},
	}
	store := NewStore()
	_, err = store.Apply(route)
	require.NoError(t, err)
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: route.Namespace, SandboxUID: route.SandboxUID, TargetKind: routeauth.TargetKindPort,
		Protocol: "HTTP", TargetPort: userPort,
		FastletPodUID: route.FastletPodUID, AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration,
	})
	require.NoError(t, err)

	request := httptest.NewRequest(http.MethodGet, dataplane.RoutePath(route.SandboxUID, userPort), nil)
	request.Header.Set(dataplane.HeaderRouteCredential, token)
	request.Header.Set("Authorization", "Bearer application-token")
	response := httptest.NewRecorder()
	(&Proxy{Store: store, Verifier: verifier}).ServeHTTP(response, request)
	require.Equal(t, http.StatusNoContent, response.Code)
}

func TestProxyRejectsStaleCredentialWithoutSeparateFenceHeaders(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	route := testRoute(2)
	store := NewStore()
	_, err = store.Apply(route)
	require.NoError(t, err)
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: route.Namespace, SandboxUID: route.SandboxUID, TargetKind: routeauth.TargetKindPort,
		Protocol: "HTTP", TargetPort: 8080,
		FastletPodUID: route.FastletPodUID, AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: 1,
	})
	require.NoError(t, err)

	request := httptest.NewRequest(http.MethodGet, dataplane.RoutePath(route.SandboxUID, 8080), nil)
	request.Header.Set(dataplane.HeaderRouteCredential, token)
	response := httptest.NewRecorder()
	(&Proxy{Store: store, Verifier: verifier}).ServeHTTP(response, request)
	require.Equal(t, http.StatusForbidden, response.Code)
	require.Equal(t, dataplane.ProxyErrorCredentialRejected, response.Header().Get(dataplane.HeaderProxyError))
}

func TestProxyMarksPlatformFailuresAndStripsApplicationErrorHeader(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)
	route := testRoute(2)
	store := NewStore()
	_, err = store.Apply(route)
	require.NoError(t, err)

	staleRequest := httptest.NewRequest(http.MethodGet, dataplane.RoutePath(route.SandboxUID, 8080), nil)
	staleRequest.Header.Set(dataplane.HeaderRouteCredential, "invalid")
	staleResponse := httptest.NewRecorder()
	(&Proxy{Store: store, Verifier: verifier}).ServeHTTP(staleResponse, staleRequest)
	require.Equal(t, http.StatusForbidden, staleResponse.Code)
	require.Equal(t, dataplane.ProxyErrorCredentialRejected, staleResponse.Header().Get(dataplane.HeaderProxyError))

	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set(dataplane.HeaderProxyError, "forged-by-application")
		writer.WriteHeader(http.StatusTeapot)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)
	upstreamPort, err := parseTestPort(upstreamURL.Port())
	require.NoError(t, err)
	appRoute := route
	appRoute.Access.Address = upstreamURL.Hostname()
	appStore := NewStore()
	_, err = appStore.Apply(appRoute)
	require.NoError(t, err)
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: appRoute.Namespace, SandboxUID: appRoute.SandboxUID, TargetKind: routeauth.TargetKindPort,
		Protocol: "HTTP", TargetPort: upstreamPort, FastletPodUID: appRoute.FastletPodUID,
		AssignmentAttempt: appRoute.AssignmentAttempt, RouteGeneration: appRoute.RouteGeneration,
	})
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodGet, dataplane.RoutePath(appRoute.SandboxUID, upstreamPort), nil)
	request.Header.Set(dataplane.HeaderRouteCredential, token)
	response := httptest.NewRecorder()
	(&Proxy{Store: appStore, Verifier: verifier}).ServeHTTP(response, request)
	require.Equal(t, http.StatusTeapot, response.Code)
	require.Empty(t, response.Header().Get(dataplane.HeaderProxyError))
}

func setTestRouteHeaders(headers http.Header, route Route) {
	headers.Set(dataplane.HeaderFastletPodUID, route.FastletPodUID)
	headers.Set(dataplane.HeaderAssignmentAttempt, strconv.FormatInt(route.AssignmentAttempt, 10))
	headers.Set(dataplane.HeaderRouteGeneration, strconv.FormatInt(route.RouteGeneration, 10))
	headers.Set(dataplane.HeaderForwardedNamespace, route.Namespace)
}

func TestProxyNilTransportPoolsWithinRouteAndIsolatesRecycledSlotIPs(t *testing.T) {
	type connOwnerKey struct{}
	var (
		connections  atomic.Int32
		currentVMGen atomic.Int32
	)
	currentVMGen.Store(1)

	// Simulate Firecracker VMs sharing a recycled TAP slot IP: when an old VM
	// is killed with SIGKILL, no TCP FIN/RST is sent while the connection sits
	// idle; if a new VM on the same IP later receives data on the predecessor's
	// 4-tuple, its guest kernel immediately resets the connection.
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		connVMGen, _ := req.Context().Value(connOwnerKey{}).(int32)
		if connVMGen != currentVMGen.Load() {
			hijacker, ok := writer.(http.Hijacker)
			if ok {
				conn, _, hijackErr := hijacker.Hijack()
				if hijackErr == nil {
					if tcpConn, isTCP := conn.(*net.TCPConn); isTCP {
						_ = tcpConn.SetLinger(0)
					}
					_ = conn.Close()
					return
				}
			}
			http.Error(writer, "stale connection", http.StatusBadGateway)
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		_, _ = io.WriteString(writer, "ok")
	}))
	upstream.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		return context.WithValue(ctx, connOwnerKey{}, currentVMGen.Load())
	}
	upstream.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	upstream.Start()
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)
	portNumber, err := parseTestPort(upstreamURL.Port())
	require.NoError(t, err)

	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(publicKey, time.Now)
	require.NoError(t, err)

	store := NewStore()
	t.Cleanup(store.CloseIdleConnections)
	proxy := &Proxy{Store: store, Verifier: verifier}
	require.Nil(t, proxy.Transport)

	issueAndPost := func(route Route) *httptest.ResponseRecorder {
		token, _, tokenErr := issuer.Issue(routeauth.Claims{
			Namespace: route.Namespace, SandboxUID: route.SandboxUID, TargetKind: routeauth.TargetKindPort,
			Protocol: "HTTP", TargetPort: portNumber, FastletPodUID: route.FastletPodUID,
			AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration,
		})
		require.NoError(t, tokenErr)
		request := httptest.NewRequest(http.MethodPost, dataplane.RoutePath(route.SandboxUID, portNumber)+"/command", strings.NewReader(`{"command":["mkdir","-p","/tmp/cbv"]}`))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(dataplane.HeaderRouteCredential, token)
		recorder := httptest.NewRecorder()
		proxy.ServeHTTP(recorder, request)
		return recorder
	}

	routeA := Route{
		RouteKey: RouteKey{SandboxUID: "uid-slot-a", RouteGeneration: 1},
		RouteSpec: RouteSpec{
			Namespace: "default", FastletPodUID: "pod-a", AssignmentAttempt: 1,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: upstreamURL.Hostname()}, State: RouteReady,
		},
	}
	_, err = store.Apply(routeA)
	require.NoError(t, err)

	// Consecutive requests to the same fenced Route instance reuse one pooled connection.
	for range 3 {
		recorder := issueAndPost(routeA)
		require.Equal(t, http.StatusOK, recorder.Code)
	}
	require.Equal(t, int32(1), connections.Load(), "requests to the same Route instance must reuse keep-alive connections")

	// Delete Sandbox A and boot Sandbox B on the exact same recycled slot IP,
	// then immediately send a non-idempotent POST (--skip-health-check).
	_, err = store.Delete(routeA.SandboxUID, routeA.RouteGeneration)
	require.NoError(t, err)
	currentVMGen.Store(2)

	routeB := Route{
		RouteKey: RouteKey{SandboxUID: "uid-slot-b", RouteGeneration: 1},
		RouteSpec: RouteSpec{
			Namespace: "default", FastletPodUID: "pod-a", AssignmentAttempt: 1,
			Access: dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: upstreamURL.Hostname()}, State: RouteReady,
		},
	}
	_, err = store.Apply(routeB)
	require.NoError(t, err)
	recorder := issueAndPost(routeB)
	require.Equal(t, http.StatusOK, recorder.Code, "new Sandbox on recycled slot IP must not reuse a zombie idle socket from the previous Sandbox")
	require.Equal(t, int32(2), connections.Load())

	// Same SandboxUID advancing to RouteGeneration 2 (pause/resume on the same slot IP)
	// must also dial fresh rather than writing POST onto pre-pause TCP state.
	currentVMGen.Store(3)
	routeBGen2 := routeB
	routeBGen2.RouteGeneration = 2
	routeBGen2.AssignmentAttempt = 2
	rev, err := store.Apply(routeBGen2)
	require.NoError(t, err)
	recorder = issueAndPost(routeBGen2)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, int32(3), connections.Load())

	// Suspending and resuming the same generation must discard pre-suspension sockets.
	rev, err = store.SetSuspended(routeBGen2.SandboxUID, routeBGen2.RouteGeneration, rev, true)
	require.NoError(t, err)
	currentVMGen.Store(4)
	rev, err = store.SetSuspended(routeBGen2.SandboxUID, routeBGen2.RouteGeneration, rev, false)
	require.NoError(t, err)
	recorder = issueAndPost(routeBGen2)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, int32(4), connections.Load())

	// Routine ReconcileRoutes (ResumeRoute + idempotent ApplyRoute on an already-ready
	// route) must keep warm keep-alive connections intact.
	_, err = store.SetSuspended(routeBGen2.SandboxUID, routeBGen2.RouteGeneration, rev, false)
	require.NoError(t, err)
	_, err = store.Apply(routeBGen2)
	require.NoError(t, err)
	recorder = issueAndPost(routeBGen2)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, int32(4), connections.Load(), "idempotent reconciliation of an already-ready route must preserve warm keep-alive connections")
}

func parseTestPort(value string) (uint32, error) {
	parsed, err := strconv.ParseUint(value, 10, 16)
	if err != nil {
		return 0, err
	}
	return uint32(parsed), nil
}
