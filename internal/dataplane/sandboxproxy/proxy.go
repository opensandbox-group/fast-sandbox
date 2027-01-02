package sandboxproxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	routeauth "fast-sandbox/internal/dataplane/auth"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/observability"
)

const (
	DefaultAddress   = ":8080"
	proxyCopyBufSize = 32 * 1024
)

var defaultTransport = &http.Transport{
	Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: false, DisableCompression: true,
	MaxIdleConns: 4096, MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second,
}

type sliceBufferPool struct {
	pool sync.Pool
}

func newSliceBufferPool(size int) *sliceBufferPool {
	return &sliceBufferPool{
		pool: sync.Pool{
			New: func() any {
				buf := make([]byte, size)
				return &buf
			},
		},
	}
}

func (p *sliceBufferPool) Get() []byte {
	return *p.pool.Get().(*[]byte)
}

func (p *sliceBufferPool) Put(buf []byte) {
	if cap(buf) < proxyCopyBufSize {
		return
	}
	buf = buf[:proxyCopyBufSize]
	p.pool.Put(&buf)
}

var sharedCopyBufferPool = newSliceBufferPool(proxyCopyBufSize)

type proxyStateKey struct{}

type proxyRequestState struct {
	transport    http.RoundTripper
	upstream     string
	token        string
	metricResult *string
	requestErr   *error
}

type contextRoundTripper struct{}

func (contextRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	state, ok := req.Context().Value(proxyStateKey{}).(*proxyRequestState)
	if !ok || state == nil || state.transport == nil {
		return nil, errors.New("sandbox proxy upstream transport is not configured")
	}
	return state.transport.RoundTrip(req)
}

type Proxy struct {
	Resolver    Resolver
	Verifier    *routeauth.Verifier
	Transport   http.RoundTripper
	FastletPort int

	reverseProxyOnce sync.Once
	reverseProxy     *httputil.ReverseProxy
}

func (p *Proxy) getReverseProxy() *httputil.ReverseProxy {
	p.reverseProxyOnce.Do(func() {
		p.reverseProxy = &httputil.ReverseProxy{
			Transport:     contextRoundTripper{},
			BufferPool:    sharedCopyBufferPool,
			FlushInterval: -1,
			Rewrite: func(proxyRequest *httputil.ProxyRequest) {
				state, _ := proxyRequest.In.Context().Value(proxyStateKey{}).(*proxyRequestState)
				proxyRequest.Out.URL.Scheme = "http"
				if state != nil {
					proxyRequest.Out.URL.Host = state.upstream
				}
				// ReverseProxy drops query parameters it cannot parse before
				// Rewrite runs; the proxy does not read them, so forward the
				// query as received.
				proxyRequest.Out.URL.RawQuery = proxyRequest.In.URL.RawQuery
				proxyRequest.Out.Host = proxyRequest.In.Host
				stripForwardingAuthority(proxyRequest.Out.Header)
				if state != nil {
					proxyRequest.Out.Header.Set(dataplane.HeaderRouteCredential, state.token)
				}
				observability.InjectHTTP(proxyRequest.Out.Context(), proxyRequest.Out.Header)
			},
			ErrorHandler: func(response http.ResponseWriter, req *http.Request, proxyErr error) {
				if state, ok := req.Context().Value(proxyStateKey{}).(*proxyRequestState); ok && state != nil {
					if state.metricResult != nil {
						*state.metricResult = "upstream_error"
					}
					if state.requestErr != nil {
						*state.requestErr = proxyErr
					}
				}
				writeProxyError(response, http.StatusBadGateway, dataplane.ProxyErrorUpstreamUnavailable, "assigned Fastlet Proxy unavailable: "+proxyErr.Error())
			},
		}
	})
	return p.reverseProxy
}

func (p *Proxy) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	request, span := observability.StartHTTPServer(request, "sandbox-proxy")
	started := time.Now()
	metricResult := "success"
	var requestErr error
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.String("fast_sandbox.proxy_result", metricResult))
		}
		observability.End(span, requestErr)
		observeSandboxProxy(metricResult, started)
	}()
	// Parse the escaped path so percent-encoded characters in segments or the
	// upstream suffix are not decoded into path separators before forwarding.
	sandboxUID, targetPort, componentName, err := parseSandboxTarget(request.URL.EscapedPath())
	if err != nil {
		metricResult = "invalid_route"
		requestErr = err
		writeProxyError(writer, http.StatusBadRequest, dataplane.ProxyErrorRouteUnavailable, err.Error())
		return
	}
	if p.Resolver == nil || p.Verifier == nil {
		metricResult = "unconfigured"
		requestErr = errors.New("Sandbox Proxy is not configured")
		writeProxyError(writer, http.StatusServiceUnavailable, dataplane.ProxyErrorRouteUnavailable, requestErr.Error())
		return
	}
	token, err := routeCredential(request.Header.Get(dataplane.HeaderRouteCredential))
	if err != nil {
		metricResult = "missing_credential"
		requestErr = err
		writeProxyError(writer, http.StatusUnauthorized, dataplane.ProxyErrorCredentialRejected, err.Error())
		return
	}
	const metricResultCredentialRejected = "credential_rejected"

	var claims routeauth.Claims
	if componentName != "" {
		var verifyErr error
		claims, verifyErr = p.Verifier.Verify(token)
		if verifyErr != nil || claims.SandboxUID != sandboxUID ||
			claims.TargetKind != routeauth.TargetKindComponent || claims.ComponentName != componentName {
			metricResult = metricResultCredentialRejected
			requestErr = errors.New("route credential rejected")
			writeProxyError(writer, http.StatusForbidden, dataplane.ProxyErrorCredentialRejected, "route credential rejected")
			return
		}
		targetPort = claims.TargetPort
	}
	route, err := p.Resolver.Resolve(request.Context(), sandboxUID)
	if err != nil {
		metricResult = "resolve_error"
		requestErr = err
		writeResolveError(writer, err)
		return
	}
	if span.IsRecording() {
		request = request.WithContext(observability.WithIdentity(request.Context(), observability.Identity{
			Namespace: route.Namespace, SandboxUID: route.SandboxUID, FastletPodUID: route.FastletPodUID,
			AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration, TargetPort: targetPort,
		}))
	}
	if componentName == "" {
		claims, err = p.Verifier.Verify(token)
		if err != nil {
			metricResult = metricResultCredentialRejected
			requestErr = errors.New("route credential rejected")
			writeProxyError(writer, http.StatusForbidden, dataplane.ProxyErrorCredentialRejected, "route credential rejected")
			return
		}
	}
	if !claimsMatchRoute(claims, targetPort, componentName, route) {
		// Watch delivery may lag behind a freshly issued credential. One direct
		// API-server read distinguishes temporary cache lag from a stale token.
		route, err = p.Resolver.ResolveFresh(request.Context(), sandboxUID)
		if err != nil {
			metricResult = "resolve_error"
			requestErr = err
			writeResolveError(writer, err)
			return
		}
		if span.IsRecording() {
			request = request.WithContext(observability.WithIdentity(request.Context(), observability.Identity{
				Namespace: route.Namespace, SandboxUID: route.SandboxUID, FastletPodUID: route.FastletPodUID,
				AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration, TargetPort: targetPort,
			}))
		}
		if !claimsMatchRoute(claims, targetPort, componentName, route) {
			metricResult = metricResultCredentialRejected
			requestErr = errors.New("route credential rejected")
			writeProxyError(writer, http.StatusForbidden, dataplane.ProxyErrorCredentialRejected, "route credential rejected")
			return
		}
	}
	port := p.FastletPort
	if port <= 0 {
		port = 5780
	}
	upstream := net.JoinHostPort(route.FastletPodIP, strconv.Itoa(port))
	transport := p.Transport
	if transport == nil {
		transport = defaultTransport
	}
	state := &proxyRequestState{
		transport:    transport,
		upstream:     upstream,
		token:        token,
		metricResult: &metricResult,
		requestErr:   &requestErr,
	}
	p.getReverseProxy().ServeHTTP(writer, request.WithContext(context.WithValue(request.Context(), proxyStateKey{}, state)))
}

func parseSandboxTarget(path string) (sandboxUID string, port uint32, component string, err error) {
	if strings.HasPrefix(path, "/v2/sandboxes/") {
		sandboxUID, component, _, err = dataplane.ParseComponentRoutePath(path)
		return
	}
	sandboxUID, port, _, err = dataplane.ParseRoutePath(path)
	return
}

func claimsMatchRoute(claims routeauth.Claims, targetPort uint32, componentName string, route Route) bool {
	targetKind := routeauth.TargetKindPort
	if componentName != "" {
		targetKind = routeauth.TargetKindComponent
	}
	return claims.Namespace == route.Namespace &&
		claims.SandboxUID == route.SandboxUID &&
		claims.TargetPort == targetPort &&
		claims.TargetKind == targetKind &&
		claims.ComponentName == componentName &&
		claims.FastletPodUID == route.FastletPodUID &&
		claims.AssignmentAttempt == route.AssignmentAttempt &&
		claims.RouteGeneration == route.RouteGeneration
}

func routeCredential(value string) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", errors.New("route credential is required")
	}
	return strings.TrimSpace(value), nil
}

func stripForwardingAuthority(headers http.Header) {
	headers.Del(dataplane.HeaderForwardedNamespace)
	headers.Del(dataplane.HeaderRouteCredential)
	headers.Del(dataplane.HeaderFastletPodUID)
	headers.Del(dataplane.HeaderAssignmentAttempt)
	headers.Del(dataplane.HeaderRouteGeneration)
}

func writeResolveError(writer http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrSandboxNotFound):
		writeProxyError(writer, http.StatusNotFound, dataplane.ProxyErrorRouteUnavailable, err.Error())
	case errors.Is(err, ErrSandboxNotReady), errors.Is(err, ErrFastletUnavailable):
		writer.Header().Set("Retry-After", "1")
		writeProxyError(writer, http.StatusServiceUnavailable, dataplane.ProxyErrorRouteUnavailable, err.Error())
	default:
		writeProxyError(writer, http.StatusBadGateway, dataplane.ProxyErrorRouteUnavailable, err.Error())
	}
}

func writeProxyError(writer http.ResponseWriter, status int, code, message string) {
	writer.Header().Set(dataplane.HeaderProxyError, code)
	http.Error(writer, message, status)
}
