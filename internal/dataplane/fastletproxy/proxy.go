package fastletproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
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
	DefaultDataAddress = ":5780"
	proxyCopyBufSize   = 32 * 1024
)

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
	upstreamPath string
	rawPath      string
	metricResult *string
	requestErr   *error
}

type contextRoundTripper struct{}

func (contextRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	state, ok := req.Context().Value(proxyStateKey{}).(*proxyRequestState)
	if !ok || state == nil || state.transport == nil {
		return nil, errors.New("proxy upstream transport is not configured")
	}
	return state.transport.RoundTrip(req)
}

type Proxy struct {
	Store     *Store
	Verifier  *routeauth.Verifier
	Transport http.RoundTripper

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
					proxyRequest.Out.URL.Path = state.upstreamPath
					proxyRequest.Out.URL.RawPath = state.rawPath
				}
				// ReverseProxy drops query parameters it cannot parse before
				// Rewrite runs; the proxy does not read them, so forward the
				// query as received.
				proxyRequest.Out.URL.RawQuery = proxyRequest.In.URL.RawQuery
				proxyRequest.Out.Host = proxyRequest.In.Host
				stripRouteHeaders(proxyRequest.Out.Header)
				observability.InjectHTTP(proxyRequest.Out.Context(), proxyRequest.Out.Header)
			},
			ModifyResponse: func(response *http.Response) error {
				// A Sandbox application cannot forge a platform routing error.
				response.Header.Del(dataplane.HeaderProxyError)
				return nil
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
				writeProxyError(response, http.StatusBadGateway, dataplane.ProxyErrorUpstreamUnavailable, "sandbox upstream unavailable: "+proxyErr.Error())
			},
		}
	})
	return p.reverseProxy
}

func (p *Proxy) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	request, span := observability.StartHTTPServer(request, "fastlet-proxy")
	started := time.Now()
	metricAccess, metricResult := "", "success"
	var requestErr error
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(
				attribute.String("fast_sandbox.access_kind", metricAccess),
				attribute.String("fast_sandbox.proxy_result", metricResult),
			)
		}
		observability.End(span, requestErr)
		observeFastletProxy(metricAccess, metricResult, started)
	}()
	// Parse the escaped path so the suffix keeps escapes such as %2F, which
	// the decoded Path would turn into separators.
	sandboxUID, targetPort, componentName, suffix, err := parseTarget(request.URL.EscapedPath())
	var upstreamPath string
	if err == nil {
		upstreamPath, err = url.PathUnescape(suffix)
	}
	if err != nil {
		metricResult = "invalid_route"
		requestErr = err
		writeProxyError(writer, http.StatusBadRequest, dataplane.ProxyErrorRouteUnavailable, err.Error())
		return
	}
	if p.Store == nil || p.Verifier == nil {
		metricResult = "unconfigured"
		requestErr = errors.New("Fastlet Proxy is not configured")
		writeProxyError(writer, http.StatusServiceUnavailable, dataplane.ProxyErrorRouteUnavailable, requestErr.Error())
		return
	}
	entry, err := p.Store.lookupEntryReadOnly(sandboxUID)
	if err != nil {
		metricResult = "route_unavailable"
		requestErr = err
		status := http.StatusNotFound
		if errors.Is(err, ErrRouteDraining) {
			status = http.StatusServiceUnavailable
		}
		writeProxyError(writer, status, dataplane.ProxyErrorRouteUnavailable, err.Error())
		return
	}
	route := &entry.route
	targetKind := routeauth.TargetKindPort
	protocol := "HTTP"
	if componentName != "" {
		component, found := route.Components[componentName]
		if !found {
			metricResult = "component_not_found"
			requestErr = errors.New("Infra Component route not found")
			writeProxyError(writer, http.StatusNotFound, dataplane.ProxyErrorComponentNotFound, requestErr.Error())
			return
		}
		if !strings.EqualFold(component.Protocol, "HTTP") {
			metricResult = "unsupported_component_protocol"
			requestErr = fmt.Errorf("infra Component protocol %q is not supported", component.Protocol)
			writeProxyError(writer, http.StatusNotImplemented, dataplane.ProxyErrorComponentNotReady, requestErr.Error())
			return
		}
		targetPort = component.Port
		targetKind = routeauth.TargetKindComponent
		protocol = component.Protocol
	}
	if span.IsRecording() {
		request = request.WithContext(observability.WithIdentity(request.Context(), observability.Identity{
			Namespace: route.Namespace, SandboxUID: route.SandboxUID, FastletPodUID: route.FastletPodUID,
			AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration, TargetPort: targetPort,
		}))
	}
	token, err := routeCredential(request.Header.Get(dataplane.HeaderRouteCredential))
	if err != nil {
		metricResult = "missing_credential"
		requestErr = err
		writeProxyError(writer, http.StatusUnauthorized, dataplane.ProxyErrorCredentialRejected, err.Error())
		return
	}
	_, err = p.Verifier.VerifyExpected(token, routeauth.Claims{
		Namespace: route.Namespace, SandboxUID: route.SandboxUID, TargetPort: targetPort,
		TargetKind: targetKind, ComponentName: componentName, Protocol: protocol,
		FastletPodUID: route.FastletPodUID, AssignmentAttempt: route.AssignmentAttempt, RouteGeneration: route.RouteGeneration,
	})
	if err != nil {
		metricResult = "credential_rejected"
		requestErr = errors.New("route credential rejected")
		writeProxyError(writer, http.StatusForbidden, dataplane.ProxyErrorCredentialRejected, "route credential rejected")
		return
	}
	p.Store.recordActivityEntry(entry)
	var upstream string
	transport := p.Transport
	switch route.Access.Kind {
	case dataplane.AccessKindDirectIP:
		metricAccess = string(dataplane.AccessKindDirectIP)
		if !entry.directIPValid {
			metricResult = "invalid_access"
			requestErr = errors.New("direct IP route address is invalid")
			writeProxyError(writer, http.StatusNotImplemented, dataplane.ProxyErrorRouteUnavailable, requestErr.Error())
			return
		}
		if componentName != "" {
			upstream = entry.componentUpstreams[componentName]
		}
		if upstream == "" {
			upstream = net.JoinHostPort(route.Access.Address, strconv.Itoa(int(targetPort)))
		}
		if transport == nil {
			transport = entry.transport
		}
		if transport == nil {
			ephemeral := newRouteTransport()
			defer ephemeral.CloseIdleConnections()
			transport = ephemeral
		}
	default:
		metricResult = "unsupported_access"
		requestErr = fmt.Errorf("route access kind %q is not supported", route.Access.Kind)
		writeProxyError(writer, http.StatusNotImplemented, dataplane.ProxyErrorRouteUnavailable, requestErr.Error())
		return
	}
	state := &proxyRequestState{
		transport:    transport,
		upstream:     upstream,
		upstreamPath: upstreamPath,
		rawPath:      suffix,
		metricResult: &metricResult,
		requestErr:   &requestErr,
	}
	p.getReverseProxy().ServeHTTP(writer, request.WithContext(context.WithValue(request.Context(), proxyStateKey{}, state)))
}

func writeProxyError(writer http.ResponseWriter, status int, code, message string) {
	writer.Header().Set(dataplane.HeaderProxyError, code)
	http.Error(writer, message, status)
}

func parseTarget(path string) (sandboxUID string, port uint32, component, suffix string, err error) {
	if strings.HasPrefix(path, "/v2/sandboxes/") {
		sandboxUID, component, suffix, err = dataplane.ParseComponentRoutePath(path)
		return
	}
	sandboxUID, port, suffix, err = dataplane.ParseRoutePath(path)
	return
}

func routeCredential(value string) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", errors.New("route credential is required")
	}
	return strings.TrimSpace(value), nil
}

func stripRouteHeaders(headers http.Header) {
	headers.Del(dataplane.HeaderRouteCredential)
	headers.Del(dataplane.HeaderFastletPodUID)
	headers.Del(dataplane.HeaderAssignmentAttempt)
	headers.Del(dataplane.HeaderRouteGeneration)
	headers.Del(dataplane.HeaderForwardedNamespace)
}
