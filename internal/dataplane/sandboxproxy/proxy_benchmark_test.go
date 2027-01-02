package sandboxproxy

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	routeauth "fast-sandbox/internal/dataplane/auth"
	dataplane "fast-sandbox/internal/dataplane/contract"
)

type benchResolver struct {
	route Route
}

func (r benchResolver) Resolve(context.Context, string) (Route, error)      { return r.route, nil }
func (r benchResolver) ResolveFresh(context.Context, string) (Route, error) { return r.route, nil }

type benchRoundTripper struct {
	body []byte
}

func (rt benchRoundTripper) RoundTrip(_ *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": []string{"text/plain"}},
		Body:          io.NopCloser(bytes.NewReader(rt.body)),
		ContentLength: int64(len(rt.body)),
	}, nil
}

type benchDiscardWriter struct {
	header http.Header
	code   int
}

func (w *benchDiscardWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header, 4)
	}
	return w.header
}

func (w *benchDiscardWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *benchDiscardWriter) WriteHeader(statusCode int)  { w.code = statusCode }
func (w *benchDiscardWriter) Flush()                      {}

func BenchmarkSandboxProxyServeHTTP(b *testing.B) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		b.Fatal(err)
	}
	issuer, err := routeauth.NewIssuer(priv, time.Hour, time.Now)
	if err != nil {
		b.Fatal(err)
	}
	verifier, err := routeauth.NewVerifier(pub, time.Now)
	if err != nil {
		b.Fatal(err)
	}
	route := Route{
		Namespace:         "default",
		SandboxUID:        "sandbox-uid-1",
		FastletName:       "fastlet-1",
		FastletPodUID:     "fastlet-pod-uid-1",
		FastletPodIP:      "10.0.0.10",
		AssignmentAttempt: 1,
		RouteGeneration:   1,
	}
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace:         route.Namespace,
		SandboxUID:        route.SandboxUID,
		TargetKind:        routeauth.TargetKindComponent,
		ComponentName:     "execd",
		Protocol:          "HTTP",
		TargetPort:        44772,
		FastletPodUID:     route.FastletPodUID,
		AssignmentAttempt: route.AssignmentAttempt,
		RouteGeneration:   route.RouteGeneration,
	})
	if err != nil {
		b.Fatal(err)
	}
	proxy := &Proxy{
		Resolver:  benchResolver{route: route},
		Verifier:  verifier,
		Transport: benchRoundTripper{body: []byte("ok")},
	}
	path := dataplane.ComponentRoutePath(route.SandboxUID, "execd") + "/ping"

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var w benchDiscardWriter
		for pb.Next() {
			req := httptest.NewRequest(http.MethodGet, "http://sandbox-proxy"+path, nil)
			req.Header.Set(dataplane.HeaderRouteCredential, token)
			w.header = nil
			w.code = 0
			proxy.ServeHTTP(&w, req)
			if w.code != http.StatusOK {
				b.Fatalf("unexpected status %d", w.code)
			}
		}
	})
}
