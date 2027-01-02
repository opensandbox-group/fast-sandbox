package fastletproxy

import (
	"bytes"
	"crypto/ed25519"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	routeauth "fast-sandbox/internal/dataplane/auth"
	dataplane "fast-sandbox/internal/dataplane/contract"
)

type staticRoundTripper struct {
	body []byte
}

func (s staticRoundTripper) RoundTrip(_ *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": []string{"text/plain"}},
		Body:          io.NopCloser(bytes.NewReader(s.body)),
		ContentLength: int64(len(s.body)),
	}, nil
}

type discardResponseWriter struct {
	header http.Header
	code   int
}

func (w *discardResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header, 4)
	}
	return w.header
}

func (w *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *discardResponseWriter) WriteHeader(statusCode int)  { w.code = statusCode }
func (w *discardResponseWriter) Flush()                      {}

type benchRouteFixture struct {
	path  string
	token string
}

func setupProxyBenchmark(b *testing.B, routeCount int, component bool) (*Store, *routeauth.Verifier, []benchRouteFixture) {
	b.Helper()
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
	store := NewStore()
	fixtures := make([]benchRouteFixture, routeCount)
	for i := range routeCount {
		uid := "sandbox-uid-" + strconv.Itoa(i)
		ip := "10.244." + strconv.Itoa(i/250) + "." + strconv.Itoa((i%250)+2)
		route := Route{
			RouteKey: RouteKey{SandboxUID: uid, RouteGeneration: 1},
			RouteSpec: RouteSpec{
				Namespace:         "default",
				FastletPodUID:     "fastlet-pod-uid-0",
				AssignmentAttempt: 1,
				Access:            dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: ip},
				State:             RouteReady,
				Components: map[string]dataplane.ComponentRoute{
					"execd": {Protocol: "HTTP", Port: 44772},
				},
			},
		}
		if _, err := store.Apply(route); err != nil {
			b.Fatal(err)
		}
		claims := routeauth.Claims{
			Namespace:         route.Namespace,
			SandboxUID:        route.SandboxUID,
			TargetKind:        routeauth.TargetKindPort,
			Protocol:          "HTTP",
			TargetPort:        44772,
			FastletPodUID:     route.FastletPodUID,
			AssignmentAttempt: route.AssignmentAttempt,
			RouteGeneration:   route.RouteGeneration,
		}
		path := dataplane.RoutePath(uid, 44772) + "/ping"
		if component {
			claims.TargetKind = routeauth.TargetKindComponent
			claims.ComponentName = "execd"
			path = dataplane.ComponentRoutePath(uid, "execd") + "/ping"
		}
		token, _, err := issuer.Issue(claims)
		if err != nil {
			b.Fatal(err)
		}
		fixtures[i] = benchRouteFixture{path: path, token: token}
	}
	return store, verifier, fixtures
}

func BenchmarkProxyServeHTTP(b *testing.B) {
	smallBody := []byte("ok")
	mediumBody := bytes.Repeat([]byte("a"), 1024)

	runBench := func(b *testing.B, routeCount int, component bool, body []byte, withActivity bool, parallel bool) {
		store, verifier, fixtures := setupProxyBenchmark(b, routeCount, component)
		if withActivity {
			ch, cancel := store.SubscribeActivity()
			defer cancel()
			go func() {
				for range ch {
				}
			}()
		}
		proxy := &Proxy{
			Store:     store,
			Verifier:  verifier,
			Transport: staticRoundTripper{body: body},
		}

		b.ReportAllocs()
		b.ResetTimer()
		if !parallel {
			var writer discardResponseWriter
			for i := 0; i < b.N; i++ {
				f := fixtures[i%len(fixtures)]
				req := httptest.NewRequest(http.MethodGet, "http://fastlet-proxy"+f.path, nil)
				req.Header.Set(dataplane.HeaderRouteCredential, f.token)
				writer.header = nil
				writer.code = 0
				proxy.ServeHTTP(&writer, req)
				if writer.code != http.StatusOK {
					b.Fatalf("unexpected status %d", writer.code)
				}
			}
			return
		}
		var counter atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			var writer discardResponseWriter
			for pb.Next() {
				idx := int(counter.Add(1)-1) % len(fixtures)
				f := fixtures[idx]
				req := httptest.NewRequest(http.MethodGet, "http://fastlet-proxy"+f.path, nil)
				req.Header.Set(dataplane.HeaderRouteCredential, f.token)
				writer.header = nil
				writer.code = 0
				proxy.ServeHTTP(&writer, req)
				if writer.code != http.StatusOK {
					b.Fatalf("unexpected status %d", writer.code)
				}
			}
		})
	}

	b.Run("Small2B_SingleRoute", func(b *testing.B) {
		runBench(b, 1, false, smallBody, false, false)
	})
	b.Run("ComponentExecd_1KB", func(b *testing.B) {
		runBench(b, 1, true, mediumBody, false, false)
	})
	b.Run("HighDensity1000_Parallel", func(b *testing.B) {
		runBench(b, 1000, true, smallBody, false, true)
	})
	b.Run("HighDensity1000_ActivityWatch_Parallel", func(b *testing.B) {
		runBench(b, 1000, true, smallBody, true, true)
	})
}

func BenchmarkProxyEndToEndHTTP(b *testing.B) {
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{name: "Small2B", body: []byte("ok")},
		{name: "Payload64KB", body: bytes.Repeat([]byte("x"), 64*1024)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Length", strconv.Itoa(len(tc.body)))
				_, _ = w.Write(tc.body)
			}))
			defer upstream.Close()
			upstreamURL, err := url.Parse(upstream.URL)
			if err != nil {
				b.Fatal(err)
			}
			port, err := strconv.ParseUint(upstreamURL.Port(), 10, 16)
			if err != nil {
				b.Fatal(err)
			}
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
			store := NewStore()
			route := Route{
				RouteKey: RouteKey{SandboxUID: "uid-e2e", RouteGeneration: 1},
				RouteSpec: RouteSpec{
					Namespace:         "default",
					FastletPodUID:     "pod-e2e",
					AssignmentAttempt: 1,
					Access:            dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: upstreamURL.Hostname()},
					State:             RouteReady,
					Components:        map[string]dataplane.ComponentRoute{"execd": {Protocol: "HTTP", Port: uint32(port)}},
				},
			}
			if _, err := store.Apply(route); err != nil {
				b.Fatal(err)
			}
			defer store.CloseIdleConnections()
			token, _, err := issuer.Issue(routeauth.Claims{
				Namespace:         route.Namespace,
				SandboxUID:        route.SandboxUID,
				TargetKind:        routeauth.TargetKindComponent,
				ComponentName:     "execd",
				Protocol:          "HTTP",
				TargetPort:        uint32(port),
				FastletPodUID:     route.FastletPodUID,
				AssignmentAttempt: route.AssignmentAttempt,
				RouteGeneration:   route.RouteGeneration,
			})
			if err != nil {
				b.Fatal(err)
			}
			proxyServer := httptest.NewServer(&Proxy{Store: store, Verifier: verifier})
			defer proxyServer.Close()

			client := &http.Client{
				Transport: &http.Transport{
					MaxIdleConns:        128,
					MaxIdleConnsPerHost: 128,
					DisableCompression:  true,
				},
			}
			defer client.CloseIdleConnections()
			targetURL := proxyServer.URL + dataplane.ComponentRoutePath(route.SandboxUID, "execd") + "/ping"

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					req, reqErr := http.NewRequest(http.MethodGet, targetURL, nil)
					if reqErr != nil {
						b.Fatal(reqErr)
					}
					req.Header.Set(dataplane.HeaderRouteCredential, token)
					resp, doErr := client.Do(req)
					if doErr != nil {
						b.Fatal(doErr)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						b.Fatalf("unexpected status %d", resp.StatusCode)
					}
				}
			})
		})
	}
}
