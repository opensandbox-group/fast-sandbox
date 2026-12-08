package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/fastletauth/fastletauthtest"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type serverRuntime struct {
	mu        sync.Mutex
	sandboxes map[string]*runtimecontract.Sandbox
	images    []string
}

func newServerRuntime() *serverRuntime {
	return &serverRuntime{sandboxes: make(map[string]*runtimecontract.Sandbox), images: []string{"docker.io/library/alpine:latest"}}
}

func (r *serverRuntime) backend() (runtimecontract.Backend, runtimecontract.ProbeFunc) {
	return runtimecontract.Backend{
			Runtime:      r,
			Capabilities: runtimecontract.Capabilities{Cache: r},
		}, func(context.Context) runtimecontract.CapabilityReport {
			return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestRuntimeReady"}
		}
}

func (r *serverRuntime) EnsureSandbox(_ context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sb := &runtimecontract.Sandbox{
		Config:      input.Sandbox,
		Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified},
	}
	r.sandboxes[input.Sandbox.Identity.SandboxUID] = sb
	copy := *sb
	return &copy, nil
}
func (r *serverRuntime) InspectSandbox(_ context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sb := r.sandboxes[identity.SandboxUID]
	if sb == nil {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	copy := *sb
	return &copy, nil
}
func (r *serverRuntime) DeleteSandbox(_ context.Context, identity fastletapi.SandboxIdentity) error {
	r.mu.Lock()
	delete(r.sandboxes, identity.SandboxUID)
	r.mu.Unlock()
	return nil
}
func (r *serverRuntime) ListSandboxes(context.Context) ([]*runtimecontract.Sandbox, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]*runtimecontract.Sandbox, 0, len(r.sandboxes))
	for _, sb := range r.sandboxes {
		copy := *sb
		result = append(result, &copy)
	}
	return result, nil
}
func (r *serverRuntime) Recover(ctx context.Context, _ runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	return r.ListSandboxes(ctx)
}
func (r *serverRuntime) ListImages(context.Context) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.images...), nil
}
func (r *serverRuntime) PullImage(_ context.Context, image string) error {
	r.mu.Lock()
	r.images = append(r.images, image)
	r.mu.Unlock()
	return nil
}

func newServerManager(t *testing.T, rt runtimecontract.SandboxRuntime, recoverOnStart bool) *fastletsandbox.SandboxManager {
	t.Helper()
	var caps runtimecontract.Capabilities
	if cache, ok := rt.(runtimecontract.ArtifactCache); ok {
		caps.Cache = cache
	}
	if live, ok := rt.(runtimecontract.RecoveryReconciler); ok {
		caps.LiveRecovery = live
	}
	backend := runtimecontract.Backend{Runtime: rt, Capabilities: caps}
	probe := func(context.Context) runtimecontract.CapabilityReport {
		return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestRuntimeReady"}
	}
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(backend, probe, fastletsandbox.SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a", RecoverOnStart: recoverOnStart,
	})
	require.NoError(t, err)
	return manager
}

func postJSON(t *testing.T, handler http.Handler, path string, request, response any) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(request)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
	if response != nil {
		require.NoError(t, json.NewDecoder(recorder.Body).Decode(response))
	}
	return recorder
}

func TestV2AdmissionProtocolAndHeartbeat(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	handler := NewFastletServer(":0", manager).Handler()
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", Namespace: "default", Name: "sandbox-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"}

	var created fastletapi.CreateSandboxResponse
	recorder := postJSON(t, handler, "/api/v2/fastlet/create", fastletapi.CreateSandboxRequest{
		RequestID:      "request-a",
		Identity:       identity,
		SpecGeneration: 1,
		Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}, &created)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, fastletapi.CreateDispositionCreated, created.Disposition)
	var diagnostics fastletapi.SandboxDiagnosticsResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/diagnostics/sandbox", fastletapi.SandboxDiagnosticsRequest{Identity: identity, Limit: 2}, &diagnostics)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.NotNil(t, diagnostics.Sandbox)
	require.Equal(t, fastletapi.RuntimeStateReady, diagnostics.Sandbox.Runtime.State)
	require.Len(t, diagnostics.Events, 2)
	recorder = postJSON(t, handler, "/api/v2/fastlet/wait-data-plane", struct{}{}, nil)
	require.Equal(t, http.StatusNotFound, recorder.Code)

	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v2/fastlet/heartbeat", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	var heartbeat fastletapi.HeartbeatResponse
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&heartbeat))
	require.Equal(t, 1, heartbeat.Admission.Running)
	require.True(t, heartbeat.RuntimeReady)
	require.Equal(t, "pod-uid-a", heartbeat.FastletPodUID)

	var rejected fastletapi.CreateSandboxResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/create", fastletapi.CreateSandboxRequest{
		RequestID:      "request-b",
		Identity:       fastletapi.SandboxIdentity{SandboxUID: "sandbox-b", Namespace: "default", Name: "sandbox-b", InstanceGeneration: 1, RuntimeInstanceID: "runtime-b", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"},
		Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
		SpecGeneration: 1,
	}, &rejected)
	require.Equal(t, http.StatusTooManyRequests, recorder.Code)
	require.Equal(t, fastletapi.ErrorCapacityRejected, rejected.Error.Code)
}

func TestReadinessIsFalseUntilRecoveryCompletes(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), true)
	handler := NewFastletServer(":0", manager).Handler()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	require.NoError(t, manager.Recover(context.Background()))
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestMetricsEndpoint(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	handler := NewFastletServer(":0", manager).Handler()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Contains(t, recorder.Body.String(), "go_goroutines")
}

func TestSetDrainingRejectsNewCreates(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	handler := NewFastletServer(":0", manager).Handler()
	var draining fastletapi.SetDrainingResponse
	recorder := postJSON(t, handler, "/api/v2/fastlet/draining", fastletapi.SetDrainingRequest{
		Draining: true, Reason: "upgrade", DrainID: "drain-a", FastletPodUID: "pod-uid-a",
	}, &draining)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.True(t, draining.Draining)
	require.Equal(t, "drain-a", draining.DrainID)
	require.Equal(t, "pod-uid-a", draining.FastletPodUID)
	require.True(t, draining.RuntimeReady)
	require.NotNil(t, draining.Admission)
	var rejected fastletapi.CreateSandboxResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/create", fastletapi.CreateSandboxRequest{
		RequestID:      "request-a",
		Identity:       fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", Namespace: "default", Name: "sandbox-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"},
		Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
		SpecGeneration: 1,
	}, &rejected)
	require.Equal(t, http.StatusConflict, recorder.Code)
	require.Equal(t, fastletapi.ErrorDraining, rejected.Error.Code)
}

func TestSetDrainingPreservesIdentityErrorsOverHTTP(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	server := httptest.NewServer(NewFastletServer(":0", manager).Handler())
	t.Cleanup(server.Close)
	address := server.Listener.Addr().(*net.TCPAddr)
	client := fastletapi.NewFastletClient(address.Port)
	current := &fastletapi.SetDrainingRequest{Draining: true, DrainID: "drain-a", FastletPodUID: "pod-uid-a"}
	_, err := client.SetDraining(t.Context(), address.IP.String(), current)
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		request   fastletapi.SetDrainingRequest
		code      fastletapi.FastletErrorCode
		message   string
		retryable bool
	}{
		{"wrong Pod", fastletapi.SetDrainingRequest{Draining: true, DrainID: "drain-a", FastletPodUID: "pod-uid-b"}, fastletapi.ErrorStaleAssignment, "different Fastlet Pod UID", false},
		{"different attempt", fastletapi.SetDrainingRequest{Draining: true, DrainID: "drain-b", FastletPodUID: "pod-uid-a"}, fastletapi.ErrorConflict, "another drain attempt", true},
		{"unfenced cancellation", fastletapi.SetDrainingRequest{FastletPodUID: "pod-uid-a"}, fastletapi.ErrorConflict, "cancellation does not match", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response, err := client.SetDraining(t.Context(), address.IP.String(), &tc.request)
			var failure *fastletapi.FastletError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, tc.code, failure.Code)
			require.Contains(t, failure.Message, tc.message)
			require.Equal(t, tc.retryable, failure.Retryable)
			require.NotNil(t, response)
			require.Equal(t, failure, response.Error)
		})
	}
	response, err := client.SetDraining(t.Context(), address.IP.String(), current)
	require.NoError(t, err)
	require.Equal(t, "drain-a", response.DrainID)
	require.True(t, response.Draining, "rejected requests must not cancel the current drain")
	require.NotNil(t, response.Admission)
}

func TestHeartbeatUsesCacheCursor(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	handler := NewFastletServer(":0", manager).Handler()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v2/fastlet/heartbeat", nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	var first fastletapi.HeartbeatResponse
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&first))
	require.True(t, first.Cache.Full)
	require.Equal(t, []string{"alpine:latest"}, first.Cache.Images)

	recorder = httptest.NewRecorder()
	path := "/api/v2/fastlet/heartbeat?cacheEpoch=" + first.Cache.Epoch + "&cacheRevision=1"
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	var unchanged fastletapi.HeartbeatResponse
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&unchanged))
	require.False(t, unchanged.Cache.Full)
	require.Empty(t, unchanged.Cache.Images)
	require.Greater(t, unchanged.Sequence, first.Sequence)

	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v2/fastlet/heartbeat?cacheRevision=invalid", nil))
	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestInvokeHandlerRouteDispatchesToFallback(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	handler := NewFastletServer(":0", manager).Handler()
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", Namespace: "default", Name: "sandbox-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"}
	var created fastletapi.CreateSandboxResponse
	recorder := postJSON(t, handler, "/api/v2/fastlet/create", fastletapi.CreateSandboxRequest{
		RequestID: "request-a", Identity: identity, SpecGeneration: 1,
		Sandbox: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}, &created)
	require.Equal(t, http.StatusOK, recorder.Code)

	// A managed Sandbox without Action configuration surfaces a relay failure.
	var missingConfig fastletapi.InvokeHandlerResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/handlers/invoke", fastletapi.InvokeHandlerRequest{
		Identity: identity, Handler: "egress", Method: http.MethodPut, Path: "/vault/sandbox-a", Payload: []byte(`{}`),
	}, &missingConfig)
	require.Equal(t, http.StatusConflict, recorder.Code)
	require.Equal(t, fastletapi.ErrorActionUnavailable, missingConfig.Error.Code)

	// An unmanaged Sandbox is a NotFound, never a silent swallow.
	var unknown fastletapi.InvokeHandlerResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/handlers/invoke", fastletapi.InvokeHandlerRequest{
		Identity: fastletapi.SandboxIdentity{SandboxUID: "sandbox-x", Namespace: "default", Name: "sandbox-x", InstanceGeneration: 1, RuntimeInstanceID: "runtime-x", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"},
		Handler:  "egress", Path: "/vault/sandbox-x",
	}, &unknown)
	require.Equal(t, http.StatusNotFound, recorder.Code)
	require.Equal(t, fastletapi.ErrorNotFound, unknown.Error.Code)
}

func TestFastletServerEnforcesControlAuthentication(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	issuer := fastletauthtest.NewIssuer(t)
	// The harness ignores the header, but the credential must resolve,
	// matching production.
	t.Setenv(fastletauth.KeyFetchTokenEnv, "test-key-fetch-credential")
	authenticator, err := fastletauth.NewAuthenticator(issuer.URL(), fastletauth.Audience,
		[]string{"system:serviceaccount:fast-sandbox-system:fast-sandbox-fastpath"}, nil)
	require.NoError(t, err)
	fastletServer := NewFastletServer(":0", manager)
	fastletServer.SetAuthenticator(authenticator)
	handler := fastletServer.Handler()
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-auth", Namespace: "default", Name: "sandbox-auth", InstanceGeneration: 1, RuntimeInstanceID: "runtime-auth", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"}
	createRequest := func(requestID string) *bytes.Reader {
		body, err := json.Marshal(fastletapi.CreateSandboxRequest{RequestID: requestID, Identity: identity, SpecGeneration: 1, Sandbox: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"}})
		require.NoError(t, err)
		return bytes.NewReader(body)
	}

	// Without a token the lifecycle API fails closed...
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/v2/fastlet/create", createRequest("request-unauth")))
	require.Equal(t, http.StatusUnauthorized, recorder.Code)

	// ...while the exempt heartbeat keeps serving diagnostics.
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v2/fastlet/heartbeat", nil))
	require.Equal(t, http.StatusOK, recorder.Code)

	// A valid platform token admits the call.
	request := httptest.NewRequest(http.MethodPost, "/api/v2/fastlet/create", createRequest("request-auth"))
	request.Header.Set("Authorization", fastletauth.BearerPrefix+issuer.Mint(fastletauthtest.MintOptions{}))
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	var created fastletapi.CreateSandboxResponse
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&created))
	require.Equal(t, fastletapi.CreateDispositionCreated, created.Disposition)

	// A foreign subject is rejected even with a valid signature.
	request = httptest.NewRequest(http.MethodPost, "/api/v2/fastlet/create", createRequest("request-foreign"))
	request.Header.Set("Authorization", fastletauth.BearerPrefix+issuer.Mint(fastletauthtest.MintOptions{
		Subject: "system:serviceaccount:attacker:default",
	}))
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusForbidden, recorder.Code)
}

// TestFastletServerTracesAuthenticationRejections pins the instrumentation
// order: authentication runs inside the HTTP tracing wrapper, so 401/403
// responses are recorded in the Fastlet's own telemetry. During a mixed
// version rollout the Fastlet is the only side that knows why calls fail.
func TestFastletServerTracesAuthenticationRejections(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	manager := newServerManager(t, newServerRuntime(), false)
	issuer := fastletauthtest.NewIssuer(t)
	t.Setenv(fastletauth.KeyFetchTokenEnv, "test-key-fetch-credential")
	authenticator, err := fastletauth.NewAuthenticator(issuer.URL(), fastletauth.Audience,
		[]string{"system:serviceaccount:fast-sandbox-system:fast-sandbox-fastpath"}, nil)
	require.NoError(t, err)
	fastletServer := NewFastletServer(":0", manager)
	fastletServer.SetAuthenticator(authenticator)

	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-trace", Namespace: "default", Name: "sandbox-trace", InstanceGeneration: 1, RuntimeInstanceID: "runtime-trace", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a"}
	body, err := json.Marshal(fastletapi.CreateSandboxRequest{RequestID: "request-trace", Identity: identity, SpecGeneration: 1, Sandbox: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"}})
	require.NoError(t, err)

	unauthenticated := httptest.NewRequest(http.MethodPost, "/api/v2/fastlet/create", bytes.NewReader(body))
	foreign := httptest.NewRequest(http.MethodPost, "/api/v2/fastlet/create", bytes.NewReader(body))
	foreign.Header.Set("Authorization", fastletauth.BearerPrefix+issuer.Mint(fastletauthtest.MintOptions{
		Subject: "system:serviceaccount:attacker:default",
	}))
	for _, tc := range []struct {
		request *http.Request
		status  int
	}{{unauthenticated, http.StatusUnauthorized}, {foreign, http.StatusForbidden}} {
		recorderResponse := httptest.NewRecorder()
		fastletServer.Handler().ServeHTTP(recorderResponse, tc.request)
		require.Equal(t, tc.status, recorderResponse.Code)
	}

	statuses := map[int64]bool{}
	for _, span := range recorder.Ended() {
		for _, item := range span.Attributes() {
			if item.Key == attribute.Key("http.response.status_code") {
				statuses[item.Value.AsInt64()] = true
			}
		}
	}
	require.True(t, statuses[http.StatusUnauthorized],
		"authentication rejections must appear in the Fastlet's own spans with their status code")
	require.True(t, statuses[http.StatusForbidden],
		"forbidden subjects must appear in the Fastlet's own spans with their status code")
}

func TestFastletServerTracesInspectIdentityButNotHeartbeat(t *testing.T) {
	spans := observabilitytest.Install(t)
	runtime := &probingRuntime{serverRuntime: newServerRuntime()}
	manager := newServerManager(t, runtime, false)
	handler := NewFastletServer(":0", manager).Handler()
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-inspect", Namespace: "default", Name: "sandbox-inspect", InstanceGeneration: 1, RuntimeInstanceID: "runtime-inspect", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-uid-a"}
	recorder := postJSON(t, handler, "/api/v2/fastlet/create", fastletapi.CreateSandboxRequest{
		RequestID: "request-inspect", Identity: identity, SpecGeneration: 1, Sandbox: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}, nil)
	require.Equal(t, http.StatusOK, recorder.Code)

	var inspected fastletapi.InspectSandboxResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/inspect", fastletapi.InspectSandboxRequest{Identity: identity}, &inspected)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, fastletapi.RuntimeStateReady, inspected.Sandbox.Runtime.State)
	inspectSpans := spans.Named("fastlet POST")
	require.Len(t, inspectSpans, 2, "create and inspect are the two traced POSTs")
	sandboxUID, ok := observabilitytest.Attribute(inspectSpans[1], "fast_sandbox.sandbox_uid")
	require.True(t, ok, "the inspect server span must carry the inspected Sandbox identity")
	require.Equal(t, "sandbox-inspect", sandboxUID)
	require.Len(t, spans.Named("test.runtime.inspect"), 1, "an Inspect's runtime probe is traced")
	probesBefore := runtime.probes.Load()

	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, fastletapi.HeartbeatPath, nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Greater(t, runtime.probes.Load(), probesBefore, "the heartbeat probes the Sandbox runtime")
	for _, span := range spans.Ended() {
		path, _ := observabilitytest.Attribute(span, "url.path")
		require.NotEqual(t, fastletapi.HeartbeatPath, path, "the heartbeat must not be traced")
	}
	require.Len(t, spans.Named("test.runtime.inspect"), 1, "the probes a heartbeat triggers must not be traced either")
}

// probingRuntime probes like the Firecracker driver: it implements
// RecoveryReconciler and starts a span inside the probe, so a heartbeat's
// descent into runtime inspection is observable.
type probingRuntime struct {
	*serverRuntime
	probes atomic.Int32
}

func (*probingRuntime) ReconcileSandbox(context.Context, fastletapi.SandboxIdentity) error {
	return nil
}

func (r *probingRuntime) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	r.probes.Add(1)
	_, span := observability.Start(ctx, "test.runtime.inspect")
	defer span.End()
	return r.serverRuntime.InspectSandbox(ctx, identity)
}
