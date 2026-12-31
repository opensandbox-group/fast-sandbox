package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/fastletauth/fastletauthtest"
	"fast-sandbox/internal/fastletsettings"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type serverRuntime struct {
	mu        sync.Mutex
	sandboxes map[string]*runtimecontract.Sandbox
	images    []string
	inspects  atomic.Int64
}

func newServerRuntime() *serverRuntime {
	return &serverRuntime{sandboxes: make(map[string]*runtimecontract.Sandbox), images: []string{"docker.io/library/alpine:latest"}}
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
	r.inspects.Add(1)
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
func (r *serverRuntime) Recover(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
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

func newServerManager(t testing.TB, rt runtimecontract.SandboxRuntime, recoverOnStart bool) *fastletsandbox.SandboxManager {
	t.Helper()
	return newServerManagerWithConfig(t, rt, fastletsandbox.SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a", RecoverOnStart: recoverOnStart,
	})
}

func newServerManagerWithConfig(t testing.TB, rt runtimecontract.SandboxRuntime, config fastletsandbox.SandboxManagerConfig) *fastletsandbox.SandboxManager {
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
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(backend, probe, config)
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

func getHeartbeatJSON(t *testing.T, handler http.Handler, version string) (fastletapi.HeartbeatResponse, map[string]json.RawMessage) {
	t.Helper()
	path := fastletapi.HeartbeatPath
	if version != "" {
		path += "?sandboxStatusesVersion=" + url.QueryEscape(version)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, recorder.Code)
	var response fastletapi.HeartbeatResponse
	var wire map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &wire))
	return response, wire
}

func TestHeartbeatVersionIsScopedToFastletStart(t *testing.T) {
	config := fastletsandbox.SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", CacheEpoch: "cache-a"}
	manager := newServerManagerWithConfig(t, newServerRuntime(), config)
	initial, wire := getHeartbeatJSON(t, NewFastletServer(":0", manager).Handler(), "")
	require.NotEmpty(t, initial.SandboxStatusesVersion)
	require.JSONEq(t, `[]`, string(wire["sandboxStatuses"]))

	restartedManager := newServerManagerWithConfig(t, newServerRuntime(), config)
	restarted, wire := getHeartbeatJSON(t, NewFastletServer(":0", restartedManager).Handler(), initial.SandboxStatusesVersion)
	require.Equal(t, initial.FastletPodUID, restarted.FastletPodUID)
	require.Equal(t, initial.Cache, restarted.Cache)
	require.Equal(t, initial.Sequence, restarted.Sequence)
	require.NotEqual(t, initial.SandboxStatusesVersion, restarted.SandboxStatusesVersion)
	require.False(t, restarted.SandboxStatusesUnchanged)
	require.JSONEq(t, `[]`, string(wire["sandboxStatuses"]))
}

func TestHeartbeatVersionsSandboxStatuses(t *testing.T) {
	runtime := newServerRuntime()
	cpu, memory := resource.MustParse("2"), resource.MustParse("4Gi")
	profile := apiv1alpha2.NewResourceAwareSandboxResourceProfile(cpu, memory, resource.MustParse("1"), resource.MustParse("1"), 256)
	budget := apiv1alpha2.SandboxComputeResources{CPU: cpu, Memory: memory}
	config := fastletsandbox.SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a", CacheEpoch: "cache-a", ResourceProfile: &profile,
		ResourceAdmission: &fastletsettings.ResourceAdmissionSettings{
			Version: "v2", Mode: profile.ResourceMode(), ResourceProfileHash: profile.Hash(),
			Capacity: budget, SandboxRuntimeBudget: budget, RuntimeEnvelope: budget, PodMemoryBudget: memory,
			MemoryAdmission: true,
		},
	}
	manager := newServerManagerWithConfig(t, runtime, config)
	handler := NewFastletServer(":0", manager).Handler()
	empty, _ := getHeartbeatJSON(t, handler, "")

	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", Namespace: "default", Name: "sandbox-a", InstanceGeneration: 1, RuntimeInstanceID: "runtime-a", AssignmentAttempt: 1, FastletPodUID: config.FastletPodUID}
	recorder := postJSON(t, handler, "/api/v2/fastlet/create", fastletapi.CreateSandboxRequest{
		RequestID: "request-a", Identity: identity, SpecGeneration: 1,
		Sandbox: fastletapi.SandboxDesiredSpec{Image: "alpine:latest", ResourceProfileHash: profile.Hash()},
		Resources: &fastletapi.ResolvedSandboxResources{
			Requests: fastletapi.SandboxResourceVector{CPU: "2", Memory: "4Gi"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "4Gi", PIDs: 256},
		},
	}, nil)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	first, _ := getHeartbeatJSON(t, handler, "")
	require.Len(t, first.SandboxStatuses, 1)
	require.False(t, first.SandboxStatusesUnchanged)
	require.NotEqual(t, empty.SandboxStatusesVersion, first.SandboxStatusesVersion)
	require.Equal(t, first.Cache.Revision, empty.Cache.Revision)
	inspects := runtime.inspects.Load()
	require.NoError(t, runtime.PullImage(t.Context(), "ubuntu:24.04"))
	require.NoError(t, manager.SetResourceAdmissionState(fastletapi.AdmissionStateBlocked, fastletapi.AdmissionReasonHostMemoryPressure))
	hit, wire := getHeartbeatJSON(t, handler, first.SandboxStatusesVersion)
	require.Greater(t, runtime.inspects.Load(), inspects)
	require.Equal(t, first.SandboxStatusesVersion, hit.SandboxStatusesVersion)
	require.True(t, hit.SandboxStatusesUnchanged)
	require.NotContains(t, wire, "sandboxStatuses")
	require.JSONEq(t, `true`, string(wire["sandboxStatusesUnchanged"]))
	require.Greater(t, hit.Sequence, first.Sequence)
	require.Greater(t, hit.Cache.Revision, first.Cache.Revision)
	require.Equal(t, 1, hit.Admission.Capacity)
	require.Equal(t, 1, hit.Admission.Used)
	require.NotNil(t, hit.Admission.Resources)
	require.Equal(t, fastletapi.AdmissionStateBlocked, hit.Admission.Resources.State)
	require.Equal(t, fastletapi.AdmissionReasonHostMemoryPressure, hit.Admission.Resources.Reason)
	require.Greater(t, hit.Admission.Resources.Revision, first.Admission.Resources.Revision)

	recorder = postJSON(t, handler, "/api/v2/fastlet/bindings/reconcile", fastletapi.ReconcileBindingsRequest{Identity: identity, SpecGeneration: 2}, nil)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	changed, _ := getHeartbeatJSON(t, handler, first.SandboxStatusesVersion)
	require.False(t, changed.SandboxStatusesUnchanged)
	require.NotEqual(t, first.SandboxStatusesVersion, changed.SandboxStatusesVersion)
	require.Len(t, changed.SandboxStatuses, 1)
	require.Equal(t, int64(2), changed.SandboxStatuses[0].AcceptedGeneration)
	require.Equal(t, int64(2), changed.SandboxStatuses[0].AppliedGeneration)
	unaware, _ := getHeartbeatJSON(t, handler, "")
	require.False(t, unaware.SandboxStatusesUnchanged)
	require.Equal(t, changed.SandboxStatuses, unaware.SandboxStatuses)
	upToDate, _ := getHeartbeatJSON(t, handler, changed.SandboxStatusesVersion)
	require.True(t, upToDate.SandboxStatusesUnchanged)
	lagging, _ := getHeartbeatJSON(t, handler, first.SandboxStatusesVersion)
	require.False(t, lagging.SandboxStatusesUnchanged)
	require.Equal(t, changed.SandboxStatusesVersion, lagging.SandboxStatusesVersion)
	require.Equal(t, changed.SandboxStatuses, lagging.SandboxStatuses)

	var deleted fastletapi.DeleteSandboxResponse
	recorder = postJSON(t, handler, "/api/v2/fastlet/delete", fastletapi.DeleteSandboxRequest{Identity: identity, WaitMillis: 500}, &deleted)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.True(t, deleted.RuntimeReleased)
	cleared, wire := getHeartbeatJSON(t, handler, changed.SandboxStatusesVersion)
	require.NotEqual(t, changed.SandboxStatusesVersion, cleared.SandboxStatusesVersion)
	require.NotEqual(t, empty.SandboxStatusesVersion, cleared.SandboxStatusesVersion)
	require.False(t, cleared.SandboxStatusesUnchanged)
	require.JSONEq(t, `[]`, string(wire["sandboxStatuses"]))
}

func TestHeartbeatStatusComparisonUsesSandboxIDAndObservations(t *testing.T) {
	server := NewFastletServer(":0", newServerManager(t, newServerRuntime(), false))
	first := fastletapi.HeartbeatResponse{FastletStatus: fastletapi.FastletStatus{SandboxStatuses: []fastletapi.SandboxStatus{
		{SandboxID: "sandbox-a", Runtime: fastletapi.RuntimeObservation{State: fastletapi.RuntimeStateReady}},
		{SandboxID: "sandbox-b", DataPlane: fastletapi.DataPlaneObservation{State: fastletapi.DataPlaneStateReady}},
	}}}
	server.versionHeartbeatStatuses(&first, "")
	reordered := fastletapi.HeartbeatResponse{FastletStatus: fastletapi.FastletStatus{
		SandboxStatuses: []fastletapi.SandboxStatus{first.SandboxStatuses[1], first.SandboxStatuses[0]},
	}}
	stable := reordered
	server.versionHeartbeatStatuses(&stable, first.SandboxStatusesVersion)
	require.True(t, stable.SandboxStatusesUnchanged)
	for _, tc := range []struct {
		name   string
		change func([]fastletapi.SandboxStatus)
	}{
		{"runtime observation", func(statuses []fastletapi.SandboxStatus) { statuses[1].Runtime.Message = "runtime status changed" }},
		{"data plane observation", func(statuses []fastletapi.SandboxStatus) {
			statuses[0].DataPlane.State = fastletapi.DataPlaneStateDraining
		}},
		{"route generation", func(statuses []fastletapi.SandboxStatus) { statuses[0].RouteGeneration++ }},
		{"infra component observation", func(statuses []fastletapi.SandboxStatus) {
			statuses[0].InfraComponents = []fastletapi.InfraComponentDiagnostic{{Component: "execd"}}
		}},
		{"action binding observation", func(statuses []fastletapi.SandboxStatus) {
			statuses[0].ActionBindings = []fastletapi.ActionBindingStatus{{Handler: "configure"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseline := reordered
			server.versionHeartbeatStatuses(&baseline, "")
			changed := reordered
			changed.SandboxStatuses = slices.Clone(reordered.SandboxStatuses)
			tc.change(changed.SandboxStatuses)
			server.versionHeartbeatStatuses(&changed, baseline.SandboxStatusesVersion)
			require.False(t, changed.SandboxStatusesUnchanged)
			require.NotEqual(t, baseline.SandboxStatusesVersion, changed.SandboxStatusesVersion)
			require.Len(t, changed.SandboxStatuses, 2)
		})
	}
}

func BenchmarkHeartbeatStatusResponse(b *testing.B) {
	for _, count := range []int{300, 500} {
		b.Run(fmt.Sprintf("Sandboxes=%d", count), func(b *testing.B) {
			statuses := make([]fastletapi.SandboxStatus, count)
			for i := range statuses {
				statuses[i] = fastletapi.SandboxStatus{
					SandboxID: fmt.Sprintf("sandbox-%03d", i), RuntimeInstanceID: fmt.Sprintf("runtime-%03d", i),
					InstanceGeneration: 2, AssignmentAttempt: 1, RouteGeneration: 2,
					AcceptedGeneration: 3, AppliedGeneration: 3, CreatedAt: 1767225600,
					Runtime:         fastletapi.RuntimeObservation{State: fastletapi.RuntimeStateReady},
					DataPlane:       fastletapi.DataPlaneObservation{State: fastletapi.DataPlaneStateReady},
					InfraComponents: []fastletapi.InfraComponentDiagnostic{{Component: "execd", Protocol: "http", Port: 44772, State: "Ready", ObservedRouteGeneration: 2}},
					ActionBindings:  []fastletapi.ActionBindingStatus{{Handler: "configure", State: "Ready", ObservedSpecGeneration: 3, LastTransitionTime: time.Unix(1767225600, 0).UTC()}},
				}
			}
			reordered := slices.Clone(statuses)
			slices.Reverse(reordered)
			changed := slices.Clone(statuses)
			changed[count-1].AppliedGeneration--
			base := fastletapi.HeartbeatResponse{
				FastletStatus: fastletapi.FastletStatus{
					FastletPodUID: "pod-uid-a", RuntimeReady: true, InfraReady: true, SandboxStatuses: statuses,
					Admission: fastletapi.AdmissionStatus{Capacity: 500, Used: count, Running: count},
				},
				Cache: fastletapi.CacheSnapshot{Epoch: "cache-a", Revision: 1, Complete: true},
			}
			for _, scenario := range []struct {
				name      string
				sample    []fastletapi.SandboxStatus
				alternate []fastletapi.SandboxStatus
				versioned bool
				unchanged bool
			}{
				{name: "LegacyFull", sample: statuses},
				{name: "Unchanged", sample: reordered, versioned: true, unchanged: true},
				{name: "Changed", sample: changed, alternate: statuses, versioned: true},
			} {
				b.Run(scenario.name, func(b *testing.B) {
					manager := newServerManager(b, newServerRuntime(), false)
					server := NewFastletServer(":0", manager)
					initial := base
					server.versionHeartbeatStatuses(&initial, "")
					cursor := initial.SandboxStatusesVersion
					if scenario.versioned {
						b.Run("Compare", func(b *testing.B) {
							b.ReportAllocs()
							for b.Loop() {
								if server.heartbeatStatus.matches(scenario.sample) != scenario.unchanged {
									b.Fatal("unexpected status comparison")
								}
							}
						})
					}

					var body bytes.Buffer
					sample := scenario.sample
					nextSample := scenario.alternate
					encode := func(b *testing.B) {
						response := base
						response.SandboxStatuses = sample
						if scenario.versioned {
							server.versionHeartbeatStatuses(&response, cursor)
							cursor = response.SandboxStatusesVersion
						} else {
							response.Sequence = manager.NextHeartbeatSequence()
						}
						if nextSample != nil {
							// Alternate observations so every iteration publishes a full list.
							sample, nextSample = nextSample, sample
						}
						body.Reset()
						if err := json.NewEncoder(&body).Encode(response); err != nil {
							b.Fatal(err)
						}
					}
					encode(b)
					payload := bytes.Clone(body.Bytes())
					var response fastletapi.HeartbeatResponse
					require.NoError(b, json.Unmarshal(payload, &response))
					require.Equal(b, scenario.unchanged, response.SandboxStatusesUnchanged)
					if scenario.unchanged {
						require.Nil(b, response.SandboxStatuses)
					} else {
						require.Equal(b, scenario.sample, response.SandboxStatuses)
					}
					b.Run("Server", func(b *testing.B) {
						b.ReportAllocs()
						for b.Loop() {
							encode(b)
						}
						b.ReportMetric(float64(len(payload)), "body-B/op")
					})
					b.Run("ClientDecode", func(b *testing.B) {
						b.ReportAllocs()
						for b.Loop() {
							var response fastletapi.HeartbeatResponse
							if err := json.Unmarshal(payload, &response); err != nil {
								b.Fatal(err)
							}
						}
					})
				})
			}
		})
	}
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

type blockingCreateRuntime struct {
	*serverRuntime
	entered     chan struct{}
	release     chan struct{}
	reqCanceled chan struct{}
}

func (r *blockingCreateRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	select {
	case r.entered <- struct{}{}:
	default:
	}
	select {
	case <-r.release:
		return r.serverRuntime.EnsureSandbox(ctx, input)
	case <-ctx.Done():
		if r.reqCanceled != nil {
			select {
			case r.reqCanceled <- struct{}{}:
			default:
			}
		}
		return nil, ctx.Err()
	}
}

func TestFastletServerServeDrainsInFlightRequestsOnContextCancel(t *testing.T) {
	rt := &blockingCreateRuntime{
		serverRuntime: newServerRuntime(),
		entered:       make(chan struct{}, 1),
		release:       make(chan struct{}),
	}
	manager := newServerManager(t, rt, false)
	identity := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-drain", Namespace: "default", Name: "sandbox-drain",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-drain", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a",
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()

	srv := NewFastletServer(addr, manager)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx, listener)
	}()

	reqBody, err := json.Marshal(fastletapi.CreateSandboxRequest{
		RequestID:      "req-drain-create",
		Identity:       identity,
		SpecGeneration: 1,
		Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	})
	require.NoError(t, err)
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	type httpResult struct {
		status int
		err    error
	}
	respCh := make(chan httpResult, 1)
	go func() {
		resp, reqErr := client.Post("http://"+addr+"/api/v2/fastlet/create", "application/json", bytes.NewReader(reqBody))
		if reqErr != nil {
			respCh <- httpResult{err: reqErr}
			return
		}
		defer resp.Body.Close()
		respCh <- httpResult{status: resp.StatusCode}
	}()

	select {
	case <-rt.entered:
	case res := <-respCh:
		t.Fatalf("create request finished before entering EnsureSandbox: status=%d err=%v", res.status, res.err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight create handler")
	}

	cancel()

	// Serve must not return while the in-flight request is still draining.
	select {
	case serveErr := <-serveDone:
		t.Fatalf("Serve returned before in-flight request finished draining: %v", serveErr)
	case <-time.After(60 * time.Millisecond):
	}

	// New connections must be rejected once shutdown begins.
	conn, dialErr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		t.Fatal("expected listener to reject new connections during graceful shutdown")
	}

	close(rt.release)

	select {
	case res := <-respCh:
		require.NoError(t, res.err)
		require.Equal(t, http.StatusOK, res.status)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight HTTP response")
	}

	select {
	case serveErr := <-serveDone:
		require.NoError(t, serveErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Serve to exit after draining")
	}
}

func TestFastletServerServeForceClosesTimedOutInFlightRequests(t *testing.T) {
	rt := &blockingCreateRuntime{
		serverRuntime: newServerRuntime(),
		entered:       make(chan struct{}, 1),
		release:       make(chan struct{}),
		reqCanceled:   make(chan struct{}, 1),
	}
	manager := newServerManager(t, rt, false)
	identity := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-stuck", Namespace: "default", Name: "sandbox-stuck",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-stuck", AssignmentAttempt: 1, FastletPodUID: "pod-uid-a",
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()

	srv := NewFastletServer(addr, manager)
	srv.shutdownTimeout = 60 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx, listener)
	}()

	reqBody, err := json.Marshal(fastletapi.CreateSandboxRequest{
		RequestID:      "req-stuck-create",
		Identity:       identity,
		SpecGeneration: 1,
		Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	})
	require.NoError(t, err)
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	type httpResult struct {
		status int
		err    error
	}
	respCh := make(chan httpResult, 1)
	go func() {
		resp, reqErr := client.Post("http://"+addr+"/api/v2/fastlet/create", "application/json", bytes.NewReader(reqBody))
		if reqErr != nil {
			respCh <- httpResult{err: reqErr}
			return
		}
		defer resp.Body.Close()
		respCh <- httpResult{status: resp.StatusCode}
	}()

	select {
	case <-rt.entered:
	case res := <-respCh:
		t.Fatalf("create request finished before entering EnsureSandbox: status=%d err=%v", res.status, res.err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stuck create handler")
	}

	cancel()

	select {
	case serveErr := <-serveDone:
		require.ErrorIs(t, serveErr, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Serve to force-close timed-out handler")
	}

	select {
	case <-rt.reqCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for BaseContext request cancellation on shutdown timeout")
	}

	select {
	case <-respCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for HTTP client request to unblock after force-close")
	}
}

func TestFastletServerServePreCanceledContextClosesListener(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	srv := NewFastletServer(listener.Addr().String(), manager)
	require.NoError(t, srv.Serve(ctx, listener))

	_, acceptErr := listener.Accept()
	require.Error(t, acceptErr, "listener must be closed when Serve is called with a canceled context")
	require.True(t, errors.Is(acceptErr, net.ErrClosed))
}

type fakeNodeVolumeReconciler struct {
	mu   sync.Mutex
	reqs []nodecleanup.ReconcileVolumeRequest
	err  error
}

func (f *fakeNodeVolumeReconciler) ReconcileVolume(_ context.Context, req nodecleanup.ReconcileVolumeRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	return f.err
}

func TestFastletServerReconcileVolumeAndCapability(t *testing.T) {
	manager := newServerManager(t, newServerRuntime(), false)

	t.Run("disabled by default omits capability and returns unsupported", func(t *testing.T) {
		srv := NewFastletServer(":0", manager)
		ts := httptest.NewServer(srv.Handler())
		t.Cleanup(ts.Close)

		addr := ts.Listener.Addr().(*net.TCPAddr)
		client := fastletapi.NewFastletClient(addr.Port)

		hb, err := client.Heartbeat(context.Background(), addr.IP.String(), nil)
		require.NoError(t, err)
		require.NotContains(t, hb.Capabilities, fastletapi.CapabilityVolumeReconcile)

		_, err = client.ReconcileVolume(context.Background(), addr.IP.String(), &fastletapi.ReconcileVolumeRequest{
			Namespace: "tenant-a",
			ClaimName: "vol-1",
		})
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorVolumeReconcileUnsupported, failure.Code)
	})

	t.Run("configured reconciler advertises capability and forwards requests", func(t *testing.T) {
		rec := &fakeNodeVolumeReconciler{}
		srv := NewFastletServer(":0", manager)
		srv.SetVolumeReconciler(rec)
		ts := httptest.NewServer(srv.Handler())
		t.Cleanup(ts.Close)

		addr := ts.Listener.Addr().(*net.TCPAddr)
		client := fastletapi.NewFastletClient(addr.Port)

		hb, err := client.Heartbeat(context.Background(), addr.IP.String(), nil)
		require.NoError(t, err)
		require.Contains(t, hb.Capabilities, fastletapi.CapabilityVolumeReconcile)

		resp, err := client.ReconcileVolume(context.Background(), addr.IP.String(), &fastletapi.ReconcileVolumeRequest{
			Namespace:          "tenant-a",
			ClaimName:          "vol-1",
			ExpectedSandboxUID: "uid-paused",
		})
		require.NoError(t, err)
		require.True(t, resp.Reconciled)
		require.Equal(t, []nodecleanup.ReconcileVolumeRequest{{
			Namespace:          "tenant-a",
			ClaimName:          "vol-1",
			ExpectedSandboxUID: "uid-paused",
		}}, rec.reqs)

		// Underlying janitor error maps to retryable ErrorRuntimeUnavailable.
		rec.err = errors.New("janitor socket busy")
		_, err = client.ReconcileVolume(context.Background(), addr.IP.String(), &fastletapi.ReconcileVolumeRequest{
			Namespace: "tenant-a",
			ClaimName: "vol-1",
		})
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorRuntimeUnavailable, failure.Code)
	})
}
