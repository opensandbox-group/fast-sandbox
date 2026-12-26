package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"

	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	defaultReadHeaderTimeout = 10 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
)

// FastletServer handles HTTP requests from controller.
type FastletServer struct {
	addr             string
	sandboxManager   *fastletsandbox.SandboxManager
	authenticator    *fastletauth.Authenticator
	volumeReconciler nodecleanup.VolumeReconciler
	shutdownTimeout  time.Duration
}

// NewFastletServer creates a new fastlet HTTP server.
func NewFastletServer(addr string, sandboxManager *fastletsandbox.SandboxManager) *FastletServer {
	return &FastletServer{
		addr:            addr,
		sandboxManager:  sandboxManager,
		shutdownTimeout: defaultShutdownTimeout,
	}
}

// SetAuthenticator installs the Fastlet control authentication. When nil,
// the control API is served unauthenticated (test and diagnostic harnesses).
func (s *FastletServer) SetAuthenticator(authenticator *fastletauth.Authenticator) {
	s.authenticator = authenticator
}

// SetVolumeReconciler wires the node-local NodeJanitor volume reconciler used
// to forward /api/v2/fastlet/volumes/reconcile requests and advertise
// CapabilityVolumeReconcile in heartbeats.
func (s *FastletServer) SetVolumeReconciler(reconciler nodecleanup.VolumeReconciler) {
	s.volumeReconciler = reconciler
}

func (s *FastletServer) effectiveShutdownTimeout() time.Duration {
	if s.shutdownTimeout > 0 {
		return s.shutdownTimeout
	}
	return defaultShutdownTimeout
}

// Start binds s.addr and serves the Fastlet control protocol until ctx is
// canceled or the listener fails.
func (s *FastletServer) Start(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, listener)
}

// Serve serves the Fastlet control protocol on an already-bound listener until
// ctx is canceled or the listener fails. On cancellation it drains in-flight
// requests up to shutdownTimeout and force-closes stragglers before returning,
// preventing process cleanup from racing active RPC handlers.
func (s *FastletServer) Serve(ctx context.Context, listener net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		_ = listener.Close()
		return nil
	}

	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()

	httpServer := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		BaseContext: func(net.Listener) context.Context {
			return reqCtx
		},
	}

	serveDone := make(chan struct{})
	shutdownDone := make(chan error, 1)
	go func() {
		select {
		case <-ctx.Done():
			timeout := s.effectiveShutdownTimeout()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			err := httpServer.Shutdown(shutdownCtx)
			if err != nil {
				klog.ErrorS(err, "Fastlet HTTP server graceful shutdown timed out; forcing connection close", "timeout", timeout.String())
				cancelReq()
				err = errors.Join(err, httpServer.Close())
			}
			shutdownDone <- err
		case <-serveDone:
			shutdownDone <- nil
		}
	}()

	serveErr := httpServer.Serve(listener)
	close(serveDone)
	shutdownErr := <-shutdownDone

	if errors.Is(serveErr, http.ErrServerClosed) && ctx.Err() != nil {
		return shutdownErr
	}
	return errors.Join(serveErr, shutdownErr)
}

// Handler exposes the Fastlet control protocol. It is separated from Start so
// protocol behavior can be tested without opening a real listener.
func (s *FastletServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", s.handleReady)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/api/v2/fastlet/create", s.handleCreate)
	mux.HandleFunc(fastletapi.RootfsBootCreatePath, s.handleCreate)
	mux.HandleFunc("/api/v2/fastlet/inspect", s.handleInspect)
	mux.HandleFunc("/api/v2/fastlet/delete", s.handleDelete)
	mux.HandleFunc("/api/v2/fastlet/bindings/reconcile", s.handleReconcileBindings)
	mux.HandleFunc("/api/v2/fastlet/handlers/invoke", s.handleInvokeHandler)
	mux.HandleFunc("/api/v2/fastlet/snapshots/create", s.handleSnapshotCreate)
	mux.HandleFunc("/api/v2/fastlet/snapshots/inspect", s.handleSnapshotInspect)
	mux.HandleFunc("/api/v2/fastlet/snapshots/delete", s.handleSnapshotDelete)
	mux.HandleFunc(fastletapi.HeartbeatPath, s.handleHeartbeat)
	mux.HandleFunc("/api/v2/fastlet/runtime-diagnostics", s.handleRuntimeDiagnostics)
	mux.HandleFunc("/api/v2/fastlet/diagnostics/sandbox", s.handleSandboxDiagnostics)
	mux.HandleFunc("/api/v2/fastlet/draining", s.handleSetDraining)
	mux.HandleFunc(fastletapi.ReconcileVolumePath, s.handleReconcileVolume)
	mux.HandleFunc(fastletapi.SyncWarmImagesPath, s.handleSyncWarmImages)

	klog.InfoS("starting fastlet HTTP server", "addr", s.addr)
	var handler http.Handler = mux
	if s.authenticator != nil {
		handler = fastletauth.Middleware(s.authenticator, handler)
	}
	// Tracing wraps authentication so rejections reach the HTTP
	// instrumentation: a Fastlet refusing traffic (401/403 during a rollout
	// or a mixed-version window) stays visible in its own telemetry instead
	// of short-circuiting above the only status-recording layer. Non-API
	// paths remain untraced exactly as before.
	return traceFastletAPI(handler)
}

func traceFastletAPI(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if !strings.HasPrefix(request.URL.Path, "/api/") {
			next.ServeHTTP(writer, request)
			return
		}
		if request.URL.Path == fastletapi.HeartbeatPath {
			// The heartbeat is periodic fleet-wide traffic, and so are the
			// per-Sandbox recovery probes it triggers; neither is traced.
			request = request.WithContext(observability.WithoutTracing(request.Context()))
			next.ServeHTTP(writer, request)
			return
		}
		request, span := observability.StartHTTPServer(request, "fastlet")
		recorder := &statusRecorder{ResponseWriter: writer, status: http.StatusOK}
		defer func() {
			// Record the status per HTTP semantics so 4xx rejections are
			// distinguishable from served traffic; only 5xx additionally
			// fail the span.
			span.SetAttributes(attribute.Int("http.response.status_code", recorder.status))
			observability.End(span, recorder.err())
		}()
		next.ServeHTTP(recorder, request)
	})
}

// statusRecorder captures the response status so the request span reflects
// server-side failures: writeResponse maps handler errors onto the status
// code, and the span must not report a failed request as successful.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) err() error {
	if r.status >= http.StatusInternalServerError {
		return fmt.Errorf("fastlet API handler failed with HTTP %d", r.status)
	}
	return nil
}

func (s *FastletServer) handleReady(w http.ResponseWriter, _ *http.Request) {
	if !s.sandboxManager.Ready() {
		http.Error(w, "Fastlet recovery is incomplete", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *FastletServer) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.CreateSandboxRequest
	if !decodePost(w, r, &req) {
		return
	}
	if (r.URL.Path == fastletapi.RootfsBootCreatePath) != (req.Sandbox.RootfsBootDigest != "") {
		http.Error(w, "rootfs creation contract mismatch", http.StatusBadRequest)
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity))
	r = r.WithContext(observability.WithIdentity(r.Context(), observability.Identity{
		RequestID: req.RequestID, Namespace: req.Identity.Namespace, SandboxName: req.Identity.Name,
	}))
	response, err := s.sandboxManager.CreateSandbox(r.Context(), &req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleInspect(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.InspectSandboxRequest
	if !decodePost(w, r, &req) {
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity))
	response, err := s.sandboxManager.InspectSandboxContext(r.Context(), &req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.DeleteSandboxRequest
	if !decodePost(w, r, &req) {
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity))
	response, err := s.sandboxManager.DeleteSandboxContext(r.Context(), &req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleReconcileBindings(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.ReconcileBindingsRequest
	if !decodePost(w, r, &req) {
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity))
	response, err := s.sandboxManager.ReconcileBindings(r.Context(), &req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleInvokeHandler(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.InvokeHandlerRequest
	if !decodePost(w, r, &req) {
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity))
	response, err := s.sandboxManager.InvokeHandler(r.Context(), &req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleSnapshotCreate(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.CreateSnapshotRequest
	if !decodePost(w, r, &req) {
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity.Sandbox))
	r = r.WithContext(observability.WithIdentity(r.Context(), observability.Identity{RequestID: req.RequestID}))
	response, err := s.sandboxManager.CreateSnapshot(r.Context(), &req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleSnapshotInspect(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.InspectSnapshotRequest
	if !decodePost(w, r, &req) {
		return
	}
	_ = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity.Sandbox))
	response, err := s.sandboxManager.InspectSnapshot(&req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleSnapshotDelete(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.DeleteSnapshotRequest
	if !decodePost(w, r, &req) {
		return
	}
	r = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity.Sandbox))
	response, err := s.sandboxManager.DeleteSnapshot(r.Context(), &req)
	writeResponse(w, response, err)
}

func withFastletRequestIdentity(ctx context.Context, identity fastletapi.SandboxIdentity) context.Context {
	return observability.WithIdentity(ctx, observability.Identity{
		Namespace: identity.Namespace, SandboxName: identity.Name, SandboxUID: identity.SandboxUID, FastletPodUID: identity.FastletPodUID,
		InstanceGeneration: identity.InstanceGeneration, AssignmentAttempt: identity.AssignmentAttempt, RouteGeneration: identity.RouteGeneration,
	})
}

func (s *FastletServer) handleSetDraining(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.SetDrainingRequest
	if !decodePost(w, r, &req) {
		return
	}
	response, err := s.sandboxManager.SetDraining(&req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleReconcileVolume(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.ReconcileVolumeRequest
	if !decodePost(w, r, &req) {
		return
	}
	if req.Namespace == "" || req.ClaimName == "" {
		http.Error(w, "namespace and claimName are required", http.StatusBadRequest)
		return
	}
	if s.volumeReconciler == nil {
		failure := &fastletapi.FastletError{
			Code:    fastletapi.ErrorVolumeReconcileUnsupported,
			Message: "volume orphan reconciliation is not configured on this Fastlet",
		}
		writeResponse(w, &fastletapi.ReconcileVolumeResponse{Error: failure}, failure)
		return
	}
	r = r.WithContext(observability.WithIdentity(r.Context(), observability.Identity{
		Namespace: req.Namespace, SandboxUID: req.ExpectedSandboxUID,
	}))
	err := s.volumeReconciler.ReconcileVolume(r.Context(), nodecleanup.ReconcileVolumeRequest{
		Namespace:          req.Namespace,
		ClaimName:          req.ClaimName,
		ExpectedSandboxUID: req.ExpectedSandboxUID,
	})
	if err != nil {
		failure := &fastletapi.FastletError{
			Code:    fastletapi.ErrorRuntimeUnavailable,
			Message: err.Error(),
		}
		writeResponse(w, &fastletapi.ReconcileVolumeResponse{Error: failure}, failure)
		return
	}
	writeResponse(w, &fastletapi.ReconcileVolumeResponse{Reconciled: true}, nil)
}

func (s *FastletServer) handleSyncWarmImages(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.SyncWarmImagesRequest
	if !decodePost(w, r, &req) {
		return
	}
	_ = r.WithContext(observability.WithIdentity(r.Context(), observability.Identity{FastletPodUID: req.FastletPodUID}))
	response, err := s.sandboxManager.SyncWarmImages(&req)
	writeResponse(w, response, err)
}

func (s *FastletServer) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	cursor := fastletapi.CacheCursor{
		Epoch: r.URL.Query().Get("cacheEpoch"),
	}
	var err error
	if value := r.URL.Query().Get("cacheRevision"); value != "" {
		cursor.Revision, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			http.Error(w, "cacheRevision must be an unsigned integer", http.StatusBadRequest)
			return
		}
	}
	if value := r.URL.Query().Get("fullCache"); value != "" {
		cursor.ForceFull, err = strconv.ParseBool(value)
		if err != nil {
			http.Error(w, "fullCache must be a boolean", http.StatusBadRequest)
			return
		}
	}
	writeResponse(w, s.heartbeat(r, cursor), nil)
}

func (s *FastletServer) handleRuntimeDiagnostics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeResponse(w, s.sandboxManager.RuntimeDiagnostics(r.Context()), nil)
}

func (s *FastletServer) handleSandboxDiagnostics(w http.ResponseWriter, r *http.Request) {
	var req fastletapi.SandboxDiagnosticsRequest
	if !decodePost(w, r, &req) {
		return
	}
	_ = r.WithContext(withFastletRequestIdentity(r.Context(), req.Identity))
	response, err := s.sandboxManager.SandboxDiagnostics(&req)
	writeResponse(w, response, err)
}

func decodePost(w http.ResponseWriter, r *http.Request, target any) bool {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	if err := json.NewDecoder(r.Body).Decode(target); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeResponse(w http.ResponseWriter, response any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(statusForFastletError(err))
	}
	if encodeErr := json.NewEncoder(w).Encode(response); encodeErr != nil {
		klog.ErrorS(encodeErr, "Encode Fastlet response")
	}
}

func statusForFastletError(err error) int {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) {
		return http.StatusInternalServerError
	}
	switch failure.Code {
	case fastletapi.ErrorInvalidRequest:
		return http.StatusBadRequest
	case fastletapi.ErrorCapacityRejected:
		return http.StatusTooManyRequests
	case fastletapi.ErrorInProgress:
		return http.StatusAccepted
	case fastletapi.ErrorRuntimeUnavailable, fastletapi.ErrorNetworkUnavailable, fastletapi.ErrorInfraUnavailable, fastletapi.ErrorUnknownOutcome:
		return http.StatusServiceUnavailable
	case fastletapi.ErrorNotFound, fastletapi.ErrorVolumeNotFound:
		return http.StatusNotFound
	case fastletapi.ErrorVolumeCapacityMismatch:
		return http.StatusBadRequest
	case fastletapi.ErrorVolumeInUse:
		return http.StatusConflict
	case fastletapi.ErrorSnapshotUnsupported, fastletapi.ErrorVolumeReconcileUnsupported, fastletapi.ErrorWarmImagesUnsupported:
		return http.StatusNotImplemented
	case fastletapi.ErrorSnapshotInProgress:
		return http.StatusConflict
	default:
		return http.StatusConflict
	}
}

func (s *FastletServer) heartbeat(r *http.Request, cursor fastletapi.CacheCursor) fastletapi.HeartbeatResponse {
	cacheSnapshot, err := s.sandboxManager.CacheSnapshot(r.Context(), cursor)
	if err != nil {
		klog.ErrorS(err, "Failed to refresh cache inventory")
	}
	sbStatuses := s.sandboxManager.GetSandboxStatuses(r.Context())
	nodeName := os.Getenv("NODE_NAME")
	admission, recovering, draining := s.sandboxManager.State()
	infraRevision, infraReady, preparedArtifacts, _ := s.sandboxManager.InfraStatus()
	nodeRuntimeUnavailable, nodeRuntimeReason := s.sandboxManager.NodeRuntimeStatus()
	volumeState, volumeReason, volumeConfigured, volumeReady := s.sandboxManager.VolumeStatus(r.Context())
	capabilities := append([]string(nil), s.sandboxManager.HeartbeatCapabilities(volumeConfigured, volumeReady)...)
	if s.volumeReconciler != nil && !slices.Contains(capabilities, fastletapi.CapabilityVolumeReconcile) {
		capabilities = append(capabilities, fastletapi.CapabilityVolumeReconcile)
	}
	runtimeReady := s.sandboxManager.RuntimeReady()
	sequence, warmImagesGeneration, warmImagesRevision, warmImageStates := s.sandboxManager.WarmImagesForHeartbeat()
	status := fastletapi.FastletStatus{
		FastletID:           os.Getenv("POD_NAME"),
		NodeName:            nodeName,
		SandboxStatuses:     sbStatuses,
		Admission:           admission,
		RuntimeReady:        runtimeReady,
		Recovering:          recovering,
		Draining:            draining,
		FastletPodUID:       s.sandboxManager.FastletPodUID(),
		RuntimeProfileHash:  s.sandboxManager.RuntimeProfileHash(),
		ResourceProfileHash: s.sandboxManager.ResourceProfileHash(),
		InfraRevision:       infraRevision,
		InfraReady:          infraReady, PreparedArtifacts: preparedArtifacts,
		WarmImagesGeneration:   warmImagesGeneration,
		WarmImagesRevision:     warmImagesRevision,
		WarmImages:             warmImageStates,
		Capabilities:           capabilities,
		NodeRuntimeUnavailable: nodeRuntimeUnavailable,
		NodeRuntimeReason:      nodeRuntimeReason,
		VolumeState:            volumeState,
		VolumeReason:           volumeReason,
	}
	return fastletapi.HeartbeatResponse{
		FastletStatus: status,
		Sequence:      sequence,
		Cache:         cacheSnapshot,
	}
}
