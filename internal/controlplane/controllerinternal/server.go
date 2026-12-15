package controllerinternal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/controlplane/reconciler"
	"fast-sandbox/internal/fastletauth"
)

const (
	// Audience is the TokenRequest audience for FastPath -> Controller internal
	// control calls. Separate from fastletauth.Audience so tokens cannot be
	// replayed across subsystems.
	Audience = "fast-sandbox-controller-internal"
	// DeleteSnapshotManifestPath is the internal HTTP endpoint exposed by the
	// controller role for stateless OCI snapshot manifest deletion.
	DeleteSnapshotManifestPath = "/api/v1/internal/snapshot-manifests/delete"

	CodeInvalidArgument = "InvalidArgument"
	CodeInUse           = "InUse"
	CodeNotFound        = "NotFound"
	CodeUnavailable     = "Unavailable"
	CodeInternal        = "Internal"

	maxRequestBodyBytes = 64 << 10
)

// ManifestDeleter executes verified OCI snapshot manifest deletions on the
// controller (which owns registry Secret RBAC).
type ManifestDeleter interface {
	DeleteManifest(ctx context.Context, input reconciler.DeleteSnapshotManifestInput) error
}

type deleteSnapshotManifestRequest struct {
	Namespace      string `json:"namespace"`
	PoolRef        string `json:"poolRef"`
	ManifestRef    string `json:"manifestRef"`
	SnapshotID     string `json:"snapshotID"`
	ArtifactDigest string `json:"artifactDigest,omitempty"`
}

type errorEnvelope struct {
	Code           string `json:"code"`
	Message        string `json:"message"`
	Sandboxes      int    `json:"sandboxes,omitempty"`
	ChildSnapshots int    `json:"childSnapshots,omitempty"`
	ActiveOwners   int    `json:"activeOwners,omitempty"`
}

// Server serves internal control-plane endpoints on the controller role.
// Requests fail closed when Authenticator is nil unless explicitly bypassed in
// same-package unit tests.
type Server struct {
	Deleter              ManifestDeleter
	Authenticator        *fastletauth.Authenticator
	allowUnauthenticated bool
	mux                  *http.ServeMux
}

// NewServer constructs an authenticated internal controller HTTP handler.
func NewServer(deleter ManifestDeleter, authenticator *fastletauth.Authenticator) *Server {
	s := &Server{
		Deleter:       deleter,
		Authenticator: authenticator,
		mux:           http.NewServeMux(),
	}
	s.mux.HandleFunc(DeleteSnapshotManifestPath, s.handleDeleteSnapshotManifest)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) authenticate(r *http.Request) (int, string, string, bool) {
	if s.Authenticator == nil {
		if s.allowUnauthenticated {
			return 0, "", "", true
		}
		return http.StatusServiceUnavailable, fastletauth.CodeAuthUnavailable, "controller internal authenticator is not configured", false
	}
	token, ok := fastletauth.BearerToken(r.Header)
	if !ok {
		return http.StatusUnauthorized, fastletauth.CodeAuthRejected, "missing or invalid bearer token", false
	}
	_, err := s.Authenticator.Authenticate(r.Context(), token)
	if err == nil {
		return 0, "", "", true
	}
	switch {
	case errors.Is(err, fastletauth.ErrUnauthorized):
		return http.StatusForbidden, fastletauth.CodeAuthNotAllowed, "caller subject is not permitted", false
	case errors.Is(err, fastletauth.ErrUnavailable):
		return http.StatusServiceUnavailable, fastletauth.CodeAuthUnavailable, "controller internal auth verifier unavailable", false
	default:
		return http.StatusUnauthorized, fastletauth.CodeAuthRejected, "invalid bearer token", false
	}
}

func (s *Server) handleDeleteSnapshotManifest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, CodeInvalidArgument, "method not allowed")
		return
	}
	if statusCode, code, message, ok := s.authenticate(r); !ok {
		writeError(w, statusCode, code, message)
		return
	}
	if s.Deleter == nil {
		writeError(w, http.StatusServiceUnavailable, CodeUnavailable, "snapshot manifest deleter is not configured")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	var req deleteSnapshotManifestRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid JSON request body: "+err.Error())
		return
	}
	input := reconciler.DeleteSnapshotManifestInput{
		Namespace:      strings.TrimSpace(req.Namespace),
		PoolRef:        strings.TrimSpace(req.PoolRef),
		ManifestRef:    strings.TrimSpace(req.ManifestRef),
		SnapshotID:     strings.TrimSpace(req.SnapshotID),
		ArtifactDigest: strings.TrimSpace(req.ArtifactDigest),
	}
	if err := s.Deleter.DeleteManifest(r.Context(), input); err != nil {
		var inUse *reconciler.SnapshotManifestInUseError
		switch {
		case errors.As(err, &inUse):
			writeJSON(w, http.StatusConflict, errorEnvelope{
				Code:           CodeInUse,
				Message:        inUse.Error(),
				Sandboxes:      inUse.Sandboxes,
				ChildSnapshots: inUse.ChildSnapshots,
				ActiveOwners:   inUse.ActiveOwners,
			})
		case errors.Is(err, reconciler.ErrInvalidSnapshotManifestDelete):
			writeError(w, http.StatusBadRequest, CodeInvalidArgument, err.Error())
		case apierrors.IsNotFound(err):
			klog.FromContext(r.Context()).Info("Internal snapshot manifest deletion missing prerequisite resource",
				"namespace", input.Namespace, "pool", input.PoolRef, "err", err.Error())
			writeError(w, http.StatusNotFound, CodeNotFound, "pool registry credentials not found")
		default:
			klog.FromContext(r.Context()).Error(err, "Internal snapshot manifest deletion failed",
				"namespace", input.Namespace, "pool", input.PoolRef, "manifestRef", input.ManifestRef)
			writeError(w, http.StatusInternalServerError, CodeInternal, "internal error deleting snapshot manifest")
		}
		return
	}
	w.WriteHeader(http.StatusOK)
}

func writeError(w http.ResponseWriter, statusCode int, code, message string) {
	writeJSON(w, statusCode, errorEnvelope{Code: code, Message: message})
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}
