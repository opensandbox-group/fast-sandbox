package fastpath

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

// ValidateRequestID validates the single create identity. request_id is also
// metadata.name, so idempotency is a direct namespace/name lookup.
func ValidateRequestID(requestID string) error {
	if requestID == "" {
		return errors.New("request_id is required")
	}
	if problems := validation.IsDNS1123Subdomain(requestID); len(problems) > 0 {
		return errors.New("request_id must be a valid Kubernetes DNS subdomain: " + problems[0])
	}
	return nil
}

// CreateSpecHash returns a deterministic digest of the immutable Create
// intent. The transport-only request_id and the requested completion
// projection (which the caller may relax without changing the workload) are
// excluded from the identity.
func CreateSpecHash(req *fastpathv2.CreateSandboxRequest) (string, error) {
	if req == nil {
		return "", errors.New("create request is required")
	}
	normalized := proto.Clone(req).(*fastpathv2.CreateSandboxRequest)
	normalized.RequestId = ""
	normalized.Completion = fastpathv2.CreateCompletion_CREATE_COMPLETION_UNSPECIFIED
	if normalized.PausedRetention != nil &&
		normalized.PausedRetention.Mode == fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNSPECIFIED &&
		normalized.PausedRetention.DurationSeconds == 0 {
		normalized.PausedRetention = nil
	}
	if len(normalized.Annotations) == 0 {
		normalized.Annotations = nil
	}
	if len(normalized.Volumes) == 0 {
		normalized.Volumes = nil
	}
	for _, volume := range normalized.Volumes {
		if volume != nil && volume.CacheMode == fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSAFE {
			volume.CacheMode = fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSPECIFIED
		}
	}
	if normalized.Namespace == "" {
		normalized.Namespace = "fast-sandbox"
	}
	seen := make(map[string]struct{}, len(normalized.ActionBindings))
	for _, binding := range normalized.ActionBindings {
		if binding == nil || binding.Handler == "" {
			return "", errors.New("Action Binding Handler is required")
		}
		if _, found := seen[binding.Handler]; found {
			return "", errors.New("duplicate Action Binding Handler: " + binding.Handler)
		}
		seen[binding.Handler] = struct{}{}
	}

	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(normalized)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}
