package fastlet

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
)

// CanonicalWarmImages trims whitespace, drops empty entries, and deduplicates
// warm image references while preserving first-occurrence display order.
// It always returns a non-nil slice so JSON marshaling encodes empty sets as [].
func CanonicalWarmImages(images []string) []string {
	result := make([]string, 0, len(images))
	seen := make(map[string]struct{}, len(images))
	for _, raw := range images {
		image := strings.TrimSpace(raw)
		if image == "" {
			continue
		}
		if _, exists := seen[image]; exists {
			continue
		}
		seen[image] = struct{}{}
		result = append(result, image)
	}
	return result
}

// WarmImagesRevision computes the order-independent SHA-256 revision of a
// warmImages set. An empty set hashes "[]" to a deterministic non-empty digest,
// distinguishing an initialized empty target from an uninitialized Fastlet ("").
func WarmImagesRevision(images []string) string {
	canonical := CanonicalWarmImages(images)
	sorted := slices.Clone(canonical)
	slices.Sort(sorted)
	encoded, err := json.Marshal(sorted)
	if err != nil {
		// Marshaling a string slice cannot fail; keep deterministic empty fallback.
		encoded = []byte("[]")
	}
	digest := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(digest[:])
}
