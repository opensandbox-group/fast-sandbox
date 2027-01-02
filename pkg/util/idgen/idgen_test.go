package idgen

import (
	"regexp"
	"testing"
)

func TestGenerateRequestID(t *testing.T) {
	first, err := GenerateRequestID()
	if err != nil {
		t.Fatalf("GenerateRequestID() error = %v", err)
	}
	second, err := GenerateRequestID()
	if err != nil {
		t.Fatalf("GenerateRequestID() error = %v", err)
	}
	if first == second {
		t.Fatalf("expected unique request IDs, both were %q", first)
	}
	pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if !pattern.MatchString(first) {
		t.Fatalf("request ID %q is not UUIDv4-compatible", first)
	}
}
