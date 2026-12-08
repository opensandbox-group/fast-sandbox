// Package overlaybdenv resolves OverlayBD environment variables while
// accepting their deprecated FAST_SANDBOX_OCI_* spellings. The legacy names
// keep existing deployments working until the next breaking release.
package overlaybdenv

import (
	"os"
	"strings"
	"sync"

	"k8s.io/klog/v2"
)

const (
	currentPrefix = "FAST_SANDBOX_OVERLAYBD_"
	legacyPrefix  = "FAST_SANDBOX_OCI_"
)

var warned sync.Map

// Lookup returns the value of the OverlayBD environment variable name. When
// only the deprecated FAST_SANDBOX_OCI_* spelling is set, its value is
// returned after logging a one-time deprecation warning for that name.
func Lookup(name string) (string, bool) {
	if value, ok := os.LookupEnv(name); ok {
		return value, true
	}
	if !strings.HasPrefix(name, currentPrefix) {
		return "", false
	}
	legacy := legacyPrefix + strings.TrimPrefix(name, currentPrefix)
	value, ok := os.LookupEnv(legacy)
	if !ok {
		return "", false
	}
	if _, loaded := warned.LoadOrStore(legacy, struct{}{}); !loaded {
		klog.Warningf("environment variable %s is deprecated; set %s instead", legacy, name)
	}
	return value, true
}

// Get returns the value of the OverlayBD environment variable name, or the
// fallback when it is unset (including when only the deprecated
// FAST_SANDBOX_OCI_* spelling is set).
func Get(name, fallback string) string {
	if value, ok := Lookup(name); ok {
		return value
	}
	return fallback
}
