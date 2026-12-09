package placement

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestSelectCandidatesPreferredRanksFirstInLargePoolBeforeTopKTruncation(t *testing.T) {
	registry := NewInMemoryRegistry()
	for i := 0; i < 25; i++ {
		name := fmt.Sprintf("fastlet-%02d", i)
		// Every non-preferred fastlet has 0 load and an image cache hit.
		info := readyFastlet(name, 0, 10, "alpine:latest")
		if i == 24 {
			// The preferred fastlet is heavily loaded and has no image cache hit.
			info = readyFastlet(name, 8, 10, "ubuntu:24.04")
		}
		seedFastlet(t, registry, info)
	}

	req := candidate("alpine:latest", "request-a")
	req.Affinity = FastletAffinity{
		Mode:        AffinityPreferred,
		FastletName: "fastlet-24",
		PodUID:      "uid-fastlet-24",
	}
	selected, err := registry.SelectCandidates(req, 3)
	require.NoError(t, err)
	require.Len(t, selected, 3)
	require.Equal(t, FastletID("fastlet-24"), selected[0].ID, "preferred fastlet must rank first even outside default Top-K")

	// Without PodUID, PodName still matches.
	req.Affinity.PodUID = ""
	selected, err = registry.SelectCandidates(req, 3)
	require.NoError(t, err)
	require.Equal(t, FastletID("fastlet-24"), selected[0].ID)

	// TopK compatibility wrapper matches SelectCandidates for Preferred mode.
	require.Equal(t, FastletID("fastlet-24"), registry.TopK(req, 3)[0].ID)
}

func TestSelectCandidatesPreferredDegradesWhenTargetUnavailableOrReplaced(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*InMemoryRegistry, *FastletInfo)
		podUID string
	}{
		{
			name:   "full",
			mutate: func(_ *InMemoryRegistry, target *FastletInfo) { target.Admission.Used = target.Admission.Capacity },
			podUID: "uid-target",
		},
		{
			name:   "draining",
			mutate: func(_ *InMemoryRegistry, target *FastletInfo) { target.Draining = true },
			podUID: "uid-target",
		},
		{
			name:   "pod uid mismatch",
			mutate: func(_ *InMemoryRegistry, _ *FastletInfo) {},
			podUID: "uid-stale",
		},
		{
			name:   "missing",
			mutate: func(r *InMemoryRegistry, target *FastletInfo) { r.RemoveIfPodUID(target.ID, target.PodUID) },
			podUID: "uid-target",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := NewInMemoryRegistry()
			seedFastlet(t, registry, readyFastlet("fallback", 0, 5, "alpine:latest"))
			target := readyFastlet("target", 1, 5, "ubuntu:24.04")
			tc.mutate(registry, &target)
			if tc.name != "missing" {
				seedFastlet(t, registry, target)
			}

			req := candidate("alpine:latest", "request-a")
			req.Affinity = FastletAffinity{
				Mode:        AffinityPreferred,
				FastletName: "target",
				PodUID:      tc.podUID,
			}
			selected, err := registry.SelectCandidates(req, 3)
			require.NoError(t, err)
			require.NotEmpty(t, selected)
			require.Equal(t, FastletID("fallback"), selected[0].ID)
		})
	}
}

func TestSelectCandidatesRequiredMatchesExactPodAndNeverFallsBack(t *testing.T) {
	registry := NewInMemoryRegistry()
	seedFastlet(t, registry, readyFastlet("fastlet-other", 0, 10, "alpine:latest"))
	target := readyFastlet("fastlet-target", 4, 10, "ubuntu:24.04")
	target.PreparedArtifacts = []string{"artifact-a"}
	seedFastlet(t, registry, target)

	req := candidate("alpine:latest", "request-a")
	req.Affinity = FastletAffinity{
		Mode:        AffinityRequired,
		FastletName: "fastlet-target",
		PodUID:      "uid-fastlet-target",
	}
	selected, err := registry.SelectCandidates(req, 3)
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.Equal(t, FastletID("fastlet-target"), selected[0].ID)

	// Result is deep-copied so caller mutation cannot corrupt registry state.
	selected[0].PreparedArtifacts[0] = "mutated"
	stored, ok := registry.GetFastletByID("fastlet-target")
	require.True(t, ok)
	require.Equal(t, []string{"artifact-a"}, stored.PreparedArtifacts)
}

func TestSelectCandidatesRequiredClassifiesAllRejectionReasons(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(*testing.T, *InMemoryRegistry) CandidateRequest
		wantReason AffinityRejectionReason
	}{
		{
			name: "gone: missing from registry",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("other", 0, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "missing", PodUID: "uid-missing"}
				return req
			},
			wantReason: AffinityFastletGone,
		},
		{
			name: "gone: recreated pod uid mismatch",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("target", 0, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-old"}
				return req
			},
			wantReason: AffinityFastletGone,
		},
		{
			name: "gone: empty pod uid rejected",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("target", 0, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: ""}
				return req
			},
			wantReason: AffinityFastletGone,
		},
		{
			name: "not ready: pod not ready",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.PodReady = false
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
		{
			name: "not ready: runtime not ready",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.RuntimeReady = false
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
		{
			name: "not ready: infra not ready",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.InfraReady = false
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
		{
			name: "not ready: draining",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.Draining = true
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
		{
			name: "not ready: stale heartbeat",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.LastHeartbeat = registryNow.Add(-2 * DefaultObservationStaleAfter)
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
		{
			name: "not ready: missing heartbeat precedes capability check",
			setup: func(_ *testing.T, r *InMemoryRegistry) CandidateRequest {
				r.UpsertPod(FastletInfo{
					ID: "target", Namespace: "default", PodName: "target", PodUID: "uid-target",
					PodIP: "10.0.0.1", PoolName: "pool-a", PodReady: true,
					RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash",
				})
				req := candidate("alpine:latest", "k")
				req.RequiredCapability = fastletapi.CapabilityRootfsBootCreate
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
		{
			name: "incompatible: wrong pool",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.PoolName = "pool-other"
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletIncompatible,
		},
		{
			name: "incompatible: missing required capability",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("target", 0, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.RequiredCapability = fastletapi.CapabilityRootfsBootCreate
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletIncompatible,
		},
		{
			name: "incompatible: profile hash mismatch",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.RuntimeProfileHash = "different-hash"
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletIncompatible,
		},
		{
			name: "incompatible: fastlet revision mismatch",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				info.FastletRevision = "rev-1"
				seedFastlet(t, r, info)
				req := candidate("alpine:latest", "k")
				req.FastletRevision = "rev-2"
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletIncompatible,
		},
		{
			name: "incompatible: unsupported affinity mode",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("target", 0, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityMode("Invalid"), FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletIncompatible,
		},
		{
			name: "full: slots exhausted",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("target", 5, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletFull,
		},
		{
			name: "full: rejection cooldown active",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				info := readyFastlet("target", 0, 5, "alpine:latest")
				seedFastlet(t, r, info)
				r.RecordFeedback(info.ID, LocalFeedback{
					PodUID: info.PodUID, Code: fastletapi.ErrorCapacityRejected,
					ObservedAt: registryNow, RetryAfter: time.Minute,
				})
				req := candidate("alpine:latest", "k")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletFull,
		},
		{
			name: "full: excluded fastlet",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, readyFastlet("target", 0, 5, "alpine:latest"))
				req := candidate("alpine:latest", "k")
				req.ExcludedFastlets = map[FastletID]struct{}{"target": {}}
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletFull,
		},
		{
			name: "full: resource-aware cpu/memory exhausted",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, resourceAwareFastlet("target", 3, fastletapi.AdmissionStateOpen, 1, "alpine:latest"))
				req := resourceAwareCandidate("alpine:latest")
				req.Demand = ResourceDemand{CPU: resource.MustParse("2"), Memory: resource.MustParse("2Gi")}
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletFull,
		},
		{
			name: "full: sibling fastlet host memory pressure blocks node",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				target := resourceAwareFastlet("target", 0, fastletapi.AdmissionStateOpen, 1, "alpine:latest")
				target.NodeName = "node-shared"
				sibling := resourceAwareFastlet("sibling", 0, fastletapi.AdmissionStateBlocked, 1, "alpine:latest")
				sibling.NodeName = "node-shared"
				sibling.Admission.Resources.Reason = fastletapi.AdmissionReasonHostMemoryPressure
				seedFastlet(t, r, target)
				seedFastlet(t, r, sibling)
				req := resourceAwareCandidate("alpine:latest")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletFull,
		},
		{
			name: "not ready: resource-aware telemetry unknown",
			setup: func(t *testing.T, r *InMemoryRegistry) CandidateRequest {
				seedFastlet(t, r, resourceAwareFastlet("target", 0, fastletapi.AdmissionStateUnknown, 1, "alpine:latest"))
				req := resourceAwareCandidate("alpine:latest")
				req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}
				return req
			},
			wantReason: AffinityFastletNotReady,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			registry := NewInMemoryRegistry()
			// Always seed a healthy fallback to verify Required never drifts.
			seedFastlet(t, registry, readyFastlet("healthy-fallback", 0, 10, "alpine:latest"))
			req := tc.setup(t, registry)

			selected, err := registry.SelectCandidates(req, 3)
			require.Nil(t, selected)
			var rejErr *AffinityRejectionError
			require.ErrorAs(t, err, &rejErr)
			require.Equal(t, tc.wantReason, rejErr.Reason)
			require.NotEmpty(t, rejErr.Error())
			require.Nil(t, registry.TopK(req, 3), "TopK compatibility wrapper must return nil on required rejection")
		})
	}
}

func TestRequiredAffinityAllowDrainingPermitsPromisedTrafficWithCapacity(t *testing.T) {
	registry := NewInMemoryRegistry()
	target := readyFastlet("target", 1, 5, "alpine:latest")
	target.Draining = true
	target.DrainRequested = true
	seedFastlet(t, registry, target)

	req := candidate("alpine:latest", "k")
	req.Affinity = FastletAffinity{Mode: AffinityRequired, FastletName: "target", PodUID: "uid-target"}

	// Without AllowDraining, draining Fastlet is rejected.
	_, err := registry.SelectCandidates(req, 3)
	var rejErr *AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, AffinityFastletNotReady, rejErr.Reason)

	// With AllowDraining, promised LocalOnly traffic lands while capacity remains.
	req.AllowDraining = true
	selected, err := registry.SelectCandidates(req, 3)
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.Equal(t, "target", selected[0].PodName)

	// Draining still enforces capacity limits (full -> AffinityFastletFull).
	full := readyFastlet("target", 5, 5, "alpine:latest")
	full.Draining = true
	full.DrainRequested = true
	seedFastlet(t, registry, full)
	_, err = registry.SelectCandidates(req, 3)
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, AffinityFastletFull, rejErr.Reason)
}
