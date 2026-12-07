package assignment

import (
	"testing"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestProjectResolvedResourceAnnotationsUsesCanonicalMapping(t *testing.T) {
	resources := &fastletapi.ResolvedSandboxResources{
		Requests: fastletapi.SandboxResourceVector{CPU: "500m", Memory: "2Gi"},
		Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "3Gi", PIDs: 128},
	}
	sandbox := &apiv1alpha2.Sandbox{}
	ProjectResolvedResourceAnnotations(sandbox, "policy-a", resources)

	require.Equal(t, ResolvedResourceAnnotations("policy-a", resources), sandbox.Annotations)
	require.Equal(t, "policy-a", sandbox.Annotations[AnnotationResourcePolicyHash])
	require.Equal(t, "500m", sandbox.Annotations[AnnotationResolvedRequestCPU])
	require.Equal(t, "2Gi", sandbox.Annotations[AnnotationResolvedRequestMemory])
	require.Equal(t, "2", sandbox.Annotations[AnnotationResolvedLimitCPU])
	require.Equal(t, "3Gi", sandbox.Annotations[AnnotationResolvedLimitMemory])
}

func TestResolvedResourceAnnotationsOmitLegacyResources(t *testing.T) {
	require.Nil(t, ResolvedResourceAnnotations("", nil))
	sandbox := &apiv1alpha2.Sandbox{}
	ProjectResolvedResourceAnnotations(sandbox, "", nil)
	require.Nil(t, sandbox.Annotations)
}

func TestPlacementAffinityAnnotationRoundTripAndValidation(t *testing.T) {
	sandbox := &apiv1alpha2.Sandbox{}
	parsed, err := PlacementAffinityFromAnnotation(sandbox)
	require.NoError(t, err)
	require.Nil(t, parsed)

	want := PlacementAffinity{
		Mode:          PlacementAffinityModeRequired,
		FastletName:   "fastlet-1",
		FastletPodUID: "pod-uid-1",
	}
	require.NoError(t, SetPlacementAffinityAnnotation(sandbox, want))
	require.JSONEq(t, `{"mode":"Required","fastletName":"fastlet-1","fastletPodUid":"pod-uid-1"}`, sandbox.Annotations[AnnotationPlacementAffinity])

	got, err := PlacementAffinityFromAnnotation(sandbox)
	require.NoError(t, err)
	require.Equal(t, &want, got)

	_, err = PlacementAffinityFromAnnotation(nil)
	require.Error(t, err)
	require.Error(t, SetPlacementAffinityAnnotation(nil, want))

	for _, invalid := range []PlacementAffinity{
		{Mode: "", FastletName: "fastlet-1", FastletPodUID: "pod-uid-1"},
		{Mode: "Preferred", FastletName: "fastlet-1", FastletPodUID: "pod-uid-1"},
		{Mode: PlacementAffinityModeRequired, FastletName: "", FastletPodUID: "pod-uid-1"},
		{Mode: PlacementAffinityModeRequired, FastletName: "fastlet-1", FastletPodUID: ""},
	} {
		_, err := EncodePlacementAffinity(invalid)
		require.Error(t, err)
	}

	_, err = ParsePlacementAffinity("{not-json")
	require.Error(t, err)
	_, err = ParsePlacementAffinity(`{"mode":"Required","fastletName":"fastlet-1"}`)
	require.Error(t, err)
}

func TestPauseFenceEncodeParseAndMatch(t *testing.T) {
	encoded, err := EncodePauseFence(PauseFence{RequestID: "req-pause-1", PreGeneration: 5})
	require.NoError(t, err)
	parsed, err := ParsePauseFence(encoded)
	require.NoError(t, err)
	require.Equal(t, &PauseFence{RequestID: "req-pause-1", PreGeneration: 5}, parsed)

	sbx := &apiv1alpha2.Sandbox{}
	sbx.Spec.State = apiv1alpha2.SandboxStatePaused
	sbx.Generation = 6
	sbx.Annotations = map[string]string{AnnotationPauseFence: encoded}

	require.True(t, MatchesPauseFence(sbx, "req-pause-1", 5), "G -> G+1 with same request_id matches")
	require.False(t, MatchesPauseFence(sbx, "req-pause-2", 5), "different request_id must fail closed")
	require.False(t, MatchesPauseFence(sbx, "", 5), "empty request_id must fail closed")
	require.False(t, MatchesPauseFence(sbx, "req-pause-1", 4), "wrong expected generation must fail closed")

	sbx.Generation = 7
	require.False(t, MatchesPauseFence(sbx, "req-pause-1", 5), "subsequent spec mutation G+2 must fail closed")

	sbx.Generation = 6
	sbx.Spec.State = apiv1alpha2.SandboxStateRunning
	require.False(t, MatchesPauseFence(sbx, "req-pause-1", 5), "Running spec.state never matches pause fence")
}
