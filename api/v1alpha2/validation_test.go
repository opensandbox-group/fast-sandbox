package v1alpha2

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestActionProtocolSelectionIsNotPartOfPublicPoolSchema(t *testing.T) {
	payload, err := json.Marshal(ActionHandler{Name: "egress", TargetHTTPPort: 18080})
	require.NoError(t, err)
	require.NotContains(t, string(payload), "apiVersion")
	poolPayload, err := json.Marshal(SandboxPoolSpec{ActionHandlers: []ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}})
	require.NoError(t, err)
	require.NotContains(t, string(poolPayload), "actionsApiVersion")
}

func TestValidateRuntime(t *testing.T) {
	require.NoError(t, (&SandboxPoolSpec{Runtime: RuntimeKataFc}).ValidateRuntime())
	require.NoError(t, (&SandboxPoolSpec{Runtime: RuntimeKataDragonball}).ValidateRuntime())
	require.NoError(t, (&SandboxPoolSpec{Runtime: RuntimeFirecracker}).ValidateRuntime())
	require.Error(t, (&SandboxPoolSpec{}).ValidateRuntime())
	require.Error(t, (&SandboxPoolSpec{Runtime: RuntimeName("boxlite")}).ValidateRuntime())
	require.Error(t, (&SandboxPoolSpec{Runtime: RuntimeName("unknown")}).ValidateRuntime())
}

func TestValidateSandboxPoolUpdate(t *testing.T) {
	base := SandboxPoolSpec{
		Runtime: RuntimeContainer,
		SandboxResources: NewLegacySandboxResourceProfile(
			resource.MustParse("1"), resource.MustParse("1Gi"), 256,
		),
	}

	same := *base.DeepCopy()
	require.NoError(t, ValidateSandboxPoolUpdate(&base, &same))

	runtimeChanged := *base.DeepCopy()
	runtimeChanged.Runtime = RuntimeGVisor
	require.ErrorIs(t, ValidateSandboxPoolUpdate(&base, &runtimeChanged), ErrRuntimeImmutable)

	resourcesChanged := *base.DeepCopy()
	changedMemory := resource.MustParse("2Gi")
	resourcesChanged.SandboxResources.Memory = &changedMemory
	require.ErrorIs(t, ValidateSandboxPoolUpdate(&base, &resourcesChanged), ErrResourcesImmutable)
}

func TestValidateActionHandlersAndRejectRemoval(t *testing.T) {
	handler := ActionHandler{Name: "egress", TargetHTTPPort: 18080}
	base := SandboxPoolSpec{
		Runtime: RuntimeContainer, ActionHandlers: []ActionHandler{handler},
		SandboxResources: NewLegacySandboxResourceProfile(resource.MustParse("1"), resource.MustParse("1Gi"), 128),
	}
	require.NoError(t, base.ValidateActionHandlers())

	duplicate := base
	duplicate.ActionHandlers = append(duplicate.ActionHandlers, handler)
	require.ErrorIs(t, duplicate.ValidateActionHandlers(), ErrActionHandlersInvalid)

	for _, port := range []int32{5758, 5780, 9093} {
		reserved := base
		reserved.ActionHandlers = append([]ActionHandler(nil), base.ActionHandlers...)
		reserved.ActionHandlers[0].TargetHTTPPort = port
		require.ErrorIs(t, reserved.ValidateActionHandlers(), ErrActionHandlersInvalid)
	}

	removed := base
	removed.ActionHandlers = nil
	// Fill the otherwise required immutable fields equally; Action removal is
	// the only relevant difference.
	require.ErrorIs(t, ValidateSandboxPoolUpdate(&base, &removed), ErrActionHandlersRemoved)
}

func TestValidateExecActionHandlers(t *testing.T) {
	validHTTPExec := SandboxPoolSpec{
		ActionHandlers: []ActionHandler{
			{Name: "egress", TargetHTTPPort: 18080, Hooks: []LifecycleHook{LifecycleHookRuntimeReady, LifecycleHookDataPlaneReady}},
			{
				Name:  "runtime-init",
				Hooks: []LifecycleHook{LifecycleHookDataPlaneReady},
				Exec: &ExecActionHandler{
					TimeoutSeconds: 15,
					MaxRetries:     10,
					Command: []string{
						"/usr/bin/curl", "-fsS", "--fail-with-body",
						"--data-binary", "@-",
						"http://{{.Attachment.Network.IP}}:44772/internal/init",
					},
				},
			},
		},
	}
	require.NoError(t, validHTTPExec.ValidateActionHandlers())

	// VSock is withheld until runtime drivers populate it.
	vsockExec := SandboxPoolSpec{
		ActionHandlers: []ActionHandler{{
			Name:  "runtime-init",
			Hooks: []LifecycleHook{LifecycleHookDataPlaneReady},
			Exec: &ExecActionHandler{
				Command: []string{"/usr/bin/vsock-exec", "{{.Attachment.VSock.UDSPath}}"},
			},
		}},
	}
	require.ErrorIs(t, vsockExec.ValidateActionHandlers(), ErrActionHandlersInvalid)

	// Neither targetHTTPPort nor exec
	neither := SandboxPoolSpec{ActionHandlers: []ActionHandler{{Name: "empty"}}}
	require.ErrorIs(t, neither.ValidateActionHandlers(), ErrActionHandlersInvalid)

	// Both targetHTTPPort and exec
	both := SandboxPoolSpec{ActionHandlers: []ActionHandler{{
		Name: "both", TargetHTTPPort: 18080, Exec: &ExecActionHandler{Command: []string{"/bin/true"}},
	}}}
	require.ErrorIs(t, both.ValidateActionHandlers(), ErrActionHandlersInvalid)

	// Disallowed binding.input interpolation
	badField := SandboxPoolSpec{ActionHandlers: []ActionHandler{{
		Name: "inject", Exec: &ExecActionHandler{Command: []string{"/bin/echo", "{{.Binding.Input}}"}},
	}}}
	require.ErrorIs(t, badField.ValidateActionHandlers(), ErrActionHandlersInvalid)

	// Invalid template syntax
	badSyntax := SandboxPoolSpec{ActionHandlers: []ActionHandler{{
		Name: "syntax", Exec: &ExecActionHandler{Command: []string{"/bin/echo", "{{.Sandbox.UID"}},
	}}}
	require.ErrorIs(t, badSyntax.ValidateActionHandlers(), ErrActionHandlersInvalid)

	// Invalid timeoutSeconds and maxRetries
	badTimeout := SandboxPoolSpec{ActionHandlers: []ActionHandler{{
		Name: "timeout", Exec: &ExecActionHandler{Command: []string{"/bin/true"}, TimeoutSeconds: 301},
	}}}
	require.ErrorIs(t, badTimeout.ValidateActionHandlers(), ErrActionHandlersInvalid)

	badRetries := SandboxPoolSpec{ActionHandlers: []ActionHandler{{
		Name: "retries", Exec: &ExecActionHandler{Command: []string{"/bin/true"}, MaxRetries: 101},
	}}}
	require.ErrorIs(t, badRetries.ValidateActionHandlers(), ErrActionHandlersInvalid)
}

func TestGenerationAndAssignmentValidation(t *testing.T) {
	require.Equal(t, int64(1), NextInstanceGeneration(0))
	require.Equal(t, int64(2), NextInstanceGeneration(1))

	placement := &PlacementStatus{
		FastletName: "fastlet-1", FastletPodUID: "pod-uid", Attempt: 1,
	}
	require.NoError(t, placement.Validate())
	placement.Attempt = 0
	require.Error(t, placement.Validate())
}

func TestValidateInfraComponents(t *testing.T) {
	valid := SandboxPoolSpec{InfraComponents: []InfraComponent{{
		Name: "execd",
		Artifact: &InfraArtifact{
			Source: InfraArtifactSource{Image: &InfraArtifactImage{
				Reference: "ghcr.io/opensandbox/execd@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			}},
			Mappings: []InfraArtifactMapping{{
				SourcePath: "/usr/local/bin/execd", TargetPath: "/.fast/components/execd/execd",
			}},
		},
		Process: InfraProcess{
			Command:     []string{"/.fast/components/execd/execd", "--port", "44772"},
			HealthCheck: InfraHealthCheck{HTTPGet: &InfraHTTPGet{Path: "/ping"}, TimeoutSeconds: 10},
		},
		Endpoint: InfraEndpoint{Protocol: "HTTP", Port: 44772},
	}}}
	require.NoError(t, valid.ValidateInfraComponents())

	duplicatePort := *valid.DeepCopy()
	second := duplicatePort.InfraComponents[0]
	second.Name = "envd"
	second.Artifact.Mappings[0].TargetPath = "/.fast/components/envd/envd"
	duplicatePort.InfraComponents = append(duplicatePort.InfraComponents, second)
	require.ErrorIs(t, duplicatePort.ValidateInfraComponents(), ErrInfraComponentsInvalid)

	escapedTarget := *valid.DeepCopy()
	escapedTarget.InfraComponents[0].Artifact.Mappings[0].TargetPath = "/usr/local/bin/execd"
	require.ErrorIs(t, escapedTarget.ValidateInfraComponents(), ErrInfraComponentsInvalid)

	tokenEnv := *valid.DeepCopy()
	tokenEnv.InfraComponents[0].Process.Env = map[string]string{"FAST_SANDBOX_TOKEN": "bad"}
	require.ErrorIs(t, tokenEnv.ValidateInfraComponents(), ErrInfraComponentsInvalid)
}

func TestValidateHostProcessInfraComponent(t *testing.T) {
	hostProcess := SandboxPoolSpec{InfraComponents: []InfraComponent{{
		Name:     "egress",
		Delivery: InfraDeliveryHostProcess,
		Process: InfraProcess{
			Command:     []string{"/bin/egress"},
			HealthCheck: InfraHealthCheck{TCPConnect: &InfraTCPConnect{}, TimeoutSeconds: 10},
		},
		Endpoint: InfraEndpoint{Protocol: "HTTP", Port: 18080},
	}}}
	require.NoError(t, hostProcess.ValidateInfraComponents())

	withArtifact := *hostProcess.DeepCopy()
	withArtifact.InfraComponents[0].Artifact = &InfraArtifact{
		Source: InfraArtifactSource{Image: &InfraArtifactImage{
			Reference: "registry.example/egress@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		}},
		Mappings: []InfraArtifactMapping{{SourcePath: "/egress", TargetPath: "/.fast/components/egress/egress"}},
	}
	require.ErrorIs(t, withArtifact.ValidateInfraComponents(), ErrInfraComponentsInvalid)

	unsupportedDelivery := *hostProcess.DeepCopy()
	unsupportedDelivery.InfraComponents[0].Delivery = "bind-mount"
	require.ErrorIs(t, unsupportedDelivery.ValidateInfraComponents(), ErrInfraComponentsInvalid)

	missingArtifact := SandboxPoolSpec{InfraComponents: []InfraComponent{{
		Name: "execd",
		Process: InfraProcess{
			Command:     []string{"/bin/execd"},
			HealthCheck: InfraHealthCheck{TCPConnect: &InfraTCPConnect{}, TimeoutSeconds: 10},
		},
		Endpoint: InfraEndpoint{Protocol: "HTTP", Port: 44772},
	}}}
	require.ErrorIs(t, missingArtifact.ValidateInfraComponents(), ErrInfraComponentsInvalid)
}

func TestSandboxResourceProfileHashIsCanonical(t *testing.T) {
	a := NewLegacySandboxResourceProfile(resource.MustParse("1"), resource.MustParse("1024Mi"), 256)
	b := NewLegacySandboxResourceProfile(resource.MustParse("1000m"), resource.MustParse("1Gi"), 256)
	require.Equal(t, a.Hash(), b.Hash())
	b.PIDs++
	require.NotEqual(t, a.Hash(), b.Hash())

	awareA := NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2"), resource.MustParse("10Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
	)
	awareB := NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2000m"), resource.MustParse("10240Mi"), resource.MustParse("2.0"), resource.MustParse("2000m"), 256,
	)
	require.Equal(t, awareA.Hash(), awareB.Hash())
	require.NotEqual(t, a.Hash(), awareA.Hash())
}

func TestValidateSandboxResourceProfile(t *testing.T) {
	legacy := NewLegacySandboxResourceProfile(resource.MustParse("500m"), resource.MustParse("256Mi"), 128)
	require.NoError(t, ValidateSandboxResourceProfile(legacy))
	require.Equal(t, SandboxResourceModeLegacySlot, legacy.ResourceMode())

	aware := NewResourceAwareSandboxResourceProfile(
		resource.MustParse("500m"), resource.MustParse("256Mi"), resource.MustParse("2"), resource.MustParse("2"), 128,
	)
	require.NoError(t, ValidateSandboxResourceProfile(aware))
	require.Equal(t, SandboxResourceModeResourceAware, aware.ResourceMode())
	requests, ok := aware.RequestResources()
	require.True(t, ok)
	require.Equal(t, "250m", requests.CPU.String())
	require.Equal(t, "128Mi", requests.Memory.String())

	require.ErrorIs(t, ValidateSandboxResourceProfile(SandboxResourceProfile{}), ErrInvalidSandboxResourceProfile)
	missingMemory := resource.MustParse("1Gi")
	require.ErrorIs(t, ValidateSandboxResourceProfile(SandboxResourceProfile{Memory: &missingMemory, PIDs: 128}), ErrInvalidSandboxResourceProfile)
	require.ErrorIs(t, ValidateSandboxResourceProfile(NewLegacySandboxResourceProfile(
		resource.MustParse("1m"), resource.MustParse("256Mi"), 128,
	)), ErrInvalidSandboxResourceProfile)

	mixed := legacy
	mixed.Mode = SandboxResourceModeResourceAware
	require.ErrorIs(t, ValidateSandboxResourceProfile(mixed), ErrInvalidSandboxResourceProfile)

	invalidRatio := aware
	invalidRatio.OvercommitRatio = &SandboxOvercommitRatio{CPU: resource.MustParse("0.5"), Memory: resource.MustParse("1")}
	require.ErrorIs(t, ValidateSandboxResourceProfile(invalidRatio), ErrInvalidSandboxResourceProfile)

	rounded := NewResourceAwareSandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("5Gi"), resource.MustParse("3"), resource.MustParse("1.25"), 128,
	)
	roundedRequests, ok := rounded.RequestResources()
	require.True(t, ok)
	require.Equal(t, "334m", roundedRequests.CPU.String())
	require.Equal(t, "4Gi", roundedRequests.Memory.String())
}

func TestValidateResourceContractBranchesByMode(t *testing.T) {
	legacy := SandboxPoolSpec{
		SandboxResources: NewLegacySandboxResourceProfile(resource.MustParse("1"), resource.MustParse("1Gi"), 128),
		FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "fastlet", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
		}}}},
	}
	require.NoError(t, legacy.ValidateResourceContract(), "LegacySlot retains explicit aggregate resources")

	resourceAware := legacy
	resourceAware.SandboxResources = NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2"), resource.MustParse("5Gi"), resource.MustParse("8"), resource.MustParse("1.25"), 128,
	)
	require.ErrorIs(t, resourceAware.ValidateResourceContract(), ErrRuntimeOwnerResources)

	resourceAware.FastletTemplate.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
	require.NoError(t, resourceAware.ValidateResourceContract())
}

func TestResetRevisionJSONPreservesPrecision(t *testing.T) {
	for _, timestamp := range []string{
		"2026-11-04T12:57:50Z",
		"2026-11-04T12:57:50.536117Z",
		"2026-11-04T12:57:50.536117123Z",
		"2026-11-04T20:57:50.000000001+08:00",
	} {
		t.Run(timestamp, func(t *testing.T) {
			instant, err := time.Parse(time.RFC3339Nano, timestamp)
			require.NoError(t, err)
			revision := metav1.NewTime(instant)
			sandbox := Sandbox{
				Spec: SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", ResetRevision: &revision, ExpireTime: &revision},
				Status: SandboxStatus{Runtime: RuntimeStatus{
					State: RuntimePending, Generation: 2, AcceptedResetRevision: &revision, LastTransitionTime: &revision,
				}},
			}
			payload, err := json.Marshal(sandbox)
			require.NoError(t, err)
			var fields map[string]any
			require.NoError(t, json.Unmarshal(payload, &fields))
			expected := instant.UTC().Format(time.RFC3339Nano)
			require.Equal(t, expected, fields["spec"].(map[string]any)["resetRevision"])
			require.Equal(t, expected, fields["status"].(map[string]any)["runtime"].(map[string]any)["acceptedResetRevision"])
			// Other timestamp fields keep their existing second-resolution encoding.
			require.Equal(t, instant.UTC().Format(time.RFC3339), fields["spec"].(map[string]any)["expireTime"])
			require.Equal(t, instant.UTC().Format(time.RFC3339), fields["status"].(map[string]any)["runtime"].(map[string]any)["lastTransitionTime"])
			var decoded Sandbox
			require.NoError(t, json.Unmarshal(payload, &decoded))
			require.True(t, instant.Equal(decoded.Spec.ResetRevision.Time))
			require.True(t, instant.Equal(decoded.Status.Runtime.AcceptedResetRevision.Time))
			require.Equal(t, "alpine:latest", decoded.Spec.Image)
			require.Equal(t, "pool-a", decoded.Spec.PoolRef)
			require.Equal(t, int64(2), decoded.Status.Runtime.Generation)
			require.Equal(t, RuntimePending, decoded.Status.Runtime.State)

			unstructured, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&sandbox)
			require.NoError(t, err)
			var converted Sandbox
			require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(unstructured, &converted))
			require.True(t, instant.Equal(converted.Spec.ResetRevision.Time))
			require.True(t, instant.Equal(converted.Status.Runtime.AcceptedResetRevision.Time))
		})
	}
}

func TestResetRevisionJSONRetainsAbsentAndNullEncoding(t *testing.T) {
	for _, revision := range []*metav1.Time{nil, {}} {
		spec, err := json.Marshal(SandboxSpec{ResetRevision: revision})
		require.NoError(t, err)
		status, err := json.Marshal(RuntimeStatus{AcceptedResetRevision: revision})
		require.NoError(t, err)
		for field, payload := range map[string][]byte{"resetRevision": spec, "acceptedResetRevision": status} {
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(payload, &fields))
			if revision == nil {
				require.NotContains(t, fields, field)
			} else {
				require.JSONEq(t, "null", string(fields[field]))
			}
		}
	}
}

func TestCheckpointPublishingContractAndNormalization(t *testing.T) {
	require.Equal(t, CheckpointPublishStatePublished, NormalizeCheckpointPublishState(""))
	require.Equal(t, CheckpointPublishStatePublishing, NormalizeCheckpointPublishState(CheckpointPublishStatePublishing))
	require.Equal(t, CheckpointPublishStatePublished, NormalizeCheckpointPublishState(CheckpointPublishStatePublished))

	checkpoint := &CheckpointStatus{
		CheckpointID:       "ckpt-1",
		ManifestRef:        "oci://registry.example/ns/sb@sha256:aaaa",
		ArtifactDigest:     "aaaa",
		SizeBytes:          4096,
		FastletName:        "fastlet-1",
		FastletPodUID:      "pod-uid-1",
		PublishState:       CheckpointPublishStatePublishing,
		RuntimeInstanceID:  "runtime-1",
		InstanceGeneration: 3,
		AssignmentAttempt:  2,
	}
	for _, state := range []RuntimeState{RuntimePausing, RuntimePublishing, RuntimePaused, RuntimeResuming} {
		status := RuntimeStatus{State: state, Checkpoint: checkpoint}
		require.True(t, status.CheckpointActive(), "state %q must keep checkpoint active", state)
	}
	for _, state := range []RuntimeState{RuntimePending, RuntimeCreating, RuntimeReady, RuntimeFailed, RuntimeStopped} {
		status := RuntimeStatus{State: state, Checkpoint: checkpoint}
		require.False(t, status.CheckpointActive(), "state %q must not keep checkpoint active", state)
	}

	payload, err := json.Marshal(checkpoint)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(payload, &fields))
	require.Equal(t, "Publishing", fields["publishState"])
	require.Equal(t, "runtime-1", fields["runtimeInstanceID"])
	require.Equal(t, float64(3), fields["instanceGeneration"])
	require.Equal(t, float64(2), fields["assignmentAttempt"])

	var decoded CheckpointStatus
	require.NoError(t, json.Unmarshal(payload, &decoded))
	require.Equal(t, *checkpoint, decoded)

	legacyPayload, err := json.Marshal(CheckpointStatus{
		CheckpointID:   "ckpt-legacy",
		ManifestRef:    "s3://bucket/manifest.json",
		ArtifactDigest: "bbbb",
	})
	require.NoError(t, err)
	var legacyFields map[string]any
	require.NoError(t, json.Unmarshal(legacyPayload, &legacyFields))
	for _, omitted := range []string{"publishState", "runtimeInstanceID", "instanceGeneration", "assignmentAttempt"} {
		require.NotContains(t, legacyFields, omitted)
	}
}

func TestSandboxSnapshotStatusLocalConsumableJSON(t *testing.T) {
	status := SandboxSnapshotStatus{
		Phase:           SandboxSnapshotPhasePublishing,
		ManifestRef:     "oci://registry.example/ns/snap@sha256:cccc",
		ArtifactDigest:  "cccc",
		LocalConsumable: true,
	}
	payload, err := json.Marshal(status)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(payload, &fields))
	require.Equal(t, true, fields["localConsumable"])

	var decoded SandboxSnapshotStatus
	require.NoError(t, json.Unmarshal(payload, &decoded))
	require.Equal(t, status, decoded)

	nonLocalPayload, err := json.Marshal(SandboxSnapshotStatus{Phase: SandboxSnapshotPhasePublishing})
	require.NoError(t, err)
	var nonLocalFields map[string]any
	require.NoError(t, json.Unmarshal(nonLocalPayload, &nonLocalFields))
	require.NotContains(t, nonLocalFields, "localConsumable")
}

func TestCRDsOmitCELValidations(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "config", "crd", "*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "expected generated CRD manifests under config/crd")

	for _, path := range paths {
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NotContains(t, string(content), "x-kubernetes-validations:",
			"CRD %s must not use CEL validations to preserve Kubernetes 1.22+ compatibility", filepath.Base(path))
	}
}

func validSandboxVolume(index int) SandboxVolumeSpec {
	return SandboxVolumeSpec{
		Name:              fmt.Sprintf("vol-%d", index),
		ClaimName:         fmt.Sprintf("claim-%d", index),
		FSUUID:            "6f70656e-7361-6e64-626f-782d66736231",
		SizeBytes:         MinSandboxVolumeSize,
		CreateIfNotExists: true,
		CacheMode:         VolumeCacheModeUnsafe,
		Mounts: []SandboxVolumeMountSpec{{
			MountPath: fmt.Sprintf("/mnt/vol-%d", index),
		}},
	}
}

func TestValidateSandboxVolumesValidSpecs(t *testing.T) {
	require.Equal(t, VolumeCacheModeUnsafe, NormalizeVolumeCacheMode(""))
	require.Equal(t, VolumeCacheModeUnsafe, NormalizeVolumeCacheMode(VolumeCacheModeUnsafe))
	require.Equal(t, VolumeCacheModeWriteback, NormalizeVolumeCacheMode(VolumeCacheModeWriteback))

	// Empty and nil volume lists pass with zero behavioral impact.
	require.NoError(t, (&SandboxSpec{}).ValidateVolumes())
	require.NoError(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{}}).ValidateVolumes())
	require.ErrorIs(t, (*SandboxSpec)(nil).ValidateVolumes(), ErrVolumesInvalid)

	// RWO single-mount and multi-subPath mixed RW/RO mounts plus ROX dataset.
	spec := &SandboxSpec{
		Volumes: []SandboxVolumeSpec{
			{
				Name:                "workspace",
				ClaimName:           "ws-claim-1",
				FSUUID:              "6f70656e-7361-6e64-626f-782d66736231",
				SizeBytes:           20 << 30,
				ReadOnly:            false,
				CreateIfNotExists:   true,
				DeleteOnTermination: true,
				CacheMode:           VolumeCacheModeWriteback,
				Mounts: []SandboxVolumeMountSpec{
					{MountPath: "/mnt/workspace", SubPath: "repo-a", ReadOnly: false},
					{MountPath: "/mnt/readonly-sub", SubPath: "shared/dir..name/.hidden", ReadOnly: true},
				},
			},
			{
				Name:      "dataset",
				ClaimName: "shared-dataset",
				SizeBytes: MinSandboxVolumeSize,
				ReadOnly:  true,
				Mounts: []SandboxVolumeMountSpec{
					{MountPath: "/opt/app", ReadOnly: true},
					{MountPath: "/process", SubPath: "v1", ReadOnly: true},
				},
			},
		},
	}
	require.NoError(t, spec.ValidateVolumes())

	// Exactly 8 drives (/dev/vdb../dev/vdi) is allowed; 9 drives is rejected.
	eight := &SandboxSpec{Volumes: make([]SandboxVolumeSpec, MaxSandboxVolumes)}
	for i := range eight.Volumes {
		eight.Volumes[i] = validSandboxVolume(i)
	}
	require.NoError(t, eight.ValidateVolumes())

	nine := &SandboxSpec{Volumes: append(append([]SandboxVolumeSpec(nil), eight.Volumes...), validSandboxVolume(MaxSandboxVolumes))}
	require.ErrorIs(t, nine.ValidateVolumes(), ErrVolumesInvalid)
}

func TestValidateSandboxVolumesRejectsInvalidFields(t *testing.T) {
	t.Run("name and claimName DNS label and uniqueness", func(t *testing.T) {
		for _, bad := range []string{"", "UPPER", "bad_name", "-leading", "trailing-", strings.Repeat("a", 64)} {
			vol := validSandboxVolume(0)
			vol.Name = bad
			require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{vol}}).ValidateVolumes(), ErrVolumesInvalid, "name=%q", bad)

			vol = validSandboxVolume(0)
			vol.ClaimName = bad
			require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{vol}}).ValidateVolumes(), ErrVolumesInvalid, "claimName=%q", bad)
		}

		v0, v1 := validSandboxVolume(0), validSandboxVolume(1)
		v1.Name = v0.Name
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{v0, v1}}).ValidateVolumes(), ErrVolumesInvalid)

		v0, v1 = validSandboxVolume(0), validSandboxVolume(1)
		v1.ClaimName = v0.ClaimName
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{v0, v1}}).ValidateVolumes(), ErrVolumesInvalid)
	})

	t.Run("fsUuid sizeBytes cacheMode and empty mounts", func(t *testing.T) {
		badUUID := validSandboxVolume(0)
		badUUID.FSUUID = "not-a-uuid"
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{badUUID}}).ValidateVolumes(), ErrVolumesInvalid)

		for _, badSize := range []int64{-MinSandboxVolumeSize, 0, MinSandboxVolumeSize - SandboxVolumeSizeAlign, MinSandboxVolumeSize + 1, MinSandboxVolumeSize + 4096} {
			vol := validSandboxVolume(0)
			vol.SizeBytes = badSize
			require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{vol}}).ValidateVolumes(), ErrVolumesInvalid, "sizeBytes=%d", badSize)
		}

		badCache := validSandboxVolume(0)
		badCache.CacheMode = VolumeCacheMode("Direct")
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{badCache}}).ValidateVolumes(), ErrVolumesInvalid)

		noMounts := validSandboxVolume(0)
		noMounts.Mounts = nil
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{noMounts}}).ValidateVolumes(), ErrVolumesInvalid)
	})

	t.Run("mountPath normalization reserved prefixes and duplicates", func(t *testing.T) {
		badPaths := []string{
			"", "/", "mnt/workspace", "/mnt/workspace/", "/mnt//workspace", "/mnt/../workspace", "/mnt/./workspace", "/mnt/bad\x00path",
			"/proc", "/proc/self", "/sys", "/sys/fs/cgroup", "/dev", "/dev/shm", "/run", "/run/secrets",
			"/opt/opensandbox", "/opt/opensandbox/bin", "/opt", "/.fast", "/.fast/volumes",
		}
		for _, bad := range badPaths {
			vol := validSandboxVolume(0)
			vol.Mounts = []SandboxVolumeMountSpec{{MountPath: bad}}
			require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{vol}}).ValidateVolumes(), ErrVolumesInvalid, "mountPath=%q", bad)
		}

		sameVolDup := validSandboxVolume(0)
		sameVolDup.Mounts = []SandboxVolumeMountSpec{
			{MountPath: "/mnt/dup", SubPath: "a"},
			{MountPath: "/mnt/dup", SubPath: "b"},
		}
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{sameVolDup}}).ValidateVolumes(), ErrVolumesInvalid)

		v0, v1 := validSandboxVolume(0), validSandboxVolume(1)
		v1.Mounts[0].MountPath = v0.Mounts[0].MountPath
		require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{v0, v1}}).ValidateVolumes(), ErrVolumesInvalid)
	})

	t.Run("subPath traversal and absolute rejection", func(t *testing.T) {
		for _, bad := range []string{"/etc", "/repo", "..", "../etc", "a/../b", "a/..", "a/b/../../c", "bad\x00sub"} {
			vol := validSandboxVolume(0)
			vol.Mounts = []SandboxVolumeMountSpec{{MountPath: "/mnt/workspace", SubPath: bad}}
			require.ErrorIs(t, (&SandboxSpec{Volumes: []SandboxVolumeSpec{vol}}).ValidateVolumes(), ErrVolumesInvalid, "subPath=%q", bad)
		}
	})
}

func TestValidateSandboxUpdateVolumesImmutability(t *testing.T) {
	require.NoError(t, ValidateSandboxUpdate(&SandboxSpec{}, &SandboxSpec{Volumes: []SandboxVolumeSpec{}}))

	base := SandboxSpec{
		Image:   "alpine:latest",
		PoolRef: "pool-a",
		Volumes: []SandboxVolumeSpec{validSandboxVolume(0), validSandboxVolume(1)},
	}
	same := *base.DeepCopy()
	require.NoError(t, ValidateSandboxUpdate(&base, &same))

	added := *base.DeepCopy()
	added.Volumes = append(added.Volumes, validSandboxVolume(2))
	require.ErrorIs(t, ValidateSandboxUpdate(&base, &added), ErrVolumesImmutable)

	removed := *base.DeepCopy()
	removed.Volumes = removed.Volumes[:1]
	require.ErrorIs(t, ValidateSandboxUpdate(&base, &removed), ErrVolumesImmutable)

	reordered := *base.DeepCopy()
	reordered.Volumes[0], reordered.Volumes[1] = reordered.Volumes[1], reordered.Volumes[0]
	require.ErrorIs(t, ValidateSandboxUpdate(&base, &reordered), ErrVolumesImmutable)

	mutatedSize := *base.DeepCopy()
	mutatedSize.Volumes[0].SizeBytes = 128 << 20
	require.ErrorIs(t, ValidateSandboxUpdate(&base, &mutatedSize), ErrVolumesImmutable)

	mutatedMount := *base.DeepCopy()
	mutatedMount.Volumes[0].Mounts[0].ReadOnly = true
	require.ErrorIs(t, ValidateSandboxUpdate(&base, &mutatedMount), ErrVolumesImmutable)

	mutatedCache := *base.DeepCopy()
	mutatedCache.Volumes[0].CacheMode = VolumeCacheModeWriteback
	require.ErrorIs(t, ValidateSandboxUpdate(&base, &mutatedCache), ErrVolumesImmutable)
}

func TestSandboxSpecVolumesJSONAndDeepCopy(t *testing.T) {
	emptyPayload, err := json.Marshal(SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"})
	require.NoError(t, err)
	var emptyFields map[string]any
	require.NoError(t, json.Unmarshal(emptyPayload, &emptyFields))
	require.NotContains(t, emptyFields, "volumes")

	spec := SandboxSpec{
		Image:   "alpine:latest",
		PoolRef: "pool-a",
		Volumes: []SandboxVolumeSpec{validSandboxVolume(0)},
	}
	copied := spec.DeepCopy()
	copied.Volumes[0].Mounts[0].MountPath = "/mnt/mutated"
	require.Equal(t, "/mnt/vol-0", spec.Volumes[0].Mounts[0].MountPath)

	payload, err := json.Marshal(spec)
	require.NoError(t, err)
	var decoded SandboxSpec
	require.NoError(t, json.Unmarshal(payload, &decoded))
	require.Equal(t, spec.Volumes, decoded.Volumes)
}
