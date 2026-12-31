package orchestrator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func seedInMemoryFastlet(t *testing.T, registry *placement.InMemoryRegistry, params RuntimeParameters, name string, used, capacity int, images ...string) placement.FastletInfo {
	t.Helper()
	now := time.Now()
	info := placement.FastletInfo{
		ID:                  placement.FastletID(name),
		Namespace:           "default",
		PoolName:            "pool-a",
		PodName:             name,
		PodUID:              "uid-" + name,
		PodIP:               "10.0.0.1",
		NodeName:            "node-" + name,
		RuntimeName:         params.RuntimeName,
		RuntimeProfileHash:  params.RuntimeProfileHash,
		ResourceProfileHash: params.ResourceProfileHash,
		InfraRevision:       params.InfraRevision,
		PodReady:            true,
		PodObservedAt:       now,
	}
	registry.UpsertPod(info)
	sequence := uint64(1)
	if previous, exists := registry.GetFastletByID(info.ID); exists && previous.PodUID == info.PodUID {
		sequence = previous.HeartbeatSequence + 1
	}
	require.NoError(t, registry.ApplyHeartbeat(info.ID, info.PodUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID:       info.PodUID,
			RuntimeReady:        true,
			InfraReady:          true,
			RuntimeProfileHash:  params.RuntimeProfileHash,
			ResourceProfileHash: params.ResourceProfileHash,
			InfraRevision:       params.InfraRevision,
			Admission:           fastletapi.AdmissionStatus{Capacity: capacity, Used: used, Running: used},
		},
		Sequence: sequence,
		Cache:    fastletapi.CacheSnapshot{Epoch: "boot-1", Revision: 1, Full: true, Complete: true, Images: images},
	}, now))
	stored, ok := registry.GetFastletByID(info.ID)
	require.True(t, ok)
	return stored
}

func TestFastPathCandidatesWithAffinityPropagatesRequiredRejection(t *testing.T) {
	o, _, _, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)

	registry := placement.NewInMemoryRegistry()
	o.Registry = registry
	seedInMemoryFastlet(t, registry, params, "fastlet-other", 0, 10, "alpine:latest")
	seedInMemoryFastlet(t, registry, params, "fastlet-full", 10, 10, "alpine:latest")

	candidates, err := o.FastPathCandidatesWithAffinity(sandbox, "req-1", params, nil, placement.FastletAffinity{
		Mode:        placement.AffinityRequired,
		FastletName: "fastlet-full",
		PodUID:      "uid-fastlet-full",
	})
	require.Nil(t, candidates)
	var rejErr *placement.AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletFull, rejErr.Reason)

	// Preferred degrades smoothly to healthy fallback.
	candidates, err = o.FastPathCandidatesWithAffinity(sandbox, "req-1", params, nil, placement.FastletAffinity{
		Mode:        placement.AffinityPreferred,
		FastletName: "fastlet-full",
		PodUID:      "uid-fastlet-full",
	})
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Equal(t, "fastlet-other", candidates[0].PodName)
}

func TestAssignDeclarativeWithAffinityPrefersTargetBeyondDefaultTopK(t *testing.T) {
	o, _, _, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)
	sandbox.UID = "sandbox-uid-affinity"
	require.NoError(t, o.Client.Create(context.Background(), sandbox))

	registry := placement.NewInMemoryRegistry()
	o.Registry = registry
	o.TopK = 3
	for i := 0; i < 24; i++ {
		name := fmt.Sprintf("fastlet-%02d", i)
		used := 0
		images := []string{"alpine:latest"}
		if i == 23 {
			used = 8
			images = []string{"ubuntu:24.04"}
		}
		seedInMemoryFastlet(t, registry, params, name, used, 10, images...)
	}

	assigned, won, err := o.AssignDeclarativeWithAffinity(context.Background(), sandbox, string(sandbox.UID), placement.FastletAffinity{
		Mode:        placement.AffinityPreferred,
		FastletName: "fastlet-23",
		PodUID:      "uid-fastlet-23",
	})
	require.NoError(t, err)
	require.True(t, won)
	require.Equal(t, "fastlet-23", assigned.Status.Placement.FastletName)
	require.Equal(t, types.UID("uid-fastlet-23"), assigned.Status.Placement.FastletPodUID)
}

func TestAssignDeclarativeEnforcesAnnotationPlacementAffinity(t *testing.T) {
	o, _, _, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)
	sandbox.UID = "sandbox-uid-pinned"
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(sandbox, assignment.PlacementAffinity{
		Mode:          assignment.PlacementAffinityModeRequired,
		FastletName:   "fastlet-pinned",
		FastletPodUID: "uid-fastlet-pinned",
	}))
	require.NoError(t, o.Client.Create(context.Background(), sandbox))

	registry := placement.NewInMemoryRegistry()
	o.Registry = registry
	seedInMemoryFastlet(t, registry, params, "fastlet-other", 0, 10, "alpine:latest")
	seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 10, 10, "ubuntu:24.04")

	// When pinned fastlet is full, AssignDeclarative must fail with AffinityFastletFull and never drift.
	_, won, err := o.AssignDeclarative(context.Background(), sandbox, string(sandbox.UID))
	require.False(t, won)
	var rejErr *placement.AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletFull, rejErr.Reason)

	// Once capacity frees up, AssignDeclarative selects the pinned fastlet.
	seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 9, 10, "ubuntu:24.04")
	assigned, won, err := o.AssignDeclarative(context.Background(), sandbox, string(sandbox.UID))
	require.NoError(t, err)
	require.True(t, won)
	require.Equal(t, "fastlet-pinned", assigned.Status.Placement.FastletName)
}

func TestRequiredAffinityPrecedenceAndLocalOnlyCreateRuntime(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mutate        func(*apiv1alpha2.Sandbox)
		wantRequired  bool
		wantLocalOnly bool
	}{
		{
			name:          "normal create has no required affinity",
			mutate:        func(*apiv1alpha2.Sandbox) {},
			wantRequired:  false,
			wantLocalOnly: false,
		},
		{
			name: "annotation placement affinity sets LocalOnly",
			mutate: func(s *apiv1alpha2.Sandbox) {
				require.NoError(t, assignment.SetPlacementAffinityAnnotation(s, assignment.PlacementAffinity{
					Mode:          assignment.PlacementAffinityModeRequired,
					FastletName:   "fastlet-a",
					FastletPodUID: "pod-a",
				}))
			},
			wantRequired:  true,
			wantLocalOnly: true,
		},
		{
			name: "publishing checkpoint resume sets LocalOnly",
			mutate: func(s *apiv1alpha2.Sandbox) {
				s.Spec.State = apiv1alpha2.SandboxStateRunning
				s.Status.Runtime.State = apiv1alpha2.RuntimePublishing
				s.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
					CheckpointID:   "ckpt-1",
					ManifestRef:    "oci://r.example/ns/ckpt@sha256:abc",
					ArtifactDigest: "abc",
					FastletName:    "fastlet-a",
					FastletPodUID:  "pod-a",
					PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
				}
			},
			wantRequired:  true,
			wantLocalOnly: true,
		},
		{
			name: "published checkpoint resume ignores initial placement affinity annotation",
			mutate: func(s *apiv1alpha2.Sandbox) {
				require.NoError(t, assignment.SetPlacementAffinityAnnotation(s, assignment.PlacementAffinity{
					Mode:          assignment.PlacementAffinityModeRequired,
					FastletName:   "fastlet-old",
					FastletPodUID: "pod-old",
				}))
				s.Spec.State = apiv1alpha2.SandboxStateRunning
				s.Status.Runtime.State = apiv1alpha2.RuntimePaused
				s.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
					CheckpointID:   "ckpt-1",
					ManifestRef:    "oci://r.example/ns/ckpt@sha256:abc",
					ArtifactDigest: "abc",
					FastletName:    "fastlet-old",
					FastletPodUID:  "pod-old",
					PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
				}
			},
			wantRequired:  false,
			wantLocalOnly: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, registry, fastletClient, sandbox := newHarness(t)
			params, err := o.ResolveRuntime(context.Background(), sandbox)
			require.NoError(t, err)
			sandbox.UID = "sandbox-uid-localonly"
			tc.mutate(sandbox)

			_, gotRequired, err := RequiredAffinity(sandbox)
			require.NoError(t, err)
			require.Equal(t, tc.wantRequired, gotRequired)

			candidate := candidateFor(params)
			registry.fastlets[candidate.ID] = candidate
			envelope, err := AssignmentForCandidate(candidate, 1, 1, 1, "runtime-a")
			require.NoError(t, err)
			require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))

			var captured *fastletapi.CreateSandboxRequest
			fastletClient.create = func(_ string, req *fastletapi.CreateSandboxRequest) (*fastletapi.CreateSandboxResponse, error) {
				captured = req
				return &fastletapi.CreateSandboxResponse{
					Disposition: fastletapi.CreateDispositionCreated,
					Sandbox: &fastletapi.SandboxStatus{
						SandboxID: req.Identity.SandboxUID,
						Runtime:   fastletapi.RuntimeObservation{State: fastletapi.RuntimeStateReady},
					},
				}, nil
			}
			_, err = o.CreateRuntime(context.Background(), sandbox)
			require.NoError(t, err)
			require.NotNil(t, captured)
			require.Equal(t, tc.wantLocalOnly, captured.Sandbox.LocalOnly)
		})
	}
}

func TestCreateRuntimeOnTargetReserveLocalFailureReturnsAffinityFastletFull(t *testing.T) {
	o, registry, fastletClient, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)
	sandbox.UID = "sandbox-uid-reserve"
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(sandbox, assignment.PlacementAffinity{
		Mode:          assignment.PlacementAffinityModeRequired,
		FastletName:   "fastlet-a",
		FastletPodUID: "pod-a",
	}))
	candidate := candidateFor(params)
	registry.fastlets[candidate.ID] = candidate
	registry.reserve = func(placement.FastletID, placement.ResourceDemand) bool { return false }

	envelope, err := AssignmentForCandidate(candidate, 1, 1, 1, "runtime-a")
	require.NoError(t, err)
	require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))

	called := false
	fastletClient.create = func(string, *fastletapi.CreateSandboxRequest) (*fastletapi.CreateSandboxResponse, error) {
		called = true
		return nil, nil
	}

	_, err = o.CreateRuntime(context.Background(), sandbox)
	require.False(t, called)
	var rejErr *placement.AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletFull, rejErr.Reason)
	require.Equal(t, "fastlet-a", rejErr.FastletName)
	require.Equal(t, "pod-a", rejErr.PodUID)

	// FastPath path also returns AffinityFastletFull instead of ErrLocalReservationConflict.
	_, err = o.CreateRuntimeOnCandidateWithCompletion(context.Background(), sandbox, candidate, envelope, "", params)
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletFull, rejErr.Reason)
}

func TestReassignDeclarativeAfterRejectionNeverDriftsUnderRequiredAffinity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		setup     func(*apiv1alpha2.Sandbox)
		wantMoved bool
	}{
		{
			name: "annotation required affinity blocks drift",
			setup: func(s *apiv1alpha2.Sandbox) {
				require.NoError(t, assignment.SetPlacementAffinityAnnotation(s, assignment.PlacementAffinity{
					Mode:          assignment.PlacementAffinityModeRequired,
					FastletName:   "fastlet-a",
					FastletPodUID: "pod-a",
				}))
			},
			wantMoved: false,
		},
		{
			name: "publishing checkpoint blocks drift",
			setup: func(s *apiv1alpha2.Sandbox) {
				s.Spec.State = apiv1alpha2.SandboxStateRunning
				s.Status.Runtime.State = apiv1alpha2.RuntimeResuming
				s.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
					CheckpointID:  "ckpt-1",
					FastletName:   "fastlet-a",
					FastletPodUID: "pod-a",
					PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
				}
			},
			wantMoved: false,
		},
		{
			name: "published checkpoint allows drift to alternative",
			setup: func(s *apiv1alpha2.Sandbox) {
				s.Spec.State = apiv1alpha2.SandboxStateRunning
				s.Status.Runtime.State = apiv1alpha2.RuntimeResuming
				s.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
					CheckpointID:  "ckpt-1",
					FastletName:   "fastlet-a",
					FastletPodUID: "pod-a",
					PublishState:  apiv1alpha2.CheckpointPublishStatePublished,
				}
			},
			wantMoved: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, registry, _, sandbox := newHarness(t)
			params, err := o.ResolveRuntime(context.Background(), sandbox)
			require.NoError(t, err)
			sandbox.UID = "sandbox-uid-nodrift"
			tc.setup(sandbox)

			first := candidateFor(params)
			second := first
			second.ID, second.PodName, second.PodUID, second.PodIP = "fastlet-b", "fastlet-b", "pod-b", "10.0.0.2"
			registry.candidates = []placement.FastletInfo{first, second}
			registry.fastlets[first.ID] = first
			registry.fastlets[second.ID] = second

			envelope, err := AssignmentForCandidate(first, 1, 1, 1, "runtime-a")
			require.NoError(t, err)
			require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))
			require.NoError(t, o.Client.Create(context.Background(), sandbox))

			updated, moved, err := o.ReassignDeclarativeAfterRejection(context.Background(), sandbox, string(sandbox.UID))
			require.NoError(t, err)
			require.Equal(t, tc.wantMoved, moved)
			after, err := assignment.AssignmentFromAnnotation(updated)
			require.NoError(t, err)
			if tc.wantMoved {
				require.Equal(t, "fastlet-b", after.FastletName)
			} else {
				require.Equal(t, "fastlet-a", after.FastletName)
			}
		})
	}
}

func TestObserveAndDeleteCheckpointUsesPinnedFenceAfterAssignmentRelease(t *testing.T) {
	o, registry, fastletClient, sandbox := newHarness(t)
	sandbox.UID = "sandbox-uid-ckpt"
	// No live assignment annotation: simulates RuntimePublishing after ClearAssignment,
	// or post-resume cleanup where live assignment belongs to a different runtime.
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimePublishing
	sandbox.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID:       "ckpt-1",
		FastletName:        "fastlet-src",
		FastletPodUID:      "pod-src",
		PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
		RuntimeInstanceID:  "runtime-src",
		InstanceGeneration: 3,
		AssignmentAttempt:  2,
	}
	registry.fastlets["fastlet-src"] = placement.FastletInfo{
		ID: "fastlet-src", PodName: "fastlet-src", PodUID: "pod-src", PodIP: "10.0.0.9",
	}

	var inspectedIP string
	var inspectedReq *fastletapi.InspectSnapshotRequest
	fastletClient.inspectSnapshot = func(ip string, req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
		inspectedIP = ip
		inspectedReq = req
		return &fastletapi.InspectSnapshotResponse{
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-ckpt-1",
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
			},
		}, nil
	}

	observed, err := o.ObserveCheckpoint(context.Background(), sandbox, "ckpt-1")
	require.NoError(t, err)
	require.Equal(t, "10.0.0.9", inspectedIP)
	require.Equal(t, "ckpt-1", inspectedReq.Identity.SnapshotUID)
	require.Equal(t, "runtime-src", inspectedReq.Identity.Sandbox.RuntimeInstanceID)
	require.Equal(t, int64(3), inspectedReq.Identity.Sandbox.InstanceGeneration)
	require.Equal(t, int64(2), inspectedReq.Identity.Sandbox.AssignmentAttempt)
	require.Equal(t, "pod-src", inspectedReq.Identity.Sandbox.FastletPodUID)
	require.True(t, observed.LocalConsumable)

	var deletedReq *fastletapi.DeleteSnapshotRequest
	fastletClient.deleteSnapshot = func(ip string, req *fastletapi.DeleteSnapshotRequest) (*fastletapi.DeleteSnapshotResponse, error) {
		require.Equal(t, "10.0.0.9", ip)
		deletedReq = req
		return &fastletapi.DeleteSnapshotResponse{}, nil
	}
	require.NoError(t, o.DeleteCheckpointWithCancel(context.Background(), sandbox, "ckpt-1", true))
	require.NotNil(t, deletedReq)
	require.True(t, deletedReq.CancelPublishing)
	require.Equal(t, "runtime-src", deletedReq.Identity.Sandbox.RuntimeInstanceID)

	require.NoError(t, o.DeleteCheckpoint(context.Background(), sandbox, "ckpt-1"))
	require.False(t, deletedReq.CancelPublishing)

	// Replaced PodUID fails closed with ErrAssignedFastletUnavailable rather than falling back.
	registry.fastlets["fastlet-src"] = placement.FastletInfo{
		ID: "fastlet-src", PodName: "fastlet-src", PodUID: "pod-recreated", PodIP: "10.0.0.10",
	}
	_, err = o.ObserveCheckpoint(context.Background(), sandbox, "ckpt-1")
	require.ErrorIs(t, err, ErrAssignedFastletUnavailable)
}

func TestObserveCheckpointFallsBackToLiveAssignmentWhilePausing(t *testing.T) {
	o, registry, fastletClient, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)
	sandbox.UID = "sandbox-uid-pausing"
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimePausing

	candidate := candidateFor(params)
	registry.fastlets[candidate.ID] = candidate
	envelope, err := AssignmentForCandidate(candidate, 4, 2, 1, "runtime-live")
	require.NoError(t, err)
	require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))

	var inspectedReq *fastletapi.InspectSnapshotRequest
	fastletClient.inspectSnapshot = func(ip string, req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
		require.Equal(t, candidate.PodIP, ip)
		inspectedReq = req
		return &fastletapi.InspectSnapshotResponse{
			Snapshot: &fastletapi.SnapshotStatus{Phase: fastletapi.SnapshotPhaseCreating},
		}, nil
	}

	observed, err := o.ObserveCheckpoint(context.Background(), sandbox, "ckpt-live")
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhaseCreating, observed.Phase)
	require.Equal(t, "runtime-live", inspectedReq.Identity.Sandbox.RuntimeInstanceID)
	require.Equal(t, int64(2), inspectedReq.Identity.Sandbox.InstanceGeneration)
	require.Equal(t, int64(4), inspectedReq.Identity.Sandbox.AssignmentAttempt)
}

func TestSelectCandidatesNilRegistryRequiredReturnsGone(t *testing.T) {
	o, _, _, sandbox := newHarness(t)
	o.Registry = nil

	candidates, err := o.FastPathCandidatesWithAffinity(sandbox, "req-nil", RuntimeParameters{}, nil, placement.FastletAffinity{
		Mode:        placement.AffinityRequired,
		FastletName: "fastlet-a",
		PodUID:      "pod-a",
	})
	require.Nil(t, candidates)
	var rejErr *placement.AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletGone, rejErr.Reason)
}

func TestCreateRuntimeMismatchedAssignmentRejectsAndReassignRecoversToPinnedTarget(t *testing.T) {
	o, _, fastletClient, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)
	sandbox.UID = "sandbox-uid-mismatch"
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(sandbox, assignment.PlacementAffinity{
		Mode:          assignment.PlacementAffinityModeRequired,
		FastletName:   "fastlet-pinned",
		FastletPodUID: "uid-fastlet-pinned",
	}))

	registry := placement.NewInMemoryRegistry()
	o.Registry = registry
	wrong := seedInMemoryFastlet(t, registry, params, "fastlet-wrong", 0, 10, "alpine:latest")
	seedInMemoryFastlet(t, registry, params, "fastlet-third", 0, 10, "alpine:latest")
	seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 10, 10, "ubuntu:24.04")

	envelope, err := AssignmentForCandidate(wrong, 1, 1, 1, "runtime-wrong")
	require.NoError(t, err)
	require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))
	require.NoError(t, o.Client.Create(context.Background(), sandbox))

	createCalled := false
	fastletClient.create = func(string, *fastletapi.CreateSandboxRequest) (*fastletapi.CreateSandboxResponse, error) {
		createCalled = true
		return nil, nil
	}

	// CreateRuntime refuses to dispatch to fastlet-wrong when affinity pins fastlet-pinned.
	_, err = o.CreateRuntime(context.Background(), sandbox)
	require.False(t, createCalled)
	var rejErr *placement.AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletGone, rejErr.Reason)

	// While fastlet-pinned is full, Reassign never drifts to fastlet-third.
	_, moved, err := o.ReassignDeclarativeAfterRejection(context.Background(), sandbox, string(sandbox.UID))
	require.False(t, moved)
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletFull, rejErr.Reason)

	// Once fastlet-pinned has capacity, Reassign CASes directly to fastlet-pinned.
	seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 9, 10, "ubuntu:24.04")
	updated, moved, err := o.ReassignDeclarativeAfterRejection(context.Background(), sandbox, string(sandbox.UID))
	require.NoError(t, err)
	require.True(t, moved)
	after, err := assignment.AssignmentFromAnnotation(updated)
	require.NoError(t, err)
	require.Equal(t, "fastlet-pinned", after.FastletName)
	require.Equal(t, "uid-fastlet-pinned", after.FastletPodUID)
}

func TestMalformedPlacementAffinityAnnotationFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(*Orchestrator, *apiv1alpha2.Sandbox) error
	}{
		{
			name: "AssignDeclarative",
			call: func(o *Orchestrator, s *apiv1alpha2.Sandbox) error {
				_, _, err := o.AssignDeclarative(context.Background(), s, string(s.UID))
				return err
			},
		},
		{
			name: "ReassignDeclarativeAfterRejection",
			call: func(o *Orchestrator, s *apiv1alpha2.Sandbox) error {
				_, _, err := o.ReassignDeclarativeAfterRejection(context.Background(), s, string(s.UID))
				return err
			},
		},
		{
			name: "CreateRuntime",
			call: func(o *Orchestrator, s *apiv1alpha2.Sandbox) error {
				_, err := o.CreateRuntime(context.Background(), s)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, registry, _, sandbox := newHarness(t)
			params, err := o.ResolveRuntime(context.Background(), sandbox)
			require.NoError(t, err)
			sandbox.UID = "sandbox-uid-malformed"
			sandbox.Annotations[assignment.AnnotationPlacementAffinity] = "{not-valid-json"
			candidate := candidateFor(params)
			registry.candidates = []placement.FastletInfo{candidate}
			registry.fastlets[candidate.ID] = candidate
			if tc.name != "AssignDeclarative" {
				envelope, err := AssignmentForCandidate(candidate, 1, 1, 1, "runtime-a")
				require.NoError(t, err)
				require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))
			}
			require.NoError(t, o.Client.Create(context.Background(), sandbox))

			err = tc.call(o, sandbox)
			require.Error(t, err)
			require.ErrorContains(t, err, "placement affinity annotation")
		})
	}
}

func TestPauseCheckpointIDDeterministicAndScoped(t *testing.T) {
	require.Empty(t, PauseCheckpointID(nil))
	sandbox := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{UID: types.UID("uid-1"), Generation: 3}}
	first := PauseCheckpointID(sandbox)
	require.NotEmpty(t, first)
	require.Equal(t, first, PauseCheckpointID(sandbox))
	sandbox.Status.Runtime.PauseAttempt = 1
	require.Equal(t, first, PauseCheckpointID(sandbox), "attempt 0 and attempt 1 normalize identically")
	sandbox.Status.Runtime.PauseAttempt = 2
	second := PauseCheckpointID(sandbox)
	require.NotEqual(t, first, second)
	sandbox.Generation = 4
	require.NotEqual(t, second, PauseCheckpointID(sandbox))
}

func TestCandidatesWithAffinityPublishingResume(t *testing.T) {
	o, _, _, sandbox := newHarness(t)
	params, err := o.ResolveRuntime(context.Background(), sandbox)
	require.NoError(t, err)

	registry := placement.NewInMemoryRegistry()
	o.Registry = registry
	sandbox.UID = "sandbox-uid-precheck"
	sandbox.Spec.State = apiv1alpha2.SandboxStateRunning
	// Rootfs-boot annotation must not trigger CapabilityRootfsBootCreate during resume from a checkpoint.
	sandbox.Annotations[assignment.AnnotationRootfsBootDigest] = "sha256:rootfs"
	sandbox.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePublishing,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-pub",
			ManifestRef:    "oci://registry.example/ckpt@sha256:abc",
			ArtifactDigest: "sha256:abc",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:    "fastlet-pinned",
			FastletPodUID:  "uid-fastlet-pinned",
		},
	}
	required := placement.FastletAffinity{
		Mode:        placement.AffinityRequired,
		FastletName: "fastlet-pinned",
		PodUID:      "uid-fastlet-pinned",
	}

	// Missing fastlet -> AffinityFastletGone.
	seedInMemoryFastlet(t, registry, params, "fastlet-other", 0, 10, "alpine:latest")
	_, _, err = o.CandidatesWithAffinity(context.Background(), sandbox, string(sandbox.UID), required)
	var rejErr *placement.AffinityRejectionError
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletGone, rejErr.Reason)

	// Full pinned fastlet -> AffinityFastletFull.
	seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 10, 10, "alpine:latest")
	_, _, err = o.CandidatesWithAffinity(context.Background(), sandbox, string(sandbox.UID), required)
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletFull, rejErr.Reason)

	// Not-ready pinned fastlet -> AffinityFastletNotReady.
	notReady := seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 0, 10, "alpine:latest")
	notReady.PodReady = false
	registry.UpsertPod(notReady)
	_, _, err = o.CandidatesWithAffinity(context.Background(), sandbox, string(sandbox.UID), required)
	require.ErrorAs(t, err, &rejErr)
	require.Equal(t, placement.AffinityFastletNotReady, rejErr.Reason)

	// Draining pinned fastlet with free capacity is still eligible for promised LocalOnly resume.
	draining := seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 0, 10, "alpine:latest")
	draining.DrainRequested = true
	registry.UpsertPod(draining)
	candidates, _, err := o.CandidatesWithAffinity(context.Background(), sandbox, string(sandbox.UID), required)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Equal(t, "fastlet-pinned", candidates[0].PodName)

	// Eligible pinned fastlet -> succeeds with zero side effects on Sandbox.
	seedInMemoryFastlet(t, registry, params, "fastlet-pinned", 1, 10, "alpine:latest")
	candidates, _, err = o.CandidatesWithAffinity(context.Background(), sandbox, string(sandbox.UID), required)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	envelope, envErr := assignment.AssignmentFromAnnotation(sandbox)
	require.NoError(t, envErr)
	require.Nil(t, envelope)
}
