package reconciler

import (
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func BenchmarkBuildPoolObservationRegistry(b *testing.B) {
	const children, statuses = 8, 8
	for _, unrelated := range []int{0, 1024, 4096} {
		b.Run(fmt.Sprintf("unrelated=%d", unrelated), func(b *testing.B) {
			now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
			pool := resourceAwareScalingPool()
			pool.Spec.WarmImages = []string{"alpine:latest"}
			prerequisites := poolPrerequisites{}
			prerequisites.infraPlan.Revision = "infra-1"
			registry := placement.NewInMemoryRegistry()
			pods := make([]corev1.Pod, 0, children)
			for i := range children + unrelated {
				name := fmt.Sprintf("fastlet-%d", i)
				uid := name + "-uid"
				info := resourceAwareControllerFastlet(name, uid, i%2, fastletapi.AdmissionStateOpen, now)
				info.InfraRevision = prerequisites.infraPlan.Revision
				info.WarmImages = []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Cached"}}
				if i < children {
					pods = append(pods, *fastletPod(name, uid, "10.0.0.1"))
				} else {
					info.PoolName = "other-pool"
				}
				info.SandboxStatuses = make(map[string]fastletapi.SandboxStatus, statuses)
				for j := range statuses {
					id := fmt.Sprintf("%s-sandbox-%d", name, j)
					info.SandboxStatuses[id] = fastletapi.SandboxStatus{SandboxID: id, InstanceGeneration: 1, AssignmentAttempt: 1}
				}
				seedControllerRegistry(b, registry, info)
			}

			reconciler := &SandboxPoolReconciler{Registry: registry}
			demand := poolDemand{observedAt: now}
			inputs := poolObservationInputs{desiredPods: children, readyPods: children}
			b.ReportAllocs()
			for b.Loop() {
				reconciler.buildPoolObservation(pool, pods, prerequisites, demand, inputs)
			}
		})
	}
}
