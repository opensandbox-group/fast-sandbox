package placement

import (
	"fmt"
	"testing"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func BenchmarkRegistryTopK1000(b *testing.B) {
	benchmarkTopK1000(b, FastletAffinity{})
}

func BenchmarkTopKNone1000(b *testing.B) {
	benchmarkTopK1000(b, FastletAffinity{})
}

func BenchmarkTopKPreferred1000(b *testing.B) {
	benchmarkTopK1000(b, FastletAffinity{
		Mode:        AffinityPreferred,
		FastletName: "fastlet-0777",
		PodUID:      "uid-fastlet-0777",
	})
}

func BenchmarkTopKRequired1000(b *testing.B) {
	benchmarkTopK1000(b, FastletAffinity{
		Mode:        AffinityRequired,
		FastletName: "fastlet-0777",
		PodUID:      "uid-fastlet-0777",
	})
}

func BenchmarkTopKRanked1000ResourceAware(b *testing.B) {
	registry := NewInMemoryRegistry()
	for index := 0; index < 1000; index++ {
		info := resourceAwareFastlet(fmt.Sprintf("fastlet-%04d", index), index%3, fastletapi.AdmissionStateOpen, 1, "alpine:latest")
		info.NodeName = fmt.Sprintf("node-%03d", index%100)
		if index%25 == 0 {
			info.PoolName = "pool-b"
			info.Admission.Resources.State = fastletapi.AdmissionStateBlocked
			info.Admission.Resources.Reason = fastletapi.AdmissionReasonHostMemoryPressure
		}
		seedFastlet(b, registry, info)
	}
	request := resourceAwareCandidate("alpine:latest")
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		_ = registry.TopK(request, 3)
	}
}

func BenchmarkTopKRequired1000ResourceAware(b *testing.B) {
	registry := NewInMemoryRegistry()
	for index := 0; index < 1000; index++ {
		info := resourceAwareFastlet(fmt.Sprintf("fastlet-%04d", index), index%3, fastletapi.AdmissionStateOpen, 1, "alpine:latest")
		info.NodeName = fmt.Sprintf("node-%03d", index%100)
		seedFastlet(b, registry, info)
	}
	request := resourceAwareCandidate("alpine:latest")
	request.Affinity = FastletAffinity{
		Mode:        AffinityRequired,
		FastletName: "fastlet-0777",
		PodUID:      "uid-fastlet-0777",
	}
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		_, _ = registry.SelectCandidates(request, 3)
	}
}

func benchmarkTopK1000(b *testing.B, affinity FastletAffinity) {
	registry := NewInMemoryRegistry()
	for index := 0; index < 1000; index++ {
		images := []string{"ubuntu:24.04"}
		if index%10 == 0 {
			images = []string{"alpine:latest"}
		}
		seedFastlet(b, registry, readyFastlet(fmt.Sprintf("fastlet-%04d", index), index%5, 10, images...))
	}
	request := candidate("alpine:latest", "request-a")
	request.Affinity = affinity
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		_, _ = registry.SelectCandidates(request, 3)
	}
}

func BenchmarkHeartbeatTargetRead(b *testing.B) {
	for _, sandboxCount := range []int{0, 32, 128} {
		b.Run(fmt.Sprintf("Sandboxes=%d", sandboxCount), func(b *testing.B) {
			registry := NewInMemoryRegistry()
			for index := range 32 {
				info := readyFastlet(fmt.Sprintf("fastlet-%02d", index), sandboxCount, 128, "alpine:latest", "ubuntu:24.04")
				for sandbox := range sandboxCount {
					id := fmt.Sprintf("sandbox-%03d", sandbox)
					info.SandboxStatuses[id] = fastletapi.SandboxStatus{
						SandboxID:       id,
						InfraComponents: []fastletapi.InfraComponentDiagnostic{{Component: "execd"}},
						ActionBindings:  []fastletapi.ActionBindingStatus{{Handler: "example"}},
					}
				}
				seedFastlet(b, registry, info)
			}

			b.Run("GetAllFastlets", func(b *testing.B) {
				for b.Loop() {
					_ = registry.GetAllFastlets()
				}
			})
			b.Run("HeartbeatTargets", func(b *testing.B) {
				for b.Loop() {
					_ = registry.HeartbeatTargets()
				}
			})
		})
	}
}
