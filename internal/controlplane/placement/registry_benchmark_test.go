package placement

import (
	"fmt"
	"testing"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func BenchmarkTopKSelection(b *testing.B) {
	const image = "alpine:latest"
	type selectionCase struct {
		watched, eligible, k int
	}
	for _, mode := range []apiv1alpha2.SandboxResourceMode{
		apiv1alpha2.SandboxResourceModeLegacySlot,
		apiv1alpha2.SandboxResourceModeResourceAware,
	} {
		b.Run(string(mode), func(b *testing.B) {
			cases := []selectionCase{
				{3, 3, 3},
				{8, 8, 3},
				{16, 16, 3},
				{1000, 1000, 3},
				{1000, 1000, 32},
			}
			if mode == apiv1alpha2.SandboxResourceModeResourceAware {
				cases = append(cases, selectionCase{1000, 12, 3})
			}
			for _, tc := range cases {
				name := fmt.Sprintf("watched=%d/eligible=%d/k=%d", tc.watched, tc.eligible, tc.k)
				b.Run(name, func(b *testing.B) {
					registry := NewInMemoryRegistry()
					registry.SetServerSeed("fastpath-a")
					request := candidate(image, "request-a")
					request.ResourceMode = mode
					if mode == apiv1alpha2.SandboxResourceModeResourceAware {
						request = resourceAwareCandidate(image)
					}
					for index := range tc.watched {
						id := fmt.Sprintf("fastlet-%04d", index)
						cachedImage := "ubuntu:24.04"
						if index%10 == 0 {
							cachedImage = image
						}
						info := readyFastlet(id, index%5, 10, cachedImage)
						if mode == apiv1alpha2.SandboxResourceModeResourceAware {
							state := fastletapi.AdmissionStateBlocked
							if index < tc.eligible {
								state = fastletapi.AdmissionStateOpen
							}
							info = resourceAwareFastlet(id, index%3, state, 1, cachedImage)
						}
						info.NodeName = fmt.Sprintf("node-%03d", index%100)
						seedFastlet(b, registry, info)
					}
					all, err := registry.SelectCandidates(request, 0)
					if err != nil || len(all) != tc.eligible {
						b.Fatalf("expected %d eligible Fastlets, got %d (error: %v)", tc.eligible, len(all), err)
					}
					b.ResetTimer()
					for range b.N {
						_, _ = registry.SelectCandidates(request, tc.k)
					}
				})
			}
		})
	}
}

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
