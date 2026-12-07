package placement

import (
	"fmt"
	"testing"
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
