package fastpath

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

func TestValidateRequestID(t *testing.T) {
	require.NoError(t, ValidateRequestID("018fa5f0-7e5d-7db1-a936-3bb96f98e531"))
	require.Error(t, ValidateRequestID(""))
	require.Error(t, ValidateRequestID("contains space"))
	require.Error(t, ValidateRequestID("UPPERCASE"))
	require.Error(t, ValidateRequestID(strings.Repeat("a", 254)))
}

func TestCreateSpecHashIsDeterministic(t *testing.T) {
	a := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-a",
		Image:     "example/image:v1",
		PoolRef:   "default",
		Envs:      map[string]string{"B": "2", "A": "1"},
	}
	b := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-b",
		Image:     "example/image:v1",
		PoolRef:   "default",
		Namespace: "fast-sandbox",
		Envs:      map[string]string{"A": "1", "B": "2"},
	}

	hashA, err := CreateSpecHash(a)
	require.NoError(t, err)
	hashB, err := CreateSpecHash(b)
	require.NoError(t, err)
	require.Equal(t, hashA, hashB)

	b.Image = "example/image:v2"
	hashChanged, err := CreateSpecHash(b)
	require.NoError(t, err)
	require.NotEqual(t, hashA, hashChanged)
}

func TestCreateSpecHashWithEmptyAndPopulatedVolumes(t *testing.T) {
	base := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-a",
		Image:     "example/image:v1",
		PoolRef:   "default",
	}
	emptySlice := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-b",
		Image:     "example/image:v1",
		PoolRef:   "default",
		Volumes:   []*fastpathv2.SandboxVolume{},
	}
	hashNil, err := CreateSpecHash(base)
	require.NoError(t, err)
	hashEmpty, err := CreateSpecHash(emptySlice)
	require.NoError(t, err)
	require.Equal(t, hashNil, hashEmpty)

	withVolume := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-c",
		Image:     "example/image:v1",
		PoolRef:   "default",
		Volumes: []*fastpathv2.SandboxVolume{{
			Name:      "workspace",
			ClaimName: "ws-1",
			SizeBytes: 1 << 30,
			Mounts:    []*fastpathv2.SandboxVolumeMount{{MountPath: "/mnt/workspace"}},
		}},
	}
	hashWithVol, err := CreateSpecHash(withVolume)
	require.NoError(t, err)
	require.NotEqual(t, hashNil, hashWithVol)

	withExplicitUnsafe := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-d",
		Image:     "example/image:v1",
		PoolRef:   "default",
		Volumes: []*fastpathv2.SandboxVolume{{
			Name:      "workspace",
			ClaimName: "ws-1",
			SizeBytes: 1 << 30,
			CacheMode: fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSAFE,
			Mounts:    []*fastpathv2.SandboxVolumeMount{{MountPath: "/mnt/workspace"}},
		}},
	}
	hashExplicitUnsafe, err := CreateSpecHash(withExplicitUnsafe)
	require.NoError(t, err)
	require.Equal(t, hashWithVol, hashExplicitUnsafe)
	require.Equal(t, fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSAFE, withExplicitUnsafe.Volumes[0].CacheMode)

	withWriteback := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-e",
		Image:     "example/image:v1",
		PoolRef:   "default",
		Volumes: []*fastpathv2.SandboxVolume{{
			Name:      "workspace",
			ClaimName: "ws-1",
			SizeBytes: 1 << 30,
			CacheMode: fastpathv2.VolumeCacheMode_VOLUME_CACHE_WRITEBACK,
			Mounts:    []*fastpathv2.SandboxVolumeMount{{MountPath: "/mnt/workspace"}},
		}},
	}
	hashWriteback, err := CreateSpecHash(withWriteback)
	require.NoError(t, err)
	require.NotEqual(t, hashWithVol, hashWriteback)
}

func TestCreateSpecHashAnnotationsNormalization(t *testing.T) {
	base := &fastpathv2.CreateSandboxRequest{
		RequestId: "request-a",
		Image:     "example/image:v1",
		PoolRef:   "default",
	}
	emptyMap := &fastpathv2.CreateSandboxRequest{
		RequestId:   "request-b",
		Image:       "example/image:v1",
		PoolRef:     "default",
		Annotations: map[string]string{},
	}
	withAnn := &fastpathv2.CreateSandboxRequest{
		RequestId:   "request-c",
		Image:       "example/image:v1",
		PoolRef:     "default",
		Annotations: map[string]string{"opensandbox.io/secure-access": "v1:a"},
	}
	hashBase, err := CreateSpecHash(base)
	require.NoError(t, err)
	hashEmpty, err := CreateSpecHash(emptyMap)
	require.NoError(t, err)
	hashWithAnn, err := CreateSpecHash(withAnn)
	require.NoError(t, err)
	require.Equal(t, hashBase, hashEmpty)
	require.NotEqual(t, hashBase, hashWithAnn)
}
