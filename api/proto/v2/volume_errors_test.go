package fastpathv2

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestVolumeErrorReasonConstantsMatchProtoEnum(t *testing.T) {
	require.Equal(t, VolumeErrorReason_REASON_VOLUME_IN_USE.String(), ReasonVolumeInUse)
	require.Equal(t, VolumeErrorReason_REASON_VOLUME_CAPACITY_MISMATCH.String(), ReasonVolumeCapacityMismatch)
	require.Equal(t, VolumeErrorReason_REASON_VOLUME_NOT_FOUND.String(), ReasonVolumeNotFound)
}

func TestSandboxVolumeProtoRoundTripAndEmptyCompatibility(t *testing.T) {
	nilReq := &CreateSandboxRequest{RequestId: "sb-1", Namespace: "default", Image: "alpine:latest", PoolRef: "pool-a"}
	emptyReq := &CreateSandboxRequest{
		RequestId: "sb-1", Namespace: "default", Image: "alpine:latest", PoolRef: "pool-a",
		Volumes: []*SandboxVolume{},
	}
	nilWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(nilReq)
	require.NoError(t, err)
	emptyWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(emptyReq)
	require.NoError(t, err)
	require.Equal(t, nilWire, emptyWire)

	vol := &SandboxVolume{
		Name:                "workspace",
		ClaimName:           "ws-1",
		FsUuid:              "6f70656e-7361-6e64-626f-782d66736231",
		SizeBytes:           20 << 30,
		ReadOnly:            false,
		CreateIfNotExists:   true,
		DeleteOnTermination: false,
		CacheMode:           VolumeCacheMode_VOLUME_CACHE_WRITEBACK,
		Mounts: []*SandboxVolumeMount{
			{MountPath: "/mnt/workspace", SubPath: "repo-a", ReadOnly: false},
			{MountPath: "/mnt/shared", SubPath: "ro", ReadOnly: true},
		},
	}
	req := &CreateSandboxRequest{
		RequestId: "sb-2", Namespace: "default", Image: "alpine:latest", PoolRef: "pool-a",
		Volumes: []*SandboxVolume{vol},
	}
	raw, err := proto.Marshal(req)
	require.NoError(t, err)
	var decoded CreateSandboxRequest
	require.NoError(t, proto.Unmarshal(raw, &decoded))
	require.True(t, proto.Equal(req, &decoded))

	info := &SandboxInfo{Volumes: []*SandboxVolume{vol}}
	infoRaw, err := proto.Marshal(info)
	require.NoError(t, err)
	var decodedInfo SandboxInfo
	require.NoError(t, proto.Unmarshal(infoRaw, &decodedInfo))
	require.True(t, proto.Equal(info, &decodedInfo))
}
