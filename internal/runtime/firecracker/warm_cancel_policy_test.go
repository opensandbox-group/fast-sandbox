package firecracker

import (
	"testing"

	"github.com/stretchr/testify/require"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestFirecrackerWarmPullCancelPolicy(t *testing.T) {
	services := &firecrackerBackendServices{}
	var policy runtimecontract.WarmImageCancelPolicy = services

	require.True(t, policy.SupportsWarmPullCancel("oci://registry.example/tpl@sha256:abcdef"))
	require.False(t, policy.SupportsWarmPullCancel("alpine:3.19"))
	require.False(t, policy.SupportsWarmPullCancel("docker.io/library/python:3.12"))
}
