package main

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestRunRejectsOverlayBDObjectStoreBeforeBuild(t *testing.T) {
	for _, publish := range []string{"s3://bucket/templates", ""} {
		t.Run(publish, func(t *testing.T) {
			raw, err := json.Marshal(apiv1alpha2.SandboxTemplateSpec{
				Kernel: "missing-kernel",
				Output: apiv1alpha2.OutputSpec{Format: apiv1alpha2.ArtifactFormatOverlayBD, Publish: publish},
			})
			require.NoError(t, err)
			t.Setenv(specEnv, string(raw))
			t.Setenv(workDirEnv, t.TempDir())
			t.Setenv(allowNoPublishEnv, "1")
			require.ErrorContains(t, run(context.Background()), "overlaybd requires output.publish=oci://")
		})
	}
}

func TestSnapshotStageArgs(t *testing.T) {
	args, ok := snapshotStageArgs([]string{"/usr/local/bin/sandbox-snapshot-stage", "k", "r", "v", "m"})
	require.True(t, ok)
	require.Equal(t, []string{"k", "r", "v", "m"}, args)

	args, ok = snapshotStageArgs([]string{"sandboxtemplate-builder", "snapshot-stage", "k", "r", "v", "m"})
	require.True(t, ok)
	require.Equal(t, []string{"k", "r", "v", "m"}, args)

	_, ok = snapshotStageArgs([]string{"sandboxtemplate-builder"})
	require.False(t, ok)
}

func TestParseMachineResources(t *testing.T) {
	vcpu, mem, err := parseMachineResources(apiv1alpha2.MachineSpec{})
	require.NoError(t, err)
	require.Equal(t, 1, vcpu)
	require.Equal(t, int64(defaultMemoryMiB), mem)

	vcpu, mem, err = parseMachineResources(apiv1alpha2.MachineSpec{VCPU: "2", Memory: "64Mi"})
	require.NoError(t, err)
	require.Equal(t, 2, vcpu)
	require.Equal(t, int64(minMemoryMiB), mem)

	_, _, err = parseMachineResources(apiv1alpha2.MachineSpec{VCPU: "0", Memory: "1Gi"})
	require.ErrorContains(t, err, "out of range")
}

func TestParseServiceAccountNamespace(t *testing.T) {
	require.Equal(t, "tenant-a", parseServiceAccountNamespace([]byte("tenant-a\n"), nil))
	require.Equal(t, "tenant-b", parseServiceAccountNamespace([]byte("  tenant-b \r\n"), nil))
	require.Equal(t, "default", parseServiceAccountNamespace([]byte("   \n"), nil))
	require.Equal(t, "default", parseServiceAccountNamespace(nil, os.ErrNotExist))
}
