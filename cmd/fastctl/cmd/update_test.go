package cmd

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

func newTestUpdateCommand() *cobra.Command {
	updateExpireTime = ""
	updateFailurePolicy = ""
	updateRecoveryTimeout = 0
	updateMetadata = nil
	deleteMetadata = nil
	updateActionBindings = nil
	clearActionBindings = false

	cmd := &cobra.Command{Use: "update"}
	cmd.Flags().StringVar(&updateExpireTime, "expire-time", "", "")
	cmd.Flags().StringVar(&updateFailurePolicy, "failure-policy", "", "")
	cmd.Flags().Int32Var(&updateRecoveryTimeout, "recovery-timeout", 0, "")
	cmd.Flags().StringSliceVar(&updateMetadata, "metadata", nil, "")
	cmd.Flags().StringSliceVar(&deleteMetadata, "delete-metadata", nil, "")
	cmd.Flags().StringArrayVar(&updateActionBindings, "action", nil, "")
	cmd.Flags().BoolVar(&clearActionBindings, "clear-actions", false, "")
	return cmd
}

func TestBuildUpdateSandboxRequestRejectsMultipleOneofFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "expire-time and failure-policy",
			args: []string{"--expire-time=0", "--failure-policy=AutoRecreate"},
			want: "only one of --expire-time, --failure-policy, --recovery-timeout, --action, or --clear-actions",
		},
		{
			name: "failure-policy and recovery-timeout",
			args: []string{"--failure-policy=Manual", "--recovery-timeout=120"},
			want: "only one of --expire-time, --failure-policy, --recovery-timeout, --action, or --clear-actions",
		},
		{
			name: "recovery-timeout and clear-actions",
			args: []string{"--recovery-timeout=60", "--clear-actions"},
			want: "only one of --expire-time, --failure-policy, --recovery-timeout, --action, or --clear-actions",
		},
		{
			name: "expire-time and action",
			args: []string{"--expire-time=1800000000", "--action=egress=deny"},
			want: "only one of --expire-time, --failure-policy, --recovery-timeout, --action, or --clear-actions",
		},
		{
			name: "action and clear-actions",
			args: []string{"--action=egress=deny", "--clear-actions"},
			want: "--action and --clear-actions cannot be used together",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := newTestUpdateCommand()
			require.NoError(t, cmd.ParseFlags(tc.args))
			_, err := buildUpdateSandboxRequest(cmd, "sb-1", "test-ns")
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestBuildUpdateSandboxRequestAllowsOneOneofWithMetadata(t *testing.T) {
	cmd := newTestUpdateCommand()
	require.NoError(t, cmd.ParseFlags([]string{"--failure-policy=AutoRecreate", "--metadata=env=prod"}))
	req, err := buildUpdateSandboxRequest(cmd, "sb-1", "test-ns")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"env": "prod"}, req.MetadataUpsert)
	policy, ok := req.Update.(*fastpathv2.UpdateSandboxRequest_FailurePolicy)
	require.True(t, ok)
	require.Equal(t, fastpathv2.FailurePolicy_AUTO_RECREATE, policy.FailurePolicy)
}
