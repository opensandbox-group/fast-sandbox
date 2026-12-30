package cmd

import (
	"testing"

	"github.com/spf13/cobra"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

func newTestUpdateCommand() *cobra.Command {
	updateExpireTime = ""
	updateFailurePolicy = ""
	updateRecoveryTimeout = 0
	updatePausedRetention = ""
	updateMetadata = nil
	deleteMetadata = nil
	updateActionBindings = nil
	clearActionBindings = false

	cmd := &cobra.Command{Use: "update"}
	cmd.Flags().StringVar(&updateExpireTime, "expire-time", "", "")
	cmd.Flags().StringVar(&updatePausedRetention, "paused-retention", "", "")
	cmd.Flags().StringVar(&updateFailurePolicy, "failure-policy", "", "")
	cmd.Flags().Int32Var(&updateRecoveryTimeout, "recovery-timeout", 0, "")
	cmd.Flags().StringSliceVar(&updateMetadata, "metadata", nil, "")
	cmd.Flags().StringSliceVar(&deleteMetadata, "delete-metadata", nil, "")
	cmd.Flags().StringArrayVar(&updateActionBindings, "action", nil, "")
	cmd.Flags().BoolVar(&clearActionBindings, "clear-actions", false, "")
	return cmd
}

func TestBuildUpdateSandboxRequestPausedRetention(t *testing.T) {
	t.Run("duration_with_metadata", func(t *testing.T) {
		cmd := newTestUpdateCommand()
		if err := cmd.Flags().Parse([]string{"--paused-retention", "72h", "--metadata", "tier=gold"}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		req, err := buildUpdateSandboxRequest(cmd, "sb-1", "default")
		if err != nil {
			t.Fatalf("buildUpdateSandboxRequest failed: %v", err)
		}
		policy := req.GetPausedRetention()
		if policy == nil || policy.Mode != fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION || policy.DurationSeconds != 72*3600 {
			t.Fatalf("unexpected paused_retention: %v", policy)
		}
		if req.MetadataUpsert["tier"] != "gold" {
			t.Fatalf("expected metadata tier=gold, got %v", req.MetadataUpsert)
		}
	})

	t.Run("unlimited", func(t *testing.T) {
		cmd := newTestUpdateCommand()
		if err := cmd.Flags().Parse([]string{"--paused-retention", "unlimited"}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		req, err := buildUpdateSandboxRequest(cmd, "sb-1", "default")
		if err != nil {
			t.Fatalf("buildUpdateSandboxRequest failed: %v", err)
		}
		policy := req.GetPausedRetention()
		if policy == nil || policy.Mode != fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED {
			t.Fatalf("unexpected paused_retention: %v", policy)
		}
	})

	t.Run("empty_rejected", func(t *testing.T) {
		cmd := newTestUpdateCommand()
		if err := cmd.Flags().Parse([]string{"--paused-retention", ""}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		if _, err := buildUpdateSandboxRequest(cmd, "sb-1", "default"); err == nil {
			t.Fatal("expected error for empty --paused-retention")
		}
	})

	t.Run("mutually_exclusive_update_flags_rejected", func(t *testing.T) {
		cmd := newTestUpdateCommand()
		if err := cmd.Flags().Parse([]string{"--paused-retention", "24h", "--expire-time", "0"}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		if _, err := buildUpdateSandboxRequest(cmd, "sb-1", "default"); err == nil {
			t.Fatal("expected error when combining --paused-retention and --expire-time")
		}
	})
}
