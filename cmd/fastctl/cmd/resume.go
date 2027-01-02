package cmd

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"k8s.io/klog/v2"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

var (
	resumeCheckpointID string
	resumeExpiresAt    int64
	resumeRequestID    string
)

var resumeCmd = &cobra.Command{
	Use:   "resume <sandbox-name>",
	Short: "Resume a paused sandbox from its checkpoint",
	Long: `Resume a paused sandbox: FastPath schedules the recorded checkpoint
(preferring or pinning the producing Fastlet depending on publish state) and
restores its memory under the same Sandbox identity.

For warm or local-cache hits the call waits for aggregate READY and returns the
running sandbox immediately. For cold cross-host restores that require remote
artifact delivery, the call returns RESUMING right away: poll with
"fastctl get <sandbox-name>" until the runtime state is READY. Use
--checkpoint-id to fence against a re-pause between the read and this call, and
--expires-at to commit a new runtime expiration timestamp atomically.`,
	Args: cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		sandboxName := args[0]
		namespace := viper.GetString("namespace")
		klog.V(4).InfoS("CLI resume command started", "sandboxName", sandboxName, "namespace", namespace)

		client, conn := getClient()
		if conn != nil {
			defer conn.Close()
		}

		req := &fastpathv2.ResumeSandboxRequest{
			RequestId:            resumeRequestID,
			Sandbox:              fastPathSandboxReference(sandboxName, namespace),
			ExpectedCheckpointId: resumeCheckpointID,
		}
		if cmd.Flags().Changed("expires-at") {
			expires := resumeExpiresAt
			req.ExpiresAtUnixSeconds = &expires
		}
		response, err := client.ResumeSandbox(context.Background(), req)
		if err != nil {
			klog.ErrorS(err, "ResumeSandbox request failed", "sandboxName", sandboxName, "namespace", namespace)
			exitWithError(err)
		}
		runtimeState := response.GetSandbox().GetRuntime().GetState()
		if runtimeState == fastpathv2.RuntimeState_RUNTIME_STATE_READY {
			fmt.Printf("Sandbox %s resumed\n", sandboxName)
			fmt.Printf("  state: %s  runtime: %s\n", response.GetSandbox().GetState(), runtimeState)
			if exp := response.GetSandbox().GetExpiresAtUnixSeconds(); exp > 0 {
				fmt.Printf("  expiresAt: %d\n", exp)
			}
			return
		}
		fmt.Printf("Sandbox %s resume requested\n", sandboxName)
		fmt.Printf("  state: %s  runtime: %s (watch status.runtime.state until READY)\n", response.GetSandbox().GetState(), runtimeState)
		if exp := response.GetSandbox().GetExpiresAtUnixSeconds(); exp > 0 {
			fmt.Printf("  expiresAt: %d\n", exp)
		}
	},
}

func init() {
	rootCmd.AddCommand(resumeCmd)
	resumeCmd.Flags().StringVar(&resumeCheckpointID, "checkpoint-id", "", "Expected checkpoint id (fences against a re-pause)")
	resumeCmd.Flags().Int64Var(&resumeExpiresAt, "expires-at", 0, "Future Unix timestamp to commit as the fresh runtime deadline")
	resumeCmd.Flags().StringVar(&resumeRequestID, "request-id", "", "Optional idempotency/tracing key for resume retries")
}
