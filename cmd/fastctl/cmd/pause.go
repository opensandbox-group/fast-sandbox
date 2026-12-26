package cmd

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"k8s.io/klog/v2"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

var pauseOptimize bool

var pauseCmd = &cobra.Command{
	Use:   "pause <sandbox-name>",
	Short: "Pause (checkpoint) a sandbox and release its runtime",
	Long: `Pause a running sandbox: Fast Sandbox checkpoints its memory and rootfs,
releases the Fastlet runtime and assignment, and keeps the Sandbox object
(same name/UID) as the resume ticket.

The call waits until the checkpoint reaches its consumable point (PUBLISHING
with local cache pinning on the OCI path, or PAUSED once remote upload
finishes on non-local paths) and returns the populated checkpoint info. While
in PUBLISHING, background upload continues to PAUSED and the sandbox can be
resumed immediately.`,
	Args: cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		sandboxName := args[0]
		namespace := viper.GetString("namespace")
		klog.V(4).InfoS("CLI pause command started", "sandboxName", sandboxName, "namespace", namespace, "optimize", pauseOptimize)

		client, conn := getClient()
		if conn != nil {
			defer conn.Close()
		}

		response, err := client.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox:  fastPathSandboxReference(sandboxName, namespace),
			Optimize: pauseOptimize,
		})
		if err != nil {
			klog.ErrorS(err, "PauseSandbox request failed", "sandboxName", sandboxName, "namespace", namespace)
			exitWithError(err)
		}
		fmt.Printf("Sandbox %s paused\n", sandboxName)
		fmt.Printf("  state: %s  runtime: %s\n", response.GetSandbox().GetState(), response.GetSandbox().GetRuntime().GetState())
		if ckpt := response.GetSandbox().GetCheckpoint(); ckpt != nil {
			fmt.Printf("  checkpoint: %s  publishState: %s\n", ckpt.GetCheckpointId(), ckpt.GetPublishState())
		}
		if pausedExp := response.GetSandbox().GetPausedExpiresAtUnixSeconds(); pausedExp > 0 {
			fmt.Printf("  pausedExpiresAt: %d\n", pausedExp)
		}
	},
}

func init() {
	pauseCmd.Flags().BoolVar(&pauseOptimize, "optimize", false, "Request best-effort pre-pause checkpoint optimization (e.g. guest page-cache reclamation)")
	rootCmd.AddCommand(pauseCmd)
}
