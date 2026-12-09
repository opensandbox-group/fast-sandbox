package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"fast-sandbox/internal/backendidentity"
)

// Host conventions (ADR-002/003/004/009). Every path is overridable through a
// persistent flag so the tool can run against non-default deployments.
const (
	defaultUblkdSocket     = "/var/run/overlaybd-ublk/ublkd.sock"
	defaultCredFile        = "/opt/overlaybd/cred.json"
	defaultKernelDir       = "/opt/fsb-vm/kernels"
	defaultStateDir        = "/var/lib/fsb-vm/sandboxes"
	defaultRuntimeDir      = "/run/fsb-vm/sandboxes"
	defaultFirecrackerBin  = "firecracker"
	defaultOverlaybdCreate = "/opt/overlaybd/bin/overlaybd-create"
	defaultOverlaybdCommit = "/opt/overlaybd/bin/overlaybd-commit"
	defaultOverlaybdMerge  = "/opt/overlaybd/bin/overlaybd-merge"
	defaultOverlaybdResize = "/opt/overlaybd/bin/overlaybd-resize"
	// overlaybd-merge validates this service config path at argument parsing
	// even when a custom one is passed, so it must exist on the pack host.
	defaultOverlaybdServiceConfig     = "/etc/overlaybd/overlaybd.json"
	defaultConvertor                  = "/opt/overlaybd/snapshotter/convertor"
	defaultBuildWorkDir               = "/var/lib/fsb-vm/builds"
	defaultBuildOutputDir             = "/var/lib/fsb-vm/artifacts"
	defaultOverlaybdSnapfilesCommitBS = 64
	defaultOverlaybdRootfsCommitBS    = 16
	// Keep 1 thread by default until pinned overlaybd's ZFileBuilderMP signals
	// sibling workers on write/compress errors instead of deadlocking join().
	defaultOverlaybdCommitThreads = 1
	maxOverlaybdCommitThreads     = 64
)

// config holds the resolved global options shared by every subcommand. It is
// populated from the root command's persistent flags before RunE fires.
type config struct {
	ublkdSocket                string
	credFile                   string
	kernelDir                  string
	stateDir                   string
	manifestCacheDir           string
	blobCacheDir               string
	blobCacheMaxBytes          int64
	runtimeDir                 string
	firecrackerBin             string
	vmmDir                     string
	overlaybdCreate            string
	overlaybdCommit            string
	overlaybdMerge             string
	overlaybdResize            string
	overlaybdServiceConfig     string
	overlaybdSnapfilesCommitBS int
	overlaybdRootfsCommitBS    int
	overlaybdCommitThreads     int
	convertor                  string
	buildWorkDir               string
	buildOutputDir             string
	plainHTTP                  bool
	rejectCredentialConflicts  bool
}

// global is the process-wide configuration bound to the persistent flags.
var global config

// sandboxHome returns the persistent state directory of a sandbox
// (<state-dir>/<id>/): upper data/index, config.v1.json files, the snapfiles
// mount point and state.json (ADR-009).
func (c *config) sandboxHome(id string) string {
	return filepath.Join(c.stateDir, id)
}

// sandboxRuntime returns the volatile runtime directory of a sandbox
// (<runtime-dir>/<id>/): the Firecracker API socket and the serial log.
func (c *config) sandboxRuntime(id string) string {
	return filepath.Join(c.runtimeDir, id)
}

var rootCmd = &cobra.Command{
	Use:   "fsb-vm",
	Short: "Restore a Firecracker microVM from a remote overlaybd template",
	Long: `fsb-vm restores a running microVM on the local host from a template
stored in a remote OCI registry. It bypasses
every control plane and drives overlaybd-ublkd and Firecracker directly.`,
	SilenceUsage:  true,
	SilenceErrors: true,
	PersistentPreRunE: func(_ *cobra.Command, _ []string) error {
		return global.absolutize()
	},
}

// absolutize resolves the directory roots against the working directory.
// Every derived path must be absolute and stable across invocations: ublkd
// reports the config path given to /v1/add verbatim and teardown matches
// devices on it, Firecracker is launched in another working directory, and a
// lost Firecracker is found by its exact --api-sock argument.
func (c *config) absolutize() error {
	if c.manifestCacheDir != "" {
		absolute, err := filepath.Abs(c.manifestCacheDir)
		if err != nil {
			return fmt.Errorf("resolve manifest cache: %w", err)
		}
		c.manifestCacheDir = absolute
	}
	if c.blobCacheDir != "" {
		absolute, err := filepath.Abs(c.blobCacheDir)
		if err != nil {
			return fmt.Errorf("resolve blob cache: %w", err)
		}
		c.blobCacheDir = absolute
	}
	if c.blobCacheMaxBytes < 0 {
		return fmt.Errorf("blob-cache-max-bytes must be nonnegative")
	}
	if err := validateOverlaybdCommitBlockSize("overlaybd-snapfiles-commit-bs", c.overlaybdSnapfilesCommitBS); err != nil {
		return err
	}
	if err := validateOverlaybdCommitBlockSize("overlaybd-rootfs-commit-bs", c.overlaybdRootfsCommitBS); err != nil {
		return err
	}
	if c.overlaybdCommitThreads < 1 || c.overlaybdCommitThreads > maxOverlaybdCommitThreads {
		return fmt.Errorf("overlaybd-commit-threads must be between 1 and %d, got %d", maxOverlaybdCommitThreads, c.overlaybdCommitThreads)
	}
	for _, path := range []*string{&c.credFile, &c.kernelDir, &c.stateDir, &c.runtimeDir, &c.buildWorkDir, &c.buildOutputDir} {
		absolute, err := filepath.Abs(*path)
		if err != nil {
			return fmt.Errorf("resolve %s: %w", *path, err)
		}
		*path = absolute
	}
	return nil
}

// Execute runs the root command and maps errors to a non-zero exit code.
func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func init() {
	flags := rootCmd.PersistentFlags()
	flags.StringVar(&global.ublkdSocket, "ublkd-socket", defaultUblkdSocket, "overlaybd-ublkd control socket")
	flags.StringVar(&global.credFile, "cred-file", defaultCredFile, "overlaybd global credential file")
	flags.BoolVar(&global.rejectCredentialConflicts, "reject-credential-conflicts", false, "reject conflicting credentials in a shared node daemon credential file")
	flags.StringVar(&global.kernelDir, "kernel-dir", defaultKernelDir, "directory holding vmlinux-<kernel_version> kernels")
	flags.StringVar(&global.stateDir, "state-dir", defaultStateDir, "persistent per-sandbox state directory root")
	flags.StringVar(&global.manifestCacheDir, "manifest-cache-dir", "", "shared immutable registry metadata cache (default <state-dir>/.manifest-cache)")
	flags.StringVar(&global.blobCacheDir, "blob-cache-dir", "", "local checkpoint blob cache (default <state-dir>/.blob-cache)")
	flags.Int64Var(&global.blobCacheMaxBytes, "blob-cache-max-bytes", 16<<30, "local checkpoint cache byte budget; zero disables admission and lookup")
	flags.StringVar(&global.runtimeDir, "runtime-dir", defaultRuntimeDir, "volatile per-sandbox runtime directory root")
	flags.StringVar(&global.vmmDir, "vmm-dir", "", "managed Firecracker release directory; selects the manifest version, or latest for builds")
	flags.StringVar(&global.firecrackerBin, "firecracker", defaultFirecrackerBin, "firecracker binary path")
	flags.StringVar(&global.overlaybdCreate, "overlaybd-create", defaultOverlaybdCreate, "overlaybd-create binary path")
	flags.StringVar(&global.overlaybdCommit, "overlaybd-commit", defaultOverlaybdCommit, "overlaybd-commit binary path")
	flags.StringVar(&global.overlaybdMerge, "overlaybd-merge", defaultOverlaybdMerge, "overlaybd-merge binary path")
	flags.StringVar(&global.overlaybdResize, "overlaybd-resize", defaultOverlaybdResize, "overlaybd-resize binary path")
	flags.StringVar(&global.overlaybdServiceConfig, "overlaybd-service-config", defaultOverlaybdServiceConfig, "overlaybd service config path created for overlaybd-merge when missing")
	flags.IntVar(&global.overlaybdSnapfilesCommitBS, "overlaybd-snapfiles-commit-bs", defaultOverlaybdSnapfilesCommitBS, "zfile compression block size in KiB for snapfiles layers [4|8|16|32|64]")
	flags.IntVar(&global.overlaybdRootfsCommitBS, "overlaybd-rootfs-commit-bs", defaultOverlaybdRootfsCommitBS, "zfile compression block size in KiB for rootfs layers [4|8|16|32|64]")
	flags.IntVar(&global.overlaybdCommitThreads, "overlaybd-commit-threads", defaultOverlaybdCommitThreads, "worker threads passed to overlaybd-commit --compress_threads")
	flags.StringVar(&global.convertor, "overlaybd-convertor", defaultConvertor, "overlaybd userspace convertor binary path")
	flags.StringVar(&global.buildWorkDir, "build-work-dir", defaultBuildWorkDir, "temporary build directory root (build command)")
	flags.StringVar(&global.buildOutputDir, "build-output-dir", defaultBuildOutputDir, "artifact output directory root (build command)")
	flags.BoolVar(&global.plainHTTP, "plain-http", false, "use plain HTTP for registry requests (ORAS and overlaybd repoBlobUrl)")

	rootCmd.MarkFlagsMutuallyExclusive("vmm-dir", "firecracker")
	rootCmd.AddCommand(newQualifyBackendCommand())
	rootCmd.AddCommand(newCreateCommand())
	rootCmd.AddCommand(newPrewarmCommand())
	rootCmd.AddCommand(newListCommand())
	rootCmd.AddCommand(newDeleteCommand())
	rootCmd.AddCommand(newPruneSnapfilesCommand())
	rootCmd.AddCommand(newBuildCommand())
	rootCmd.AddCommand(newPushCommand())
	rootCmd.AddCommand(newPackCommand())
	rootCmd.AddCommand(newPackCleanupCommand())
	rootCmd.AddCommand(newCacheCheckpointCommand())
	rootCmd.AddCommand(newTrimBlobCacheCommand())
}

func newQualifyBackendCommand() *cobra.Command {
	var digest string
	command := &cobra.Command{Use: "qualify-backend", Short: "Bind a node qualification record to the running OverlayBD daemon", RunE: func(cmd *cobra.Command, _ []string) error {
		ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
		defer cancel()
		return backendidentity.Attest(ctx, global.ublkdSocket, digest)
	}}
	command.Flags().StringVar(&digest, "sha256", "", "optional expected daemon executable SHA256; omitted records the running executable")
	return command
}
