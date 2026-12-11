package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"

	"fast-sandbox/internal/ublkd"
)

const (
	overlayBDSocketDirEnv  = "SANDBOX_TEMPLATE_UBLKD_SOCKET_DIR"
	overlayBDControlSocket = "ublkd.sock"
	overlayBDLeaseSocket   = "builder.sock"
	overlayBDStartTimeout  = time.Minute
)

func runTemplateBuilder(ctx context.Context, socketDir string) error {
	if socketDir == "" {
		return run(ctx)
	}

	// The sidecar accepts the lease only after ublkd is ready. The
	// connection also lets either container observe the other's exit.
	var lease net.Conn
	var dialer net.Dialer
	path := filepath.Join(socketDir, overlayBDLeaseSocket)
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, overlayBDStartTimeout, true, func(ctx context.Context) (bool, error) {
		var err error
		lease, err = dialer.DialContext(ctx, "unix", path)
		return err == nil, nil
	}); err != nil {
		return fmt.Errorf("wait for OverlayBD build sidecar: %w", err)
	}
	defer lease.Close()

	buildCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		_, _ = io.Copy(io.Discard, lease)
		cancel(errors.New("OverlayBD build sidecar disconnected"))
	}()
	err := run(buildCtx)
	if cause := context.Cause(buildCtx); cause != nil {
		return cause
	}
	return err
}

func runOverlayBDSidecar(ctx context.Context, socketDir string) error {
	if socketDir == "" {
		return fmt.Errorf("%s is required for the OverlayBD build sidecar", overlayBDSocketDirEnv)
	}
	const cacheDir = "/opt/overlaybd/registry_cache"
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return fmt.Errorf("create OverlayBD cache directory: %w", err)
	}
	socket := filepath.Join(socketDir, overlayBDControlSocket)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	daemon := exec.CommandContext(ctx, "overlaybd-ublkd", "--socket-path", socket,
		"--service-config", "/etc/overlaybd/ublkd.json", "--cache-dir", cacheDir)
	daemon.Stdout, daemon.Stderr = os.Stdout, os.Stderr
	daemon.Cancel = func() error { return daemon.Process.Signal(syscall.SIGTERM) }
	daemon.WaitDelay = 2 * time.Second
	if err := daemon.Start(); err != nil {
		return fmt.Errorf("start overlaybd-ublkd: %w", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := daemon.Wait()
		if err == nil {
			err = errors.New("unexpected clean exit")
		}
		cancel(fmt.Errorf("overlaybd-ublkd stopped: %w", err))
	}()
	defer func() {
		cancel(nil)
		<-done
	}()

	readyCtx, stop := context.WithTimeout(ctx, overlayBDStartTimeout)
	_, err := ublkd.PingSocket(readyCtx, socket)
	stop()
	if err == nil {
		err = waitForBuilderExit(ctx, filepath.Join(socketDir, overlayBDLeaseSocket))
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func waitForBuilderExit(ctx context.Context, path string) error {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return fmt.Errorf("listen for OCI template builder: %w", err)
	}
	defer listener.Close()
	if err := listener.SetDeadline(time.Now().Add(overlayBDStartTimeout)); err != nil {
		return err
	}
	stopAccept := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stopAccept()
	lease, err := listener.AcceptUnix()
	if err != nil {
		return fmt.Errorf("wait for OCI template builder: %w", err)
	}
	defer lease.Close()
	stopRead := context.AfterFunc(ctx, func() { _ = lease.Close() })
	defer stopRead()
	_, err = io.Copy(io.Discard, lease)
	return err
}
