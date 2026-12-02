package snapshotcapacity

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"
)

const writerSuffix = ".writer"

func isWriterDirectory(name string) bool { return strings.HasSuffix(name, writerSuffix) }

// ArmWriter records the private dump path and pins the actual VMM socket
// before handing it a request that can outlive the Fastlet.
func (r *Reservation) ArmWriter(socket, dumpDir string) (_ *os.File, resultErr error) {
	target, err := filepath.Rel(r.stateRoot, dumpDir)
	if err != nil || !validDumpTarget(target) {
		return nil, fmt.Errorf("invalid snapshot dump directory %q", dumpDir)
	}
	dir := r.File.Name() + writerSuffix
	if err := os.Mkdir(dir, 0700); err != nil {
		return nil, err
	}
	defer func() {
		if resultErr != nil {
			r.FinishWriter()
		}
	}()
	pinned := filepath.Join(dir, "vmm.sock")
	if err := os.Link(socket, pinned); err != nil {
		return nil, fmt.Errorf("pin snapshot VMM socket: %w", err)
	}
	info, err := os.Lstat(pinned)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("snapshot API path is not a Unix socket: %s", socket)
	}
	handle, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	// Publish the intent atomically after the socket is available. If the
	// Fastlet dies earlier, it could not have sent the request.
	if err := os.Symlink(target, filepath.Join(dir, "target")); err != nil {
		_ = handle.Close()
		return nil, err
	}
	return handle, nil
}

func validDumpTarget(target string) bool {
	return filepath.IsLocal(target) && filepath.Clean(target) == target && strings.HasPrefix(filepath.Base(target), ".vmm-dump-")
}

func WriterSocket(dir *os.File) string {
	// The shortened path fits in sockaddr_un regardless of StateRoot length.
	return fmt.Sprintf("/proc/self/fd/%d/vmm.sock", dir.Fd())
}

// FinishWriter disarms a dump whose VMM response has been received.
func (r *Reservation) FinishWriter() {
	dir := r.File.Name() + writerSuffix
	if err := removeWriter(dir); err != nil {
		klog.ErrorS(err, "remove completed snapshot writer intent", "path", dir)
	}
}

func reapWriter(ctx context.Context, stateRoot, record string) (bool, error) {
	dir := record + writerSuffix
	target, err := os.Readlink(filepath.Join(dir, "target"))
	if errors.Is(err, os.ErrNotExist) {
		return true, os.RemoveAll(dir)
	}
	if err != nil {
		return false, err
	}
	if !validDumpTarget(target) {
		return false, fmt.Errorf("invalid snapshot writer target %q", target)
	}
	dumpDir := filepath.Join(stateRoot, target)
	orphan := dumpDir + ".orphan"
	// An unprocessed request can still arrive after the probe. First revoke
	// its unique output paths so it cannot start writing after reclamation.
	if err := os.Rename(dumpDir, orphan); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	handle, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer handle.Close()
	if !writerFinished(ctx, WriterSocket(handle)) {
		return false, nil
	}
	if err := os.RemoveAll(orphan); err != nil {
		return false, err
	}
	return true, removeWriter(dir)
}

func removeWriter(dir string) error {
	// A process can die during disarm. Remove the intent before its socket.
	if err := os.Remove(filepath.Join(dir, "target")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(dir)
}

func writerFinished(ctx context.Context, socket string) bool {
	// Firecracker serves its API on one thread and waits for the VMM response
	// to snapshot/create before serving another request or shutting down
	// the listener. A reply or a closed pinned listener proves quiescence.
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}, DisableKeepAlives: true}
	probe, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://firecracker/", nil)
	if err != nil {
		return false
	}
	response, err := transport.RoundTrip(probe)
	if err != nil {
		return errors.Is(err, unix.ECONNREFUSED)
	}
	_ = response.Body.Close()
	return response.StatusCode == http.StatusOK
}
