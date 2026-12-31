package guestcontrol

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestClientUsesFirecrackerHandshake(t *testing.T) {
	// Use a short path to stay within the platform's Unix socket path limit.
	dir, err := os.MkdirTemp("", "fsbgc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "v.sock")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	m, _ := fixture(t)
	s, _ := NewService(m)
	done := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(2 * time.Second))
		reader := bufio.NewReader(c)
		line, err := reader.ReadString('\n')
		if err != nil {
			done <- err
			return
		}
		if line != "CONNECT 1234\n" {
			done <- &net.AddrError{Err: "unexpected handshake", Addr: line}
			return
		}
		if _, err = c.Write([]byte("OK 999\n")); err != nil {
			done <- err
			return
		}
		done <- s.ServeOne(reader, c)
	}()
	out, err := (Client{SocketPath: path, Port: 1234, Timeout: time.Second}).Call(context.Background(), Request{Protocol: Protocol, Method: "capabilities"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Epoch != s.epoch {
		t.Fatal("wrong epoch")
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func scriptedSocket(t *testing.T, script func(net.Conn)) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fsbgc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "v.sock")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(2 * time.Second))
		script(c)
	}()
	return path
}
func TestClientRejectsBadReplies(t *testing.T) {
	for _, reply := range []string{
		`{"protocol":"fsb-freeze-v1","epoch":"old","generation":1,"state":"held"}`,
		`{"protocol":"fsb-freeze-v1","epoch":"current","generation":2,"state":"held"}`,
		`{"protocol":"fsb-freeze-v1","epoch":"current","generation":1,"state":"unknown"}`,
		`{"protocol":"fsb-freeze-v1","epoch":"current","generation":1,"error":"rejected"}`,
		strings.Repeat("x", MaxRequestBytes+20),
	} {
		t.Run(reply[:min(35, len(reply))], func(t *testing.T) {
			path := scriptedSocket(t, func(c net.Conn) {
				reader := bufio.NewReader(c)
				reader.ReadString('\n')
				c.Write([]byte("OK 999\n"))
				reader.ReadString('\n')
				c.Write([]byte(reply + "\n"))
			})
			_, err := (Client{SocketPath: path, Port: 1234, Timeout: time.Second}).Call(context.Background(), Request{Protocol: Protocol, Epoch: "current", Generation: 1, OperationID: "one", Method: "status"})
			if err == nil {
				t.Fatal("invalid reply accepted")
			}
		})
	}
}
func TestClientCancellationInterruptsHandshake(t *testing.T) {
	arrived := make(chan struct{})
	path := scriptedSocket(t, func(c net.Conn) {
		reader := bufio.NewReader(c)
		reader.ReadString('\n')
		close(arrived)
		var b [1]byte
		c.Read(b[:]) // wait for client cancellation to close the socket
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := (Client{SocketPath: path, Port: 1234, Timeout: time.Second}).Call(ctx, Request{Protocol: Protocol, Method: "capabilities"})
		done <- err
	}()
	<-arrived
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not unblock client")
	}
}

func operationClient(t *testing.T, service *Service) Client {
	t.Helper()
	dir, err := os.MkdirTemp("", "fsbop-")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "v.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close(); os.RemoveAll(dir) })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(time.Second))
				r := bufio.NewReader(conn)
				r.ReadString('\n')
				conn.Write([]byte("OK 123\n"))
				service.ServeOne(r, conn)
			}()
		}
	}()
	return Client{SocketPath: path, Port: 1234, Timeout: time.Second}
}

func TestFreezeWaitCancellationThenLateCompletionCleanup(t *testing.T) {
	manager, fs := fixture(t)
	service, _ := NewService(manager)
	client := operationClient(t, service)
	request := Request{Protocol: Protocol, Epoch: service.epoch, Generation: 1, OperationID: "capture", LeaseMillis: 10000}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := client.FreezeAndWait(ctx, request); done <- err }()
	<-fs.started
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("freeze: %v", err)
	}
	recovery, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	go func() { _, err := client.ThawAndWait(recovery, request); done <- err }()
	waitStatus(t, manager, func(s Status) bool { return s.State == Released && s.CleanupPending })
	close(fs.complete)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if fs.thawCount.Load() != 1 {
		t.Fatal("late freeze not compensated")
	}
	if _, err := client.FreezeAndWait(recovery, request); err == nil {
		t.Fatal("terminal operation reacquired")
	}
}

func TestFreezeWaitRejectsAsynchronousFailure(t *testing.T) {
	manager, fs := fixture(t)
	fs.freezeErr = errors.New("ioctl failed")
	close(fs.complete)
	service, _ := NewService(manager)
	client := operationClient(t, service)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	response, err := client.FreezeAndWait(ctx, Request{Protocol: Protocol, Epoch: service.epoch, Generation: 1, OperationID: "capture", LeaseMillis: 10000})
	if err == nil || response.Failure == "" {
		b, _ := json.Marshal(response)
		t.Fatalf("response %s, err %v", b, err)
	}
}

func TestClientSetTimeRoundTrip(t *testing.T) {
	manager, _ := fixture(t)
	service, err := NewService(manager)
	if err != nil {
		t.Fatal(err)
	}
	client := operationClient(t, service)
	caps, err := client.Call(context.Background(), Request{Protocol: Protocol, Method: "capabilities"})
	if err != nil {
		t.Fatal(err)
	}
	previous := setTimeClock
	setTimeClock = func(time.Time) error { return nil }
	t.Cleanup(func() { setTimeClock = previous })
	response, err := client.SetTime(context.Background(), Request{Protocol: Protocol, Epoch: caps.Epoch}, time.Unix(0, 5678))
	if err != nil || response.TimeUnixNano <= 0 {
		t.Fatalf("settime round trip failed: %+v, err %v", response, err)
	}
	// A stale epoch must fail closed instead of moving the guest clock.
	if _, err = client.SetTime(context.Background(), Request{Protocol: Protocol, Epoch: "stale"}, time.Unix(0, 5678)); err == nil {
		t.Fatal("stale epoch accepted")
	}
}

func TestClientDialsLongProcSocketPath(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux procfs")
	}
	for _, name := range []string{"guest-control.sock", "restored.sock"} {
		t.Run(name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), strings.Repeat("d", 110))
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			fd, err := os.Open(directory)
			if err != nil {
				t.Fatal(err)
			}
			defer fd.Close()
			alias := fmt.Sprintf("/proc/self/fd/%d/%s", fd.Fd(), name)
			listener, err := net.Listen("unix", alias)
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			// Connect through the same proc-root prefix used for direct and jailed VMMs.
			path := fmt.Sprintf("/proc/%d/root%s/%s", os.Getpid(), directory, name)
			conn, err := dialControlSocket(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			conn.Close()
			missing := filepath.Join(directory, "missing", name)
			if conn, err := dialControlSocket(t.Context(), missing); err == nil {
				conn.Close()
				t.Fatal("accepted missing parent")
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			if conn, err := dialControlSocket(canceled, path); err == nil {
				conn.Close()
				t.Fatal("ignored canceled context")
			}
		})
	}
}

type probeFilesystem struct{ fail bool }

func (f *probeFilesystem) Freeze() error {
	if f.fail {
		return errors.New("probe freeze failed")
	}
	return nil
}
func (*probeFilesystem) Thaw() error                          { return nil }
func (*probeFilesystem) ProtectionIdentity() (string, string) { return "/", "ext4" }

func TestRootFilesystemProbeSupportsRestoredGeneration(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			manager, err := NewManager(&probeFilesystem{fail: fail}, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			service, err := NewService(manager)
			if err != nil {
				t.Fatal(err)
			}
			client := operationClient(t, service)
			for range 2 {
				version, err := ProbeRootFilesystem(t.Context(), client.SocketPath, client.Port)
				if fail {
					if err == nil {
						t.Fatal("failed probe declared support")
					}
					return // An ioctl failure intentionally leaves the disposable VM unqualified.
				} else if err != nil || version == "" {
					t.Fatalf("probe: %s %v", version, err)
				}
				caps, err := client.Call(t.Context(), Request{Protocol: Protocol, Method: "capabilities"})
				if err != nil {
					t.Fatal(err)
				}
				status, err := manager.Status(caps.Generation)
				deadline := time.Now().Add(time.Second)
				for err == nil && status.CleanupPending && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
					status, err = manager.Status(caps.Generation)
				}
				if err != nil || status.CleanupPending || status.State != Released {
					t.Fatalf("probe leaked freeze: %+v %v", status, err)
				}
			}
		})
	}
}

func TestClientVolumeMethodsValidationAndRoundTrip(t *testing.T) {
	c := Client{SocketPath: "/nonexistent.sock", Port: 1234, Timeout: time.Second}
	baseReq := Request{Protocol: Protocol, Epoch: "ep-1"}
	for _, tc := range []struct {
		name   string
		action VolumeQuiesceAction
		lease  time.Duration
	}{
		{name: "thaw rejects lease", action: VolumeQuiesceThaw, lease: time.Second},
		{name: "unmount rejects lease", action: VolumeQuiesceUnmount, lease: time.Second},
		{name: "negative lease", action: VolumeQuiesceFreeze, lease: -time.Second},
		{name: "sub-millisecond lease", action: VolumeQuiesceFreeze, lease: 500 * time.Microsecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := c.QuiesceVolumes(t.Context(), baseReq, tc.action, tc.lease); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	captureRequestSocket := func() (string, <-chan Request) {
		ch := make(chan Request, 1)
		sock := scriptedSocket(t, func(conn net.Conn) {
			r := bufio.NewReader(conn)
			_, _ = r.ReadString('\n')
			_, _ = conn.Write([]byte("OK 999\n"))
			line, _ := r.ReadBytes('\n')
			var req Request
			_ = json.Unmarshal(line, &req)
			ch <- req
			_, _ = conn.Write([]byte(`{"protocol":"fsb-freeze-v1","epoch":"ep-1"}` + "\n"))
		})
		return sock, ch
	}

	// Verify exact wire encoding for both MountVolumes and QuiesceVolumes across platforms.
	mountSock, mountCh := captureRequestSocket()
	vols := []VolumeSpec{{FSUUID: "11111111-2222-5333-8444-555555555555", Mounts: []VolumeMountTarget{{MountPath: "/mnt/work", SubPath: "app"}}}}
	if _, err := (Client{SocketPath: mountSock, Port: 1234, Timeout: time.Second}).MountVolumes(t.Context(), baseReq, vols, true); err != nil {
		t.Fatalf("MountVolumes round trip: %v", err)
	}
	gotMount := <-mountCh
	if gotMount.Method != methodMountVolumes || !gotMount.ExpectEntrypointRestart || len(gotMount.Volumes) != 1 || gotMount.Volumes[0].Mounts[0].SubPath != "app" {
		t.Fatalf("unexpected mount wire request: %+v", gotMount)
	}

	quiesceSock, quiesceCh := captureRequestSocket()
	if _, err := (Client{SocketPath: quiesceSock, Port: 1234, Timeout: time.Second}).QuiesceVolumes(t.Context(), baseReq, VolumeQuiesceFreeze, 5*time.Second); err != nil {
		t.Fatalf("QuiesceVolumes round trip: %v", err)
	}
	gotQuiesce := <-quiesceCh
	if gotQuiesce.Method != methodQuiesceVolumes || gotQuiesce.QuiesceAction != VolumeQuiesceFreeze || gotQuiesce.LeaseMillis != 5000 {
		t.Fatalf("unexpected quiesce wire request: %+v", gotQuiesce)
	}

	unmountSock := scriptedSocket(t, func(conn net.Conn) {
		r := bufio.NewReader(conn)
		_, _ = r.ReadString('\n')
		_, _ = conn.Write([]byte("OK 999\n"))
		_, _ = r.ReadBytes('\n')
		_, _ = conn.Write([]byte(`{"protocol":"fsb-freeze-v1","epoch":"ep-1","needsRecoveryVolumes":["11111111-2222-5333-8444-555555555555"],"volumeRecoveryRequired":true}` + "\n"))
	})
	unmountResp, err := (Client{SocketPath: unmountSock, Port: 1234, Timeout: time.Second}).QuiesceVolumes(t.Context(), baseReq, VolumeQuiesceUnmount, 0)
	if err != nil {
		t.Fatalf("QuiesceVolumes(unmount) round trip: %v", err)
	}
	if len(unmountResp.NeedsRecoveryVolumes) != 1 || unmountResp.NeedsRecoveryVolumes[0] != "11111111-2222-5333-8444-555555555555" || !unmountResp.VolumeRecoveryRequired {
		t.Fatalf("unexpected unmount recovery wire response: %+v", unmountResp)
	}
}
