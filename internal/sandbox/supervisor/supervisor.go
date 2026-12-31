package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	infracatalog "fast-sandbox/internal/catalog/infra"
)

const defaultStopGrace = 5 * time.Second

type Supervisor struct {
	Stdout io.Writer
	Stderr io.Writer

	mu        sync.Mutex
	processes map[int]*os.Process
	stopping  bool
}

func NewSupervisor(stdout, stderr io.Writer) *Supervisor {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	return &Supervisor{Stdout: stdout, Stderr: stderr, processes: make(map[int]*os.Process)}
}

// Run starts every Infra Component concurrently with the original image
// process. Component health never gates RuntimeReady or user process startup;
// Fastlet observes it separately to publish named routes.
func (s *Supervisor) Run(ctx context.Context, config Config, userArgs []string) (int, error) {
	if err := config.Validate(); err != nil {
		return 1, err
	}
	if len(userArgs) == 0 || userArgs[0] == "" {
		return 1, errors.New("original user entrypoint is empty")
	}
	runContext, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, component := range config.Components {
		if err := s.startComponent(runContext, component); err != nil {
			fmt.Fprintf(s.Stderr, "sandbox-init: component %s failed to start: %v\n", component.Name, err)
		}
	}
	user := exec.Command(userArgs[0], userArgs[1:]...)
	user.Stdout, user.Stderr, user.Stdin = s.Stdout, s.Stderr, os.Stdin
	user.SysProcAttr = userProcessAttributes(config.UserCredential)
	started, err := s.startAndTrack(user)
	if err != nil {
		s.stopAll(syscall.SIGTERM, defaultStopGrace)
		return 1, fmt.Errorf("start user process: %w", err)
	}
	if !started {
		return 1, ctx.Err()
	}
	userDone := make(chan error, 1)
	go func() {
		err := user.Wait()
		s.untrack(user.Process.Pid)
		userDone <- err
	}()

	select {
	case err := <-userDone:
		cancel()
		s.stopAll(syscall.SIGTERM, defaultStopGrace)
		return exitCode(err), nil
	case <-ctx.Done():
		cancel()
		s.stopAll(syscall.SIGTERM, defaultStopGrace)
		err := <-userDone
		return exitCode(err), ctx.Err()
	}
}

func userProcessAttributes(credential *UserCredential) *syscall.SysProcAttr {
	attributes := &syscall.SysProcAttr{Setpgid: true}
	if credential == nil {
		return attributes
	}
	attributes.Credential = &syscall.Credential{
		Uid: credential.UID, Gid: credential.GID,
		Groups: append([]uint32(nil), credential.AdditionalGIDs...),
	}
	return attributes
}

func (s *Supervisor) startComponent(ctx context.Context, component Component) error {
	command := exec.Command(component.Command, component.Args...)
	command.Stdout, command.Stderr = s.Stdout, s.Stderr
	command.Env = mergeEnv(os.Environ(), component.Env)
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	started, err := s.startAndTrack(command)
	if err != nil {
		return err
	}
	if !started {
		return nil
	}
	go s.monitorComponent(ctx, component, command)
	return nil
}

func (s *Supervisor) monitorComponent(ctx context.Context, component Component, command *exec.Cmd) {
	for {
		err := command.Wait()
		s.untrack(command.Process.Pid)
		fmt.Fprintf(s.Stderr, "sandbox-init: component %s exited with code %d\n", component.Name, exitCode(err))
		if ctx.Err() != nil || !shouldRestart(component.RestartPolicy, err) {
			return
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		command = exec.Command(component.Command, component.Args...)
		command.Stdout, command.Stderr = s.Stdout, s.Stderr
		command.Env = mergeEnv(os.Environ(), component.Env)
		command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		started, startErr := s.startAndTrack(command)
		if startErr != nil {
			fmt.Fprintf(s.Stderr, "sandbox-init: component %s restart failed: %v\n", component.Name, startErr)
			return
		}
		if !started {
			return
		}
		fmt.Fprintf(s.Stderr, "sandbox-init: component %s restarted\n", component.Name)
	}
}

func (s *Supervisor) Forward(signal os.Signal) {
	syscallSignal, ok := signal.(syscall.Signal)
	if !ok {
		return
	}
	s.mu.Lock()
	processes := make([]*os.Process, 0, len(s.processes))
	for _, process := range s.processes {
		processes = append(processes, process)
	}
	s.mu.Unlock()
	for _, process := range processes {
		_ = syscall.Kill(-process.Pid, syscallSignal)
	}
}

func (s *Supervisor) stopAll(signal syscall.Signal, grace time.Duration) {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return
	}
	s.stopping = true
	s.mu.Unlock()
	s.Forward(signal)
	deadline := time.NewTimer(grace)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	for {
		s.mu.Lock()
		remaining := len(s.processes)
		s.mu.Unlock()
		if remaining == 0 {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			s.Forward(syscall.SIGKILL)
			return
		}
	}
}

// startAndTrack atomically checks s.stopping, spawns command, and registers
// its PID under s.mu so stopAll can never miss a concurrently restarting child.
func (s *Supervisor) startAndTrack(command *exec.Cmd) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return false, nil
	}
	if err := command.Start(); err != nil {
		return false, err
	}
	s.processes[command.Process.Pid] = command.Process
	return true, nil
}

func (s *Supervisor) untrack(pid int) {
	s.mu.Lock()
	delete(s.processes, pid)
	s.mu.Unlock()
}

func shouldRestart(policy infracatalog.RestartPolicy, err error) bool {
	switch policy {
	case infracatalog.RestartAlways:
		return true
	case infracatalog.RestartOnFailure:
		return exitCode(err) != 0
	default:
		return false
	}
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return exitError.ExitCode()
	}
	return 1
}

func mergeEnv(base []string, overrides map[string]string) []string {
	values := make(map[string]string, len(base)+len(overrides))
	for _, entry := range base {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			values[key] = value
		}
	}
	for key, value := range overrides {
		values[key] = value
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]string, 0, len(keys))
	for _, key := range keys {
		result = append(result, key+"="+values[key])
	}
	return result
}
