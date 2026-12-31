package action

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	oteltrace "go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	actionapi "fast-sandbox/internal/protocol/action"
)

type recordingExecRunner struct {
	mu       sync.Mutex
	requests []ExecRequest
	fn       func(ctx context.Context, attempt int, req ExecRequest) ExecResult
}

func (r *recordingExecRunner) Run(ctx context.Context, req ExecRequest) ExecResult {
	r.mu.Lock()
	attempt := len(r.requests) + 1
	r.requests = append(r.requests, req)
	fn := r.fn
	r.mu.Unlock()
	if fn != nil {
		return fn(ctx, attempt, req)
	}
	return ExecResult{}
}

func (r *recordingExecRunner) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

func (r *recordingExecRunner) last() ExecRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests[len(r.requests)-1]
}

func runtimeInitHandler() apiv1alpha2.ActionHandler {
	return apiv1alpha2.ActionHandler{
		Name:  "runtime-init",
		Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady},
		Exec: &apiv1alpha2.ExecActionHandler{
			TimeoutSeconds: 15,
			MaxRetries:     3,
			Command: []string{
				"/usr/bin/curl",
				"-fsS",
				"--fail-with-body",
				"-X", "POST",
				"--data-binary", "@-",
				"http://{{.Attachment.Network.IP}}:44772/internal/init",
			},
		},
	}
}

type stubHTTPCaller struct {
	status   actionapi.HandlerStatus
	onInvoke func(int32, actionapi.Request) error
}

func (c *stubHTTPCaller) Status(context.Context, int32) (actionapi.HandlerStatus, error) {
	return c.status, nil
}

func (c *stubHTTPCaller) Invoke(_ context.Context, port int32, req actionapi.Request) error {
	if c.onInvoke != nil {
		return c.onInvoke(port, req)
	}
	return nil
}

func (c *stubHTTPCaller) Relay(context.Context, int32, string, string, string, []byte) (int, []byte, error) {
	return 200, nil, nil
}

func TestExecActionOrdersAfterHTTPAndPassesInputOnStdin(t *testing.T) {
	var events []string
	var eventsMu sync.Mutex
	recordEvent := func(ev string) {
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
	}

	httpCaller := &stubHTTPCaller{
		status: actionapi.HandlerStatus{APIVersion: actionapi.APIVersion, InstanceID: "egress-1", Ready: true},
		onInvoke: func(_ int32, req actionapi.Request) error {
			recordEvent("http:" + string(req.Operation))
			return nil
		},
	}
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			recordEvent("exec:runtime-init")
			return ExecResult{}
		},
	}

	handlers := []apiv1alpha2.ActionHandler{
		{Name: "egress", TargetHTTPPort: 18080, Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady}},
		runtimeInitHandler(),
	}
	manager, err := NewManager(handlers, httpCaller)
	require.NoError(t, err)
	manager.SetExecRunner(execRunner)
	manager.SetExecBackoff(time.Millisecond, 5*time.Millisecond)
	manager.probe(context.Background())

	att := attachment("sb-order")
	att.NetNSPath = "/run/netns/sb-order"
	// Shell metacharacters must pass verbatim via stdin and never reach argv.
	payload := `{"sandboxId":"sb-order","envs":{"EVIL":"$(touch /tmp/pwned); 'quote'\nline2"}}`

	_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{
		{Handler: "egress", Input: `{"denyAll":true}`},
		{Handler: "runtime-init", Input: payload},
	})
	require.NoError(t, err)
	require.Equal(t, 0, execRunner.count(), "hook-subscribed exec handler must wait for its hook")

	require.NoError(t, manager.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 2))
	require.Equal(t, 1, execRunner.count())
	require.Equal(t, []string{"http:SET_BINDING", "http:LIFECYCLE_HOOK", "exec:runtime-init"}, events)

	req := execRunner.last()
	require.Equal(t, "http://172.30.0.2:44772/internal/init", req.Command[len(req.Command)-1])
	require.Equal(t, payload, string(req.Stdin))

	statuses, appliedGen := manager.Statuses(att.SandboxUID)
	require.Equal(t, int64(1), appliedGen)
	require.Len(t, statuses, 2)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[1].State)

	// Relay must be rejected on exec handlers.
	_, _, relayErr := manager.RelayHandler(context.Background(), att.SandboxUID, "runtime-init", "POST", "/x", nil)
	require.ErrorContains(t, relayErr, "does not support HTTP relay")
}

func TestExecActionImmutabilityAllowsSiblingUpdatesAndRejectsInputChange(t *testing.T) {
	httpCaller := &stubHTTPCaller{
		status: actionapi.HandlerStatus{APIVersion: actionapi.APIVersion, InstanceID: "egress-1", Ready: true},
	}
	execRunner := &recordingExecRunner{}
	handlers := []apiv1alpha2.ActionHandler{
		{Name: "egress", TargetHTTPPort: 18080, Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady}},
		runtimeInitHandler(),
	}
	manager, err := NewManager(handlers, httpCaller)
	require.NoError(t, err)
	manager.SetExecRunner(execRunner)
	manager.probe(context.Background())

	att := attachment("sb-immut")
	_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{
		{Handler: "egress", Input: `{"v":1}`},
		{Handler: "runtime-init", Input: `{"sandboxId":"sb-immut"}`},
	})
	require.NoError(t, err)
	require.NoError(t, manager.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))
	require.Equal(t, 1, execRunner.count())

	// Updating sibling HTTP binding at generation 2 keeps exec Ready without re-running it.
	statuses, appliedGen, err := manager.Reconcile(context.Background(), att, 2, []DesiredInput{
		{Handler: "egress", Input: `{"v":2}`},
		{Handler: "runtime-init", Input: `{"sandboxId":"sb-immut"}`},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), appliedGen)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[1].State)
	require.Equal(t, 1, execRunner.count())

	// Mutating the exec binding input at generation 3 must be rejected.
	_, _, err = manager.Reconcile(context.Background(), att, 3, []DesiredInput{
		{Handler: "egress", Input: `{"v":2}`},
		{Handler: "runtime-init", Input: `{"sandboxId":"mutated"}`},
	})
	require.ErrorContains(t, err, "immutable")
	require.Equal(t, 1, execRunner.count())
}

func TestExecActionRetriesUntilSuccess(t *testing.T) {
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, attempt int, _ ExecRequest) ExecResult {
			if attempt <= 2 {
				return ExecResult{ExitCode: 7, Stderr: "curl: (7) Failed to connect", Err: errors.New("exit status 7")}
			}
			return ExecResult{ExitCode: 0, Stdout: `{"status":"initialized"}`}
		},
	}

	manager, err := NewManager([]apiv1alpha2.ActionHandler{runtimeInitHandler()}, nil)
	require.NoError(t, err)
	require.True(t, manager.Ready(), "exec-only manager is immediately ready without HTTP probes")
	manager.SetExecRunner(execRunner)
	manager.SetExecBackoff(time.Millisecond, 2*time.Millisecond)

	att := attachment("sb-retry")
	_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{{Handler: "runtime-init", Input: `{"sandboxId":"sb-retry"}`}})
	require.NoError(t, err)
	require.NoError(t, manager.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))

	require.Equal(t, 3, execRunner.count())
}

func TestExecActionTimingSummary(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failures  int
		deadline  time.Duration
		attempts  int
		execution int
		backoff   int
		outcome   string
	}{
		{name: "first success", attempts: 1, execution: 10, outcome: execResultSuccess},
		{name: "retried success", failures: 2, attempts: 3, execution: 30, backoff: 150, outcome: execResultSuccess},
		{name: "exhausted", failures: 3, attempts: 3, execution: 30, backoff: 150, outcome: execResultError},
		{name: "canceled during wait", failures: 3, deadline: 35 * time.Millisecond, attempts: 1, execution: 10, backoff: 25, outcome: execResultCanceled},
		{name: "canceled during exec", failures: 3, deadline: 5 * time.Millisecond, attempts: 1, execution: 5, outcome: execResultCanceled},
		{name: "already canceled", deadline: -time.Millisecond, outcome: execResultCanceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logging := klog.CaptureState()
				defer logging.Restore()
				var logs []string
				klog.SetLogger(funcr.NewJSON(func(line string) { logs = append(logs, line) }, funcr.Options{}))

				handler := runtimeInitHandler()
				handler.Name = "custom-init"
				handler.Exec.MaxRetries = 2
				manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
				require.NoError(t, err)
				runner := &recordingExecRunner{fn: func(ctx context.Context, attempt int, _ ExecRequest) ExecResult {
					select {
					case <-ctx.Done():
						return ExecResult{Err: ctx.Err(), ExitCode: -1}
					case <-time.After(10 * time.Millisecond):
					}
					if attempt <= tc.failures {
						return ExecResult{ExitCode: 7, Err: errors.New("exit status 7"), Stdout: "private-output", Stderr: "private-output"}
					}
					return ExecResult{Stdout: "private-output"}
				}}
				manager.SetExecRunner(runner)
				ctx := context.Background()
				if tc.deadline != 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
				}
				err = manager.runExecAction(ctx, nil, handler, execOpApply, string(actionapi.LifecycleHookDataPlaneReady),
					1, attachment("sb-timing"), "private-input", "private-header", []string{"private-argv"})
				if tc.outcome == execResultSuccess {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
				if tc.outcome == execResultCanceled {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
				require.Equal(t, tc.attempts, runner.count())
				summaries := 0
				for _, line := range logs {
					require.NotContains(t, line, "private-")
					var fields map[string]any
					require.NoError(t, json.Unmarshal([]byte(line), &fields))
					if fields["msg"] != "fastlet action exec finished" {
						continue
					}
					summaries++
					require.Equal(t, "sb-timing", fields["sandboxUID"])
					require.Equal(t, handler.Name, fields["handler"])
					require.Equal(t, tc.outcome, fields["outcome"])
					require.Equal(t, float64(tc.attempts), fields["attempts"])
					require.Equal(t, float64(tc.execution), fields["execDurationMs"])
					require.Equal(t, float64(tc.backoff), fields["backoffDurationMs"])
					require.Equal(t, float64(0), fields["preparationDurationMs"])
					require.Equal(t, float64(tc.execution+tc.backoff), fields["totalDurationMs"])
				}
				require.Equal(t, 1, summaries)
			})
		})
	}
}

func TestRuntimeInitRetryBudget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		handler    string
		retries    int32
		timeout    int32
		readyAfter time.Duration
		runTime    time.Duration
		firstRun   time.Duration
		cancelAt   time.Duration
		attempts   int
		elapsed    time.Duration
		wantErrors []string
	}{
		{name: "immediate success", retries: 10, timeout: 15, attempts: 1},
		{name: "short capped waits", retries: 10, timeout: 15, readyAfter: 325 * time.Millisecond, attempts: 5, elapsed: 350 * time.Millisecond},
		{name: "slow boot at fast window edge", retries: 10, timeout: 15, readyAfter: 5 * time.Second, attempts: 52, elapsed: 5050 * time.Millisecond},
		{name: "escalates backoff after 5s fast window", retries: 10, timeout: 15, readyAfter: 7 * time.Second, attempts: 56, elapsed: 7450 * time.Millisecond},
		{name: "ready near old worst case ceiling", retries: 10, timeout: 15, readyAfter: 170 * time.Second, attempts: 219, elapsed: 170450 * time.Millisecond},
		{name: "default budget expires", retries: 10, timeout: 15, readyAfter: 172 * time.Second, attempts: 220, elapsed: 171550 * time.Millisecond, wantErrors: []string{"retry budget exhausted after 2m51.55s", "exit=7"}},
		{name: "budget expires during wait", retries: 1, timeout: 1, readyAfter: 3 * time.Second, attempts: 21, elapsed: 2050 * time.Millisecond, wantErrors: []string{"retry budget exhausted after 2.05s", "exit=7"}},
		{name: "budget clips inflight execution", retries: 1, timeout: 1, readyAfter: 3 * time.Second, runTime: 700 * time.Millisecond, attempts: 3, elapsed: 2050 * time.Millisecond, wantErrors: []string{"retry budget exhausted after 2.05s", "exit=7"}},
		{name: "single attempt timeout still retries", retries: 10, timeout: 15, firstRun: 20 * time.Second, runTime: 10 * time.Millisecond, attempts: 2, elapsed: 15060 * time.Millisecond},
		{name: "zero retries remains one attempt", timeout: 15, readyAfter: time.Second, attempts: 1, wantErrors: []string{"exit=7"}},
		{name: "other handler retains exponential waits", handler: "custom-init", retries: 10, timeout: 15, readyAfter: 10 * time.Second, attempts: 11, elapsed: 6550 * time.Millisecond, wantErrors: []string{"attempt 11/11", "exit=7"}},
		{name: "caller cancels during wait", retries: 10, timeout: 15, readyAfter: time.Second, cancelAt: 35 * time.Millisecond, attempts: 1, elapsed: 35 * time.Millisecond},
		{name: "caller cancels during execution", retries: 10, timeout: 15, runTime: 10 * time.Millisecond, cancelAt: 5 * time.Millisecond, attempts: 1, elapsed: 5 * time.Millisecond},
		{name: "caller already canceled", retries: 10, timeout: 15, cancelAt: -time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logging := klog.CaptureState()
				defer logging.Restore()
				var logs []string
				klog.SetLogger(funcr.NewJSON(func(line string) { logs = append(logs, line) }, funcr.Options{}))

				handler := runtimeInitHandler()
				if tc.handler != "" {
					handler.Name = tc.handler
				}
				handler.Exec.MaxRetries = tc.retries
				handler.Exec.TimeoutSeconds = tc.timeout
				manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
				require.NoError(t, err)

				var notifyCount atomic.Int32
				manager.SetChangeNotifier(func(string) {
					notifyCount.Add(1)
				})

				started := time.Now()
				var starts []time.Duration
				forceSuccess := false
				runner := &recordingExecRunner{fn: func(ctx context.Context, attempt int, _ ExecRequest) ExecResult {
					starts = append(starts, time.Since(started))
					if forceSuccess {
						return ExecResult{}
					}
					duration := tc.runTime
					if attempt == 1 && tc.firstRun > 0 {
						duration = tc.firstRun
					}
					if duration > 0 {
						select {
						case <-ctx.Done():
							return ExecResult{ExitCode: -1, TimedOut: errors.Is(ctx.Err(), context.DeadlineExceeded), Err: ctx.Err()}
						case <-time.After(duration):
						}
					}
					if time.Since(started) < tc.readyAfter {
						return ExecResult{ExitCode: 7, Err: errors.New("private-error"), Stdout: "private-output", Stderr: "private-output"}
					}
					return ExecResult{}
				}}
				manager.SetExecRunner(runner)

				var failures []string
				manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
					failures = append(failures, message)
				})

				att := attachment("sb-budget")
				desired := []DesiredInput{{Handler: handler.Name, Input: "private-input", SensitiveInput: "private-header"}}
				_, _, err = manager.Reconcile(context.Background(), att, 1, desired)
				require.NoError(t, err)
				notifyCount.Store(0)

				ctx := context.Background()
				if tc.cancelAt != 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.cancelAt)
					defer cancel()
				}
				state := manager.getState(att.SandboxUID)
				checkpoint := HookCheckpoint{Name: actionapi.LifecycleHookDataPlaneReady, Sequence: 1}
				err = manager.invokeExecHook(ctx, state, handler, 1, att, checkpoint)
				synctest.Wait()

				require.Equal(t, tc.elapsed, time.Since(started))
				require.Equal(t, tc.attempts, runner.count())
				if tc.name == "short capped waits" {
					require.Equal(t, []time.Duration{
						0, 50 * time.Millisecond, 150 * time.Millisecond, 250 * time.Millisecond, 350 * time.Millisecond,
					}, starts)
				}
				if tc.name == "escalates backoff after 5s fast window" {
					require.Equal(t, []time.Duration{
						5050 * time.Millisecond,
						5250 * time.Millisecond,
						5650 * time.Millisecond,
						6450 * time.Millisecond,
						7450 * time.Millisecond,
					}, starts[51:])
				}
				if tc.name == "default budget expires" {
					// First failure + terminal budget exhaustion only, not per-attempt.
					require.Equal(t, int32(2), notifyCount.Load())
				}

				binding := state.bindings[handler.Name]
				switch {
				case tc.cancelAt != 0:
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Empty(t, failures)
					require.False(t, binding.terminalFailed)
					require.Equal(t, "private-header", binding.sensitiveInput)
					forceSuccess = true
					require.NoError(t, manager.invokeExecHook(context.Background(), state, handler, 1, att, checkpoint))
					synctest.Wait()
					require.Empty(t, binding.sensitiveInput)
				case len(tc.wantErrors) > 0:
					for _, want := range tc.wantErrors {
						require.ErrorContains(t, err, want)
					}
					require.Len(t, failures, 1)
					for _, want := range tc.wantErrors {
						require.Contains(t, failures[0], want)
					}
					require.NotContains(t, failures[0], "private-")
					require.True(t, binding.terminalFailed)
					require.Empty(t, binding.sensitiveInput)
					require.Empty(t, state.desired[0].SensitiveInput)
					require.Equal(t, string(apiv1alpha2.ActionFailed), binding.status.State)
					_, _, err = manager.Reconcile(context.Background(), att, 1, desired)
					require.Error(t, err)
					require.Equal(t, tc.attempts, runner.count())
					require.Len(t, failures, 1)
				default:
					require.NoError(t, err)
					require.Empty(t, failures)
					require.Empty(t, binding.sensitiveInput)
					require.Equal(t, string(apiv1alpha2.ActionReady), binding.status.State)
				}
				for _, line := range logs {
					require.NotContains(t, line, "private-")
					require.NotContains(t, line, `"maxAttempts":0`)
				}
			})
		})
	}
}

func TestRuntimeInitRetryBudgetWrapsLastOutputWhenNotSensitive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logging := klog.CaptureState()
		defer logging.Restore()
		var logs []string
		klog.SetLogger(funcr.NewJSON(func(line string) { logs = append(logs, line) }, funcr.Options{Verbosity: 2}))

		handler := runtimeInitHandler()
		handler.Exec.MaxRetries = 1
		handler.Exec.TimeoutSeconds = 1
		manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
		require.NoError(t, err)
		manager.SetExecRunner(&recordingExecRunner{fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			return ExecResult{ExitCode: 22, Stdout: `{"error":"bad init payload"}`, Err: errors.New("exit status 22")}
		}})

		var failures []string
		manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
			failures = append(failures, message)
		})

		att := attachment("sb-wrap-output")
		_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{{Handler: handler.Name, Input: `{}`}})
		require.NoError(t, err)
		err = manager.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1)
		synctest.Wait()

		require.ErrorContains(t, err, "retry budget exhausted after 2.05s")
		require.ErrorContains(t, err, "exit=22")
		require.ErrorContains(t, err, "bad init payload")
		require.Len(t, failures, 1)
		require.Contains(t, failures[0], "bad init payload")

		sawBudgetField := false
		for _, line := range logs {
			require.NotContains(t, line, `"maxAttempts":0`)
			if strings.Contains(line, `"retryBudgetMs":2050`) {
				sawBudgetField = true
			}
		}
		require.True(t, sawBudgetField, "V(2) logs in budget mode must report retryBudgetMs instead of maxAttempts=0")
	})
}

func TestRuntimeInitRetryBudgetPreemptedByDelete(t *testing.T) {
	t.Run("async RecordHook fast-failing loop preempted by Delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 10
			handler.Exec.TimeoutSeconds = 15
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			var failures atomic.Int32
			manager.SetTerminalFailureCallback(func(string, Attachment, string, string) {
				failures.Add(1)
			})
			runner := &recordingExecRunner{fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
				return ExecResult{ExitCode: 7, Err: errors.New("exit status 7")}
			}}
			manager.SetExecRunner(runner)

			att := attachment("sb-delete-fast")
			require.NoError(t, manager.RegisterDesired(att, 1, []DesiredInput{{
				Handler:        handler.Name,
				Input:          `{"sandboxId":"sb-delete-fast"}`,
				SensitiveInput: "secret",
			}}))
			require.NoError(t, manager.RecordHook(att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))

			// Let attempt 1 run and park in backoff sleep, then issue Delete with a 5s deadline.
			time.Sleep(10 * time.Millisecond)
			deleteStart := time.Now()
			deleteCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, manager.Delete(deleteCtx, att.SandboxUID))
			require.Less(t, time.Since(deleteStart), 100*time.Millisecond)
			synctest.Wait()

			require.Equal(t, 1, runner.count())
			require.Zero(t, failures.Load())
			require.Nil(t, manager.getState(att.SandboxUID))
		})
	})

	t.Run("in-flight slow attempt preempted by Delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 10
			handler.Exec.TimeoutSeconds = 15
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			attemptStarted := make(chan struct{})
			runner := &recordingExecRunner{fn: func(ctx context.Context, _ int, _ ExecRequest) ExecResult {
				close(attemptStarted)
				select {
				case <-ctx.Done():
					return ExecResult{ExitCode: -1, Err: ctx.Err()}
				case <-time.After(10 * time.Second):
					return ExecResult{}
				}
			}}
			manager.SetExecRunner(runner)

			att := attachment("sb-delete-inflight")
			att.FastletPodUID = "pod-1"
			att.InstanceGeneration = 1
			att.AssignmentAttempt = 1
			att.RouteGeneration = 1
			require.NoError(t, manager.RegisterDesired(att, 1, []DesiredInput{{
				Handler:        handler.Name,
				Input:          `{"sandboxId":"sb-delete-inflight"}`,
				SensitiveInput: "secret",
			}}))
			require.NoError(t, manager.RecordHook(att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))
			<-attemptStarted

			deleteStart := time.Now()
			deleteCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, manager.Delete(deleteCtx, att.SandboxUID))
			require.Less(t, time.Since(deleteStart), 100*time.Millisecond)
			synctest.Wait()

			require.Equal(t, 1, runner.count())
			require.Nil(t, manager.getState(att.SandboxUID))
		})
	})

	t.Run("canceled Delete does not preempt or wedge active runtime-init", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 10
			handler.Exec.TimeoutSeconds = 15
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			attemptStarted := make(chan struct{})
			releaseAttempt := make(chan struct{})
			runner := &recordingExecRunner{fn: func(ctx context.Context, _ int, _ ExecRequest) ExecResult {
				close(attemptStarted)
				select {
				case <-ctx.Done():
					return ExecResult{ExitCode: -1, Err: ctx.Err()}
				case <-releaseAttempt:
					return ExecResult{}
				}
			}}
			manager.SetExecRunner(runner)

			att := attachment("sb-canceled-delete")
			require.NoError(t, manager.RegisterDesired(att, 1, []DesiredInput{{
				Handler:        handler.Name,
				Input:          `{}`,
				SensitiveInput: "keep-secret",
			}}))
			require.NoError(t, manager.RecordHook(att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))
			<-attemptStarted

			canceledCtx, cancel := context.WithCancel(context.Background())
			cancel()
			require.ErrorIs(t, manager.Delete(canceledCtx, att.SandboxUID), context.Canceled)

			close(releaseAttempt)
			synctest.Wait()

			statuses, appliedGen := manager.Statuses(att.SandboxUID)
			require.Equal(t, int64(1), appliedGen)
			require.Len(t, statuses, 1)
			require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
		})
	})
}

func TestRuntimeInitRetryBudgetStopsOnObsoleteRevision(t *testing.T) {
	t.Run("attachment replaced during retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 10
			handler.Exec.TimeoutSeconds = 15
			handler.Exec.Command = []string{
				"/usr/bin/curl", "-fsS",
				"-H", "@{{.Sensitive.File}}",
				"http://{{.Attachment.Network.IP}}:44772/internal/init",
			}
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			att1 := attachment("sb-replace")
			att1.ID = "att-1"
			att1.IP = "172.30.0.10"
			att1.InstanceGeneration = 1
			att1.RuntimeInstanceID = "rt-1"

			att2 := att1
			att2.ID = "att-2"
			att2.IP = "172.30.0.20"
			att2.InstanceGeneration = 2
			att2.RuntimeInstanceID = "rt-2"

			var failures []string
			manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
				failures = append(failures, message)
			})

			var observedSecrets []string
			var observedURLs []string
			runner := &recordingExecRunner{fn: func(_ context.Context, _ int, req ExecRequest) ExecResult {
				url := req.Command[len(req.Command)-1]
				observedURLs = append(observedURLs, url)
				secretPath := strings.TrimPrefix(req.Command[3], "@")
				raw, readErr := os.ReadFile(secretPath)
				require.NoError(t, readErr)
				observedSecrets = append(observedSecrets, string(raw))
				if strings.Contains(url, att1.IP) {
					require.NoError(t, manager.RegisterDesired(att2, 1, []DesiredInput{{
						Handler:        handler.Name,
						Input:          `{"sandboxId":"sb-replace"}`,
						SensitiveInput: "new-secret",
					}}))
					return ExecResult{ExitCode: 7, Err: errors.New("exit status 7")}
				}
				return ExecResult{}
			}}
			manager.SetExecRunner(runner)

			_, _, err = manager.Reconcile(context.Background(), att1, 1, []DesiredInput{{
				Handler:        handler.Name,
				Input:          `{"sandboxId":"sb-replace"}`,
				SensitiveInput: "old-secret",
			}})
			require.NoError(t, err)

			started := time.Now()
			err = manager.ReachHook(context.Background(), att1.SandboxUID, att1, actionapi.LifecycleHookDataPlaneReady, 1)
			synctest.Wait()
			require.ErrorIs(t, err, errExecRevisionObsolete)
			require.Equal(t, time.Duration(0), time.Since(started))
			require.Equal(t, 1, runner.count())
			require.Empty(t, failures)

			state := manager.getState(att1.SandboxUID)
			state.mu.RLock()
			require.False(t, state.bindings[handler.Name].terminalFailed)
			require.Equal(t, "new-secret", state.bindings[handler.Name].sensitiveInput)
			require.Equal(t, "new-secret", state.desired[0].SensitiveInput)
			state.mu.RUnlock()

			require.NoError(t, manager.ReachHook(context.Background(), att2.SandboxUID, att2, actionapi.LifecycleHookDataPlaneReady, 1))
			synctest.Wait()
			require.Equal(t, 2, runner.count())
			require.Equal(t, []string{
				"http://172.30.0.10:44772/internal/init",
				"http://172.30.0.20:44772/internal/init",
			}, observedURLs)
			require.Equal(t, []string{"old-secret", "new-secret"}, observedSecrets)
			require.Empty(t, failures)

			state.mu.RLock()
			require.Equal(t, string(apiv1alpha2.ActionReady), state.bindings[handler.Name].status.State)
			require.Empty(t, state.bindings[handler.Name].sensitiveInput)
			require.Empty(t, state.desired[0].SensitiveInput)
			state.mu.RUnlock()
		})
	})

	t.Run("generation advanced during wait preempts immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 10
			handler.Exec.TimeoutSeconds = 15
			handler.Exec.Command = []string{
				"/usr/bin/curl", "-fsS",
				"--gen={{.Revision.SpecGeneration}}",
				"-H", "@{{.Sensitive.File}}",
				"http://{{.Attachment.Network.IP}}:44772/internal/init",
			}
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			att := attachment("sb-gen")
			var failures []string
			manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
				failures = append(failures, message)
			})

			var observedGens []string
			var observedSecrets []string
			firstAttemptDone := make(chan struct{})
			runner := &recordingExecRunner{fn: func(_ context.Context, _ int, req ExecRequest) ExecResult {
				genFlag := req.Command[2]
				observedGens = append(observedGens, genFlag)
				secretPath := strings.TrimPrefix(req.Command[4], "@")
				raw, readErr := os.ReadFile(secretPath)
				require.NoError(t, readErr)
				observedSecrets = append(observedSecrets, string(raw))
				if genFlag == "--gen=1" {
					close(firstAttemptDone)
					return ExecResult{ExitCode: 7, Err: errors.New("exit status 7")}
				}
				return ExecResult{}
			}}
			manager.SetExecRunner(runner)

			_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{{
				Handler:        handler.Name,
				Input:          `{"sandboxId":"sb-gen"}`,
				SensitiveInput: "gen-secret",
			}})
			require.NoError(t, err)

			started := time.Now()
			hookErrCh := make(chan error, 1)
			go func() {
				hookErrCh <- manager.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1)
			}()
			<-firstAttemptDone
			time.Sleep(25 * time.Millisecond)
			require.NoError(t, manager.RegisterDesired(att, 2, []DesiredInput{{
				Handler: handler.Name,
				Input:   `{"sandboxId":"sb-gen"}`,
			}}))

			err = <-hookErrCh
			require.Equal(t, 25*time.Millisecond, time.Since(started), "generation change must wake backoff wait immediately")
			synctest.Wait()
			require.ErrorIs(t, err, errExecRevisionObsolete)
			require.Empty(t, failures)
			require.Equal(t, []string{"--gen=1", "--gen=2"}, observedGens)
			require.Equal(t, []string{"gen-secret", "gen-secret"}, observedSecrets)

			state := manager.getState(att.SandboxUID)
			state.mu.RLock()
			require.Equal(t, string(apiv1alpha2.ActionReady), state.bindings[handler.Name].status.State)
			require.False(t, state.bindings[handler.Name].terminalFailed)
			require.Empty(t, state.bindings[handler.Name].sensitiveInput)
			require.Empty(t, state.desired[0].SensitiveInput)
			state.mu.RUnlock()
		})
	})

	t.Run("attachment replaced at budget expiry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 1
			handler.Exec.TimeoutSeconds = 1
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			att1 := attachment("sb-expire-replace")
			att1.ID = "att-1"
			att1.InstanceGeneration = 1
			att1.RuntimeInstanceID = "rt-1"

			att2 := att1
			att2.ID = "att-2"
			att2.IP = "172.30.0.22"
			att2.InstanceGeneration = 2
			att2.RuntimeInstanceID = "rt-2"

			var failures []string
			manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
				failures = append(failures, message)
			})

			runner := &recordingExecRunner{fn: func(ctx context.Context, _ int, _ ExecRequest) ExecResult {
				select {
				case <-ctx.Done():
					require.NoError(t, manager.RegisterDesired(att2, 1, []DesiredInput{{
						Handler:        handler.Name,
						Input:          `{"sandboxId":"sb-expire-replace"}`,
						SensitiveInput: "replacement-secret",
					}}))
					return ExecResult{ExitCode: -1, TimedOut: true, Err: ctx.Err()}
				case <-time.After(700 * time.Millisecond):
					return ExecResult{ExitCode: 7, Err: errors.New("exit status 7")}
				}
			}}
			manager.SetExecRunner(runner)

			_, _, err = manager.Reconcile(context.Background(), att1, 1, []DesiredInput{{
				Handler:        handler.Name,
				Input:          `{"sandboxId":"sb-expire-replace"}`,
				SensitiveInput: "old-secret",
			}})
			require.NoError(t, err)

			err = manager.ReachHook(context.Background(), att1.SandboxUID, att1, actionapi.LifecycleHookDataPlaneReady, 1)
			synctest.Wait()
			require.ErrorIs(t, err, errExecRevisionObsolete)
			require.Equal(t, 3, runner.count())
			require.Empty(t, failures)

			state := manager.getState(att1.SandboxUID)
			state.mu.RLock()
			require.False(t, state.bindings[handler.Name].terminalFailed)
			require.Equal(t, "replacement-secret", state.bindings[handler.Name].sensitiveInput)
			require.Equal(t, "replacement-secret", state.desired[0].SensitiveInput)
			state.mu.RUnlock()
		})
	})

	t.Run("setExecBinding discards result when attachment field changes during execution", func(t *testing.T) {
		handler := runtimeInitHandler()
		handler.Hooks = nil
		handler.Exec.MaxRetries = 0
		manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
		require.NoError(t, err)

		att1 := attachment("sb-set-obsolete")
		att1.IP = "172.30.0.10"
		att2 := att1
		att2.IP = "172.30.0.99"

		var state *sandboxState
		runner := &recordingExecRunner{fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			// Mutate attachment IP while keeping the same attachment ID so only
			// whole-struct attachment comparison detects the stale execution.
			state.mu.Lock()
			state.attachment = att2
			state.mu.Unlock()
			return ExecResult{}
		}}
		manager.SetExecRunner(runner)

		var errCreate error
		state, errCreate = manager.getOrCreateState(att1)
		require.NoError(t, errCreate)
		desired := []DesiredInput{{Handler: handler.Name, Input: `{}`, SensitiveInput: "keep-secret"}}
		canonical, sig, err := manager.validateDesired(desired)
		require.NoError(t, err)
		require.NoError(t, manager.registerDesired(state, att1, 1, canonical, sig))

		input := `{}`
		err = manager.setExecBinding(context.Background(), state, handler, 1, att1, &input, "keep-secret", canonical[0].Digest, false)
		require.ErrorContains(t, err, "obsolete Sandbox revision")

		state.mu.RLock()
		require.Equal(t, string(apiv1alpha2.ActionPending), state.bindings[handler.Name].status.State)
		require.Equal(t, "keep-secret", state.desired[0].SensitiveInput)
		state.mu.RUnlock()
	})
}

func TestRuntimeInitRetryBudgetFirstCancellationCause(t *testing.T) {
	t.Run("budget expires before parent cancels during unwind", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logging := klog.CaptureState()
			defer logging.Restore()
			var logs []string
			klog.SetLogger(funcr.NewJSON(func(line string) { logs = append(logs, line) }, funcr.Options{}))

			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 1
			handler.Exec.TimeoutSeconds = 1
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			parentCtx, parentCancel := context.WithCancel(context.Background())
			defer parentCancel()

			var failures []string
			manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
				failures = append(failures, message)
			})

			runner := &recordingExecRunner{fn: func(ctx context.Context, _ int, _ ExecRequest) ExecResult {
				select {
				case <-ctx.Done():
					parentCancel()
					time.Sleep(10 * time.Millisecond)
					return ExecResult{ExitCode: -1, TimedOut: true, Err: ctx.Err()}
				case <-time.After(700 * time.Millisecond):
					return ExecResult{ExitCode: 7, Err: errors.New("exit status 7")}
				}
			}}
			manager.SetExecRunner(runner)

			att := attachment("sb-budget-first")
			desired := []DesiredInput{{Handler: handler.Name, Input: "{}", SensitiveInput: "private-header"}}
			_, _, err = manager.Reconcile(context.Background(), att, 1, desired)
			require.NoError(t, err)

			state := manager.getState(att.SandboxUID)
			checkpoint := HookCheckpoint{Name: actionapi.LifecycleHookDataPlaneReady, Sequence: 1}
			err = manager.invokeExecHook(parentCtx, state, handler, 1, att, checkpoint)
			synctest.Wait()

			require.ErrorContains(t, err, "retry budget exhausted after 2.05s")
			require.ErrorContains(t, err, "exit=7")
			require.Equal(t, 3, runner.count())
			require.Len(t, failures, 1)
			binding := state.bindings[handler.Name]
			require.True(t, binding.terminalFailed)
			require.Empty(t, binding.sensitiveInput)
			require.Empty(t, state.desired[0].SensitiveInput)
			require.Equal(t, string(apiv1alpha2.ActionFailed), binding.status.State)

			_, _, err = manager.Reconcile(context.Background(), att, 1, desired)
			require.Error(t, err)
			require.Equal(t, 3, runner.count())

			summaries := 0
			for _, line := range logs {
				var fields map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &fields))
				if fields["msg"] != "fastlet action exec finished" {
					continue
				}
				summaries++
				require.Equal(t, execResultError, fields["outcome"])
			}
			require.Equal(t, 1, summaries)
		})
	})

	t.Run("parent cancels before budget expires even if unwind passes deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logging := klog.CaptureState()
			defer logging.Restore()
			var logs []string
			klog.SetLogger(funcr.NewJSON(func(line string) { logs = append(logs, line) }, funcr.Options{}))

			handler := runtimeInitHandler()
			handler.Exec.MaxRetries = 1
			handler.Exec.TimeoutSeconds = 1
			manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
			require.NoError(t, err)

			parentCtx, parentCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer parentCancel()

			var failures []string
			manager.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
				failures = append(failures, message)
			})

			forceSuccess := false
			runner := &recordingExecRunner{fn: func(ctx context.Context, _ int, _ ExecRequest) ExecResult {
				if forceSuccess {
					return ExecResult{}
				}
				<-ctx.Done()
				// Unwind past the 2.05s retry budget after parent cancellation.
				time.Sleep(2100 * time.Millisecond)
				return ExecResult{ExitCode: -1, Err: ctx.Err()}
			}}
			manager.SetExecRunner(runner)

			att := attachment("sb-parent-first")
			desired := []DesiredInput{{Handler: handler.Name, Input: "{}", SensitiveInput: "private-header"}}
			_, _, err = manager.Reconcile(context.Background(), att, 1, desired)
			require.NoError(t, err)

			state := manager.getState(att.SandboxUID)
			checkpoint := HookCheckpoint{Name: actionapi.LifecycleHookDataPlaneReady, Sequence: 1}
			err = manager.invokeExecHook(parentCtx, state, handler, 1, att, checkpoint)
			synctest.Wait()

			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, 1, runner.count())
			require.Empty(t, failures)
			binding := state.bindings[handler.Name]
			require.False(t, binding.terminalFailed)
			require.Equal(t, "private-header", binding.sensitiveInput)
			require.Equal(t, "private-header", state.desired[0].SensitiveInput)

			summaries := 0
			for _, line := range logs {
				var fields map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &fields))
				if fields["msg"] != "fastlet action exec finished" {
					continue
				}
				summaries++
				require.Equal(t, execResultCanceled, fields["outcome"])
			}
			require.Equal(t, 1, summaries)

			forceSuccess = true
			require.NoError(t, manager.invokeExecHook(context.Background(), state, handler, 1, att, checkpoint))
			synctest.Wait()
			require.Equal(t, string(apiv1alpha2.ActionReady), binding.status.State)
			require.Empty(t, binding.sensitiveInput)
		})
	})
}

func TestExecActionExhaustedRetriesFailSandboxTriggersCallback(t *testing.T) {
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			return ExecResult{ExitCode: 22, Stdout: `{"error":"invalid token hash"}`, Err: errors.New("exit status 22")}
		},
	}
	handler := runtimeInitHandler()
	handler.Name = "custom-init"
	handler.Exec.MaxRetries = 1
	manager, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	manager.SetExecRunner(execRunner)
	manager.SetExecBackoff(time.Millisecond, 2*time.Millisecond)

	failCh := make(chan string, 1)
	manager.SetTerminalFailureCallback(func(sandboxUID string, _ Attachment, handlerName, message string) {
		failCh <- sandboxUID + ":" + handlerName + ":" + message
	})

	att := attachment("sb-fail-22")
	_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{{Handler: handler.Name, Input: `{}`}})
	require.NoError(t, err)
	err = manager.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1)
	require.ErrorContains(t, err, "exit=22")
	require.Equal(t, 2, execRunner.count(), "must stop after 1 + maxRetries attempts")

	select {
	case msg := <-failCh:
		require.Contains(t, msg, "sb-fail-22:custom-init:")
		require.Contains(t, msg, "invalid token hash")
	case <-time.After(2 * time.Second):
		t.Fatal("expected FailSandbox terminal failure callback")
	}

	// Subsequent converge must not re-run a terminally failed exec binding.
	_, _, err = manager.Reconcile(context.Background(), att, 1, []DesiredInput{{Handler: handler.Name, Input: `{}`}})
	require.Error(t, err)
	require.Equal(t, 2, execRunner.count())
}

func TestExecActionSkipOnRestoreAndRecovery(t *testing.T) {
	var runs atomic.Int32
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			runs.Add(1)
			return ExecResult{}
		},
	}

	handler := runtimeInitHandler()
	handler.Exec.MaxRetries = 0
	mgr, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	mgr.SetExecRunner(execRunner)

	// 1. Pause -> Resume (Restored=true) skips execution.
	restoredAtt := attachment("sb-restored")
	restoredAtt.Restored = true
	_, _, err = mgr.Reconcile(context.Background(), restoredAtt, 1, []DesiredInput{{Handler: "runtime-init", Input: `{}`}})
	require.NoError(t, err)
	require.NoError(t, mgr.ReachHook(context.Background(), restoredAtt.SandboxUID, restoredAtt, actionapi.LifecycleHookDataPlaneReady, 1))
	require.Equal(t, int32(0), runs.Load())

	statuses, _ := mgr.Statuses(restoredAtt.SandboxUID)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	require.Contains(t, statuses[0].Message, "skipped on checkpoint restore")

	// 2. In-place Fastlet restart (Recovered=true) skips execution without disk state.
	recoveredAtt := attachment("sb-recovered")
	recoveredAtt.Recovered = true
	_, _, err = mgr.Reconcile(context.Background(), recoveredAtt, 1, []DesiredInput{{Handler: "runtime-init", Input: `{}`}})
	require.NoError(t, err)
	require.NoError(t, mgr.ReachHook(context.Background(), recoveredAtt.SandboxUID, recoveredAtt, actionapi.LifecycleHookDataPlaneReady, 1))
	require.Equal(t, int32(0), runs.Load())

	statuses, _ = mgr.Statuses(recoveredAtt.SandboxUID)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	require.Contains(t, statuses[0].Message, "skipped on Fastlet recovery")
}

func TestOSExecRunnerDirectExecveAndProcessGroupTimeout(t *testing.T) {
	runner := OSExecRunner{}
	res := runner.Run(context.Background(), ExecRequest{
		Command: []string{"/bin/cat"},
		Stdin:   []byte(`{"hello":"$(not_executed)"}`),
	})
	require.NoError(t, res.Err)
	require.Equal(t, 0, res.ExitCode)
	require.Equal(t, `{"hello":"$(not_executed)"}`, res.Stdout)

	// Verify a background descendant inheriting stdout does not hang timeout.
	timeoutCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	timedOut := runner.Run(timeoutCtx, ExecRequest{
		Command: []string{"/bin/sh", "-c", "sleep 30 & wait"},
	})
	require.Error(t, timedOut.Err)
	require.True(t, timedOut.TimedOut)
	require.Equal(t, -1, timedOut.ExitCode)
	require.Less(t, time.Since(started), 3*time.Second)
}

func TestExecActionSensitiveFileMaterializedAndCleanedUp(t *testing.T) {
	handler := runtimeInitHandler()
	handler.Exec.Command = []string{
		"/usr/bin/curl", "-fsS",
		"-H", "@{{.Sensitive.File}}",
		"--data-binary", "@-",
		"http://{{.Attachment.Network.IP}}:44772/internal/init",
	}

	var observedPath string
	var observedContent string
	var observedMode os.FileMode
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, _ int, req ExecRequest) ExecResult {
			for _, arg := range req.Command {
				if strings.HasPrefix(arg, "@") && arg != "@-" {
					observedPath = strings.TrimPrefix(arg, "@")
					info, err := os.Stat(observedPath)
					require.NoError(t, err)
					observedMode = info.Mode().Perm()
					raw, err := os.ReadFile(observedPath)
					require.NoError(t, err)
					observedContent = string(raw)
				}
			}
			return ExecResult{}
		},
	}

	mgr, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	mgr.SetExecRunner(execRunner)

	att := attachment("sb-sensitive")
	secretHeader := "X-EXECD-ACCESS-TOKEN: per-sandbox-secret-123\n"
	_, _, err = mgr.Reconcile(context.Background(), att, 1, []DesiredInput{{
		Handler:        "runtime-init",
		Input:          `{"sandboxId":"sb-sensitive"}`,
		SensitiveInput: secretHeader,
	}})
	require.NoError(t, err)
	require.NoError(t, mgr.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))

	require.NotEmpty(t, observedPath)
	require.Equal(t, os.FileMode(0o600), observedMode)
	require.Equal(t, secretHeader, observedContent)
	// Temp file must be removed immediately after execution.
	_, statErr := os.Stat(observedPath)
	require.True(t, os.IsNotExist(statErr))
	// Secret must be cleared from both binding and state.desired in Fastlet memory.
	state := mgr.getState(att.SandboxUID)
	state.mu.RLock()
	require.Empty(t, state.bindings["runtime-init"].sensitiveInput)
	for _, d := range state.desired {
		require.Empty(t, d.SensitiveInput)
	}
	state.mu.RUnlock()

	// Parked cold-boot (IP == "") must preserve unconsumed SensitiveInput across
	// a ReconcileBindings call with SensitiveInput == "" until the IP attaches.
	observedPath, observedContent = "", ""
	parked := attachment("sb-parked-sensitive")
	parked.IP = ""
	require.NoError(t, mgr.RegisterDesired(parked, 1, []DesiredInput{{
		Handler:        "runtime-init",
		Input:          `{"sandboxId":"sb-parked-sensitive"}`,
		SensitiveInput: "X-EXECD-ACCESS-TOKEN: parked-secret\n",
	}}))
	// Re-register at generation 2 with empty SensitiveInput while still unattached.
	_, _, err = mgr.Reconcile(context.Background(), parked, 2, []DesiredInput{{
		Handler: "runtime-init",
		Input:   `{"sandboxId":"sb-parked-sensitive"}`,
	}})
	require.NoError(t, err)
	// Now network attaches and hook fires: preserved secret must be delivered.
	parked.IP = "172.30.0.2"
	_, _, err = mgr.Reconcile(context.Background(), parked, 2, []DesiredInput{{
		Handler: "runtime-init",
		Input:   `{"sandboxId":"sb-parked-sensitive"}`,
	}})
	require.NoError(t, err)
	require.NoError(t, mgr.ReachHook(context.Background(), parked.SandboxUID, parked, actionapi.LifecycleHookDataPlaneReady, 1))
	require.Equal(t, "X-EXECD-ACCESS-TOKEN: parked-secret\n", observedContent)
	parkedState := mgr.getState(parked.SandboxUID)
	parkedState.mu.RLock()
	require.Empty(t, parkedState.bindings["runtime-init"].sensitiveInput)
	for _, d := range parkedState.desired {
		require.Empty(t, d.SensitiveInput)
	}
	parkedState.mu.RUnlock()

	// Empty sensitive_input still creates an empty 0600 file and cleans it up.
	observedPath, observedContent = "", "sentinel"
	attEmpty := attachment("sb-sensitive-empty")
	_, _, err = mgr.Reconcile(context.Background(), attEmpty, 1, []DesiredInput{{
		Handler: "runtime-init",
		Input:   `{"sandboxId":"sb-sensitive-empty"}`,
	}})
	require.NoError(t, err)
	require.NoError(t, mgr.ReachHook(context.Background(), attEmpty.SandboxUID, attEmpty, actionapi.LifecycleHookDataPlaneReady, 1))
	require.NotEmpty(t, observedPath)
	require.Empty(t, observedContent)
	_, statErr = os.Stat(observedPath)
	require.True(t, os.IsNotExist(statErr))
}

func TestExecActionCallerCancelDoesNotTriggerFailSandbox(t *testing.T) {
	handler := runtimeInitHandler()
	handler.Hooks = nil
	handler.Exec.MaxRetries = 0
	started := make(chan struct{})
	var attempts atomic.Int32
	execRunner := &recordingExecRunner{
		fn: func(ctx context.Context, _ int, _ ExecRequest) ExecResult {
			if attempts.Add(1) == 1 {
				close(started)
				<-ctx.Done()
				return ExecResult{ExitCode: -1, Err: ctx.Err()}
			}
			return ExecResult{ExitCode: 0}
		},
	}

	mgr, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	mgr.SetExecRunner(execRunner)

	var terminalFired atomic.Bool
	mgr.SetTerminalFailureCallback(func(string, Attachment, string, string) {
		terminalFired.Store(true)
	})

	att := attachment("sb-caller-cancel")
	desired := []DesiredInput{{
		Handler:        "runtime-init",
		Input:          `{"sandboxId":"sb-caller-cancel"}`,
		SensitiveInput: "X-Token: keep-me\n",
	}}

	cancelCtx, cancel := context.WithCancel(context.Background())
	go func() {
		<-started
		cancel()
	}()
	_, _, err = mgr.Reconcile(cancelCtx, att, 1, desired)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, terminalFired.Load(), "caller cancellation must not trigger FailSandbox")

	// Subsequent reconcile with a fresh context must resume and succeed.
	_, _, err = mgr.Reconcile(context.Background(), att, 1, desired)
	require.NoError(t, err)
	require.False(t, terminalFired.Load())
	statuses, _ := mgr.Statuses(att.SandboxUID)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
}

func TestExecActionSensitiveFailureRedactsOutput(t *testing.T) {
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			return ExecResult{
				ExitCode: 22,
				Stdout:   "leaked-token-stdout-999",
				Stderr:   "leaked-token-stderr-999",
				Err:      errors.New("exit status 22"),
			}
		},
	}

	handler := runtimeInitHandler()
	handler.Exec.MaxRetries = 0
	mgr, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	mgr.SetExecRunner(execRunner)

	failCh := make(chan string, 1)
	mgr.SetTerminalFailureCallback(func(_ string, _ Attachment, _ string, message string) {
		failCh <- message
	})

	att := attachment("sb-sensitive-redact")
	_, _, err = mgr.Reconcile(context.Background(), att, 1, []DesiredInput{{
		Handler:        "runtime-init",
		Input:          `{"sandboxId":"sb-sensitive-redact"}`,
		SensitiveInput: "X-Token: leaked-token-999\n",
	}})
	require.NoError(t, err)
	err = mgr.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1)
	require.ErrorContains(t, err, "exit=22")
	require.NotContains(t, err.Error(), "leaked-token")

	statuses, _ := mgr.Statuses(att.SandboxUID)
	require.NotContains(t, statuses[0].Message, "leaked-token")

	select {
	case msg := <-failCh:
		require.Contains(t, msg, "exit=22")
		require.NotContains(t, msg, "leaked-token")
	case <-time.After(2 * time.Second):
		t.Fatal("expected FailSandbox callback")
	}
}

func TestExecActionSensitiveInputPersistsAcrossMultipleHooks(t *testing.T) {
	var observed []string
	execRunner := &recordingExecRunner{
		fn: func(_ context.Context, _ int, req ExecRequest) ExecResult {
			for _, arg := range req.Command {
				if strings.HasPrefix(arg, "@") {
					raw, err := os.ReadFile(strings.TrimPrefix(arg, "@"))
					if err != nil {
						return ExecResult{ExitCode: 1, Err: err}
					}
					observed = append(observed, string(raw))
				}
			}
			return ExecResult{ExitCode: 0}
		},
	}

	handler := runtimeInitHandler()
	handler.Hooks = []apiv1alpha2.LifecycleHook{
		apiv1alpha2.LifecycleHookRuntimeReady,
		apiv1alpha2.LifecycleHookDataPlaneReady,
	}
	handler.Exec.Command = []string{"/usr/bin/curl", "-H", "@{{.Sensitive.File}}", "http://{{.Attachment.Network.IP}}:44772/internal/init"}
	mgr, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	mgr.SetExecRunner(execRunner)

	const secret = "X-EXECD-ACCESS-TOKEN: multi-hook-secret\n"
	att := attachment("sb-multi-hook-sensitive")
	_, _, err = mgr.Reconcile(context.Background(), att, 1, []DesiredInput{{
		Handler:        "runtime-init",
		Input:          `{"sandboxId":"sb-multi-hook-sensitive"}`,
		SensitiveInput: secret,
	}})
	require.NoError(t, err)

	// First subscribed hook must receive the credential and keep it in memory
	// for the remaining subscribed hook.
	require.NoError(t, mgr.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookRuntimeReady, 1))
	require.Equal(t, []string{secret}, observed)

	state := mgr.getState(att.SandboxUID)
	state.mu.RLock()
	require.Equal(t, secret, state.bindings["runtime-init"].sensitiveInput)
	require.Equal(t, secret, state.desired[0].SensitiveInput)
	state.mu.RUnlock()

	// Second (last) subscribed hook must also receive the credential and clear
	// it from Fastlet memory once complete.
	require.NoError(t, mgr.ReachHook(context.Background(), att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 2))
	require.Equal(t, []string{secret, secret}, observed)

	state.mu.RLock()
	require.Empty(t, state.bindings["runtime-init"].sensitiveInput)
	for _, d := range state.desired {
		require.Empty(t, d.SensitiveInput)
	}
	state.mu.RUnlock()
	statuses, _ := mgr.Statuses(att.SandboxUID)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
}

func TestRunExecActionEmitsSpanWithLowCardinalityAttributes(t *testing.T) {
	spans := observabilitytest.Install(t)
	handler := runtimeInitHandler()
	handler.Exec.Command = []string{"/usr/bin/curl", "-H", "@{{.Sensitive.File}}", "http://{{.Attachment.Network.IP}}:44772/internal/init"}
	mgr, err := NewManager([]apiv1alpha2.ActionHandler{handler}, nil)
	require.NoError(t, err)
	mgr.SetExecBackoff(time.Millisecond, 2*time.Millisecond)
	mgr.SetExecRunner(&recordingExecRunner{
		fn: func(_ context.Context, attempt int, _ ExecRequest) ExecResult {
			if attempt == 1 {
				return ExecResult{ExitCode: 7, Stderr: "connect refused", Err: errors.New("exit status 7")}
			}
			return ExecResult{ExitCode: 0}
		},
	})

	const (
		stdinPayload = `{"sandboxId":"sb-trace","note":"do-not-export"}`
		secretToken  = "X-EXECD-ACCESS-TOKEN: trace-secret-value\n"
	)
	att := attachment("sb-trace")
	_, _, err = mgr.Reconcile(t.Context(), att, 1, []DesiredInput{{
		Handler:        "runtime-init",
		Input:          stdinPayload,
		SensitiveInput: secretToken,
	}})
	require.NoError(t, err)

	ctx, caller := observability.Start(t.Context(), "fastlet.create Sandbox")
	require.NoError(t, mgr.ReachHook(ctx, att.SandboxUID, att, actionapi.LifecycleHookDataPlaneReady, 1))
	caller.End()

	execSpans := spans.Named("action.handler.exec")
	require.Len(t, execSpans, 1)
	span := execSpans[0]
	require.Equal(t, oteltrace.SpanKindInternal, span.SpanKind())
	require.Equal(t, caller.SpanContext().TraceID(), span.SpanContext().TraceID())
	require.Equal(t, caller.SpanContext().SpanID(), span.Parent().SpanID())
	require.Equal(t, codes.Unset, span.Status().Code)

	mode, ok := observabilitytest.Attribute(span, "fast_sandbox.action_mode")
	require.True(t, ok)
	require.Equal(t, "exec", mode)
	name, ok := observabilitytest.Attribute(span, "fast_sandbox.action_handler")
	require.True(t, ok)
	require.Equal(t, "runtime-init", name)
	op, ok := observabilitytest.Attribute(span, "fast_sandbox.action_operation")
	require.True(t, ok)
	require.Equal(t, execOpApply, op)
	hook, ok := observabilitytest.Attribute(span, "fast_sandbox.action_hook")
	require.True(t, ok)
	require.Equal(t, string(actionapi.LifecycleHookDataPlaneReady), hook)
	outcome, ok := observabilitytest.Attribute(span, "fast_sandbox.action_outcome")
	require.True(t, ok)
	require.Equal(t, execResultSuccess, outcome)
	attempts, ok := observabilitytest.IntAttribute(span, "fast_sandbox.action_attempts")
	require.True(t, ok)
	require.Equal(t, int64(2), attempts)
	for _, key := range []string{
		"fast_sandbox.action_preparation_ms",
		"fast_sandbox.action_exec_ms",
		"fast_sandbox.action_backoff_ms",
	} {
		value, found := observabilitytest.IntAttribute(span, key)
		require.True(t, found, "missing attribute %s", key)
		require.GreaterOrEqual(t, value, int64(0))
	}
	for _, attr := range span.Attributes() {
		raw := attr.Value.AsString()
		require.NotContains(t, raw, "do-not-export")
		require.NotContains(t, raw, "trace-secret-value")
		require.NotContains(t, raw, "/usr/bin/curl")
	}
}

func TestRunExecActionSpanRecordsErrorsAndEarlyReturn(t *testing.T) {
	spans := observabilitytest.Install(t)

	// Terminal failure with sensitive input records error status without leaking output.
	failHandler := apiv1alpha2.ActionHandler{
		Name:  "hookless-fail",
		Hooks: nil,
		Exec: &apiv1alpha2.ExecActionHandler{
			TimeoutSeconds: 5,
			MaxRetries:     0,
			Command:        []string{"/usr/bin/curl", "-H", "@{{.Sensitive.File}}"},
		},
	}
	mgr, err := NewManager([]apiv1alpha2.ActionHandler{failHandler}, nil)
	require.NoError(t, err)
	mgr.SetExecRunner(&recordingExecRunner{
		fn: func(_ context.Context, _ int, _ ExecRequest) ExecResult {
			return ExecResult{ExitCode: 22, Stderr: "leaked-output-secret", Err: errors.New("exit status 22")}
		},
	})

	att := attachment("sb-trace-fail")
	ctx, caller := observability.Start(t.Context(), "fastlet.create Sandbox")
	_, _, err = mgr.Reconcile(ctx, att, 1, []DesiredInput{{
		Handler:        "hookless-fail",
		Input:          `{"sandboxId":"sb-trace-fail"}`,
		SensitiveInput: "X-Token: leaked-token-value\n",
	}})
	caller.End()
	require.ErrorContains(t, err, "exit=22")

	// Template render error returns before finalizeExecAction and still closes its span.
	ctx2, caller2 := observability.Start(t.Context(), "fastlet.create Sandbox")
	err = mgr.runExecAction(ctx2, nil, failHandler, execOpApply, "", 1, attachment("sb-trace-bad"), `{}`, "", []string{"/bin/echo", "{{.MissingField}}"})
	caller2.End()
	require.Error(t, err)

	execSpans := spans.Named("action.handler.exec")
	require.Len(t, execSpans, 2)

	failSpan := execSpans[0]
	require.Equal(t, caller.SpanContext().SpanID(), failSpan.Parent().SpanID())
	require.Equal(t, codes.Error, failSpan.Status().Code)
	require.NotContains(t, failSpan.Status().Description, "leaked-output-secret")
	require.NotContains(t, failSpan.Status().Description, "leaked-token-value")
	_, hasHook := observabilitytest.Attribute(failSpan, "fast_sandbox.action_hook")
	require.False(t, hasHook)
	failOutcome, ok := observabilitytest.Attribute(failSpan, "fast_sandbox.action_outcome")
	require.True(t, ok)
	require.Equal(t, execResultError, failOutcome)
	failAttempts, ok := observabilitytest.IntAttribute(failSpan, "fast_sandbox.action_attempts")
	require.True(t, ok)
	require.Equal(t, int64(1), failAttempts)

	badSpan := execSpans[1]
	require.Equal(t, caller2.SpanContext().SpanID(), badSpan.Parent().SpanID())
	require.Equal(t, codes.Error, badSpan.Status().Code)
	badOutcome, ok := observabilitytest.Attribute(badSpan, "fast_sandbox.action_outcome")
	require.True(t, ok)
	require.Equal(t, execResultError, badOutcome)
	badAttempts, ok := observabilitytest.IntAttribute(badSpan, "fast_sandbox.action_attempts")
	require.True(t, ok)
	require.Equal(t, int64(0), badAttempts)
	prepMs, ok := observabilitytest.IntAttribute(badSpan, "fast_sandbox.action_preparation_ms")
	require.True(t, ok)
	require.GreaterOrEqual(t, prepMs, int64(0))
}
