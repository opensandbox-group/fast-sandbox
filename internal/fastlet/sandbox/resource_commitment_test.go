package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletaction "fast-sandbox/internal/fastlet/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type commitmentImageRuntime struct {
	*admissionRuntime
	deliveryStarted atomic.Bool
	deliveryRelease <-chan struct{}
}

func (r *commitmentImageRuntime) DeliverImage(ctx context.Context, _ string) (ImageDeliveryStatus, error) {
	if !r.deliveryStarted.Swap(true) {
		return ImageDelivering, nil
	}
	select {
	case <-r.deliveryRelease:
		return ImageDelivered, nil
	case <-ctx.Done():
		return ImageDelivering, ctx.Err()
	}
}

func commitmentBarrier(t *testing.T) (chan struct{}, func()) {
	t.Helper()
	ch := make(chan struct{})
	release := sync.OnceFunc(func() { close(ch) })
	t.Cleanup(release)
	return ch, release
}

func waitForCommitmentBarrier(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("runtime did not reach the expected barrier")
	}
}

func waitForCommitmentPhase(t *testing.T, m *SandboxManager, uid, phase string) {
	t.Helper()
	require.Eventually(t, func() bool {
		m.mu.RLock()
		defer m.mu.RUnlock()
		record := m.sandboxes[uid]
		if phase == "" {
			return record == nil
		}
		return record != nil && record.Phase == phase
	}, 3*time.Second, time.Millisecond, "Sandbox %s phase should become %q", uid, phase)
}

func recomputeResourceCommitments(m *SandboxManager) (apiv1alpha2.SandboxComputeResources, bool) {
	total := apiv1alpha2.SandboxComputeResources{CPU: resource.MustParse("0"), Memory: resource.MustParse("0")}
	for _, metadata := range m.sandboxes {
		if metadata.Phase == sandboxStateCreateFailed || metadata.Phase == sandboxStateRuntimeFailed {
			continue
		}
		requests, err := m.requestsForRuntimeConfig(&metadata.Config)
		if err != nil {
			return apiv1alpha2.SandboxComputeResources{}, false
		}
		total.CPU.Add(requests.CPU)
		total.Memory.Add(requests.Memory)
	}
	return total, true
}

func checkResourceCommitments(t *testing.T, m *SandboxManager, cpu, memory string, valid bool) fastletapi.ResourceAdmissionStatus {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	want, wantValid := recomputeResourceCommitments(m)
	got, gotValid := m.resourceCommitments.read()
	require.Equal(t, valid, wantValid, "fixture validity")
	require.Equal(t, wantValid, gotValid)
	require.Equal(t, want.CPU.String(), got.CPU.String())
	require.Equal(t, want.Memory.String(), got.Memory.String())
	status := m.admissionStatusLocked().Resources
	require.Equal(t, fastletapi.SandboxResourceVector{CPU: cpu, Memory: memory}, status.Committed)
	if !valid {
		require.Equal(t, fastletapi.AdmissionStateUnknown, status.State)
		require.Equal(t, fastletapi.AdmissionReasonUnsupportedProtocol, status.Reason)
	}
	return *status
}

func TestResourceCommitmentReservationAndCommit(t *testing.T) {
	for _, cold := range []bool{false, true} {
		name := "synchronous"
		if cold {
			name = "image-pending"
		}
		t.Run(name, func(t *testing.T) {
			runtime := newAdmissionRuntime()
			config, profile := resourceAwareAdmissionConfig(5, "4", "12Gi")
			var driver runtimecontract.SandboxRuntime = runtime
			deliveryRelease, releaseDelivery := commitmentBarrier(t)
			if cold {
				driver = &commitmentImageRuntime{admissionRuntime: runtime, deliveryRelease: deliveryRelease}
			}
			m, err := newTestSandboxManagerWithConfig(driver, config)
			require.NoError(t, err)
			if !cold {
				_, err = m.CreateSandbox(t.Context(), resourceAwareRequestWithLimits("existing", profile, "1", "2Gi"))
				require.NoError(t, err)
			}
			ensureBlock, finishEnsure := commitmentBarrier(t)
			runtime.ensureEntered, runtime.ensureBlock = make(chan struct{}, 1), ensureBlock
			req := resourceAwareRequestWithLimits("reserved", profile, "3", "6Gi")
			createDone := make(chan error, 1)
			cpu, memory := "2", "4Gi"
			if cold {
				cpu, memory = "1500m", "3Gi"
				created, createErr := m.CreateSandbox(t.Context(), req)
				require.NoError(t, createErr)
				require.Equal(t, fastletapi.CreateDispositionCreated, created.Disposition)
				waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateImagePending)
			} else {
				go func() {
					_, createErr := m.CreateSandbox(t.Context(), req)
					createDone <- createErr
				}()
				waitForCommitmentBarrier(t, runtime.ensureEntered)
				waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateCreating)
			}

			reserved := checkResourceCommitments(t, m, cpu, memory, true)
			retry, err := m.CreateSandbox(t.Context(), req)
			requireFastletCode(t, err, fastletapi.ErrorInProgress)
			require.Equal(t, reserved, *retry.Admission.Resources)
			if cold {
				releaseDelivery()
				waitForCommitmentBarrier(t, runtime.ensureEntered)
			}
			finishEnsure()
			if !cold {
				select {
				case err := <-createDone:
					require.NoError(t, err)
				case <-time.After(3 * time.Second):
					t.Fatal("synchronous Create did not complete")
				}
			}
			waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateRunning)
			require.Equal(t, reserved, checkResourceCommitments(t, m, cpu, memory, true))
			retry, err = m.CreateSandbox(t.Context(), req)
			require.NoError(t, err)
			require.Equal(t, fastletapi.CreateDispositionExisting, retry.Disposition)
			require.Equal(t, reserved, *retry.Admission.Resources)
		})
	}
}

func TestResourceCommitmentRejectedCreates(t *testing.T) {
	runtime := newAdmissionRuntime()
	m, profile := newResourceAwareAdmissionManager(t, runtime, 5, "4", "12Gi")
	_, err := m.CreateSandbox(t.Context(), resourceAwareRequestWithLimits("existing", profile, "3", "8Gi"))
	require.NoError(t, err)
	forged := resourceAwareRequest("forged", profile)
	forged.Resources.Requests.CPU = "1m"
	for _, tc := range []struct {
		name    string
		request *fastletapi.CreateSandboxRequest
		code    fastletapi.FastletErrorCode
		reason  fastletapi.AdmissionReason
		message string
	}{
		{"forged", forged, fastletapi.ErrorProfileMismatch, "", "resolved requests do not match the Pool overcommit policy"},
		{"budget", resourceAwareRequestWithLimits("budget", profile, "5", "2Gi"), fastletapi.ErrorProfileMismatch, "", "Sandbox limits exceed the Fastlet Sandbox runtime budget"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response, err := m.CreateSandbox(t.Context(), tc.request)
			requireFastletCode(t, err, tc.code)
			require.Equal(t, tc.reason, response.Error.Reason)
			require.ErrorContains(t, err, tc.message)
			require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, response.Disposition)
			checkResourceCommitments(t, m, "1500m", "4Gi", true)
		})
	}

	second, err := m.CreateSandbox(t.Context(), resourceAwareRequestWithLimits("second", profile, "4", "12Gi"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.SandboxResourceVector{CPU: "3500m", Memory: "10Gi"}, second.Admission.Resources.Committed)
	for _, tc := range []struct {
		cpu, memory string
		reason      fastletapi.AdmissionReason
	}{
		{"2", "2Gi", fastletapi.AdmissionReasonStaticCPUExhausted},
		{"1", "6Gi", fastletapi.AdmissionReasonStaticMemoryExhausted},
	} {
		response, err := m.CreateSandbox(t.Context(), resourceAwareRequestWithLimits("static", profile, tc.cpu, tc.memory))
		requireFastletCode(t, err, fastletapi.ErrorCapacityRejected)
		require.Equal(t, tc.reason, response.Error.Reason)
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, response.Disposition)
		checkResourceCommitments(t, m, "3500m", "10Gi", true)
	}
	ensures, _ := runtime.counts()
	require.Equal(t, 2, ensures)
}

func TestResourceCommitmentCreateCleanup(t *testing.T) {
	runtime := newAdmissionRuntime()
	m, profile := newResourceAwareAdmissionManager(t, runtime, 5, "4", "12Gi")
	req := resourceAwareRequest("failed-create", profile)
	runtime.ensureError = errors.New("injected runtime create failure")
	deleteBlock, finishDelete := commitmentBarrier(t)
	runtime.deleteEntered, runtime.deleteBlock = make(chan struct{}, 1), deleteBlock
	runtime.deleteError = errors.New("injected cleanup failure")

	createDone := make(chan *fastletapi.CreateSandboxResponse, 1)
	go func() {
		response, _ := m.CreateSandbox(t.Context(), req)
		createDone <- response
	}()
	waitForCommitmentBarrier(t, runtime.deleteEntered)
	checkResourceCommitments(t, m, "1", "5Gi", true)
	finishDelete()
	select {
	case response := <-createDone:
		require.Equal(t, fastletapi.CreateDispositionFailedNeedsCleanup, response.Disposition)
		require.Equal(t, fastletapi.ErrorRuntimeUnavailable, response.Error.Code)
	case <-time.After(3 * time.Second):
		t.Fatal("failed Create did not return after cleanup")
	}
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateCreateCleanupFailed)
	checkResourceCommitments(t, m, "1", "5Gi", true)

	ensureBlock, finishEnsure := commitmentBarrier(t)
	runtime.mu.Lock()
	runtime.deleteError = nil
	runtime.ensureEntered, runtime.ensureBlock = make(chan struct{}, 1), ensureBlock
	runtime.mu.Unlock()
	go func() {
		response, _ := m.CreateSandbox(t.Context(), req)
		createDone <- response
	}()
	waitForCommitmentBarrier(t, runtime.ensureEntered)
	checkResourceCommitments(t, m, "1", "5Gi", true)
	finishEnsure()
	select {
	case response := <-createDone:
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, response.Disposition)
		require.Equal(t, fastletapi.ErrorRuntimeUnavailable, response.Error.Code)
	case <-time.After(3 * time.Second):
		t.Fatal("retried Create did not return after cleanup")
	}
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
	checkResourceCommitments(t, m, "0", "0", true)
}

func TestResourceCommitmentCreateFailedThenDelete(t *testing.T) {
	runtime := newAdmissionRuntime()
	runtime.ensureError = errors.New("injected async boot failure")
	deliveryRelease, releaseDelivery := commitmentBarrier(t)
	driver := &commitmentImageRuntime{admissionRuntime: runtime, deliveryRelease: deliveryRelease}
	m, profile := newResourceAwareAdmissionManager(t, driver, 5, "4", "12Gi")
	req := resourceAwareRequest("cold-failure", profile)
	_, err := m.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	checkResourceCommitments(t, m, "1", "5Gi", true)
	releaseDelivery()
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateCreateFailed)
	checkResourceCommitments(t, m, "0", "0", true)

	deleteBlock, finishDelete := commitmentBarrier(t)
	runtime.mu.Lock()
	runtime.deleteEntered, runtime.deleteBlock = make(chan struct{}, 1), deleteBlock
	runtime.mu.Unlock()
	_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: req.Identity})
	require.NoError(t, err)
	waitForCommitmentBarrier(t, runtime.deleteEntered)
	checkResourceCommitments(t, m, "1", "5Gi", true)
	finishDelete()
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
	checkResourceCommitments(t, m, "0", "0", true)
}

func TestResourceCommitmentAsyncBootFailureCleanup(t *testing.T) {
	newFailingBoot := func(t *testing.T) (*SandboxManager, *admissionRuntime, *fastletapi.CreateSandboxRequest, func()) {
		t.Helper()
		runtime := newAdmissionRuntime()
		runtime.ensureError = errors.New("injected async boot failure")
		deliveryRelease, releaseDelivery := commitmentBarrier(t)
		driver := &commitmentImageRuntime{admissionRuntime: runtime, deliveryRelease: deliveryRelease}
		m, profile := newResourceAwareAdmissionManager(t, driver, 5, "4", "12Gi")
		return m, runtime, resourceAwareRequest("cold-failure", profile), releaseDelivery
	}

	t.Run("capacity is held until cleanup succeeds", func(t *testing.T) {
		m, runtime, req, releaseDelivery := newFailingBoot(t)
		deleteBlock, finishDelete := commitmentBarrier(t)
		runtime.deleteEntered, runtime.deleteBlock = make(chan struct{}, 1), deleteBlock
		_, err := m.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		releaseDelivery()

		waitForCommitmentBarrier(t, runtime.deleteEntered)
		checkResourceCommitments(t, m, "1", "5Gi", true)
		finishDelete()
		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateCreateFailed)
		checkResourceCommitments(t, m, "0", "0", true)
	})

	t.Run("failed cleanup holds capacity until Delete", func(t *testing.T) {
		m, runtime, req, releaseDelivery := newFailingBoot(t)
		runtime.deleteError = errors.New("injected cleanup failure")
		_, err := m.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		releaseDelivery()

		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateCreateCleanupFailed)
		checkResourceCommitments(t, m, "1", "5Gi", true)
		statuses := m.GetSandboxStatuses(t.Context())
		require.Len(t, statuses, 1)
		require.Equal(t, fastletapi.RuntimeStateFailed, statuses[0].Runtime.State)
		require.Contains(t, statuses[0].Runtime.Message, "injected async boot failure")
		require.Contains(t, statuses[0].Runtime.Message, "injected cleanup failure")

		runtime.mu.Lock()
		runtime.deleteError = nil
		runtime.mu.Unlock()
		_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: req.Identity})
		require.NoError(t, err)
		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
		checkResourceCommitments(t, m, "0", "0", true)
	})

	t.Run("Delete during cleanup removes the Sandbox", func(t *testing.T) {
		m, runtime, req, releaseDelivery := newFailingBoot(t)
		deleteBlock, finishDelete := commitmentBarrier(t)
		runtime.deleteEntered, runtime.deleteBlock = make(chan struct{}, 1), deleteBlock
		_, err := m.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		releaseDelivery()

		waitForCommitmentBarrier(t, runtime.deleteEntered)
		_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: req.Identity})
		require.NoError(t, err)
		checkResourceCommitments(t, m, "1", "5Gi", true)
		finishDelete()
		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
		checkResourceCommitments(t, m, "0", "0", true)
	})

	t.Run("Delete during boot owns the cleanup", func(t *testing.T) {
		m, runtime, req, releaseDelivery := newFailingBoot(t)
		ensureBlock, finishEnsure := commitmentBarrier(t)
		runtime.ensureEntered, runtime.ensureBlock = make(chan struct{}, 1), ensureBlock
		_, err := m.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		releaseDelivery()

		waitForCommitmentBarrier(t, runtime.ensureEntered)
		_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: req.Identity})
		require.NoError(t, err)
		finishEnsure()
		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
		_, deletes := runtime.counts()
		require.Equal(t, 1, deletes)
	})
}

func TestResourceCommitmentBindingRollbackAndDeleteRetry(t *testing.T) {
	runtime := newAdmissionRuntime()
	runtime.allocation = fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
		IP: "172.30.0.2", Gateway: "172.30.0.1", PrivateCIDR: "172.30.0.0/24", HostVeth: "host-a",
	}}
	caller := &restartAwareActionCaller{instance: "handler-1"}
	actions, err := fastletaction.NewManager([]apiv1alpha2.ActionHandler{{
		Name: "egress", TargetHTTPPort: 18080,
	}}, caller)
	require.NoError(t, err)
	actions.Start(t.Context())
	require.Eventually(t, actions.Ready, 3*time.Second, time.Millisecond)

	publisher := &admissionRoutePublisher{removeError: errors.New("injected route withdrawal failure")}
	config, profile := resourceAwareAdmissionConfig(5, "4", "12Gi")
	config.ActionManager, config.RoutePublisher = actions, publisher
	m, err := newTestSandboxManagerWithConfig(runtime, config)
	require.NoError(t, err)
	req := resourceAwareRequest("binding-rollback", profile)
	req.ActionBindings = []fastletapi.ActionBindingInput{{Handler: "undeclared", Input: "{}"}}
	req.Completion = fastletapi.CreateCompletionReady
	response, err := m.CreateSandbox(t.Context(), req)
	requireFastletCode(t, err, fastletapi.ErrorActionUnavailable)
	require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, response.Disposition)
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
	checkResourceCommitments(t, m, "0", "0", true)
	ensures, _ := runtime.counts()
	require.Zero(t, ensures)

	req.ActionBindings = []fastletapi.ActionBindingInput{{Handler: "egress", Input: "{}"}}
	createCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err = m.CreateSandbox(createCtx, req)
	require.NoError(t, err)
	deleteReq := &fastletapi.DeleteSandboxRequest{Identity: req.Identity}
	_, err = m.DeleteSandbox(deleteReq)
	require.NoError(t, err)
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateDeleteFailed)
	checkResourceCommitments(t, m, "1", "5Gi", true)
	_, deletes := runtime.counts()
	require.Zero(t, deletes)

	publisher.mu.Lock()
	publisher.removeError = nil
	publisher.mu.Unlock()
	runtime.mu.Lock()
	runtime.deleteError = errors.New("injected runtime delete failure")
	runtime.mu.Unlock()
	_, err = m.DeleteSandbox(deleteReq)
	require.NoError(t, err)
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateDeleteFailed)
	checkResourceCommitments(t, m, "1", "5Gi", true)
	_, deletes = runtime.counts()
	require.Equal(t, 1, deletes)

	runtime.mu.Lock()
	runtime.deleteError = nil
	runtime.mu.Unlock()
	_, err = m.DeleteSandbox(deleteReq)
	require.NoError(t, err)
	waitForCommitmentPhase(t, m, req.Identity.SandboxUID, "")
	checkResourceCommitments(t, m, "0", "0", true)
}

func TestResourceCommitmentRuntimeFailure(t *testing.T) {
	for _, durable := range []bool{false, true} {
		name := "action-failure"
		if durable {
			name = "durable-runtime-failure"
		}
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			release, finish := commitmentBarrier(t)
			runtime := newAdmissionRuntime()
			var driver runtimecontract.SandboxRuntime = runtime
			durableRuntime := &terminalFailureBarrierRuntime{
				terminalFailureMockRuntime: &terminalFailureMockRuntime{MockRuntime: NewMockRuntime()},
				cleanupEntered:             entered, cleanupRelease: release,
			}
			if durable {
				driver = durableRuntime
			} else {
				runtime.deleteEntered, runtime.deleteBlock = entered, release
			}
			m, profile := newResourceAwareAdmissionManager(t, driver, 5, "4", "12Gi")
			req := resourceAwareRequest("runtime-failure", profile)
			_, err := m.CreateSandbox(t.Context(), req)
			require.NoError(t, err)
			uid := req.Identity.SandboxUID
			if durable {
				// Persisted metadata must be independent of the manager's live record.
				durableRuntime.mu.Lock()
				persisted := *durableRuntime.sandboxes[uid]
				durableRuntime.sandboxes[uid] = &persisted
				durableRuntime.mu.Unlock()
				m.preserveExitedRuntime(t.Context(), uid, req.Identity, "runtime exited")
			} else {
				m.mu.RLock()
				attachment := actionAttachment(m.sandboxes[uid])
				m.mu.RUnlock()
				m.handleActionTerminalFailure(uid, attachment, "handler", "action failed")
			}
			waitForCommitmentBarrier(t, entered)
			waitForCommitmentPhase(t, m, uid, sandboxStateRuntimeFailureCleanup)
			checkResourceCommitments(t, m, "1", "5Gi", true)
			finish()
			waitForCommitmentPhase(t, m, uid, sandboxStateRuntimeFailed)
			checkResourceCommitments(t, m, "0", "0", true)
			if !durable {
				deleteBlock, finishDelete := commitmentBarrier(t)
				runtime.mu.Lock()
				runtime.deleteBlock = deleteBlock
				runtime.mu.Unlock()
				_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: req.Identity})
				require.NoError(t, err)
				waitForCommitmentBarrier(t, entered)
				checkResourceCommitments(t, m, "1", "5Gi", true)
				finishDelete()
				waitForCommitmentPhase(t, m, uid, "")
				checkResourceCommitments(t, m, "0", "0", true)
			}
		})
	}
}

func TestResourceCommitmentStartupRecoveryCannotOverwritePendingDelete(t *testing.T) {
	runtime := newAdmissionRuntime()
	m, profile := newResourceAwareAdmissionManager(t, runtime, 5, "4", "12Gi")
	old := resourceAwareRequest("reused-uid", profile)
	_, err := m.CreateSandbox(t.Context(), old)
	require.NoError(t, err)
	deleteBlock, finishDelete := commitmentBarrier(t)
	runtime.mu.Lock()
	runtime.deleteEntered, runtime.deleteBlock = make(chan struct{}, 1), deleteBlock
	runtime.mu.Unlock()
	_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: old.Identity})
	require.NoError(t, err)
	waitForCommitmentBarrier(t, runtime.deleteEntered)
	checkResourceCommitments(t, m, "1", "5Gi", true)

	require.ErrorContains(t, m.Recover(t.Context()), "startup recovery")
	checkResourceCommitments(t, m, "1", "5Gi", true)
	finishDelete()

	waitForCommitmentPhase(t, m, old.Identity.SandboxUID, "")
	checkResourceCommitments(t, m, "0", "0", true)
	_, err = runtime.InspectSandbox(t.Context(), old.Identity)
	require.ErrorIs(t, err, ErrSandboxNotFound)

	next := resourceAwareRequestWithLimits(old.Identity.SandboxUID, profile, "3", "8Gi")
	next.Identity = ensureRequest(old.Identity.SandboxUID, 2, 1).Identity
	created, err := m.CreateSandbox(t.Context(), next)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, created.Disposition)
	require.Equal(t, next.Identity.RuntimeInstanceID, created.Sandbox.RuntimeInstanceID)
	checkResourceCommitments(t, m, "1500m", "4Gi", true)
}

func TestResourceCommitmentStartupRecoveryCannotOverwritePendingCreate(t *testing.T) {
	runtime := newAdmissionRuntime()
	ensureBlock, finishEnsure := commitmentBarrier(t)
	runtime.ensureEntered, runtime.ensureBlock = make(chan struct{}, 1), ensureBlock
	m, profile := newResourceAwareAdmissionManager(t, runtime, 5, "4", "12Gi")
	old := resourceAwareRequest("reused-uid", profile)
	createDone := make(chan error, 1)
	go func() {
		_, err := m.CreateSandbox(t.Context(), old)
		createDone <- err
	}()
	waitForCommitmentBarrier(t, runtime.ensureEntered)
	checkResourceCommitments(t, m, "1", "5Gi", true)

	recoveryErr := m.Recover(t.Context())
	finishEnsure()
	select {
	case err := <-createDone:
		require.NoError(t, err, "startup recovery must not discard an admitted Create")
	case <-time.After(3 * time.Second):
		t.Fatal("Create did not return after the runtime completed")
	}
	require.ErrorContains(t, recoveryErr, "startup recovery")
	checkResourceCommitments(t, m, "1", "5Gi", true)
	persisted, err := runtime.InspectSandbox(t.Context(), old.Identity)
	require.NoError(t, err)
	require.Equal(t, old.Identity.RuntimeInstanceID, persisted.Config.Identity.RuntimeInstanceID)
	existing, err := m.CreateSandbox(t.Context(), old)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionExisting, existing.Disposition)
	require.Equal(t, persisted.Config.Identity.RuntimeInstanceID, existing.Sandbox.RuntimeInstanceID)
}

func TestResourceCommitmentRecoverAndRemoveInvalidLimits(t *testing.T) {
	base := newAdmissionRuntime()
	runtime := &recoveryAdmissionRuntime{admissionRuntime: base}
	config, profile := resourceAwareAdmissionConfig(8, "4", "12Gi")
	config.RecoverOnStart = true
	m, err := newTestSandboxManagerWithConfig(runtime, config)
	require.NoError(t, err)
	live := commitmentMetadata(resourceAwareRequestWithLimits("live", profile, "3", "3Gi"), sandboxStateRunning)
	badCPU := commitmentMetadata(resourceAwareRequest("bad-cpu", profile), sandboxStateRunning)
	badCPU.Config.Limits.CPU = "invalid"
	badMemory := commitmentMetadata(resourceAwareRequest("bad-memory", profile), sandboxStateRunning)
	badMemory.Config.Limits.Memory = "0"
	terminal := commitmentMetadata(resourceAwareRequest("terminal", profile), sandboxStateRuntimeFailed)
	terminal.Config.Limits.CPU = "invalid"
	foreign := commitmentMetadata(resourceAwareRequest("foreign", profile), sandboxStateRunning)
	foreign.Config.Identity.FastletPodUID = "other-pod"
	foreign.Config.Limits.CPU = "invalid"
	cleaned := commitmentMetadata(resourceAwareRequest("cleaned", profile), sandboxStateRunning)
	cleaned.Config.Limits.Memory = "invalid"
	base.mu.Lock()
	for _, record := range []*SandboxMetadata{live, badCPU, badMemory, terminal, foreign, cleaned} {
		base.sandboxes[record.Config.Identity.SandboxUID] = record
	}
	base.mu.Unlock()
	runtime.recoverFn = func(ctx context.Context, _ []*runtimecontract.Sandbox) error {
		return base.DeleteSandbox(ctx, cleaned.Config.Identity)
	}
	// Only the final inventory contributes new commitments.
	require.NoError(t, m.Recover(t.Context()))
	invalid := checkResourceCommitments(t, m, "0", "0", false)
	req := resourceAwareRequest("candidate", profile)
	rejected, err := m.CreateSandbox(t.Context(), req)
	requireFastletCode(t, err, fastletapi.ErrorCapacityRejected)
	require.Equal(t, fastletapi.AdmissionReasonUnsupportedProtocol, rejected.Error.Reason)

	for _, record := range []*SandboxMetadata{badCPU, badMemory} {
		_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: record.Config.Identity})
		require.NoError(t, err)
		waitForCommitmentPhase(t, m, record.Config.Identity.SandboxUID, "")
		if record == badCPU {
			checkResourceCommitments(t, m, "0", "0", false)
		}
	}
	restored := checkResourceCommitments(t, m, "1500m", "1536Mi", true)
	require.Equal(t, fastletapi.AdmissionStateOpen, restored.State)
	require.Equal(t, invalid.Epoch, restored.Epoch)
	require.Greater(t, restored.Revision, invalid.Revision)
	_, err = m.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	checkResourceCommitments(t, m, "2500m", "6656Mi", true)

	deleteBlock, finishDelete := commitmentBarrier(t)
	base.mu.Lock()
	base.deleteEntered, base.deleteBlock = make(chan struct{}, 1), deleteBlock
	base.mu.Unlock()
	_, err = m.DeleteSandbox(&fastletapi.DeleteSandboxRequest{Identity: terminal.Config.Identity})
	require.NoError(t, err)
	waitForCommitmentBarrier(t, base.deleteEntered)
	checkResourceCommitments(t, m, "0", "0", false)
	finishDelete()
	waitForCommitmentPhase(t, m, terminal.Config.Identity.SandboxUID, "")
	checkResourceCommitments(t, m, "2500m", "6656Mi", true)
}

func commitmentMetadata(req *fastletapi.CreateSandboxRequest, phase string) *SandboxMetadata {
	return &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{Identity: req.Identity, Desired: req.Sandbox, Limits: req.Resources.Limits},
		Phase:  phase,
	}
}

func BenchmarkResourceCommitmentRead(b *testing.B) {
	for _, size := range []int{100, 800} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			m, profile := newResourceAwareAdmissionManager(b, newAdmissionRuntime(), size, "1600", "8000Gi")
			for i := range size {
				uid := fmt.Sprint(i)
				req := resourceAwareRequestWithLimits(uid, profile, fmt.Sprintf("%dm", 500+i%400), fmt.Sprintf("%dMi", 512+i%512))
				m.sandboxes[uid] = commitmentMetadata(req, sandboxStateRunning)
			}
			m.resourceCommitments = m.rebuildResourceCommitments(m.sandboxes)
			for _, variant := range []struct {
				name string
				read func() (apiv1alpha2.SandboxComputeResources, bool)
			}{
				{"full-scan", func() (apiv1alpha2.SandboxComputeResources, bool) { return recomputeResourceCommitments(m) }},
				{"ledger", m.resourceCommitments.read},
			} {
				b.Run(variant.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						m.mu.Lock()
						variant.read()
						m.mu.Unlock()
					}
				})
			}
		})
	}
}

type coldResumeBootRuntime struct {
	*commitmentImageRuntime
	deliverErr error
}

func (r *coldResumeBootRuntime) DeliverCheckpoint(ctx context.Context, _ *fastletapi.RestoreSpec) (ImageDeliveryStatus, error) {
	if !r.deliveryStarted.Swap(true) {
		return ImageDelivering, nil
	}
	select {
	case <-r.deliveryRelease:
		if r.deliverErr != nil {
			return ImageDelivering, r.deliverErr
		}
		return ImageDelivered, nil
	case <-ctx.Done():
		return ImageDelivering, ctx.Err()
	}
}

func TestColdResumePreLaunchFailureSetsCheckpointPreserved(t *testing.T) {
	runCase := func(t *testing.T, ensureErr error, deleteErr error, wantPhase string, wantPreserved bool) {
		t.Helper()
		runtime := newAdmissionRuntime()
		runtime.ensureError = ensureErr
		runtime.deleteError = deleteErr
		deliveryRelease, releaseDelivery := commitmentBarrier(t)
		driver := &coldResumeBootRuntime{
			commitmentImageRuntime: &commitmentImageRuntime{admissionRuntime: runtime, deliveryRelease: deliveryRelease},
		}
		m, profile := newResourceAwareAdmissionManager(t, driver, 5, "4", "12Gi")
		req := resourceAwareRequest("cold-resume-vault", profile)
		req.Sandbox.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    "s3://checkpoints/default/cold-resume-vault/manifest.json",
			ArtifactDigest: "sha256:cold1",
		}
		_, err := m.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		releaseDelivery()
		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, wantPhase)

		resp, err := m.InspectSandbox(&fastletapi.InspectSandboxRequest{Identity: req.Identity})
		require.NoError(t, err)
		require.NotNil(t, resp.Sandbox)
		require.Equal(t, fastletapi.RuntimeStateFailed, resp.Sandbox.Runtime.State)
		require.Equal(t, wantPreserved, resp.Sandbox.Runtime.CheckpointPreserved)
	}

	t.Run("pre-launch ErrCheckpointPreserved with clean cleanup sets CheckpointPreserved=true", func(t *testing.T) {
		runCase(t, fmt.Errorf("%w: import vault state: unknown kid", runtimecontract.ErrCheckpointPreserved), nil, sandboxStateCreateFailed, true)
	})
	t.Run("post-launch or generic error keeps CheckpointPreserved=false", func(t *testing.T) {
		runCase(t, errors.New("guest crashed after thaw"), nil, sandboxStateCreateFailed, false)
	})
	t.Run("failed cleanup clears CheckpointPreserved=false", func(t *testing.T) {
		runCase(t, fmt.Errorf("%w: import vault state: unknown kid", runtimecontract.ErrCheckpointPreserved), errors.New("cleanup error"), sandboxStateCreateCleanupFailed, false)
	})
	t.Run("DeliverCheckpoint failure before EnsureSandbox sets CheckpointPreserved=true", func(t *testing.T) {
		runtime := newAdmissionRuntime()
		deliveryRelease, releaseDelivery := commitmentBarrier(t)
		driver := &coldResumeBootRuntime{
			commitmentImageRuntime: &commitmentImageRuntime{admissionRuntime: runtime, deliveryRelease: deliveryRelease},
			deliverErr:             errors.New("transient S3 artifact download error"),
		}
		m, profile := newResourceAwareAdmissionManager(t, driver, 5, "4", "12Gi")
		req := resourceAwareRequest("cold-resume-deliver-fail", profile)
		req.Sandbox.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    "s3://checkpoints/default/cold-resume-deliver-fail/manifest.json",
			ArtifactDigest: "sha256:colddel1",
		}
		_, err := m.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		releaseDelivery()
		waitForCommitmentPhase(t, m, req.Identity.SandboxUID, sandboxStateCreateFailed)

		resp, err := m.InspectSandbox(&fastletapi.InspectSandboxRequest{Identity: req.Identity})
		require.NoError(t, err)
		require.NotNil(t, resp.Sandbox)
		require.Equal(t, fastletapi.RuntimeStateFailed, resp.Sandbox.Runtime.State)
		require.True(t, resp.Sandbox.Runtime.CheckpointPreserved, "artifact delivery failure before EnsureSandbox must preserve checkpoint")
	})
}
