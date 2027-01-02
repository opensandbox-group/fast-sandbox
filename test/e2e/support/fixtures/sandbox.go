package fixtures

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

const defaultPollInterval = 100 * time.Millisecond

type Option func(*FixtureClient)

type FixtureClient struct {
	client       client.Client
	pollInterval time.Duration
}

func New(kubeClient client.Client, opts ...Option) *FixtureClient {
	fixture := &FixtureClient{
		client:       kubeClient,
		pollInterval: defaultPollInterval,
	}
	for _, opt := range opts {
		opt(fixture)
	}
	if fixture.pollInterval <= 0 {
		fixture.pollInterval = defaultPollInterval
	}
	return fixture
}

func WithPollInterval(interval time.Duration) Option {
	return func(fixture *FixtureClient) {
		fixture.pollInterval = interval
	}
}

func (f *FixtureClient) CreateSandbox(ctx context.Context, namespace string, sandbox *apiv1alpha2.Sandbox) (*apiv1alpha2.Sandbox, error) {
	if sandbox.Namespace == "" {
		sandbox.Namespace = namespace
	}
	if err := f.client.Create(ctx, sandbox); err != nil {
		return nil, err
	}
	return sandbox, nil
}

func (f *FixtureClient) WaitForSandboxRuntimeState(ctx context.Context, name types.NamespacedName, states ...apiv1alpha2.RuntimeState) (*apiv1alpha2.Sandbox, error) {
	allowed := make(map[apiv1alpha2.RuntimeState]struct{}, len(states))
	for _, state := range states {
		allowed[state] = struct{}{}
	}
	return f.WaitForSandbox(ctx, name, func(sandbox *apiv1alpha2.Sandbox) bool {
		_, ok := allowed[sandbox.Status.Runtime.State]
		return ok
	})
}

func (f *FixtureClient) WaitForSandbox(ctx context.Context, name types.NamespacedName, predicate func(*apiv1alpha2.Sandbox) bool) (*apiv1alpha2.Sandbox, error) {
	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()

	var lastSandbox *apiv1alpha2.Sandbox
	var lastErr error
	for {
		sandbox := &apiv1alpha2.Sandbox{}
		if err := f.client.Get(ctx, name, sandbox); err == nil {
			lastSandbox = sandbox
			lastErr = nil
			if predicate(sandbox) {
				return sandbox, nil
			}
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for sandbox %s/%s (%s): %w", name.Namespace, name.Name, describeSandboxObservation(lastSandbox, lastErr), ctx.Err())
		case <-ticker.C:
		}
	}
}

func (f *FixtureClient) EnsureSandboxRemainsUnassigned(ctx context.Context, name types.NamespacedName, duration time.Duration) error {
	until := time.Now().Add(duration)
	observation := time.NewTimer(duration)
	defer observation.Stop()

	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The observation window must not become the API request deadline:
		// client-go can reject a rate-limit wait before that deadline expires.
		// Finish with a successful read started after the observation window.
		finalSample := !time.Now().Before(until)
		sandbox := &apiv1alpha2.Sandbox{}
		if err := f.client.Get(ctx, name, sandbox); err != nil {
			return err
		}
		if sandbox.Status.Placement.FastletName != "" {
			return fmt.Errorf("sandbox %s/%s was assigned unexpectedly", name.Namespace, name.Name)
		}
		if finalSample {
			return ctx.Err()
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-observation.C:
		case <-ticker.C:
		}
	}
}

func (f *FixtureClient) WaitForSandboxDeleted(ctx context.Context, name types.NamespacedName) error {
	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()

	var lastSandbox *apiv1alpha2.Sandbox
	var lastErr error
	for {
		sandbox := &apiv1alpha2.Sandbox{}
		err := f.client.Get(ctx, name, sandbox)
		if err != nil {
			if errors.IsNotFound(err) {
				return nil
			}
			lastErr = err
		} else {
			lastSandbox = sandbox
			lastErr = nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for sandbox %s/%s deletion (%s): %w", name.Namespace, name.Name, describeSandboxObservation(lastSandbox, lastErr), ctx.Err())
		case <-ticker.C:
		}
	}
}

func describeSandboxObservation(sandbox *apiv1alpha2.Sandbox, getErr error) string {
	if sandbox == nil {
		if getErr != nil {
			return fmt.Sprintf("lastGetErr=%v", getErr)
		}
		return "never observed"
	}

	parts := make([]string, 0, 5)
	if sandbox.DeletionTimestamp != nil {
		parts = append(parts, fmt.Sprintf("deleting finalizers=%v", sandbox.Finalizers))
	}
	if sandbox.Status.Placement.FastletName != "" {
		parts = append(parts, fmt.Sprintf("placement=%s(%s)#%d", sandbox.Status.Placement.FastletName, sandbox.Status.Placement.FastletPodUID, sandbox.Status.Placement.Attempt))
	} else {
		parts = append(parts, "placement=unassigned")
	}
	runtimeDesc := fmt.Sprintf("runtime=%s", sandbox.Status.Runtime.State)
	if sandbox.Status.Runtime.Message != "" {
		runtimeDesc += fmt.Sprintf("(%q)", sandbox.Status.Runtime.Message)
	}
	parts = append(parts, runtimeDesc)
	if len(sandbox.Status.Conditions) > 0 {
		parts = append(parts, "conditions=["+formatConditions(sandbox.Status.Conditions)+"]")
	}
	if getErr != nil {
		parts = append(parts, fmt.Sprintf("lastGetErr=%v", getErr))
	}
	return strings.Join(parts, " ")
}

func formatConditions(conditions []metav1.Condition) string {
	items := make([]string, 0, len(conditions))
	for _, condition := range conditions {
		entry := fmt.Sprintf("%s=%s", condition.Type, condition.Status)
		if condition.Reason != "" || condition.Message != "" {
			entry += fmt.Sprintf("(%s:%s)", condition.Reason, condition.Message)
		}
		items = append(items, entry)
	}
	return strings.Join(items, ", ")
}
