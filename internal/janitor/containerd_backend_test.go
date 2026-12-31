package janitor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	taskapi "github.com/containerd/containerd/api/services/tasks/v1"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestNormalizedContainerdNamespaces(t *testing.T) {
	require.Equal(t, []string{"k8s.io"}, normalizedContainerdNamespaces(nil))
	require.Equal(t, []string{"k8s.io", "default"}, normalizedContainerdNamespaces([]string{
		"k8s.io", "default", "k8s.io", "",
	}))
}

func TestContainerdNamespaceIsPartOfCleanupFence(t *testing.T) {
	expected := ResourceIdentity{
		Backend: BackendContainerd, ResourceID: "sandbox-a", ContainerdNamespace: "default",
		FastletPodUID: "fastlet-a", SandboxUID: "sandbox-uid", InstanceGeneration: 1, AssignmentAttempt: 1,
	}
	current := expected
	require.True(t, sameResourceFence(expected, current))

	current.ContainerdNamespace = "k8s.io"
	require.False(t, sameResourceFence(expected, current))
}

func TestContainerdBackendCrossNamespaceSandboxIdentityAndLogCleanup(t *testing.T) {
	now := time.Date(2026, 7, 19, 10, 0, 0, 0, time.UTC)
	store := &inMemoryJanitorContainerStore{
		items: map[string]containers.Container{
			"sb-cross-ns-uid": {
				ID:        "sb-cross-ns-uid",
				CreatedAt: now.Add(-time.Hour),
				Labels: map[string]string{
					"fast-sandbox.io/managed":             "true",
					"fast-sandbox.io/id":                  "sb-cross-ns-uid",
					"fast-sandbox.io/fastlet-uid":         "pod-lost",
					"fast-sandbox.io/fastlet-name":        "fastlet-pool-0",
					"fast-sandbox.io/namespace":           "fast-sandbox-system",
					"fast-sandbox.io/sandbox-namespace":   "tenant-a",
					"fast-sandbox.io/sandbox-name":        "sandbox-a",
					"fast-sandbox.io/instance-generation": "1",
					"fast-sandbox.io/assignment-attempt":  "1",
				},
			},
		},
	}
	client, err := containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store),
		containerd.WithTaskClient(&notFoundJanitorTasks{}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	fifoDir := t.TempDir()
	logDir := t.TempDir()
	backend := NewContainerdBackend(client, fifoDir)
	backend.logDir = logDir

	resources, err := backend.Scan(context.Background())
	require.NoError(t, err)
	require.Len(t, resources, 1)
	require.Equal(t, "tenant-a", resources[0].SandboxNamespace)
	require.Equal(t, "fast-sandbox-system", resources[0].FastletPodNamespace)

	// Cross-namespace fencing: Fastlet Pod in fast-sandbox-system is gone,
	// while Sandbox CRD in tenant-a is still authoritative (not yet marked Lost).
	liveSandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sandbox-a", Namespace: "tenant-a", UID: types.UID("sb-cross-ns-uid")},
		Status: apiv1alpha2.SandboxStatus{
			Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-pool-0", FastletPodUID: "pod-lost", Attempt: 1},
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady, Generation: 1},
		},
	}
	j := newAuthorityJanitor(t, now, nil, []*apiv1alpha2.Sandbox{liveSandbox})
	defer j.queue.ShutDown()
	decision, err := j.cleanupDecision(context.Background(), resources[0])
	require.NoError(t, err)
	require.False(t, decision.Eligible, "live cross-namespace Sandbox must not be misclassified as SandboxIdentityMissing")
	require.Equal(t, "AssignmentStillAuthoritative", decision.Reason)

	// Legacy fallback order: claim-namespace, then namespace.
	store.items["sb-legacy"] = containers.Container{
		ID:        "sb-legacy",
		CreatedAt: now.Add(-time.Hour),
		Labels: map[string]string{
			"fast-sandbox.io/managed":         "true",
			"fast-sandbox.io/claim-namespace": "claim-ns",
			"fast-sandbox.io/namespace":       "fastlet-ns",
		},
	}
	cLegacy, err := client.LoadContainer(namespaces.WithNamespace(context.Background(), "k8s.io"), "sb-legacy")
	require.NoError(t, err)
	legacyID, err := backend.identity(namespaces.WithNamespace(context.Background(), "k8s.io"), cLegacy, "k8s.io")
	require.NoError(t, err)
	require.Equal(t, "claim-ns", legacyID.SandboxNamespace)

	// Cleanup removes /var/log/fast-sandbox/<containerID>.log and ignores ErrNotExist.
	logPath := filepath.Join(logDir, "sb-cross-ns-uid.log")
	require.NoError(t, os.WriteFile(logPath, []byte("container output"), 0o644))
	require.NoError(t, backend.Cleanup(context.Background(), resources[0]))
	require.NoFileExists(t, logPath)
}

type inMemoryJanitorContainerStore struct {
	containers.Store
	items map[string]containers.Container
}

func (s *inMemoryJanitorContainerStore) List(context.Context, ...string) ([]containers.Container, error) {
	out := make([]containers.Container, 0, len(s.items))
	for _, item := range s.items {
		out = append(out, item)
	}
	return out, nil
}

func (s *inMemoryJanitorContainerStore) Get(_ context.Context, id string) (containers.Container, error) {
	item, ok := s.items[id]
	if !ok {
		return containers.Container{}, errdefs.ErrNotFound
	}
	return item, nil
}

func (s *inMemoryJanitorContainerStore) Delete(_ context.Context, id string) error {
	delete(s.items, id)
	return nil
}

type notFoundJanitorTasks struct{ taskapi.TasksClient }

func (*notFoundJanitorTasks) Get(context.Context, *taskapi.GetRequest, ...grpc.CallOption) (*taskapi.GetResponse, error) {
	return nil, status.Error(codes.NotFound, "task not found")
}
