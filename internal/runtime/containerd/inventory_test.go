package containerd

import (
	"context"
	"testing"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type inventoryContainer struct {
	containerd.Container
	id      string
	infoErr error
	taskErr error
}

func (c inventoryContainer) ID() string { return c.id }

func (c inventoryContainer) Info(context.Context, ...containerd.InfoOpts) (containers.Container, error) {
	return containers.Container{Labels: map[string]string{
		"fast-sandbox.io/managed":           "true",
		"fast-sandbox.io/fastlet-uid":       "pod",
		"fast-sandbox.io/sandbox-namespace": "sandbox-ns",
	}}, c.infoErr
}

func (c inventoryContainer) Task(context.Context, cio.Attach) (containerd.Task, error) {
	return nil, c.taskErr
}

func TestReadManagedInventoryRequiresEveryOwnerAndTaskObservation(t *testing.T) {
	driver := &Driver{fastletPodUID: "pod", fastletNamespace: "sandbox-ns"}
	exited := inventoryContainer{id: "confirmed-exited", taskErr: errdefs.ErrNotFound}
	inventory, err := driver.readManagedInventory(t.Context(), []containerd.Container{exited})
	require.NoError(t, err)
	require.Len(t, inventory, 1)
	require.Equal(t, runtimecontract.RuntimeExited, inventory[0].Observation)
	for _, unknown := range []inventoryContainer{
		{id: "unreadable-owner", infoErr: errdefs.ErrUnavailable},
		{id: "unreadable-task", taskErr: errdefs.ErrUnavailable},
	} {
		inventory, err := driver.readManagedInventory(t.Context(), []containerd.Container{exited, unknown})
		require.ErrorContains(t, err, unknown.id)
		require.Nil(t, inventory)
	}
}
