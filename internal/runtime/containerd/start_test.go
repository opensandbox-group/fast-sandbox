package containerd

import (
	"context"
	"testing"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type startProbe struct {
	startErrors []error
	states      []containerd.ProcessStatus
	statusErr   error
	starts      int
	probes      int
}

func (p *startProbe) Start(context.Context) error {
	err := p.startErrors[p.starts]
	p.starts++
	return err
}

func (p *startProbe) Status(context.Context) (containerd.Status, error) {
	status := containerd.Status{Status: p.states[p.probes]}
	p.probes++
	return status, p.statusErr
}

func TestStartTaskOnlyRetriesConfirmedCreated(t *testing.T) {
	for _, test := range []struct {
		name        string
		startErrors []error
		states      []containerd.ProcessStatus
		statusErr   error
		want        runtimecontract.RuntimeObservation
		wantErr     error
	}{
		{"created retries the same task", []error{errdefs.ErrUnavailable, nil},
			[]containerd.ProcessStatus{containerd.Created}, nil, runtimecontract.RuntimeRunning, nil},
		{"repeated confirmed created fails", []error{errdefs.ErrUnavailable, errdefs.ErrUnavailable},
			[]containerd.ProcessStatus{containerd.Created, containerd.Created}, nil, runtimecontract.RuntimeStarting, errdefs.ErrUnavailable},
		{"lost success reply adopts running task", []error{errdefs.ErrUnavailable},
			[]containerd.ProcessStatus{containerd.Running}, nil, runtimecontract.RuntimeRunning, nil},
		{"unknown status retains resources", []error{errdefs.ErrUnavailable},
			[]containerd.ProcessStatus{containerd.Unknown}, errdefs.ErrUnavailable, runtimecontract.RuntimeUnknown, nil},
		{"retry can lose visibility", []error{errdefs.ErrUnavailable, errdefs.ErrUnavailable},
			[]containerd.ProcessStatus{containerd.Created, containerd.Unknown}, nil, runtimecontract.RuntimeUnknown, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			task := &startProbe{startErrors: test.startErrors, states: test.states, statusErr: test.statusErr}
			got, err := startTask(t.Context(), task)
			require.ErrorIs(t, err, test.wantErr)
			require.Equal(t, test.want, got)
			require.Equal(t, len(test.startErrors), task.starts)
			require.Equal(t, len(test.states), task.probes)
		})
	}
}
