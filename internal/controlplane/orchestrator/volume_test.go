package orchestrator

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type volumeTestRegistry struct {
	fakeRegistry
	all []placement.FastletInfo
}

func (r *volumeTestRegistry) GetAllFastlets() []placement.FastletInfo {
	return append([]placement.FastletInfo(nil), r.all...)
}

type volumeTestFastletClient struct {
	fakeFastletClient
	calls []struct {
		ip  string
		req fastletapi.ReconcileVolumeRequest
	}
	errByIP map[string]error
}

func (c *volumeTestFastletClient) ReconcileVolume(_ context.Context, ip string, req *fastletapi.ReconcileVolumeRequest) (*fastletapi.ReconcileVolumeResponse, error) {
	c.calls = append(c.calls, struct {
		ip  string
		req fastletapi.ReconcileVolumeRequest
	}{ip: ip, req: *req})
	if err := c.errByIP[ip]; err != nil {
		return nil, err
	}
	return &fastletapi.ReconcileVolumeResponse{Reconciled: true}, nil
}

func makeVolumeFastlet(ns, pool, name, ip string, ready bool, caps ...string) placement.FastletInfo {
	return placement.FastletInfo{
		ID:           placement.NewFastletID(ns, name),
		Namespace:    ns,
		PoolName:     pool,
		PodName:      name,
		PodUID:       "uid-" + name,
		PodIP:        ip,
		PodReady:     ready,
		RuntimeReady: ready,
		Capabilities: caps,
	}
}

func TestReconcileDeletedSandboxVolumesStrictSamePoolSelection(t *testing.T) {
	ctx := context.Background()
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sb-paused",
			Namespace: "tenant-a",
			UID:       types.UID("uid-paused-1"),
		},
		Spec: apiv1alpha2.SandboxSpec{
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStatePaused,
			Volumes: []apiv1alpha2.SandboxVolumeSpec{
				{Name: "data", ClaimName: "claim-1"},
				{Name: "cache", ClaimName: "claim-2"},
			},
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimePaused,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID: "cp-1",
					FastletName:  "fl-checkpoint",
				},
			},
		},
	}

	t.Run("prefers last checkpoint fastlet in same pool", func(t *testing.T) {
		cpFastlet := makeVolumeFastlet("tenant-a", "pool-a", "fl-checkpoint", "10.0.0.1", true, fastletapi.CapabilityVolumeReconcile)
		otherSamePool := makeVolumeFastlet("tenant-a", "pool-a", "fl-a-other", "10.0.0.2", true, fastletapi.CapabilityVolumeReconcile)
		reg := &volumeTestRegistry{
			fakeRegistry: fakeRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{
				cpFastlet.ID:     cpFastlet,
				otherSamePool.ID: otherSamePool,
			}},
			all: []placement.FastletInfo{otherSamePool, cpFastlet},
		}
		client := &volumeTestFastletClient{}
		orch := &Orchestrator{Registry: reg, FastletClient: client}

		require.NoError(t, orch.ReconcileDeletedSandboxVolumes(ctx, sandbox))
		require.Len(t, client.calls, 2)
		assert.Equal(t, "10.0.0.1", client.calls[0].ip)
		assert.Equal(t, "claim-1", client.calls[0].req.ClaimName)
		assert.Equal(t, "uid-paused-1", client.calls[0].req.ExpectedSandboxUID)
		assert.Equal(t, "10.0.0.1", client.calls[1].ip)
		assert.Equal(t, "claim-2", client.calls[1].req.ClaimName)
	})

	t.Run("falls back to another fastlet in same pool when checkpoint fastlet fails", func(t *testing.T) {
		cpFastlet := makeVolumeFastlet("tenant-a", "pool-a", "fl-checkpoint", "10.0.0.1", true, fastletapi.CapabilityVolumeReconcile)
		backup := makeVolumeFastlet("tenant-a", "pool-a", "fl-backup", "10.0.0.2", true, fastletapi.CapabilityVolumeReconcile)
		reg := &volumeTestRegistry{
			fakeRegistry: fakeRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{
				cpFastlet.ID: cpFastlet,
				backup.ID:    backup,
			}},
			all: []placement.FastletInfo{cpFastlet, backup},
		}
		client := &volumeTestFastletClient{
			errByIP: map[string]error{"10.0.0.1": errors.New("connection refused")},
		}
		orch := &Orchestrator{Registry: reg, FastletClient: client}

		require.NoError(t, orch.ReconcileDeletedSandboxVolumes(ctx, sandbox))
		require.Len(t, client.calls, 4)
		assert.Equal(t, "10.0.0.2", client.calls[1].ip)
		assert.Equal(t, "10.0.0.2", client.calls[3].ip)
	})

	t.Run("strictly refuses cross-pool or non-capable fastlets", func(t *testing.T) {
		otherPool := makeVolumeFastlet("tenant-a", "pool-b", "fl-pool-b", "10.0.0.9", true, fastletapi.CapabilityVolumeReconcile)
		otherNS := makeVolumeFastlet("tenant-b", "pool-a", "fl-other-ns", "10.0.0.8", true, fastletapi.CapabilityVolumeReconcile)
		oldFastlet := makeVolumeFastlet("tenant-a", "pool-a", "fl-old", "10.0.0.3", true)
		reg := &volumeTestRegistry{
			fakeRegistry: fakeRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{
				otherPool.ID:  otherPool,
				otherNS.ID:    otherNS,
				oldFastlet.ID: oldFastlet,
			}},
			all: []placement.FastletInfo{otherPool, otherNS, oldFastlet},
		}
		client := &volumeTestFastletClient{}
		orch := &Orchestrator{Registry: reg, FastletClient: client}

		err := orch.ReconcileDeletedSandboxVolumes(ctx, sandbox)
		require.ErrorIs(t, err, ErrNoCandidate)
		assert.Empty(t, client.calls)
	})
}
