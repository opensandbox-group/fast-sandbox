package hostready

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestManagerPassInstallsChecksAndApplies(t *testing.T) {
	assetsDir := filepath.Join(t.TempDir(), "fc")
	if err := os.MkdirAll(assetsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A pre-verified asset layout keeps the manager off the network.
	config := AssetConfig{
		Dir:          assetsDir,
		ReleaseBase:  "http://127.0.0.1:1",
		VerifyBinary: func(string) error { return nil },
	}
	probes, _ := healthyProbes(t)
	client := &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}}
	manager := NewManager(ManagerConfig{
		NodeName: "node-1",
		Client:   client,
		Check:    CheckConfig{StateRoot: t.TempDir(), AssetsDir: assetsDir},
		Assets:   &config,
		Probes:   probes.probes(assetsDir),
	})
	manager.pass(context.Background())
	report, ok := manager.Snapshot()
	if !ok || !report.Ready {
		t.Fatalf("expected a ready snapshot, ok=%v report=%s", ok, report.String())
	}
	ready, summary := manager.Health()
	if !ready || summary != report.Summary {
		t.Fatalf("Health must mirror the report: %v %q", ready, summary)
	}
	if len(client.labelPatches) != 1 {
		t.Fatalf("the pass must converge the labels, got %d patches", len(client.labelPatches))
	}
}

func TestManagerHealthBeforeFirstPass(t *testing.T) {
	manager := NewManager(ManagerConfig{})
	ready, summary := manager.Health()
	if ready || summary != "check pending" {
		t.Fatalf("expected a pending health, got %v %q", ready, summary)
	}
	if cordoned, observed := manager.Cordoned(); observed || cordoned {
		t.Fatalf("a checks-only manager has no node observation, got cordoned=%t observed=%t", cordoned, observed)
	}
}

// TestManagerCordonedFollowsThePass wires the cordon observation through the
// same pass as the readiness labels; the Fastlets read it from the health
// endpoint (#282).
func TestManagerCordonedFollowsThePass(t *testing.T) {
	probes, assets := healthyProbes(t)
	client := &fakeNodeClient{node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}}
	manager := NewManager(ManagerConfig{
		NodeName: "node-1",
		Client:   client,
		Check:    CheckConfig{StateRoot: t.TempDir(), AssetsDir: assets},
		Probes:   probes.probes(assets),
	})
	manager.pass(context.Background())
	if cordoned, observed := manager.Cordoned(); !observed || cordoned {
		t.Fatalf("expected an observed, uncordoned node, got cordoned=%t observed=%t", cordoned, observed)
	}
	client.node.Spec.Unschedulable = true
	manager.pass(context.Background())
	if cordoned, observed := manager.Cordoned(); !observed || !cordoned {
		t.Fatalf("expected the next pass to report the cordon, got cordoned=%t observed=%t", cordoned, observed)
	}
}

func TestManagerReloadsSettingsEachPass(t *testing.T) {
	probes, assets := healthyProbes(t)
	var passes atomic.Int32
	manager := NewManager(ManagerConfig{
		Check:  CheckConfig{StateRoot: t.TempDir(), AssetsDir: assets},
		Probes: probes.probes(assets),
		Settings: func() (Settings, error) {
			passes.Add(1)
			return Settings{Check: CheckConfig{StateRoot: t.TempDir(), AssetsDir: assets}, Interval: time.Millisecond}, nil
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		manager.Run(ctx)
		close(done)
	}()
	// Several fast passes (1ms interval) must complete; the Settings func
	// is re-read before every pass.
	deadline := time.After(5 * time.Second)
	for passes.Load() < 3 {
		select {
		case <-done:
			t.Fatal("Run must keep looping while the context is live")
		case <-deadline:
			t.Fatal("expected periodic passes with the reloaded interval")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run must return when the context is canceled")
	}
	report, ok := manager.Snapshot()
	require.True(t, ok, "expected a completed pass")
	require.True(t, report.Ready)
}

func TestManagerKeepsSettingsOnReloadError(t *testing.T) {
	probes, assets := healthyProbes(t)
	manager := NewManager(ManagerConfig{
		Check:  CheckConfig{StateRoot: t.TempDir(), AssetsDir: assets},
		Probes: probes.probes(assets),
		Settings: func() (Settings, error) {
			return Settings{}, errors.New("config broke")
		},
	})
	manager.reloadSettings()
	// The static settings survive the failed reload.
	require.Equal(t, DefaultInterval, manager.current.Interval)
	_, ok := manager.Snapshot()
	require.False(t, ok, "no pass has run yet")
}

func TestManagerRejectsIncompleteVersionedInstallation(t *testing.T) {
	probes, assets := healthyProbes(t)
	bundle := versionBundleFixture(t)
	require.NoError(t, os.Remove(filepath.Join(bundle, "versions", "1.17.0", "jailer")))
	manager := NewManager(ManagerConfig{
		Check:  CheckConfig{StateRoot: t.TempDir(), AssetsDir: assets},
		Assets: &AssetConfig{Dir: assets, BundleDir: bundle, VerifyBinary: func(string) error { return nil }},
		Probes: probes.probes(assets),
	})
	manager.pass(t.Context())
	report, ok := manager.Snapshot()
	require.True(t, ok)
	require.False(t, report.Ready)
	require.Contains(t, report.String(), "fc-assets-install")
}

func TestManagerRetriesPromptlyAfterFailedPass(t *testing.T) {
	fake, assets := healthyProbes(t)
	probes := fake.probes(assets)
	var attempts atomic.Int32
	probes.CheckOCI = func(context.Context) error {
		if attempts.Add(1) == 1 {
			return errors.New("ublkd still recovering")
		}
		return nil
	}
	manager := NewManager(ManagerConfig{
		Check:                CheckConfig{StateRoot: t.TempDir(), AssetsDir: assets, OCIEnabled: true, OCICheckTimeout: time.Second},
		Interval:             5 * time.Minute,
		FailureRetryInterval: 20 * time.Millisecond,
		Probes:               probes,
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		manager.Run(ctx)
		close(done)
	}()
	require.Eventually(t, func() bool {
		report, ok := manager.Snapshot()
		return ok && report.Ready
	}, 2*time.Second, 10*time.Millisecond, "manager must recheck on FailureRetryInterval instead of waiting 5m")
	require.GreaterOrEqual(t, attempts.Load(), int32(2))
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run must exit promptly on context cancel")
	}
}
