package main

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

func TestJanitorKubeClientTuningFlagsAndValidation(t *testing.T) {
	t.Run("defaults avoid 5 QPS client-go throttle", func(t *testing.T) {
		var cfg janitorFlags
		fs := flag.NewFlagSet("janitor", flag.ContinueOnError)
		bindJanitorFlags(fs, &cfg)
		require.NoError(t, fs.Parse(nil))
		require.Equal(t, 50.0, cfg.kubeClientQPS)
		require.Equal(t, 100, cfg.kubeClientBurst)
		require.NoError(t, validateKubeClientTuning(cfg.kubeClientQPS, cfg.kubeClientBurst))

		var restCfg rest.Config
		applyKubeClientTuning(&restCfg, cfg.kubeClientQPS, cfg.kubeClientBurst)
		require.Equal(t, float32(50), restCfg.QPS)
		require.Equal(t, 100, restCfg.Burst)
	})

	t.Run("custom QPS and Burst overrides", func(t *testing.T) {
		var cfg janitorFlags
		fs := flag.NewFlagSet("janitor", flag.ContinueOnError)
		bindJanitorFlags(fs, &cfg)
		require.NoError(t, fs.Parse([]string{"--kube-client-qps=75", "--kube-client-burst=150"}))
		require.NoError(t, validateKubeClientTuning(cfg.kubeClientQPS, cfg.kubeClientBurst))

		var restCfg rest.Config
		applyKubeClientTuning(&restCfg, cfg.kubeClientQPS, cfg.kubeClientBurst)
		require.Equal(t, float32(75), restCfg.QPS)
		require.Equal(t, 150, restCfg.Burst)
	})

	t.Run("zero pair keeps client-go defaults", func(t *testing.T) {
		var cfg janitorFlags
		fs := flag.NewFlagSet("janitor", flag.ContinueOnError)
		bindJanitorFlags(fs, &cfg)
		require.NoError(t, fs.Parse([]string{"--kube-client-qps=0", "--kube-client-burst=0"}))
		require.NoError(t, validateKubeClientTuning(cfg.kubeClientQPS, cfg.kubeClientBurst))

		var restCfg rest.Config
		applyKubeClientTuning(&restCfg, cfg.kubeClientQPS, cfg.kubeClientBurst)
		require.Zero(t, restCfg.QPS)
		require.Zero(t, restCfg.Burst)
	})

	t.Run("unpaired or negative tuning fails validation", func(t *testing.T) {
		require.ErrorContains(t, validateKubeClientTuning(50, 0), "must be set together")
		require.ErrorContains(t, validateKubeClientTuning(0, 100), "must be set together")
		require.ErrorContains(t, validateKubeClientTuning(-1, 10), "must not be negative")
		require.ErrorContains(t, validateKubeClientTuning(10, -1), "must not be negative")
	})

	t.Run("buildKubernetesClients constructs clients with tuned rate limiter", func(t *testing.T) {
		kubeconfigPath := filepath.Join(t.TempDir(), "kubeconfig")
		kubeconfigYAML := `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
  name: local
contexts:
- context:
    cluster: local
    user: janitor
  name: local
current-context: local
users:
- name: janitor
  user:
    token: test-token
`
		require.NoError(t, os.WriteFile(kubeconfigPath, []byte(kubeconfigYAML), 0o600))
		clientset, k8sClient, err := buildKubernetesClients(kubeconfigPath, defaultKubeClientQPS, defaultKubeClientBurst)
		require.NoError(t, err)
		require.NotNil(t, clientset)
		require.NotNil(t, k8sClient)
		require.InDelta(t, defaultKubeClientQPS, float64(clientset.RESTClient().GetRateLimiter().QPS()), 0.001)
	})
}
