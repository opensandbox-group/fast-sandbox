package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoadAgentConfigMissingFileYieldsDefaults(t *testing.T) {
	config, err := loadAgentConfig(filepath.Join(t.TempDir(), "absent.yaml"))
	require.NoError(t, err)
	require.Equal(t, defaultSocketPath, config.Socket)
	require.Equal(t, defaultStateRoot, config.StateRoot)
	require.Equal(t, "/etc/hostname", config.HostnameFile)
	require.Equal(t, "disabled", config.p2pMode(), "p2p must default to disabled (direct S3)")
	require.False(t, config.NodeReadiness.Enabled)
	// Thresholds/interval resolve against the hostready package defaults
	// in the settings loader; the raw config stays empty.
	require.Empty(t, config.NodeReadiness.Interval)
	require.Empty(t, config.NodeReadiness.MinFree)
	require.Empty(t, config.NodeReadiness.MinMemory)
}

func TestReadinessSettingsOCIEnabled(t *testing.T) {
	for _, enabled := range []string{"true", "false", "", "invalid"} {
		t.Run("enabled="+enabled, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", enabled)
			settings, err := readinessSettings(filepath.Join(t.TempDir(), "missing.yaml"), t.TempDir())()
			require.NoError(t, err)
			require.Equal(t, enabled == "true", settings.Check.OCIEnabled)
		})
	}
}

func TestReadinessSettingsOCICheckTimeout(t *testing.T) {
	tests := []struct {
		name        string
		ociEnabled  string
		mode        string
		wantTimeout time.Duration
		wantErr     string
	}{
		{name: "defaults", ociEnabled: "true", wantTimeout: 90 * time.Second},
		{name: "auto mode", ociEnabled: "true", mode: "auto", wantTimeout: 90 * time.Second},
		{name: "off mode", ociEnabled: "true", mode: "off", wantTimeout: 10 * time.Second},
		{name: "oci disabled ignores invalid recovery mode", ociEnabled: "false", mode: "bogus", wantTimeout: 0},
		{name: "manual mode rejected", ociEnabled: "true", mode: "manual", wantErr: "OVERLAYBD_RECOVERY_MODE"},
		{name: "invalid mode", ociEnabled: "true", mode: "bogus", wantErr: "OVERLAYBD_RECOVERY_MODE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", tc.ociEnabled)
			t.Setenv("OVERLAYBD_RECOVERY_MODE", tc.mode)
			settings, err := readinessSettings(filepath.Join(t.TempDir(), "missing.yaml"), t.TempDir())()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantTimeout, settings.Check.OCICheckTimeout)
		})
	}
}

func TestLoadAgentConfigParsesP2PAndFillsDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	payload := `
socket: /tmp/agent.sock
stateRoot: /tmp/state
p2p:
  dart:
    addr: http://127.0.0.1:9000
    cacheSize: 4GiB
nodeReadiness:
  enabled: true
  interval: 30s
  minFree: 5GiB
`
	require.NoError(t, os.WriteFile(path, []byte(payload), 0o644))
	config, err := loadAgentConfig(path)
	require.NoError(t, err)
	require.Equal(t, "/tmp/agent.sock", config.Socket)
	require.Equal(t, "dart", config.p2pMode())
	require.Equal(t, "http://127.0.0.1:9000", config.P2P.Dart.Addr)
	require.Equal(t, "dart", config.P2P.Dart.Bin, "omitted p2p.dart fields must default")
	require.Equal(t, "127.0.0.1:8147", config.P2P.Dart.Admin)
	require.Equal(t, "4GiB", config.P2P.Dart.CacheSize)
	require.True(t, config.NodeReadiness.Enabled)
	require.Equal(t, "30s", config.NodeReadiness.Interval)
	require.Equal(t, "5GiB", config.NodeReadiness.MinFree)
}

func TestLoadAgentConfigExternalGatewayDefaultsRoutePrefix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	payload := `
p2p:
  gateway:
    addr: http://127.0.0.1:7500
`
	require.NoError(t, os.WriteFile(path, []byte(payload), 0o644))
	config, err := loadAgentConfig(path)
	require.NoError(t, err)
	require.Equal(t, "external", config.p2pMode())
	require.Equal(t, "http://127.0.0.1:7500", config.P2P.Gateway.Addr)
	require.Equal(t, "/dart/", config.P2P.Gateway.RoutePrefix, "omitted routePrefix must default to the DART route")

	payload = `
p2p:
  gateway:
    addr: http://127.0.0.1:7500
    routePrefix: /peer-blocks
`
	require.NoError(t, os.WriteFile(path, []byte(payload), 0o644))
	config, err = loadAgentConfig(path)
	require.NoError(t, err)
	require.Equal(t, "/peer-blocks", config.P2P.Gateway.RoutePrefix, "an explicit routePrefix is kept verbatim (the pull layer normalizes it)")
}

func TestLoadAgentConfigDeprecatedDartAliasMigrates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	payload := `
dart:
  addr: http://127.0.0.1:9000
  cacheSize: 4GiB
`
	require.NoError(t, os.WriteFile(path, []byte(payload), 0o644))
	config, err := loadAgentConfig(path)
	require.NoError(t, err)
	require.Equal(t, "dart", config.p2pMode(), "the deprecated dart section must still enable DART")
	require.Nil(t, config.Dart, "the deprecated section is merged into p2p")
	require.Equal(t, "http://127.0.0.1:9000", config.P2P.Dart.Addr)
	require.Equal(t, "dart", config.P2P.Dart.Bin, "omitted dart fields must default")
	require.Equal(t, "127.0.0.1:8147", config.P2P.Dart.Admin)
	require.Equal(t, "4GiB", config.P2P.Dart.CacheSize)
}

func TestLoadAgentConfigP2PAndDartMutuallyExclusive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	payload := `
p2p:
  gateway:
    addr: http://127.0.0.1:7500
dart:
  addr: http://127.0.0.1:8145
`
	require.NoError(t, os.WriteFile(path, []byte(payload), 0o644))
	_, err := loadAgentConfig(path)
	require.Error(t, err, "exactly one peer-distribution provider may be configured")
	require.Contains(t, err.Error(), "mutually exclusive")
}

func TestLoadAgentConfigInvalidYAMLFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	require.NoError(t, os.WriteFile(path, []byte("socket: [unclosed"), 0o644))
	_, err := loadAgentConfig(path)
	require.Error(t, err, "a present-but-invalid config must fail startup")
}

func TestReadinessSettingsVolumeStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.yaml")
	payload := `
volumeStore:
  mountPath: /var/lib/fast-sandbox/volumes
  driver: auto
  seedSizes: ["1Gi", "10Gi"]
`
	require.NoError(t, os.WriteFile(path, []byte(payload), 0o644))
	t.Setenv("FAST_SANDBOX_VOLUME_DELIVERY_MODE", "csi-pvc")

	settings, err := readinessSettings(path, t.TempDir())()
	require.NoError(t, err)
	require.NotNil(t, settings.VolumeStore)
	require.Equal(t, "/var/lib/fast-sandbox/volumes", settings.VolumeStore.MountPath)
	require.Equal(t, "auto", settings.VolumeStore.Driver)
	require.Equal(t, "csi-pvc", settings.VolumeStore.DeliveryMode)
	require.Equal(t, []int64{1 << 30, 10 << 30}, settings.VolumeStore.SeedSizes)

	// Invalid seed tier fails reload cleanly.
	require.NoError(t, os.WriteFile(path, []byte(`
volumeStore:
  mountPath: /var/lib/fast-sandbox/volumes
  seedSizes: ["invalid"]
`), 0o644))
	_, err = readinessSettings(path, t.TempDir())()
	require.ErrorContains(t, err, "volumeStore.seedSizes")
}

func TestLoadAgentConfigRejectsUnknownFieldsAndAcceptsEmptyYAML(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"empty":    "",
		"comments": "# comment only\n   \n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, name+".yaml")
			require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
			cfg, err := loadAgentConfig(path)
			require.NoError(t, err)
			require.Equal(t, defaultSocketPath, cfg.Socket)
			require.Equal(t, defaultStateRoot, cfg.StateRoot)
		})
	}

	for name, content := range map[string]string{
		"unknown-top-level": "state_root: /tmp/state\n",
		"unknown-nested":    "nodeReadiness:\n  enabled: true\n  min_free: 5GiB\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, name+".yaml")
			require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
			_, err := loadAgentConfig(path)
			require.Error(t, err)
			require.Contains(t, err.Error(), "not found in type")
		})
	}
}
