package oci_test

import (
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestNodeDaemonDownloadConfig(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("node launcher requires Linux flock")
	}
	raw, err := os.ReadFile("node-daemon.sh")
	require.NoError(t, err)
	type testCase struct {
		name, wantErr  string
		env            []string
		enabled        bool
		delay, maxMBps int
	}
	cases := []testCase{
		{name: "overflow cache size", env: []string{"OVERLAYBD_CACHE_SIZE_GB=4294967296"}, wantErr: "OVERLAYBD_CACHE_SIZE_GB must be a positive integer"},
		{name: "defaults", delay: 300, maxMBps: 100},
		{name: "escaped paths", delay: 300, maxMBps: 100},
		{name: "enabled", env: []string{"OVERLAYBD_DOWNLOAD_ENABLE=true", "OVERLAYBD_DOWNLOAD_DELAY=7", "OVERLAYBD_DOWNLOAD_MAX_MBPS=23"}, enabled: true, delay: 7, maxMBps: 23},
		{name: "zero delay and unlimited rate", env: []string{"OVERLAYBD_DOWNLOAD_ENABLE=true", "OVERLAYBD_DOWNLOAD_DELAY=0", "OVERLAYBD_DOWNLOAD_MAX_MBPS=0"}, enabled: true},
		{name: "maximum int32", env: []string{"OVERLAYBD_DOWNLOAD_DELAY=2147483647", "OVERLAYBD_DOWNLOAD_MAX_MBPS=2147483647"}, delay: 2147483647, maxMBps: 2147483647},
	}
	for _, value := range []string{"", "TRUE", "1", "yes", "false,\"enable\":true"} {
		cases = append(cases, testCase{name: "invalid enable " + value, env: []string{"OVERLAYBD_DOWNLOAD_ENABLE=" + value}, wantErr: "OVERLAYBD_DOWNLOAD_ENABLE must be true or false"})
	}
	for _, key := range []string{"OVERLAYBD_DOWNLOAD_DELAY", "OVERLAYBD_DOWNLOAD_MAX_MBPS", "OVERLAYBD_CACHE_SIZE_GB"} {
		for _, value := range []string{"-1", "1.5", "01", "+1", " 1", "1e3", "999999999999999999999999", "1,\"other\":true"} {
			wantErr := key + " must be an integer between 0 and"
			if key == "OVERLAYBD_CACHE_SIZE_GB" {
				wantErr = key + " must be a positive integer"
			}
			cases = append(cases, testCase{name: key + "=" + value, env: []string{key + "=" + value}, wantErr: wantErr})
		}
	}
	for _, key := range []string{"OVERLAYBD_DOWNLOAD_DELAY", "OVERLAYBD_DOWNLOAD_MAX_MBPS"} {
		for _, value := range []string{"", "2147483648"} {
			cases = append(cases, testCase{name: key + "=" + value, env: []string{key + "=" + value}, wantErr: key + " must be an integer between 0 and 2147483647"})
		}
	}
	// The development DaemonSet must preserve the launcher's defaults.
	manifest, err := os.ReadFile("../../config/dev/agent-daemonset.yaml")
	require.NoError(t, err)
	var ds struct {
		Kind string `yaml:"kind"`
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Name string                         `yaml:"name"`
						Env  []struct{ Name, Value string } `yaml:"env"`
					} `yaml:"containers"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	decoder := yaml.NewDecoder(strings.NewReader(string(manifest)))
	for {
		err := decoder.Decode(&ds)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if ds.Kind == "DaemonSet" {
			break
		}
	}
	require.Equal(t, "DaemonSet", ds.Kind)
	dev := testCase{name: "development manifest", delay: 300, maxMBps: 100}
	for _, container := range ds.Spec.Template.Spec.Containers {
		if container.Name == "overlaybd-ublkd" {
			for _, env := range container.Env {
				if strings.HasPrefix(env.Name, "OVERLAYBD_DOWNLOAD_") {
					dev.env = append(dev.env, env.Name+"="+env.Value)
				}
			}
		}
	}
	require.Len(t, dev.env, 3)
	cases = append(cases, dev)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			socketDir, tools := filepath.Join(dir, "socket"), filepath.Join(dir, "tools")
			require.NoError(t, os.MkdirAll(socketDir, 0700))
			require.NoError(t, os.MkdirAll(tools, 0700))
			stateRoot := filepath.Join(dir, "state")
			if tc.name == "escaped paths" {
				stateRoot = filepath.Join(dir, "state with \"quotes\" and \\slash\nand newline")
			}
			script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
			launcher := filepath.Join(dir, "launcher.sh")
			require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))
			require.NoError(t, os.WriteFile(filepath.Join(tools, "overlaybd-ublkd"), []byte("#!/bin/sh\ntouch \"$TEST_STARTED\"\nexit 0\n"), 0755))
			record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
			require.NoError(t, os.WriteFile(record, []byte("existing"), 0600))
			command := exec.Command("sh", launcher)
			command.Env = append(os.Environ(), "FAST_SANDBOX_STATE_ROOT="+stateRoot, "TEST_STARTED="+filepath.Join(dir, "started"))
			// Verify that download settings and custom log rotation survive the same config write.
			command.Env = append(command.Env, "OVERLAYBD_LOG_PATH=/dev/stderr", "OVERLAYBD_LOG_LEVEL=2", "OVERLAYBD_LOG_SIZE_MB=48", "OVERLAYBD_LOG_ROTATE_NUM=6")
			command.Env = append(command.Env, tc.env...)
			out, err := command.CombinedOutput()
			if tc.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, string(out), tc.wantErr)
				require.NoFileExists(t, filepath.Join(dir, "started"))
				require.NoFileExists(t, filepath.Join(socketDir, "service.json"))
				require.FileExists(t, record, "invalid config must not revoke an existing daemon's attestation")
				return
			}
			require.NoError(t, err, "%s", out)
			require.FileExists(t, filepath.Join(dir, "started"))
			data, err := os.ReadFile(filepath.Join(socketDir, "service.json"))
			require.NoError(t, err)
			var config struct {
				Download struct {
					Enable  bool
					Delay   int
					MaxMBps int
				}
				LogConfig struct {
					LogPath                           string
					LogLevel, LogSizeMB, LogRotateNum int
				}
				P2PConfig   struct{ Enable bool }
				CacheConfig struct {
					CacheDir    string
					CacheSizeGB int
				}
				CredentialConfig struct{ Path string }
			}
			require.NoError(t, json.Unmarshal(data, &config))
			require.Equal(t, tc.enabled, config.Download.Enable)
			require.Equal(t, tc.delay, config.Download.Delay)
			require.Equal(t, tc.maxMBps, config.Download.MaxMBps)
			require.Equal(t, "/dev/stderr", config.LogConfig.LogPath)
			require.Equal(t, 2, config.LogConfig.LogLevel)
			require.Equal(t, 48, config.LogConfig.LogSizeMB)
			require.Equal(t, 6, config.LogConfig.LogRotateNum)
			require.False(t, config.P2PConfig.Enable)
			require.Equal(t, 16, config.CacheConfig.CacheSizeGB)
			require.Equal(t, filepath.Join(stateRoot, "overlaybd/cache"), config.CacheConfig.CacheDir)
			require.Equal(t, filepath.Join(socketDir, "cred.json"), config.CredentialConfig.Path)
		})
	}
}
