package cmd

import (
	"context"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

type MockClient struct {
	fastpathv2.UnimplementedFastPathServiceServer
	CreateFunc      func(ctx context.Context, req *fastpathv2.CreateSandboxRequest) (*fastpathv2.CreateSandboxResponse, error)
	GetFunc         func(ctx context.Context, req *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error)
	DiagnosticsFunc func(ctx context.Context, req *fastpathv2.SandboxDiagnosticsRequest) (*fastpathv2.SandboxDiagnosticsResponse, error)
	PauseFunc       func(ctx context.Context, req *fastpathv2.PauseSandboxRequest) (*fastpathv2.PauseSandboxResponse, error)
	ResumeFunc      func(ctx context.Context, req *fastpathv2.ResumeSandboxRequest) (*fastpathv2.ResumeSandboxResponse, error)
}

func (m *MockClient) CreateRootfsSandbox(ctx context.Context, in *fastpathv2.CreateRootfsSandboxRequest, opts ...grpc.CallOption) (*fastpathv2.CreateSandboxResponse, error) {
	panic("unexpected CreateRootfsSandbox call")
}

func (m *MockClient) CreateSandbox(ctx context.Context, in *fastpathv2.CreateSandboxRequest, opts ...grpc.CallOption) (*fastpathv2.CreateSandboxResponse, error) {
	if m.CreateFunc != nil {
		return m.CreateFunc(ctx, in)
	}
	return &fastpathv2.CreateSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{}}, nil
}

func (m *MockClient) DeleteSandbox(ctx context.Context, in *fastpathv2.DeleteRequest, opts ...grpc.CallOption) (*fastpathv2.DeleteResponse, error) {
	return &fastpathv2.DeleteResponse{}, nil
}
func (m *MockClient) ListSandboxes(ctx context.Context, in *fastpathv2.ListSandboxesRequest, opts ...grpc.CallOption) (*fastpathv2.ListSandboxesResponse, error) {
	return &fastpathv2.ListSandboxesResponse{}, nil
}
func (m *MockClient) GetSandbox(ctx context.Context, in *fastpathv2.GetSandboxRequest, opts ...grpc.CallOption) (*fastpathv2.GetSandboxResponse, error) {
	if m.GetFunc != nil {
		return m.GetFunc(ctx, in)
	}
	return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
		Runtime: &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_READY},
		Ready:   true,
	}}, nil
}
func (m *MockClient) GetSandboxDiagnostics(ctx context.Context, in *fastpathv2.SandboxDiagnosticsRequest, opts ...grpc.CallOption) (*fastpathv2.SandboxDiagnosticsResponse, error) {
	if m.DiagnosticsFunc != nil {
		return m.DiagnosticsFunc(ctx, in)
	}
	return &fastpathv2.SandboxDiagnosticsResponse{}, nil
}
func (m *MockClient) UpdateSandbox(ctx context.Context, in *fastpathv2.UpdateSandboxRequest, opts ...grpc.CallOption) (*fastpathv2.UpdateSandboxResponse, error) {
	return &fastpathv2.UpdateSandboxResponse{}, nil
}
func (m *MockClient) ResolveEndpoint(ctx context.Context, in *fastpathv2.ResolveEndpointRequest, opts ...grpc.CallOption) (*fastpathv2.ResolveEndpointResponse, error) {
	return &fastpathv2.ResolveEndpointResponse{}, nil
}
func (m *MockClient) GetPool(ctx context.Context, in *fastpathv2.GetPoolRequest, opts ...grpc.CallOption) (*fastpathv2.PoolInfo, error) {
	return &fastpathv2.PoolInfo{}, nil
}
func (m *MockClient) ListPools(ctx context.Context, in *fastpathv2.ListPoolsRequest, opts ...grpc.CallOption) (*fastpathv2.ListPoolsResponse, error) {
	return &fastpathv2.ListPoolsResponse{}, nil
}
func (m *MockClient) CreateSandboxSnapshot(ctx context.Context, in *fastpathv2.CreateSandboxSnapshotRequest, opts ...grpc.CallOption) (*fastpathv2.CreateSandboxSnapshotResponse, error) {
	return &fastpathv2.CreateSandboxSnapshotResponse{Snapshot: &fastpathv2.SandboxSnapshotInfo{}}, nil
}
func (m *MockClient) GetSandboxSnapshot(ctx context.Context, in *fastpathv2.GetSandboxSnapshotRequest, opts ...grpc.CallOption) (*fastpathv2.GetSandboxSnapshotResponse, error) {
	return &fastpathv2.GetSandboxSnapshotResponse{Snapshot: &fastpathv2.SandboxSnapshotInfo{}}, nil
}
func (m *MockClient) DeleteSandboxSnapshot(ctx context.Context, in *fastpathv2.DeleteSandboxSnapshotRequest, opts ...grpc.CallOption) (*fastpathv2.DeleteSandboxSnapshotResponse, error) {
	return &fastpathv2.DeleteSandboxSnapshotResponse{}, nil
}
func (m *MockClient) DeleteSnapshotManifest(ctx context.Context, in *fastpathv2.DeleteSnapshotManifestRequest, opts ...grpc.CallOption) (*fastpathv2.DeleteSnapshotManifestResponse, error) {
	return &fastpathv2.DeleteSnapshotManifestResponse{}, nil
}
func (m *MockClient) PauseSandbox(ctx context.Context, in *fastpathv2.PauseSandboxRequest, opts ...grpc.CallOption) (*fastpathv2.PauseSandboxResponse, error) {
	if m.PauseFunc != nil {
		return m.PauseFunc(ctx, in)
	}
	return &fastpathv2.PauseSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{}}, nil
}
func (m *MockClient) ResumeSandbox(ctx context.Context, in *fastpathv2.ResumeSandboxRequest, opts ...grpc.CallOption) (*fastpathv2.ResumeSandboxResponse, error) {
	if m.ResumeFunc != nil {
		return m.ResumeFunc(ctx, in)
	}
	return &fastpathv2.ResumeSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{}}, nil
}
func (m *MockClient) InvokeHandlerAction(ctx context.Context, in *fastpathv2.InvokeHandlerActionRequest, opts ...grpc.CallOption) (*fastpathv2.InvokeHandlerActionResponse, error) {
	return &fastpathv2.InvokeHandlerActionResponse{Result: &fastpathv2.HandlerActionResult{}}, nil
}

func TestRunCommand(t *testing.T) {
	mockClient := &MockClient{}
	mockClient.GetFunc = func(context.Context, *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
		t.Fatal("unexpected GetSandbox after a ready CreateSandbox response")
		return nil, nil
	}
	clientFactory = func() (fastpathv2.FastPathServiceClient, *grpc.ClientConn, error) {
		return mockClient, nil, nil
	}

	var capturedReq *fastpathv2.CreateSandboxRequest
	mockClient.CreateFunc = func(ctx context.Context, req *fastpathv2.CreateSandboxRequest) (*fastpathv2.CreateSandboxResponse, error) {
		capturedReq = req
		return &fastpathv2.CreateSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
			Identity: &fastpathv2.SandboxIdentity{Uid: "test-sb-id", Name: "my-sandbox"}, Ready: true,
		}}, nil
	}

	viper.Reset()
	viper.Set("namespace", "test-ns")

	pool = ""
	image = ""
	requestID = ""

	rootCmd.SetArgs([]string{"run", "my-sandbox", "--image=alpine", "--pool=test-pool"})

	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if capturedReq == nil {
		t.Fatal("CreateSandbox was not called")
	}
	if capturedReq.Image != "alpine" {
		t.Errorf("expected image 'alpine', got '%s'", capturedReq.Image)
	}
	if capturedReq.RequestId != "my-sandbox" {
		t.Errorf("expected request_id to equal Sandbox name, got %q", capturedReq.RequestId)
	}
}

func TestRunCommandWaitsForCreatedSandbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		identity := &fastpathv2.SandboxIdentity{Name: "demo", Namespace: "test-ns", Uid: "created-uid"}
		mock := &MockClient{}
		mock.CreateFunc = func(context.Context, *fastpathv2.CreateSandboxRequest) (*fastpathv2.CreateSandboxResponse, error) {
			return &fastpathv2.CreateSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
				Identity: identity, Runtime: &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_CREATING},
			}}, nil
		}
		polls := 0
		mock.GetFunc = func(_ context.Context, req *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
			polls++
			ref := req.GetSandbox()
			require.Equal(t, identity.Name, ref.GetNamespacedName().GetName())
			require.Equal(t, identity.Namespace, ref.GetNamespacedName().GetNamespace())
			require.Equal(t, identity.Uid, ref.GetExpectedUid())
			return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
				Identity: identity,
				Runtime:  &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_READY},
				Ready:    polls >= 2,
			}}, nil
		}
		previousFactory := clientFactory
		t.Cleanup(func() { clientFactory = previousFactory })
		clientFactory = func() (fastpathv2.FastPathServiceClient, *grpc.ClientConn, error) {
			return mock, nil, nil
		}
		viper.Reset()
		viper.Set("namespace", identity.Namespace)
		rootCmd.SetArgs([]string{"run", identity.Name, "--image=alpine"})
		require.NoError(t, rootCmd.Execute())
		require.Equal(t, 2, polls)
	})
}

func TestWaitForSandboxReadyRejectsReplacement(t *testing.T) {
	mock := &MockClient{GetFunc: func(_ context.Context, req *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
		replacement := &fastpathv2.SandboxIdentity{Name: "demo", Namespace: "test-ns", Uid: "replacement-uid"}
		if uid := req.GetSandbox().GetExpectedUid(); uid != "" && uid != replacement.Uid {
			return nil, status.Error(codes.Aborted, "Sandbox UID changed")
		}
		return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{Identity: replacement, Ready: true}}, nil
	}}
	info, err := pollSandboxReady(t.Context(), mock, "demo", "test-ns", "created-uid", time.Millisecond)
	require.Nil(t, info)
	require.Equal(t, codes.Aborted, status.Code(err))
}

func TestWaitForSandboxReadyTerminalState(t *testing.T) {
	for _, state := range []fastpathv2.RuntimeState{
		fastpathv2.RuntimeState_RUNTIME_STATE_FAILED,
		fastpathv2.RuntimeState_RUNTIME_STATE_STOPPED,
	} {
		t.Run(state.String(), func(t *testing.T) {
			polls := 0
			mock := &MockClient{GetFunc: func(context.Context, *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
				polls++
				require.Equal(t, 1, polls, "unexpected poll after a terminal state")
				return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
					Runtime: &fastpathv2.RuntimeInfo{State: state},
				}}, nil
			}}
			info, err := pollSandboxReady(t.Context(), mock, "demo", "test-ns", "created-uid", time.Millisecond)
			require.Nil(t, info)
			require.ErrorContains(t, err, "Sandbox demo reached terminal state "+state.String())
		})
	}
}

func TestRunCommandWithFile(t *testing.T) {
	previousConfigFile := configFile
	t.Cleanup(func() { configFile = previousConfigFile })
	mockClient := &MockClient{}
	clientFactory = func() (fastpathv2.FastPathServiceClient, *grpc.ClientConn, error) {
		return mockClient, nil, nil // nil conn
	}
	var capturedReq *fastpathv2.CreateSandboxRequest
	mockClient.CreateFunc = func(ctx context.Context, req *fastpathv2.CreateSandboxRequest) (*fastpathv2.CreateSandboxResponse, error) {
		capturedReq = req
		return &fastpathv2.CreateSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{}}, nil
	}

	tmpFile, _ := os.CreateTemp("", "config.yaml")
	defer os.Remove(tmpFile.Name())
	tmpFile.WriteString(`
image: nginx
pool_ref: file-pool
working_dir: /workspace
`)
	tmpFile.Close()

	pool = ""
	image = ""
	requestID = ""

	rootCmd.SetArgs([]string{"run", "my-sandbox", "-f", tmpFile.Name(), "--pool=override-pool"})
	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if capturedReq.Image != "nginx" {
		t.Errorf("expected image 'nginx' (from file), got '%s'", capturedReq.Image)
	}
	if capturedReq.PoolRef != "override-pool" {
		t.Errorf("expected pool 'override-pool' (from flag), got '%s'", capturedReq.PoolRef)
	}
	if capturedReq.WorkingDir != "/workspace" {
		t.Errorf("expected working dir '/workspace', got '%s'", capturedReq.WorkingDir)
	}
}

func TestPollSandboxReadyToleratesTransientUnavailable(t *testing.T) {
	calls := 0
	mockClient := &MockClient{
		GetFunc: func(_ context.Context, req *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
			require.Equal(t, "uid-1", req.GetSandbox().GetExpectedUid())
			calls++
			if calls == 1 {
				return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
					Runtime: &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_UNAVAILABLE},
				}}, nil
			}
			return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
				Identity: &fastpathv2.SandboxIdentity{Name: "sb-1", Uid: "uid-1"},
				Runtime:  &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_READY},
				Ready:    true,
			}}, nil
		},
	}
	info, err := pollSandboxReady(context.Background(), mockClient, "sb-1", "test-ns", "uid-1", time.Millisecond)
	if err != nil {
		t.Fatalf("expected transient UNAVAILABLE to recover, got error: %v", err)
	}
	if calls != 2 || !info.GetReady() {
		t.Fatalf("expected 2 polls ending ready, got calls=%d ready=%v", calls, info.GetReady())
	}

	failedClient := &MockClient{
		GetFunc: func(_ context.Context, _ *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
			return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
				Runtime: &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_FAILED},
			}}, nil
		},
	}
	if _, err := pollSandboxReady(context.Background(), failedClient, "sb-1", "test-ns", "uid-1", time.Millisecond); err == nil || !strings.Contains(err.Error(), "terminal state") {
		t.Fatalf("expected terminal failure error, got %v", err)
	}

	unavailablePolls := 0
	persistentUnavailableClient := &MockClient{
		GetFunc: func(_ context.Context, _ *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
			unavailablePolls++
			return &fastpathv2.GetSandboxResponse{Sandbox: &fastpathv2.SandboxInfo{
				Runtime: &fastpathv2.RuntimeInfo{State: fastpathv2.RuntimeState_RUNTIME_STATE_UNAVAILABLE},
			}}, nil
		},
	}
	if _, err := pollSandboxReady(context.Background(), persistentUnavailableClient, "sb-1", "test-ns", "uid-1", time.Millisecond); err == nil || !strings.Contains(err.Error(), "RUNTIME_STATE_UNAVAILABLE") {
		t.Fatalf("expected bounded failure on persistent UNAVAILABLE, got %v", err)
	}
	if unavailablePolls != maxConsecutiveUnavailablePolls {
		t.Fatalf("expected %d consecutive UNAVAILABLE polls before failing, got %d", maxConsecutiveUnavailablePolls, unavailablePolls)
	}
}

func TestParsePausedRetentionFlag(t *testing.T) {
	policy, err := parsePausedRetentionFlag("")
	if err != nil || policy != nil {
		t.Fatalf("expected nil policy for empty string, got (%v, %v)", policy, err)
	}
	policy, err = parsePausedRetentionFlag("unlimited")
	if err != nil || policy == nil || policy.Mode != fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED {
		t.Fatalf("expected Unlimited policy, got (%v, %v)", policy, err)
	}
	policy, err = parsePausedRetentionFlag("24h")
	if err != nil || policy == nil || policy.Mode != fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION || policy.DurationSeconds != 86400 {
		t.Fatalf("expected 86400s Duration policy, got (%v, %v)", policy, err)
	}
	if _, err := parsePausedRetentionFlag("0s"); err == nil {
		t.Fatal("expected error for 0s paused retention")
	}
	if _, err := parsePausedRetentionFlag("500ms"); err == nil {
		t.Fatal("expected error for sub-second paused retention")
	}
}
