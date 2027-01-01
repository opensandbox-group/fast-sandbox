package cmd

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/pkg/sandboxclient"
)

type execRoute struct{ endpoint *url.URL }

func (r execRoute) Resolve(context.Context, sandboxclient.SandboxRef, sandboxclient.RouteTarget) (sandboxclient.Route, error) {
	return sandboxclient.Route{Endpoint: r.endpoint}, nil
}

func TestRunOpenSandboxCommandExitCode(t *testing.T) {
	const runtimeError = `{"type":"error","ename":"RuntimeError","evalue":"run failed"}`
	const complete = `{"type":"execution_complete","exit_code":0}`

	for _, tc := range []struct {
		name, event string
		wantCode    int
		wantName    string
		wantValue   string
	}{
		{"start failure", `{"type":"error","error":{"ename":"CommandExecError","evalue":"start failed"}}`, 1, "CommandExecError", "start failed"},
		{"runtime failure", runtimeError, 1, "RuntimeError", "run failed"},
		{"zero on error", `{"type":"error","exit_code":0,"ename":"CommandExecError","evalue":"0"}`, 1, "CommandExecError", "0"},
		{"out of range", `{"type":"error","ename":"RuntimeError","evalue":"256"}`, 1, "RuntimeError", "256"},
		{"signal", `{"type":"error","error":{"ename":"CommandTimeout","exit_code":-1,"evalue":"-1"}}`, -1, "CommandTimeout", "-1"},
		{"nested exit code", `{"type":"error","error":{"ename":"CommandExecError","exit_code":7,"evalue":"failed"}}`, 7, "CommandExecError", "failed"},
		{"top-level exit code", `{"type":"error","exit_code":8,"ename":"CommandExecError","evalue":"failed"}`, 8, "CommandExecError", "failed"},
		{"numeric value", `{"type":"error","error":{"ename":"CommandExecError","evalue":"9"}}`, 9, "CommandExecError", "9"},
		{"completion after error", runtimeError + "\n\ndata: " + complete, 1, "RuntimeError", "run failed"},
		{"success", complete, 0, "", ""},
		{"implicit success", `{"type":"execution_complete"}`, 0, "", ""},
		{"completion status", `{"type":"execution_complete","exit_code":10}`, 10, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, "data: %s\n\n", tc.event)
			}))
			defer server.Close()
			endpoint, err := url.Parse(server.URL)
			require.NoError(t, err)
			adapter := &sandboxclient.OpenSandboxExecd{Resolver: execRoute{endpoint}}
			result, err := runOpenSandboxCommand(t.Context(), adapter, sandboxclient.SandboxRef{Name: "sample"}, "echo ok", 0)
			require.NoError(t, err)
			require.Equal(t, tc.wantName, result.ErrorName)
			require.Equal(t, tc.wantValue, result.ErrorValue)
			require.NotNil(t, result.ExitCode)
			require.Equal(t, tc.wantCode, *result.ExitCode)
		})
	}
}
