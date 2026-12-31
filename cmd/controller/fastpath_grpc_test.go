package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

type panickingFastPathService struct {
	fastpathv2.UnimplementedFastPathServiceServer
}

func (panickingFastPathService) GetPool(_ context.Context, req *fastpathv2.GetPoolRequest) (*fastpathv2.PoolInfo, error) {
	if req.GetPoolName() == "panic" {
		panic("secret unary panic detail")
	}
	return &fastpathv2.PoolInfo{Name: req.GetPoolName()}, nil
}

type testStreamService interface{}

var testPanicStreamServiceDesc = grpc.ServiceDesc{
	ServiceName: "test.PanicStreamService",
	HandlerType: (*testStreamService)(nil),
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Explode",
			ServerStreams: true,
			Handler: func(_ any, _ grpc.ServerStream) error {
				panic("secret stream panic detail")
			},
		},
	},
}

func TestFastPathUnaryRecoveryInterceptor(t *testing.T) {
	info := &grpc.UnaryServerInfo{FullMethod: fastpathv2.FastPathService_CreateSandboxSnapshot_FullMethodName}

	t.Run("passes through normal response", func(t *testing.T) {
		resp, err := fastPathUnaryRecoveryInterceptor(t.Context(), "req", info, func(_ context.Context, _ any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, "ok", resp)
	})

	t.Run("passes through normal error", func(t *testing.T) {
		wantErr := status.Error(codes.Unavailable, "transient")
		resp, err := fastPathUnaryRecoveryInterceptor(t.Context(), "req", info, func(_ context.Context, _ any) (any, error) {
			return nil, wantErr
		})
		require.Nil(t, resp)
		require.ErrorIs(t, err, wantErr)
	})

	for _, tc := range []struct {
		name    string
		info    *grpc.UnaryServerInfo
		trigger func()
	}{
		{
			name: "string panic",
			info: info,
			trigger: func() {
				panic("secret string detail")
			},
		},
		{
			name: "error panic",
			info: info,
			trigger: func() {
				panic(errors.New("secret error detail"))
			},
		},
		{
			name: "nil pointer dereference with nil info",
			info: nil,
			trigger: func() {
				var ptr *int
				_ = *ptr
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := fastPathUnaryRecoveryInterceptor(t.Context(), "req", tc.info, func(_ context.Context, _ any) (any, error) {
				tc.trigger()
				return "unreachable", nil
			})
			require.Nil(t, resp)
			require.Equal(t, codes.Internal, status.Code(err))
			require.Equal(t, fastPathInternalErrorMessage, status.Convert(err).Message())
			require.NotContains(t, err.Error(), "secret")
		})
	}
}

func TestFastPathStreamRecoveryInterceptor(t *testing.T) {
	info := &grpc.StreamServerInfo{FullMethod: "/test.PanicStreamService/Explode"}

	t.Run("passes through normal nil error", func(t *testing.T) {
		err := fastPathStreamRecoveryInterceptor(nil, nil, info, func(_ any, _ grpc.ServerStream) error {
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("passes through normal error", func(t *testing.T) {
		wantErr := status.Error(codes.PermissionDenied, "denied")
		err := fastPathStreamRecoveryInterceptor(nil, nil, info, func(_ any, _ grpc.ServerStream) error {
			return wantErr
		})
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("recovers panic without leaking details", func(t *testing.T) {
		err := fastPathStreamRecoveryInterceptor(nil, nil, nil, func(_ any, _ grpc.ServerStream) error {
			panic("secret stream detail")
		})
		require.Equal(t, codes.Internal, status.Code(err))
		require.Equal(t, fastPathInternalErrorMessage, status.Convert(err).Message())
		require.NotContains(t, err.Error(), "secret")
	})
}

func TestNewFastPathGRPCServerRecoversPanics(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, nil)
	fastpathv2.RegisterFastPathServiceServer(server, panickingFastPathService{})
	server.RegisterService(&testPanicStreamServiceDesc, struct{}{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	client := fastpathv2.NewFastPathServiceClient(conn)

	// A panicking unary RPC must return codes.Internal without leaking internal
	// details and must record codes.Internal on the observability span.
	_, err = client.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "panic"})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, fastPathInternalErrorMessage, status.Convert(err).Message())
	require.NotContains(t, err.Error(), "secret")

	spans := recorder.Ended()
	require.NotEmpty(t, spans)
	panicSpan := spans[len(spans)-1]
	require.Equal(t, otelcodes.Error, panicSpan.Status().Code)
	require.Contains(t, panicSpan.Attributes(), attribute.String("rpc.grpc.status_code", codes.Internal.String()))

	// Subsequent healthy unary RPCs must continue serving on the same server.
	pool, err := client.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "healthy"})
	require.NoError(t, err)
	require.Equal(t, "healthy", pool.GetName())

	// A panicking stream RPC must also be recovered and leave the server healthy.
	stream, err := conn.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true}, "/test.PanicStreamService/Explode")
	require.NoError(t, err)
	err = stream.RecvMsg(&fastpathv2.PoolInfo{})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, fastPathInternalErrorMessage, status.Convert(err).Message())
	require.NotContains(t, err.Error(), "secret")

	pool, err = client.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "after-stream-panic"})
	require.NoError(t, err)
	require.Equal(t, "after-stream-panic", pool.GetName())
}

func TestValidateFastPathKeepalive(t *testing.T) {
	require.NoError(t, validateFastPathKeepalive(fastPathKeepaliveConfig{}))
	require.NoError(t, validateFastPathKeepalive(fastPathKeepaliveConfig{
		maxConnectionAge:      5 * time.Minute,
		maxConnectionAgeGrace: 20 * time.Second,
	}))
	require.ErrorContains(t, validateFastPathKeepalive(fastPathKeepaliveConfig{
		maxConnectionAge: -time.Second,
	}), "--fastpath-max-connection-age")
	require.ErrorContains(t, validateFastPathKeepalive(fastPathKeepaliveConfig{
		maxConnectionAgeGrace: -time.Second,
	}), "--fastpath-max-connection-age-grace")

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{
		maxConnectionAge:      150 * time.Millisecond,
		maxConnectionAgeGrace: 100 * time.Millisecond,
	}, nil)
	fastpathv2.RegisterFastPathServiceServer(server, panickingFastPathService{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := fastpathv2.NewFastPathServiceClient(conn)

	pool, err := client.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "aged-conn"})
	require.NoError(t, err)
	require.Equal(t, "aged-conn", pool.GetName())
}

func TestFastPathGRPCServerPermitsShortIdleClientKeepalivePings(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, nil)
	fastpathv2.RegisterFastPathServiceServer(server, panickingFastPathService{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	rawConn, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawConn.Close() })
	require.NoError(t, rawConn.SetDeadline(time.Now().Add(5*time.Second)))

	_, err = rawConn.Write([]byte(http2.ClientPreface))
	require.NoError(t, err)

	framer := http2.NewFramer(rawConn, rawConn)
	require.NoError(t, framer.WriteSettings())

	// Read server SETTINGS and acknowledge them on an idle transport (0 streams).
	sawServerSettings := false
	for !sawServerSettings {
		frame, readErr := framer.ReadFrame()
		require.NoError(t, readErr)
		if sf, ok := frame.(*http2.SettingsFrame); ok && !sf.IsAck() {
			sawServerSettings = true
			require.NoError(t, framer.WriteSettingsAck())
		}
	}

	// Send an HTTP/2 PING while 0 streams are open; PermitWithoutStream=true
	// must reply with PING ACK instead of GOAWAY ENHANCE_YOUR_CALM.
	pingPayload := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	require.NoError(t, framer.WritePing(false, pingPayload))

	for {
		frame, readErr := framer.ReadFrame()
		require.NoError(t, readErr)
		switch f := frame.(type) {
		case *http2.GoAwayFrame:
			t.Fatalf("unexpected GOAWAY on idle client keepalive ping: code=%v debug=%q", f.ErrCode, string(f.DebugData()))
		case *http2.PingFrame:
			if f.IsAck() {
				require.Equal(t, pingPayload, f.Data)
				return
			}
		}
	}
}
