package observability

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGRPCPropagationPreservesTraceContext(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	ctx, span := Start(context.Background(), "client")
	outgoing := injectGRPC(ctx)
	values, ok := metadata.FromOutgoingContext(outgoing)
	require.True(t, ok)
	require.NotEmpty(t, values.Get("traceparent"))

	incoming := metadata.NewIncomingContext(context.Background(), values)
	extracted := extractGRPC(incoming)
	require.Equal(t, span.SpanContext().TraceID(), oteltrace.SpanContextFromContext(extracted).TraceID())
	span.End()
}

func TestUnaryClientInterceptorRecordsStatusCodeAndRespectsWithoutTracing(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	interceptor := UnaryClientInterceptor("test-client")
	err := interceptor(context.Background(), "/fastsandbox.v1/Ensure", nil, nil, nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "backend down")
		})
	require.Error(t, err)
	ended := recorder.Ended()
	require.Len(t, ended, 1)
	var gotCode string
	for _, attr := range ended[0].Attributes() {
		if attr.Key == attribute.Key("rpc.grpc.status_code") {
			gotCode = attr.Value.AsString()
		}
	}
	require.Equal(t, codes.Unavailable.String(), gotCode)

	suppressedCtx, activeSpan := Start(context.Background(), "sampled-parent")
	defer activeSpan.End()
	suppressed := WithoutTracing(suppressedCtx)
	outgoing := injectGRPC(suppressed)
	md, ok := metadata.FromOutgoingContext(outgoing)
	require.True(t, ok)
	parents := md.Get("traceparent")
	require.Len(t, parents, 1)
	require.True(t, strings.HasSuffix(parents[0], "-00"), "WithoutTracing must inject unsampled traceparent: %s", parents[0])
}
