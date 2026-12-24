package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/controlplane/fastpath"
	"fast-sandbox/internal/observability"
)

const fastPathInternalErrorMessage = "internal server error"

func newFastPathGRPCServer(tlsConfig *tls.Config, callerAuth *fastpath.CallerAuthenticator) *grpc.Server {
	var options []grpc.ServerOption
	unaryInterceptors := make([]grpc.UnaryServerInterceptor, 0, 3)
	streamInterceptors := make([]grpc.StreamServerInterceptor, 0, 2)
	if tlsConfig != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	if callerAuth != nil {
		unaryInterceptors = append(unaryInterceptors, callerAuth.UnaryInterceptor)
		streamInterceptors = append(streamInterceptors, callerAuth.StreamInterceptor)
	}
	// Run panic recovery inside observability so recovered handler panics are
	// reported to the request span as codes.Internal instead of ending cleanly.
	unaryInterceptors = append(
		unaryInterceptors,
		observability.UnaryServerInterceptor("fastpath"),
		fastPathUnaryRecoveryInterceptor,
	)
	streamInterceptors = append(streamInterceptors, fastPathStreamRecoveryInterceptor)
	options = append(
		options,
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)
	return grpc.NewServer(options...)
}

func fastPathUnaryRecoveryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			method := ""
			if info != nil {
				method = info.FullMethod
			}
			klog.ErrorS(nil, "Recovered panic in FastPath unary RPC",
				"method", method,
				"panic", fmt.Sprint(recovered),
				"stack", string(debug.Stack()),
			)
			resp = nil
			err = status.Error(codes.Internal, fastPathInternalErrorMessage)
		}
	}()
	return handler(ctx, req)
}

func fastPathStreamRecoveryInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			method := ""
			if info != nil {
				method = info.FullMethod
			}
			klog.ErrorS(nil, "Recovered panic in FastPath stream RPC",
				"method", method,
				"panic", fmt.Sprint(recovered),
				"stack", string(debug.Stack()),
			)
			err = status.Error(codes.Internal, fastPathInternalErrorMessage)
		}
	}()
	return handler(srv, ss)
}
