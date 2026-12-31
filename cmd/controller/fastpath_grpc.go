package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/controlplane/fastpath"
	"fast-sandbox/internal/observability"
)

const (
	fastPathInternalErrorMessage    = "internal server error"
	fastPathNotLeaderMessage        = "control-plane replica is not the active leader"
	defaultFastPathKeepaliveMinTime = 3 * time.Second
)

type fastPathKeepaliveConfig struct {
	maxConnectionAge      time.Duration
	maxConnectionAgeGrace time.Duration
}

func validateFastPathKeepalive(cfg fastPathKeepaliveConfig) error {
	if cfg.maxConnectionAge < 0 {
		return errors.New("--fastpath-max-connection-age must not be negative")
	}
	if cfg.maxConnectionAgeGrace < 0 {
		return errors.New("--fastpath-max-connection-age-grace must not be negative")
	}
	return nil
}

func newFastPathGRPCServer(
	tlsConfig *tls.Config,
	callerAuth *fastpath.CallerAuthenticator,
	keepaliveCfg fastPathKeepaliveConfig,
	admitRPC func() bool,
) *grpc.Server {
	var options []grpc.ServerOption
	unaryInterceptors := make([]grpc.UnaryServerInterceptor, 0, 4)
	streamInterceptors := make([]grpc.StreamServerInterceptor, 0, 3)
	if tlsConfig != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	// Permit short-interval client HTTP/2 keepalive pings (including on idle
	// channels) so callers can detect dead-host TCP blackholes within seconds
	// instead of triggering ENHANCE_YOUR_CALM under grpc-go's 5m default.
	options = append(options, grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             defaultFastPathKeepaliveMinTime,
		PermitWithoutStream: true,
	}))
	if keepaliveCfg.maxConnectionAge > 0 {
		params := keepalive.ServerParameters{
			MaxConnectionAge: keepaliveCfg.maxConnectionAge,
		}
		if keepaliveCfg.maxConnectionAgeGrace > 0 {
			params.MaxConnectionAgeGrace = keepaliveCfg.maxConnectionAgeGrace
		}
		options = append(options, grpc.KeepaliveParams(params))
	}
	if admitRPC != nil {
		unaryInterceptors = append(unaryInterceptors, fastPathUnaryLeaderGateInterceptor(admitRPC))
		streamInterceptors = append(streamInterceptors, fastPathStreamLeaderGateInterceptor(admitRPC))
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

func fastPathUnaryLeaderGateInterceptor(admitRPC func() bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !admitRPC() {
			return nil, status.Error(codes.Unavailable, fastPathNotLeaderMessage)
		}
		return handler(ctx, req)
	}
}

func fastPathStreamLeaderGateInterceptor(admitRPC func() bool) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !admitRPC() {
			return status.Error(codes.Unavailable, fastPathNotLeaderMessage)
		}
		return handler(srv, ss)
	}
}
