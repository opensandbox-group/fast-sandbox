package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"google.golang.org/grpc"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

const (
	defaultFastPathGracefulStopTimeout = 20 * time.Second
	defaultFastPathHTTPShutdownTimeout = 10 * time.Second
	defaultFastPathForceStopWait       = 2 * time.Second
)

var (
	_ manager.Runnable               = (*fastPathServer)(nil)
	_ manager.LeaderElectionRunnable = (*fastPathServer)(nil)
)

// fastPathServer runs the FastPath gRPC server and optional gRPC-Web HTTP
// server together as a non-leader controller-runtime Runnable so they start
// after caches sync and drain in-flight RPCs before caches stop.
type fastPathServer struct {
	address             string
	grpcServer          *grpc.Server
	grpcListener        net.Listener
	httpServer          *manager.Server
	beforeServe         func(context.Context) error
	gracefulStopTimeout time.Duration
	forceStopWait       time.Duration
}

func (s *fastPathServer) NeedLeaderElection() bool {
	return false
}

func (s *fastPathServer) Start(ctx context.Context) error {
	if s.grpcServer == nil || s.grpcListener == nil {
		return errors.New("fastpath gRPC server and listener are required")
	}
	select {
	case <-ctx.Done():
		s.closeListeners()
		return nil
	default:
	}
	if s.beforeServe != nil {
		if err := s.beforeServe(ctx); err != nil {
			s.closeListeners()
			return fmt.Errorf("prepare fastpath server: %w", err)
		}
	}

	grpcErrCh := make(chan error, 1)
	go func() {
		klog.InfoS("fastPath serving", "address", s.address, "leaderElection", false)
		grpcErrCh <- s.grpcServer.Serve(s.grpcListener)
	}()

	var httpErrCh chan error
	if s.httpServer != nil && s.httpServer.Server != nil {
		httpErrCh = make(chan error, 1)
		go func() {
			klog.InfoS("fastPath HTTP serving", "address", httpServerAddr(s.httpServer), "leaderElection", false)
			httpErrCh <- serveFastPathHTTP(s.httpServer)
		}()
	}

	select {
	case <-ctx.Done():
		grpcStopped := s.shutdown(s.effectiveGracefulStopTimeout())
		var grpcErr error
		if grpcStopped {
			grpcErr = <-grpcErrCh
		}
		var httpErr error
		if httpErrCh != nil {
			httpErr = <-httpErrCh
		}
		return ignoreExpectedShutdownErrors(grpcErr, httpErr)
	case grpcErr := <-grpcErrCh:
		s.shutdownHTTP(time.Now().Add(s.effectiveGracefulStopTimeout()))
		if httpErrCh != nil {
			<-httpErrCh
		}
		if grpcErr == nil {
			return errors.New("fastpath gRPC server exited unexpectedly")
		}
		return fmt.Errorf("fastpath gRPC server exited: %w", grpcErr)
	case httpErr := <-httpErrCh:
		if s.shutdownGRPC(time.Now().Add(s.effectiveGracefulStopTimeout())) {
			<-grpcErrCh
		}
		if httpErr == nil || errors.Is(httpErr, http.ErrServerClosed) {
			return errors.New("fastpath HTTP server exited unexpectedly")
		}
		return fmt.Errorf("fastpath HTTP server exited: %w", httpErr)
	}
}

func (s *fastPathServer) effectiveGracefulStopTimeout() time.Duration {
	if s.gracefulStopTimeout > 0 {
		return s.gracefulStopTimeout
	}
	return defaultFastPathGracefulStopTimeout
}

func (s *fastPathServer) effectiveForceStopWait() time.Duration {
	if s.forceStopWait > 0 {
		return s.forceStopWait
	}
	return defaultFastPathForceStopWait
}

func (s *fastPathServer) closeListeners() {
	if s.grpcListener != nil {
		_ = s.grpcListener.Close()
	}
	if s.httpServer != nil && s.httpServer.Listener != nil {
		_ = s.httpServer.Listener.Close()
	}
}

func (s *fastPathServer) shutdown(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	// Drain gRPC-Web HTTP first within a capped sub-budget so no ServeHTTP call
	// races with grpcServer.GracefulStop while primary native gRPC keeps a
	// guaranteed drain window.
	httpDeadline := time.Now().Add(min(timeout/2, defaultFastPathHTTPShutdownTimeout))
	s.shutdownHTTP(httpDeadline)
	return s.shutdownGRPC(deadline)
}

func (s *fastPathServer) shutdownHTTP(deadline time.Time) {
	if s.httpServer == nil || s.httpServer.Server == nil {
		return
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		_ = s.httpServer.Server.Close()
		return
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), remaining)
	defer cancel()
	if err := s.httpServer.Server.Shutdown(shutdownCtx); err != nil {
		klog.ErrorS(err, "FastPath HTTP graceful shutdown failed; forcing close")
		_ = s.httpServer.Server.Close()
	}
}

func (s *fastPathServer) shutdownGRPC(deadline time.Time) bool {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		klog.InfoS("FastPath gRPC graceful shutdown budget exhausted; forcing stop")
		return s.forceStopGRPC(nil)
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.grpcServer.GracefulStop()
	}()
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-stopped:
		return true
	case <-timer.C:
		klog.InfoS("FastPath gRPC graceful shutdown timed out; forcing stop", "timeout", remaining.String())
		return s.forceStopGRPC(stopped)
	}
}

// forceStopGRPC aborts active transports so in-flight RPC contexts cancel.
// Because grpc-go's GracefulStop holds the server mutex across handlersWG.Wait,
// a handler that ignores ctx.Done() can block Stop() from returning; bound the
// wait so shutdown never wedges the controller-runtime manager.
func (s *fastPathServer) forceStopGRPC(gracefulDone <-chan struct{}) bool {
	forceStopped := make(chan struct{})
	go func() {
		defer close(forceStopped)
		s.grpcServer.Stop()
	}()
	wait := s.effectiveForceStopWait()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-forceStopped:
		return true
	case <-gracefulDone:
		return true
	case <-timer.C:
		klog.InfoS("FastPath gRPC forced stop exceeded wait budget; continuing shutdown", "wait", wait.String())
		return false
	}
}

func serveFastPathHTTP(server *manager.Server) error {
	if server.Listener != nil {
		return server.Server.Serve(server.Listener)
	}
	return server.Server.ListenAndServe()
}

func httpServerAddr(server *manager.Server) string {
	if server.Listener != nil {
		return server.Listener.Addr().String()
	}
	return server.Server.Addr
}

func ignoreExpectedShutdownErrors(grpcErr, httpErr error) error {
	if grpcErr != nil && !errors.Is(grpcErr, grpc.ErrServerStopped) {
		return fmt.Errorf("fastpath gRPC server shutdown: %w", grpcErr)
	}
	if httpErr != nil && !errors.Is(httpErr, http.ErrServerClosed) {
		return fmt.Errorf("fastpath HTTP server shutdown: %w", httpErr)
	}
	return nil
}
