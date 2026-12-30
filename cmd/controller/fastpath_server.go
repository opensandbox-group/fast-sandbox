package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

const (
	defaultFastPathGracefulStopTimeout  = 20 * time.Second
	defaultFastPathHTTPShutdownTimeout  = 10 * time.Second
	defaultFastPathForceStopWait        = 2 * time.Second
	defaultFastPathFastDrainBudget      = 50 * time.Millisecond
	defaultFastPathBeforeShutdownBudget = defaultLeaderLabelReleaseTimeout
)

var (
	_ manager.Runnable               = (*fastPathServer)(nil)
	_ manager.LeaderElectionRunnable = (*fastPathServer)(nil)
)

type fastPathDrainState struct {
	done chan struct{}
	err  error
}

// fastPathServer runs the FastPath gRPC server and optional gRPC-Web HTTP
// server together as a controller-runtime Runnable so they start after caches
// sync (and after winning the Lease when leaderElection is enabled) and drain
// in-flight RPCs cleanly on shutdown.
type fastPathServer struct {
	address              string
	leaderElection       bool
	grpcServer           *grpc.Server
	grpcListener         net.Listener
	listenGRPC           func(context.Context) (net.Listener, error)
	httpServer           *manager.Server
	listenHTTP           func(context.Context) (net.Listener, error)
	beforeServe          func(context.Context) error
	onServing            func(context.Context) error
	maintainWhileServing func(context.Context)
	beforeShutdown       func(context.Context) error
	beforeShutdownBudget time.Duration
	fastDrainBudget      time.Duration
	gracefulStopTimeout  time.Duration
	forceStopWait        time.Duration

	drainMu    sync.Mutex
	drainState *fastPathDrainState
}

func (s *fastPathServer) NeedLeaderElection() bool {
	return s.leaderElection
}

func (s *fastPathServer) Start(ctx context.Context) error {
	if s.grpcServer == nil || (s.grpcListener == nil && s.listenGRPC == nil) {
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
	if err := s.ensureListeners(ctx); err != nil {
		s.closeListeners()
		return err
	}

	grpcErrCh, httpErrCh := s.launchServers()
	if s.onServing != nil {
		if err := s.onServing(ctx); err != nil {
			_, _ = s.drainBothServers(grpcErrCh, httpErrCh)
			return fmt.Errorf("advertise fastpath server: %w", err)
		}
	}

	stopMaintain := s.startMaintainLoop(ctx)
	return s.awaitStop(ctx, grpcErrCh, httpErrCh, func() {
		stopMaintain()
		s.runBeforeShutdown()
	})
}

func (s *fastPathServer) launchServers() (<-chan error, <-chan error) {
	serveAddr := s.address
	if serveAddr == "" && s.grpcListener != nil {
		serveAddr = s.grpcListener.Addr().String()
	}
	grpcErrCh := make(chan error, 1)
	go func() {
		klog.InfoS("fastPath serving", "address", serveAddr, "leaderElection", s.leaderElection)
		grpcErrCh <- s.grpcServer.Serve(s.grpcListener)
	}()

	if s.httpServer == nil || s.httpServer.Server == nil {
		return grpcErrCh, nil
	}
	httpErrCh := make(chan error, 1)
	go func() {
		klog.InfoS("fastPath HTTP serving", "address", httpServerAddr(s.httpServer), "leaderElection", s.leaderElection)
		httpErrCh <- serveFastPathHTTP(s.httpServer)
	}()
	return grpcErrCh, httpErrCh
}

func (s *fastPathServer) drainBothServers(grpcErrCh, httpErrCh <-chan error) (error, error) {
	grpcStopped := s.shutdown(s.effectiveGracefulStopTimeout())
	var grpcErr error
	if grpcStopped {
		grpcErr = <-grpcErrCh
	}
	var httpErr error
	if httpErrCh != nil {
		httpErr = <-httpErrCh
	}
	return grpcErr, httpErr
}

func (s *fastPathServer) awaitStop(ctx context.Context, grpcErrCh, httpErrCh <-chan error, preDrain func()) error {
	select {
	case <-ctx.Done():
		preDrain()
		return s.drainOnCancel(grpcErrCh, httpErrCh)
	case grpcErr := <-grpcErrCh:
		preDrain()
		s.shutdownHTTP(time.Now().Add(s.effectiveGracefulStopTimeout()))
		if httpErrCh != nil {
			<-httpErrCh
		}
		if grpcErr == nil {
			return errors.New("fastpath gRPC server exited unexpectedly")
		}
		return fmt.Errorf("fastpath gRPC server exited: %w", grpcErr)
	case httpErr := <-httpErrCh:
		preDrain()
		if s.shutdownGRPC(time.Now().Add(s.effectiveGracefulStopTimeout())) {
			<-grpcErrCh
		}
		if httpErr == nil || errors.Is(httpErr, http.ErrServerClosed) {
			return errors.New("fastpath HTTP server exited unexpectedly")
		}
		return fmt.Errorf("fastpath HTTP server exited: %w", httpErr)
	}
}

// drainOnCancel initiates HTTP Shutdown and gRPC GracefulStop immediately (closing
// listening sockets and broadcasting HTTP/2 GOAWAY). When leaderElection is
// enabled, Start(ctx) only blocks up to fastDrainBudget so controller-runtime's
// engageStopProcedure can release the Lease without a 20s zero-endpoint gap;
// any slower in-flight RPCs continue draining and are awaited by WaitForDrain
// before process exit.
func (s *fastPathServer) drainOnCancel(grpcErrCh, httpErrCh <-chan error) error {
	state := &fastPathDrainState{done: make(chan struct{})}
	s.drainMu.Lock()
	s.drainState = state
	s.drainMu.Unlock()

	go func() {
		defer close(state.done)
		grpcErr, httpErr := s.drainBothServers(grpcErrCh, httpErrCh)
		state.err = ignoreExpectedShutdownErrors(grpcErr, httpErr)
	}()

	if !s.leaderElection {
		<-state.done
		return state.err
	}

	fastBudget := min(s.effectiveFastDrainBudget(), s.effectiveGracefulStopTimeout())
	timer := time.NewTimer(fastBudget)
	defer timer.Stop()
	select {
	case <-state.done:
		return state.err
	case <-timer.C:
		klog.InfoS("FastPath detaching slow in-flight RPC drain so leader election Lease can release immediately",
			"fastDrainBudget", fastBudget.String(),
			"gracefulStopTimeout", s.effectiveGracefulStopTimeout().String())
		return nil
	}
}

// WaitForDrain awaits completion of any slow in-flight RPC drain that detached
// from Start(ctx) during leader step-down. Safe to call when Start never ran.
func (s *fastPathServer) WaitForDrain() error {
	s.drainMu.Lock()
	state := s.drainState
	s.drainMu.Unlock()
	if state == nil {
		return nil
	}
	<-state.done
	return state.err
}

func (s *fastPathServer) effectiveFastDrainBudget() time.Duration {
	if s.fastDrainBudget > 0 {
		return s.fastDrainBudget
	}
	return defaultFastPathFastDrainBudget
}

func (s *fastPathServer) ensureListeners(ctx context.Context) error {
	if s.grpcListener == nil {
		lis, err := s.listenGRPC(ctx)
		if err != nil {
			return fmt.Errorf("listen for fastpath gRPC on %s: %w", s.address, err)
		}
		s.grpcListener = lis
	}
	if s.httpServer != nil && s.httpServer.Server != nil && s.httpServer.Listener == nil && s.listenHTTP != nil {
		lis, err := s.listenHTTP(ctx)
		if err != nil {
			return fmt.Errorf("listen for fastpath HTTP on %s: %w", s.httpServer.Server.Addr, err)
		}
		s.httpServer.Listener = lis
	}
	return nil
}

func (s *fastPathServer) startMaintainLoop(ctx context.Context) func() {
	if s.maintainWhileServing == nil {
		return func() {}
	}
	maintainCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.maintainWhileServing(maintainCtx)
	}()
	return func() {
		cancel()
		<-done
	}
}

func (s *fastPathServer) runBeforeShutdown() {
	if s.beforeShutdown == nil {
		return
	}
	budget := s.beforeShutdownBudget
	if budget <= 0 {
		budget = defaultFastPathBeforeShutdownBudget
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	if err := s.beforeShutdown(shutdownCtx); err != nil {
		klog.ErrorS(err, "FastPath pre-shutdown hook failed; continuing graceful drain")
	}
}

func buildFastPathHTTPListenFunc(httpServer *manager.Server, tlsConfig *tls.Config) func(context.Context) (net.Listener, error) {
	if httpServer == nil || httpServer.Server == nil {
		return nil
	}
	return func(ctx context.Context) (net.Listener, error) {
		rawListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", httpServer.Server.Addr)
		if err != nil {
			return nil, err
		}
		if tlsConfig == nil {
			return rawListener, nil
		}
		httpTLS := tlsConfig.Clone()
		httpTLS.NextProtos = []string{"http/1.1"}
		return tls.NewListener(rawListener, httpTLS), nil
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
