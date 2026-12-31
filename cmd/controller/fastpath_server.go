package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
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

type quiesceableListener struct {
	net.Listener
	quiesceOnce sync.Once
	quiesced    atomic.Bool
	unblockOnce sync.Once
	unblockCh   chan struct{}
}

func wrapQuiesceableListener(lis net.Listener) *quiesceableListener {
	if lis == nil {
		return nil
	}
	if existing, ok := lis.(*quiesceableListener); ok {
		return existing
	}
	return &quiesceableListener{
		Listener:  lis,
		unblockCh: make(chan struct{}),
	}
}

// Quiesce closes the underlying kernel listening socket immediately so fresh
// TCP dials fail with ECONNREFUSED, while keeping Accept parked until Close is
// invoked by http.Server.Shutdown or grpc.Server.GracefulStop.
func (l *quiesceableListener) Quiesce() {
	if l == nil {
		return
	}
	l.quiesceOnce.Do(func() {
		l.quiesced.Store(true)
		_ = l.Listener.Close()
	})
}

func (l *quiesceableListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil && l.quiesced.Load() {
		<-l.unblockCh
		return nil, net.ErrClosed
	}
	return conn, err
}

func (l *quiesceableListener) Close() error {
	l.quiesceOnce.Do(func() {
		l.quiesced.Store(true)
	})
	err := l.Listener.Close()
	l.unblockOnce.Do(func() {
		close(l.unblockCh)
	})
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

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
	leadershipLost       <-chan struct{}
	grpcServer           *grpc.Server
	webGRPCServer        *grpc.Server
	grpcListener         net.Listener
	listenGRPC           func(context.Context) (net.Listener, error)
	httpServer           *manager.Server
	listenHTTP           func(context.Context) (net.Listener, error)
	beforeServe          func(context.Context) error
	onServing            func(context.Context) error
	maintainWhileServing func(context.Context)
	stopAdmission        func()
	beforeShutdown       func(context.Context) error
	beforeShutdownBudget time.Duration
	fastDrainBudget      time.Duration
	gracefulStopTimeout  time.Duration
	forceStopWait        time.Duration

	drainMu     sync.Mutex
	drainState  *fastPathDrainState
	grpcQuiesce *quiesceableListener
	httpQuiesce *quiesceableListener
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
	return s.awaitStop(ctx, grpcErrCh, httpErrCh, stopMaintain)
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

func (s *fastPathServer) awaitStop(ctx context.Context, grpcErrCh, httpErrCh <-chan error, stopMaintain func()) error {
	preDrain := func() {
		s.runStopAdmission()
		stopMaintain()
		s.runBeforeShutdown()
	}
	select {
	case <-ctx.Done():
		preDrain()
		return s.drainOnCancel(grpcErrCh, httpErrCh)
	case <-s.leadershipLost:
		// On involuntary lease loss the API server is typically degraded or
		// unreachable: gate new RPCs, stop label maintenance, and close listeners /
		// transports immediately at t=0 before attempting best-effort label removal.
		s.runStopAdmission()
		stopMaintain()
		s.shutdownOnLeadershipLoss(grpcErrCh, httpErrCh)
		s.runBeforeShutdown()
		return errors.New("fastpath stepped down: leader election renewal lost")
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

func (s *fastPathServer) runStopAdmission() {
	if s.stopAdmission != nil {
		s.stopAdmission()
	}
}

func (s *fastPathServer) shutdownOnLeadershipLoss(grpcErrCh, httpErrCh <-chan error) {
	s.quiesceListeners()
	budget := min(s.effectiveFastDrainBudget(), s.effectiveGracefulStopTimeout())
	grpcStopped := s.shutdown(budget)
	if grpcStopped {
		<-grpcErrCh
	}
	if httpErrCh != nil {
		<-httpErrCh
	}
}

// drainOnCancel synchronously closes both listening sockets in the kernel (via
// quiesceListeners) before launching background HTTP -> gRPC drain and applying
// fastDrainBudget. Together with the synchronous preDrain admission gate, this
// guarantees retired leaders reject all new reused-connection and fresh-dial
// requests (native gRPC and gRPC-Web) before Lease release, without calling
// grpcServer.GracefulStop while an active gRPC-Web ServeHTTP stream is still open.
func (s *fastPathServer) drainOnCancel(grpcErrCh, httpErrCh <-chan error) error {
	s.quiesceListeners()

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

func (s *fastPathServer) quiesceListeners() {
	if s.grpcQuiesce != nil {
		s.grpcQuiesce.Quiesce()
	}
	if s.httpQuiesce != nil {
		s.httpQuiesce.Quiesce()
	}
}

// HasPendingDrain reports whether detached in-flight RPCs are still draining
// after Start(ctx) returned.
func (s *fastPathServer) HasPendingDrain() bool {
	s.drainMu.Lock()
	state := s.drainState
	s.drainMu.Unlock()
	if state == nil {
		return false
	}
	select {
	case <-state.done:
		return false
	default:
		return true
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
	s.grpcQuiesce = wrapQuiesceableListener(s.grpcListener)
	s.grpcListener = s.grpcQuiesce

	if s.httpServer != nil && s.httpServer.Server != nil {
		if s.httpServer.Listener == nil && s.listenHTTP != nil {
			lis, err := s.listenHTTP(ctx)
			if err != nil {
				return fmt.Errorf("listen for fastpath HTTP on %s: %w", s.httpServer.Server.Addr, err)
			}
			s.httpServer.Listener = lis
		}
		if s.httpServer.Listener != nil {
			s.httpQuiesce = wrapQuiesceableListener(s.httpServer.Listener)
			s.httpServer.Listener = s.httpQuiesce
		}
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
	httpDeadline := time.Now().Add(min(timeout/2, defaultFastPathHTTPShutdownTimeout))
	if s.webGRPCServer != nil && s.httpServer != nil && s.httpServer.Server != nil {
		// When gRPC-Web runs on its own grpc.Server instance, native GracefulStop
		// can emit HTTP/2 GOAWAY immediately at t=0 without panicking active
		// gRPC-Web serverHandlerTransports, allowing persistent native SDK channels
		// to reconnect to the promoted leader while slow Web requests still drain.
		var httpWG sync.WaitGroup
		httpWG.Add(1)
		go func() {
			defer httpWG.Done()
			s.shutdownHTTP(httpDeadline)
			s.webGRPCServer.Stop()
		}()
		grpcStopped := s.shutdownGRPC(deadline)
		httpWG.Wait()
		return grpcStopped
	}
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
