package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

type blockingPoolService struct {
	fastpathv2.UnimplementedFastPathServiceServer
	started chan struct{}
	release chan struct{}
	ignore  bool
}

func (b *blockingPoolService) GetPool(ctx context.Context, req *fastpathv2.GetPoolRequest) (*fastpathv2.PoolInfo, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	if b.ignore {
		<-b.release
		return &fastpathv2.PoolInfo{Name: req.PoolName}, nil
	}
	select {
	case <-b.release:
		return &fastpathv2.PoolInfo{Name: req.PoolName}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type fakeHealthRegistrar struct {
	healthz     map[string]healthz.Checker
	readyz      map[string]healthz.Checker
	readyzOrder []string
}

func (f *fakeHealthRegistrar) AddHealthzCheck(name string, check healthz.Checker) error {
	if f.healthz == nil {
		f.healthz = make(map[string]healthz.Checker)
	}
	f.healthz[name] = check
	return nil
}

func (f *fakeHealthRegistrar) AddReadyzCheck(name string, check healthz.Checker) error {
	if f.readyz == nil {
		f.readyz = make(map[string]healthz.Checker)
	}
	if _, exists := f.readyz[name]; !exists {
		f.readyzOrder = append(f.readyzOrder, name)
	}
	f.readyz[name] = check
	return nil
}

func (f *fakeHealthRegistrar) checkReady() error {
	req := &http.Request{}
	for _, name := range f.readyzOrder {
		if err := f.readyz[name](req); err != nil {
			return err
		}
	}
	return nil
}

func TestFastPathServerDoesNotNeedLeaderElection(t *testing.T) {
	require.False(t, (&fastPathServer{}).NeedLeaderElection())
	require.True(t, (&fastPathServer{leaderElection: true}).NeedLeaderElection())
}

func TestFastPathServerGracefulShutdownDrainsInFlightRPC(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	svc := &blockingPoolService{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	grpcServer := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpcServer, svc)

	srv := &fastPathServer{
		address:             lis.Addr().String(),
		grpcServer:          grpcServer,
		grpcListener:        lis,
		gracefulStopTimeout: 2 * time.Second,
	}

	runCtx, cancel := context.WithCancel(context.Background())
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start(runCtx)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := fastpathv2.NewFastPathServiceClient(conn)

	type callResult struct {
		resp *fastpathv2.PoolInfo
		err  error
	}
	callCh := make(chan callResult, 1)
	go func() {
		resp, callErr := client.GetPool(context.Background(), &fastpathv2.GetPoolRequest{PoolName: "demo"})
		callCh <- callResult{resp: resp, err: callErr}
	}()

	select {
	case <-svc.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RPC to reach handler")
	}

	cancel()

	select {
	case err := <-startErrCh:
		t.Fatalf("fastPathServer exited before in-flight RPC completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(svc.release)

	select {
	case res := <-callCh:
		require.NoError(t, res.err)
		require.Equal(t, "demo", res.resp.GetName())
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight RPC response")
	}

	select {
	case err := <-startErrCh:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fastPathServer to stop after RPC drained")
	}
}

func TestFastPathServerGracefulStopTimeoutForcesStop(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	svc := &blockingPoolService{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	defer close(svc.release)

	grpcServer := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpcServer, svc)

	srv := &fastPathServer{
		address:             lis.Addr().String(),
		grpcServer:          grpcServer,
		grpcListener:        lis,
		gracefulStopTimeout: 80 * time.Millisecond,
	}

	runCtx, cancel := context.WithCancel(context.Background())
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start(runCtx)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := fastpathv2.NewFastPathServiceClient(conn)

	callErrCh := make(chan error, 1)
	go func() {
		_, callErr := client.GetPool(context.Background(), &fastpathv2.GetPoolRequest{PoolName: "slow"})
		callErrCh <- callErr
	}()

	select {
	case <-svc.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RPC to reach handler")
	}

	cancel()

	select {
	case err := <-startErrCh:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for forced gRPC Stop fallback")
	}

	select {
	case callErr := <-callErrCh:
		require.Error(t, callErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client error after forced stop")
	}
}

func TestFastPathServerGracefulStopTimeoutDoesNotDeadlockOnUnresponsiveHandler(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	svc := &blockingPoolService{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		ignore:  true,
	}
	defer close(svc.release)

	grpcServer := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpcServer, svc)

	srv := &fastPathServer{
		address:             lis.Addr().String(),
		grpcServer:          grpcServer,
		grpcListener:        lis,
		gracefulStopTimeout: 60 * time.Millisecond,
		forceStopWait:       60 * time.Millisecond,
	}

	runCtx, cancel := context.WithCancel(context.Background())
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start(runCtx)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := fastpathv2.NewFastPathServiceClient(conn)

	callErrCh := make(chan error, 1)
	go func() {
		_, callErr := client.GetPool(context.Background(), &fastpathv2.GetPoolRequest{PoolName: "stuck"})
		callErrCh <- callErr
	}()

	select {
	case <-svc.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RPC to reach handler")
	}

	cancel()

	select {
	case err := <-startErrCh:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fastPathServer to exit on unresponsive handler")
	}

	select {
	case callErr := <-callErrCh:
		require.Error(t, callErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client error after forced stop")
	}
}

func TestFastPathServerPropagatesServeError(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, lis.Close())

	grpcServer := grpc.NewServer()
	srv := &fastPathServer{
		address:             lis.Addr().String(),
		grpcServer:          grpcServer,
		grpcListener:        lis,
		gracefulStopTimeout: time.Second,
	}

	err = srv.Start(context.Background())
	require.ErrorContains(t, err, "fastpath gRPC server exited")
}

func TestFastPathServerDrainsHTTPAndGRPCTogether(t *testing.T) {
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer grpcLis.Close()

	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer httpLis.Close()

	svc := &blockingPoolService{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	grpcServer := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpcServer, svc)

	httpServer := newFastPathHTTPServer(8090, grpcServer)
	require.NotNil(t, httpServer)
	httpServer.Listener = httpLis

	srv := &fastPathServer{
		address:             grpcLis.Addr().String(),
		grpcServer:          grpcServer,
		grpcListener:        grpcLis,
		httpServer:          httpServer,
		gracefulStopTimeout: 2 * time.Second,
	}

	runCtx, cancel := context.WithCancel(context.Background())
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start(runCtx)
	}()

	payload, err := proto.Marshal(&fastpathv2.GetPoolRequest{PoolName: "web"})
	require.NoError(t, err)
	frame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(payload)))
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://"+httpLis.Addr().String()+fastpathv2.FastPathService_GetPool_FullMethodName,
		bytes.NewReader(append(frame, payload...)))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/grpc-web+proto")

	type httpResult struct {
		status int
		body   []byte
		err    error
	}
	respCh := make(chan httpResult, 1)
	go func() {
		resp, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			respCh <- httpResult{err: doErr}
			return
		}
		defer resp.Body.Close()
		body, readErr := io.ReadAll(resp.Body)
		respCh <- httpResult{status: resp.StatusCode, body: body, err: readErr}
	}()

	select {
	case <-svc.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gRPC-Web request to reach handler")
	}

	cancel()

	select {
	case err := <-startErrCh:
		t.Fatalf("fastPathServer exited before in-flight HTTP request completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(svc.release)

	select {
	case res := <-respCh:
		require.NoError(t, res.err)
		require.Equal(t, http.StatusOK, res.status)
		require.Contains(t, string(res.body), "grpc-status: 0")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gRPC-Web response")
	}

	select {
	case err := <-startErrCh:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fastPathServer to stop")
	}
}

type routedBlockingPoolService struct {
	fastpathv2.UnimplementedFastPathServiceServer
	started map[string]chan struct{}
	release map[string]chan struct{}
}

func (r *routedBlockingPoolService) GetPool(ctx context.Context, req *fastpathv2.GetPoolRequest) (*fastpathv2.PoolInfo, error) {
	if ch, ok := r.started[req.PoolName]; ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	if ch, ok := r.release[req.PoolName]; ok {
		select {
		case <-ch:
			return &fastpathv2.PoolInfo{Name: req.PoolName}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &fastpathv2.PoolInfo{Name: req.PoolName}, nil
}

func TestFastPathServerHTTPDrainSubBudgetPreservesGRPCDrain(t *testing.T) {
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer grpcLis.Close()

	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer httpLis.Close()

	httpRelease := make(chan struct{})
	defer close(httpRelease)
	grpcRelease := make(chan struct{})

	svc := &routedBlockingPoolService{
		started: map[string]chan struct{}{
			"http-stuck": make(chan struct{}, 1),
			"grpc-slow":  make(chan struct{}, 1),
		},
		release: map[string]chan struct{}{
			"http-stuck": httpRelease,
			"grpc-slow":  grpcRelease,
		},
	}
	grpcServer := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpcServer, svc)

	httpServer := newFastPathHTTPServer(8090, grpcServer)
	require.NotNil(t, httpServer)
	httpServer.Listener = httpLis

	srv := &fastPathServer{
		address:             grpcLis.Addr().String(),
		grpcServer:          grpcServer,
		grpcListener:        grpcLis,
		httpServer:          httpServer,
		gracefulStopTimeout: 300 * time.Millisecond,
	}

	runCtx, cancel := context.WithCancel(context.Background())
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start(runCtx)
	}()

	// Start a stuck gRPC-Web HTTP request that exceeds HTTP's 150ms sub-budget.
	httpPayload, err := proto.Marshal(&fastpathv2.GetPoolRequest{PoolName: "http-stuck"})
	require.NoError(t, err)
	httpFrame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(httpPayload)))
	httpReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://"+httpLis.Addr().String()+fastpathv2.FastPathService_GetPool_FullMethodName,
		bytes.NewReader(append(httpFrame, httpPayload...)))
	require.NoError(t, err)
	httpReq.Header.Set("Content-Type", "application/grpc-web+proto")

	httpDoneCh := make(chan error, 1)
	go func() {
		resp, doErr := http.DefaultClient.Do(httpReq)
		if doErr != nil {
			httpDoneCh <- doErr
			return
		}
		_, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		httpDoneCh <- readErr
	}()

	// Start an in-flight native gRPC request that completes after HTTP's 150ms
	// sub-budget expires, inside the remaining gRPC graceful drain window.
	conn, err := grpc.NewClient(grpcLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	grpcClient := fastpathv2.NewFastPathServiceClient(conn)

	type grpcResult struct {
		resp *fastpathv2.PoolInfo
		err  error
	}
	grpcDoneCh := make(chan grpcResult, 1)
	go func() {
		resp, callErr := grpcClient.GetPool(context.Background(), &fastpathv2.GetPoolRequest{PoolName: "grpc-slow"})
		grpcDoneCh <- grpcResult{resp: resp, err: callErr}
	}()

	select {
	case <-svc.started["http-stuck"]:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for HTTP request to start")
	}
	select {
	case <-svc.started["grpc-slow"]:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for native gRPC request to start")
	}

	cancel()

	// Wait until HTTP's 150ms sub-budget closes the stuck HTTP connection, then
	// release the native gRPC RPC so it must finish cleanly in the preserved window.
	select {
	case <-httpDoneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stuck HTTP request to be cut off at sub-budget")
	}
	close(grpcRelease)

	select {
	case res := <-grpcDoneCh:
		require.NoError(t, res.err, "native gRPC RPC must drain cleanly after HTTP sub-budget expires")
		require.Equal(t, "grpc-slow", res.resp.GetName())
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for native gRPC response")
	}

	select {
	case err := <-startErrCh:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fastPathServer to stop")
	}
}

func TestRegisterHealthChecksGatesOnCacheHeartbeatsAndShutdown(t *testing.T) {
	registrar := &fakeHealthRegistrar{}
	runCtx, cancel := context.WithCancel(context.Background())
	var cacheReady atomic.Bool
	var heartbeatsReady atomic.Bool

	require.NoError(t, registerHealthChecks(registrar, runCtx, &cacheReady, heartbeatsReady.Load))
	req := &http.Request{}
	require.NoError(t, registrar.healthz["healthz"](req))

	require.ErrorContains(t, registrar.readyz["cache-ready"](req), "watch cache has not synchronized")
	require.ErrorContains(t, registrar.readyz["fastlet-heartbeats-ready"](req), "initial Fastlet heartbeat discovery")
	require.NoError(t, registrar.readyz["not-shutting-down"](req))
	require.ErrorContains(t, registrar.checkReady(), "watch cache has not synchronized")

	cacheReady.Store(true)
	require.NoError(t, registrar.readyz["cache-ready"](req))
	require.ErrorContains(t, registrar.readyz["fastlet-heartbeats-ready"](req), "initial Fastlet heartbeat discovery")
	require.ErrorContains(t, registrar.checkReady(), "initial Fastlet heartbeat discovery")

	heartbeatsReady.Store(true)
	require.NoError(t, registrar.readyz["fastlet-heartbeats-ready"](req))
	require.NoError(t, registrar.checkReady())

	cancel()
	require.ErrorContains(t, registrar.readyz["not-shutting-down"](req), "shutting down")
	require.ErrorContains(t, registrar.checkReady(), "shutting down")
}

func TestFastPathServerBeforeServeFailsClosed(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()

	called := false
	srv := &fastPathServer{
		address:      listener.Addr().String(),
		grpcServer:   grpcServer,
		grpcListener: listener,
		beforeServe: func(context.Context) error {
			called = true
			return errors.New("hydration failed")
		},
	}
	err = srv.Start(t.Context())
	require.True(t, called)
	require.ErrorContains(t, err, "hydration failed")
}

func TestFastPathServerOnServingErrorStopsCleanly(t *testing.T) {
	var boundAddr string
	srv := &fastPathServer{
		address:        "127.0.0.1:0",
		leaderElection: true,
		grpcServer:     grpc.NewServer(),
		listenGRPC: func(ctx context.Context) (net.Listener, error) {
			lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
			if err == nil {
				boundAddr = lis.Addr().String()
			}
			return lis, err
		},
		onServing: func(context.Context) error {
			return errors.New("patch leader label forbidden")
		},
		gracefulStopTimeout: time.Second,
	}

	err := srv.Start(t.Context())
	require.ErrorContains(t, err, "advertise fastpath server")
	require.ErrorContains(t, err, "patch leader label forbidden")
	require.NotEmpty(t, boundAddr)

	dialConn, dialErr := (&net.Dialer{Timeout: 200 * time.Millisecond}).DialContext(t.Context(), "tcp", boundAddr)
	if dialErr == nil {
		_ = dialConn.Close()
		t.Fatalf("expected FastPath listener %s to be closed after onServing failure", boundAddr)
	}
}

func TestBuildFastPathHTTPListenFunc(t *testing.T) {
	require.Nil(t, buildFastPathHTTPListenFunc(nil, nil))

	plainServer := newFastPathHTTPServer(8090, grpc.NewServer())
	require.NotNil(t, plainServer)
	plainServer.Server.Addr = "127.0.0.1:0"
	plainListen := buildFastPathHTTPListenFunc(plainServer, nil)
	require.NotNil(t, plainListen)

	plainLis, err := plainListen(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, plainLis.Addr().String())
	require.NoError(t, plainLis.Close())

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pubKey, privKey)
	require.NoError(t, err)

	baseTLS := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		NextProtos:   []string{"h2"},
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: privKey}},
	}
	tlsServer := newFastPathHTTPServer(8443, grpc.NewServer())
	tlsServer.Server.Addr = "127.0.0.1:0"
	tlsListen := buildFastPathHTTPListenFunc(tlsServer, baseTLS)
	require.NotNil(t, tlsListen)

	tlsLis, err := tlsListen(t.Context())
	require.NoError(t, err)
	defer tlsLis.Close()
	// Base TLS config used by native HTTP/2 gRPC must not be mutated.
	require.Equal(t, []string{"h2"}, baseTLS.NextProtos)

	acceptDone := make(chan error, 1)
	go func() {
		srvConn, acceptErr := tlsLis.Accept()
		if acceptErr != nil {
			acceptDone <- acceptErr
			return
		}
		defer srvConn.Close()
		acceptDone <- srvConn.(*tls.Conn).HandshakeContext(t.Context())
	}()

	roots := x509.NewCertPool()
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots.AddCert(cert)
	clientConn, err := tls.Dial("tcp", tlsLis.Addr().String(), &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: "localhost",
		RootCAs:    roots,
		NextProtos: []string{"h2", "http/1.1"},
	})
	require.NoError(t, err)
	require.Equal(t, "http/1.1", clientConn.ConnectionState().NegotiatedProtocol)
	require.NoError(t, clientConn.Close())
	require.NoError(t, <-acceptDone)
}

func TestFastPathServerLeadershipLossStopsTransportsBeforeSlowLabelCleanup(t *testing.T) {
	lostCh := make(chan struct{})
	var boundAddr atomic.Value
	var admissionStopped atomic.Bool
	labelReleaseStarted := make(chan struct{})
	allowLabelReleaseFinish := make(chan struct{})

	grpcSrv := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpcSrv, panickingFastPathService{})

	srv := &fastPathServer{
		address:        "127.0.0.1:0",
		leaderElection: true,
		leadershipLost: lostCh,
		grpcServer:     grpcSrv,
		listenGRPC: func(ctx context.Context) (net.Listener, error) {
			lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
			if err == nil {
				boundAddr.Store(lis.Addr().String())
			}
			return lis, err
		},
		stopAdmission: func() {
			admissionStopped.Store(true)
		},
		beforeShutdown: func(context.Context) error {
			close(labelReleaseStarted)
			<-allowLabelReleaseFinish
			return nil
		},
		fastDrainBudget:     25 * time.Millisecond,
		gracefulStopTimeout: time.Second,
	}

	startErrCh := make(chan error, 1)
	go func() { startErrCh <- srv.Start(t.Context()) }()

	require.Eventually(t, func() bool {
		return boundAddr.Load() != nil
	}, 2*time.Second, 10*time.Millisecond)

	addr := boundAddr.Load().(string)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	resp, err := fastpathv2.NewFastPathServiceClient(conn).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "live"})
	require.NoError(t, err)
	require.Equal(t, "live", resp.GetName())
	require.Equal(t, connectivity.Ready, conn.GetState())

	// Trigger involuntary lease loss while beforeShutdown (API-server label
	// cleanup) is blocked: listener closure and HTTP/2 GOAWAY must complete
	// BEFORE beforeShutdown finishes.
	close(lostCh)

	select {
	case <-labelReleaseStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for best-effort label release hook to start after transport shutdown")
	}

	require.True(t, admissionStopped.Load())
	require.Eventually(t, func() bool {
		return conn.GetState() != connectivity.Ready
	}, 500*time.Millisecond, 10*time.Millisecond, "native transport must retire before slow API-server label cleanup completes")

	dialConn, dialErr := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(t.Context(), "tcp", addr)
	if dialErr == nil {
		_ = dialConn.Close()
		t.Fatalf("expected listener %s to already be closed while label cleanup is still blocked", addr)
	}

	close(allowLabelReleaseFinish)
	require.ErrorContains(t, <-startErrCh, "leader election renewal lost")
}
