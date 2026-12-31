package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/componentlog"
	routeauth "fast-sandbox/internal/dataplane/auth"
	"fast-sandbox/internal/dataplane/fastletproxy"
	"fast-sandbox/internal/observability"
)

func main() {
	componentlog.InitFlags(nil)
	flag.Parse()
	if err := run(); err != nil {
		klog.Flush()
		os.Exit(1)
	}
}

func run() error {
	closeLogs, err := componentlog.Configure("fastlet-proxy")
	if err != nil {
		klog.ErrorS(err, "configure component logging")
		return err
	}
	defer closeLogs()
	traceShutdown, err := observability.Configure(context.Background(), "fast-sandbox-fastlet-proxy")
	if err != nil {
		klog.ErrorS(err, "Configure OpenTelemetry")
		return err
	}
	defer shutdownTracing(traceShutdown)
	publicKeys, err := routeauth.ParsePublicKeySet(os.Getenv("FAST_SANDBOX_ROUTE_VERIFY_PUBLIC_KEY"))
	if err != nil {
		klog.ErrorS(err, "FAST_SANDBOX_ROUTE_VERIFY_PUBLIC_KEY is required; Fastlet Proxy fails closed")
		return err
	}
	verifier, err := routeauth.NewVerifierSet(publicKeys, time.Now)
	if err != nil {
		klog.ErrorS(err, "Configure route credential verifier")
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	store := fastletproxy.NewStore()
	control := &fastletproxy.ControlServer{Store: store, SocketPath: envOrDefault("FASTLET_PROXY_CONTROL_SOCKET", fastletproxy.DefaultControlSocket)}
	errorsChannel := make(chan error, 3)
	go func() { errorsChannel <- control.Serve(ctx) }()

	dataMux := http.NewServeMux()
	dataMux.HandleFunc("GET /healthz", func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusOK) })
	dataMux.HandleFunc("GET /readyz", func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusOK) })
	dataMux.Handle("/", &fastletproxy.Proxy{Store: store, Verifier: verifier})
	dataServer := &http.Server{
		Addr: envOrDefault("FASTLET_PROXY_DATA_ADDRESS", fastletproxy.DefaultDataAddress), Handler: dataMux,
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 5 * time.Minute,
	}
	go func() {
		klog.InfoS("fastlet proxy data server listening", "address", dataServer.Addr)
		errorsChannel <- dataServer.ListenAndServe()
	}()
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.Handler())
	metricsServer := &http.Server{
		Addr: envOrDefault("FASTLET_PROXY_METRICS_ADDRESS", ":9093"), Handler: metricsMux, ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		klog.InfoS("fastlet proxy metrics server listening", "address", metricsServer.Addr)
		errorsChannel <- metricsServer.ListenAndServe()
	}()

	var runErr error
	select {
	case <-ctx.Done():
	case serveErr := <-errorsChannel:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			klog.ErrorS(serveErr, "Fastlet Proxy server exited")
			runErr = serveErr
			cancel()
		}
	}
	shutdownContext, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = dataServer.Shutdown(shutdownContext)
	store.CloseIdleConnections()
	_ = metricsServer.Shutdown(shutdownContext)
	return runErr
}

func shutdownTracing(shutdown observability.Shutdown) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		klog.ErrorS(err, "Flush OpenTelemetry traces")
	}
}

func envOrDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
