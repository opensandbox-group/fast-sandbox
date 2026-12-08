package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/componentlog"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/janitor"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/runtimeenv"
)

func main() {
	var kubeconfig string
	var nodeName string
	var ctrdSocket string
	var orphanTimeout time.Duration
	var scanInterval time.Duration
	var networkStateRoot string
	var metricsAddress string
	var runtimeEnvironmentsFile string
	var controlSocket string
	var overlaybdStateRoot string

	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to kubeconfig file")
	flag.StringVar(&nodeName, "node-name", os.Getenv("NODE_NAME"), "Name of the node this janitor is running on")
	flag.StringVar(&ctrdSocket, "containerd-socket", "/run/containerd/containerd.sock", "Path to containerd socket")
	flag.DurationVar(&orphanTimeout, "orphan-timeout", 30*time.Second, "Minimum age before an orphan resource can be cleaned")
	flag.DurationVar(&scanInterval, "scan-interval", 2*time.Minute, "Interval for full container scan")
	flag.StringVar(&networkStateRoot, "network-state-root", "/run/fast-sandbox/network", "Host-mounted Fastlet Linux network state root")
	flag.StringVar(&metricsAddress, "metrics-address", ":9092", "Prometheus metrics listen address; empty disables the server")
	flag.StringVar(&runtimeEnvironmentsFile, "runtime-environments-file", runtimeenv.ConfigFilePath, "Path to the platform runtime environment configuration")
	flag.StringVar(&controlSocket, "control-socket", nodecleanup.DefaultSocketPath, "Unix socket used by Fastlet for fenced host-process cleanup")

	// oci-state-root is the historical flag spelling; it keeps governing the
	// OverlayBD backend's shared StateRoot.
	flag.StringVar(&overlaybdStateRoot, "oci-state-root", "", "Shared Firecracker StateRoot for orphan OverlayBD device cleanup; empty disables it")

	componentlog.InitFlags(nil)
	flag.Parse()
	closeLogs, err := componentlog.Configure("janitor")
	if err != nil {
		klog.ErrorS(err, "configure component logging")
		klog.Flush()
		os.Exit(1)
	}
	defer closeLogs()

	if nodeName == "" {
		klog.ErrorS(nil, "node-name is required (or set NODE_NAME env)")
		os.Exit(1)
	}

	var config *rest.Config
	if kubeconfig != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		config, err = rest.InClusterConfig()
	}
	if err != nil {
		klog.ErrorS(err, "Failed to get kubeconfig")
		os.Exit(1)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		klog.ErrorS(err, "Failed to create kubernetes clientset")
		os.Exit(1)
	}

	scheme := runtime.NewScheme()
	if err := apiv1alpha2.AddToScheme(scheme); err != nil {
		klog.ErrorS(err, "Failed to register Sandbox API")
		os.Exit(1)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		klog.ErrorS(err, "Failed to register core API")
		os.Exit(1)
	}
	k8sClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		klog.ErrorS(err, "Failed to create generic k8s client")
		os.Exit(1)
	}

	runtimeConfig, err := loadRuntimeEnvironments(runtimeEnvironmentsFile)
	if err != nil {
		klog.ErrorS(err, "Failed to load runtime environments")
		os.Exit(1)
	}
	endpoints := runtimeConfig.ContainerdEndpoints()
	if ctrdSocket != "" {
		if len(endpoints) == 1 && endpoints[0].Socket == "/run/containerd/containerd.sock" {
			endpoints[0].Socket = ctrdSocket
		}
	} else {
		// --containerd-socket= (explicitly empty) disables the containerd
		// backend: this janitor instance does not own containerd
		// resources (e.g. the firecracker-runtime pod's sidecar; the
		// standalone DaemonSet keeps the default socket).
		endpoints = nil
		klog.InfoS("containerd backend disabled (--containerd-socket is empty)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	hostProcessCleaner := nodecleanup.NewHostProcessCleaner()
	cleanupServer, err := nodecleanup.NewServer(controlSocket, hostProcessCleaner)
	if err != nil {
		klog.ErrorS(err, "Failed to initialize NodeJanitor cleanup server")
		os.Exit(1)
	}
	defer cleanupServer.Close()
	go func() {
		if serveErr := cleanupServer.Serve(ctx); serveErr != nil {
			klog.ErrorS(serveErr, "NodeJanitor cleanup server exited")
			stop()
		}
	}()
	var metricsServer *http.Server
	if metricsAddress != "" {
		metricsServer = &http.Server{Addr: metricsAddress, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			klog.InfoS("janitor metrics server listening", "address", metricsAddress)
			if serveErr := metricsServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				klog.ErrorS(serveErr, "Janitor metrics server exited")
				stop()
			}
		}()
		defer func() {
			shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsServer.Shutdown(shutdownContext)
		}()
	}

	j := janitor.NewJanitor(clientset, nil, nodeName)
	var containerdClients []*containerd.Client
	for _, endpoint := range endpoints {
		ctrdClient, connectErr := containerd.New(endpoint.Socket)
		if connectErr != nil {
			klog.ErrorS(connectErr, "Failed to connect to containerd", "socket", endpoint.Socket)
			os.Exit(1)
		}
		containerdClients = append(containerdClients, ctrdClient)
		j.AddBackend(janitor.NewContainerdBackend(ctrdClient, filepath.Join(filepath.Dir(endpoint.Socket), "fifo"), endpoint.Namespaces...))
	}
	defer func() {
		for _, ctrdClient := range containerdClients {
			_ = ctrdClient.Close()
		}
	}()
	j.AddBackend(janitor.NewLinuxNetworkBackend(
		networkStateRoot,
		fastletnetwork.NewLinuxNetNSDriver(fastletnetwork.LinuxDriverConfig{}),
		hostProcessCleaner,
	))
	if overlaybdStateRoot != "" {
		j.AddBackend(janitor.NewOverlayBDBackend(overlaybdStateRoot))
	}
	j.K8sClient = k8sClient
	j.OrphanTimeout = orphanTimeout
	j.ScanInterval = scanInterval
	klog.InfoS("starting janitor", "node", nodeName, "orphanTimeout", orphanTimeout, "scanInterval", scanInterval, "metricsAddress", metricsAddress, "controlSocket", controlSocket)
	if err := j.Run(ctx); err != nil {
		klog.ErrorS(err, "Janitor exited with error")
		os.Exit(1)
	}
}

func loadRuntimeEnvironments(path string) (runtimeenv.Config, error) {
	payload, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return runtimeenv.DefaultConfig(), nil
	}
	if err != nil {
		return runtimeenv.Config{}, err
	}
	return runtimeenv.Parse(payload)
}
