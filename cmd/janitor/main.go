package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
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
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	volumefactory "fast-sandbox/internal/volume/factory"
)

type janitorFlags struct {
	kubeconfig              string
	nodeName                string
	ctrdSocket              string
	orphanTimeout           time.Duration
	scanInterval            time.Duration
	networkStateRoot        string
	metricsAddress          string
	runtimeEnvironmentsFile string
	controlSocket           string
	ociStateRoot            string
	volumeMountPath         string
	volumeDriver            string
	volumeDeliveryMode      string
	volumeAllowRootDevice   bool
	volumeSweepInterval     time.Duration
}

func parseJanitorFlags() janitorFlags {
	var cfg janitorFlags
	flag.StringVar(&cfg.kubeconfig, "kubeconfig", "", "Path to kubeconfig file")
	flag.StringVar(&cfg.nodeName, "node-name", os.Getenv("NODE_NAME"), "Name of the node this janitor is running on")
	flag.StringVar(&cfg.ctrdSocket, "containerd-socket", "/run/containerd/containerd.sock", "Path to containerd socket")
	flag.DurationVar(&cfg.orphanTimeout, "orphan-timeout", 30*time.Second, "Minimum age before an orphan resource can be cleaned")
	flag.DurationVar(&cfg.scanInterval, "scan-interval", 2*time.Minute, "Interval for full container scan")
	flag.StringVar(&cfg.networkStateRoot, "network-state-root", "/run/fast-sandbox/network", "Host-mounted Fastlet Linux network state root")
	flag.StringVar(&cfg.metricsAddress, "metrics-address", ":9092", "Prometheus metrics listen address; empty disables the server")
	flag.StringVar(&cfg.runtimeEnvironmentsFile, "runtime-environments-file", runtimeenv.ConfigFilePath, "Path to the platform runtime environment configuration")
	flag.StringVar(&cfg.controlSocket, "control-socket", nodecleanup.DefaultSocketPath, "Unix socket used by Fastlet for fenced host-process cleanup")
	flag.StringVar(&cfg.ociStateRoot, "oci-state-root", "", "Shared Firecracker StateRoot for orphan OCI device cleanup; empty disables it")
	flag.StringVar(&cfg.volumeMountPath, "volume-mount-path", os.Getenv("FAST_SANDBOX_VOLUME_MOUNT_PATH"), "Shared volumeStore mount path for orphan lease reclamation; empty disables it")
	flag.StringVar(&cfg.volumeDriver, "volume-driver", os.Getenv("FAST_SANDBOX_VOLUME_DRIVER"), "Shared volumeStore driver kind (auto, nfs4, juicefs, cephfs, posix)")
	flag.StringVar(&cfg.volumeDeliveryMode, "volume-delivery-mode", os.Getenv("FAST_SANDBOX_VOLUME_DELIVERY_MODE"), "Shared volumeStore delivery mode (hostpath, csi-pvc)")
	flag.BoolVar(&cfg.volumeAllowRootDevice, "volume-allow-root-device", os.Getenv("FAST_SANDBOX_VOLUME_ALLOW_ROOT_DEVICE") == "true", "Allow local posix volumeStore sharing host root st_dev (dev/CI only)")
	flag.DurationVar(&cfg.volumeSweepInterval, "volume-sweep-interval", janitor.DefaultVolumeSweepInterval, "Interval for node-sharded volume orphan lease sweep")
	componentlog.InitFlags(nil)
	flag.Parse()
	return cfg
}

func main() {
	cfg := parseJanitorFlags()
	closeLogs, err := componentlog.Configure("janitor")
	if err != nil {
		klog.ErrorS(err, "configure component logging")
		klog.Flush()
		os.Exit(1)
	}
	defer closeLogs()

	if err := runJanitor(cfg); err != nil {
		klog.ErrorS(err, "Janitor exited with error")
		os.Exit(1)
	}
}

func runJanitor(cfg janitorFlags) error {
	if cfg.nodeName == "" {
		return errors.New("node-name is required (or set NODE_NAME env)")
	}
	clientset, k8sClient, err := buildKubernetesClients(cfg.kubeconfig)
	if err != nil {
		return err
	}
	endpoints, err := resolveContainerdEndpoints(cfg.runtimeEnvironmentsFile, cfg.ctrdSocket)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	volumeReconciler, cleanupServerOpts := buildVolumeReconciler(k8sClient, cfg)
	if volumeReconciler != nil {
		defer func() {
			if closeErr := volumeReconciler.Close(); closeErr != nil {
				klog.ErrorS(closeErr, "Failed to close volume orphan reconciler")
			}
		}()
	}

	hostProcessCleaner := nodecleanup.NewHostProcessCleaner()
	cleanupServer, err := nodecleanup.NewServer(cfg.controlSocket, hostProcessCleaner, cleanupServerOpts...)
	if err != nil {
		return fmt.Errorf("initialize NodeJanitor cleanup server: %w", err)
	}
	defer cleanupServer.Close()
	go func() {
		if serveErr := cleanupServer.Serve(ctx); serveErr != nil {
			klog.ErrorS(serveErr, "NodeJanitor cleanup server exited")
			stop()
		}
	}()

	stopMetrics := startMetricsServer(cfg.metricsAddress, stop)
	defer stopMetrics()

	j := janitor.NewJanitor(clientset, nil, cfg.nodeName)
	closeContainerd, err := registerContainerdBackends(j, endpoints)
	if err != nil {
		return err
	}
	defer closeContainerd()

	j.AddBackend(janitor.NewLinuxNetworkBackend(
		cfg.networkStateRoot,
		fastletnetwork.NewLinuxNetNSDriver(fastletnetwork.LinuxDriverConfig{}),
		hostProcessCleaner,
	))
	if cfg.ociStateRoot != "" {
		j.AddBackend(janitor.NewOCIBackend(cfg.ociStateRoot))
	}
	j.K8sClient = k8sClient
	j.OrphanTimeout = cfg.orphanTimeout
	j.ScanInterval = cfg.scanInterval
	j.VolumeReconciler = volumeReconciler
	j.VolumeSweepInterval = cfg.volumeSweepInterval

	klog.InfoS("starting janitor",
		"node", cfg.nodeName,
		"orphanTimeout", cfg.orphanTimeout,
		"scanInterval", cfg.scanInterval,
		"metricsAddress", cfg.metricsAddress,
		"controlSocket", cfg.controlSocket,
		"volumeMountPath", cfg.volumeMountPath,
		"volumeSweepInterval", cfg.volumeSweepInterval)
	return j.Run(ctx)
}

func buildKubernetesClients(kubeconfig string) (*kubernetes.Clientset, client.Client, error) {
	var config *rest.Config
	var err error
	if kubeconfig != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		config, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create kubernetes clientset: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := apiv1alpha2.AddToScheme(scheme); err != nil {
		return nil, nil, fmt.Errorf("register Sandbox API: %w", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, nil, fmt.Errorf("register core API: %w", err)
	}
	k8sClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, fmt.Errorf("create generic k8s client: %w", err)
	}
	return clientset, k8sClient, nil
}

func resolveContainerdEndpoints(runtimeEnvironmentsFile, ctrdSocket string) ([]runtimeenv.ContainerdEndpoint, error) {
	runtimeConfig, err := loadRuntimeEnvironments(runtimeEnvironmentsFile)
	if err != nil {
		return nil, fmt.Errorf("load runtime environments: %w", err)
	}
	endpoints := runtimeConfig.ContainerdEndpoints()
	if ctrdSocket == "" {
		// --containerd-socket= (explicitly empty) disables the containerd
		// backend: this janitor instance does not own containerd resources
		// (e.g. the firecracker-runtime pod's sidecar; the standalone DaemonSet
		// keeps the default socket).
		klog.InfoS("containerd backend disabled (--containerd-socket is empty)")
		return nil, nil
	}
	if len(endpoints) == 1 && endpoints[0].Socket == "/run/containerd/containerd.sock" {
		endpoints[0].Socket = ctrdSocket
	}
	return endpoints, nil
}

func buildVolumeReconciler(k8sClient client.Client, cfg janitorFlags) (*janitor.VolumeReconciler, []nodecleanup.ServerOption) {
	if cfg.volumeMountPath == "" {
		return nil, nil
	}
	reconciler := janitor.NewVolumeReconciler(
		k8sClient,
		volumefactory.New(volumecatalog.Builtin()),
		janitor.VolumeReconcilerConfig{
			Driver:          volumecontract.DriverKind(cfg.volumeDriver),
			MountPath:       cfg.volumeMountPath,
			NodeName:        cfg.nodeName,
			DeliveryMode:    cfg.volumeDeliveryMode,
			AllowRootDevice: cfg.volumeAllowRootDevice,
		},
	)
	return reconciler, []nodecleanup.ServerOption{nodecleanup.WithVolumeReconciler(reconciler)}
}

func startMetricsServer(metricsAddress string, stop context.CancelFunc) func() {
	if metricsAddress == "" {
		return func() {}
	}
	metricsServer := &http.Server{Addr: metricsAddress, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		klog.InfoS("janitor metrics server listening", "address", metricsAddress)
		if serveErr := metricsServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			klog.ErrorS(serveErr, "Janitor metrics server exited")
			stop()
		}
	}()
	return func() {
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metricsServer.Shutdown(shutdownContext)
	}
}

func registerContainerdBackends(j *janitor.Janitor, endpoints []runtimeenv.ContainerdEndpoint) (func(), error) {
	var clients []*containerd.Client
	closeAll := func() {
		for _, ctrdClient := range clients {
			_ = ctrdClient.Close()
		}
	}
	for _, endpoint := range endpoints {
		ctrdClient, err := containerd.New(endpoint.Socket)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("connect to containerd %s: %w", endpoint.Socket, err)
		}
		clients = append(clients, ctrdClient)
		j.AddBackend(janitor.NewContainerdBackend(ctrdClient, filepath.Join(filepath.Dir(endpoint.Socket), "fifo"), endpoint.Namespaces...))
	}
	return closeAll, nil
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
