package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	fastpathv2 "fast-sandbox/api/proto/v2"
)

type staticLockStub struct {
	id string
}

func (s staticLockStub) Get(context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	return nil, nil, errors.New("not implemented")
}

func (s staticLockStub) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	return nil
}

func (s staticLockStub) Update(context.Context, resourcelock.LeaderElectionRecord) error {
	return nil
}

func (s staticLockStub) RecordEvent(string) {}
func (s staticLockStub) Identity() string   { return s.id }
func (s staticLockStub) Describe() string   { return "test/" + s.id }

func TestFastPathLeaderGateInterceptorsRejectNonLeaderRPCs(t *testing.T) {
	var admitting atomic.Bool
	admitting.Store(true)

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, admitting.Load)
	fastpathv2.RegisterFastPathServiceServer(srv, panickingFastPathService{})
	srv.RegisterService(&testPanicStreamServiceDesc, struct{}{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	grpcClient := fastpathv2.NewFastPathServiceClient(conn)

	resp, err := grpcClient.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "ok"})
	require.NoError(t, err)
	require.Equal(t, "ok", resp.GetName())

	admitting.Store(false)

	_, err = grpcClient.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "fenced"})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), fastPathNotLeaderMessage)

	stream, err := conn.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true}, "/test.PanicStreamService/Explode")
	require.NoError(t, err)
	err = stream.RecvMsg(&fastpathv2.PoolInfo{})
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func TestLeaderPodLabelerFencesStaleLeaderAgainstLiveLease(t *testing.T) {
	const ns = "fast-sandbox-system"
	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fast-sandbox-controller-a",
			Namespace: ns,
			Labels:    map[string]string{leaderPodLabelKey: leaderPodLabelValue},
		},
	}
	podB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fast-sandbox-controller-b",
			Namespace: ns,
			Labels:    map[string]string{leaderPodLabelKey: leaderPodLabelValue},
		},
	}
	holderB := "fast-sandbox-controller-b_uuid"
	transitions := int32(1)
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      leaderElectionLeaseName,
			Namespace: ns,
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:   &holderB,
			LeaseTransitions: &transitions,
		},
	}

	testScheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(testScheme))
	require.NoError(t, coordinationv1.AddToScheme(testScheme))
	k8sClient := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(podA, podB, lease).Build()

	trackerA := newLeadershipTracker(staticLockStub{id: "fast-sandbox-controller-a_uuid"}, 15*time.Second, 10*time.Second, 2*time.Second)
	t.Cleanup(trackerA.Close)
	require.NoError(t, trackerA.Create(t.Context(), resourcelock.LeaderElectionRecord{
		HolderIdentity:    "fast-sandbox-controller-a_uuid",
		LeaderTransitions: 0,
	}))
	trackerA.SetServing(true)
	require.True(t, trackerA.AdmitRPC())

	labelerA := &leaderPodLabeler{
		client:   k8sClient,
		self:     types.NamespacedName{Namespace: ns, Name: podA.Name},
		leaseKey: types.NamespacedName{Namespace: ns, Name: leaderElectionLeaseName},
		tracker:  trackerA,
	}

	err := labelerA.Claim(t.Context())
	require.ErrorIs(t, err, errStaleLeadership)
	require.False(t, trackerA.AdmitRPC(), "fenced stale leader must immediately stop admitting RPCs")

	select {
	case <-trackerA.Lost():
	default:
		t.Fatal("expected trackerA.Lost() to close when live Lease moved to B")
	}

	var gotA, gotB corev1.Pod
	require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: podA.Name}, &gotA))
	require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: podB.Name}, &gotB))
	require.Empty(t, gotA.Labels[leaderPodLabelKey], "stale leader A must strip its own label")
	require.Equal(t, leaderPodLabelValue, gotB.Labels[leaderPodLabelKey], "new leader B label must remain untouched")
}

// inMemoryKubeAPIServer backs two real controller-runtime Managers (Lease + Pod
// + Event endpoints) and injects configurable Lease read/write delays and write
// failures exclusively on replica A to reproduce ReleaseOnCancel takeover races.
type inMemoryKubeAPIServer struct {
	mu              sync.Mutex
	rev             int64
	leases          map[types.NamespacedName]*coordinationv1.Lease
	pods            map[types.NamespacedName]*corev1.Pod
	degrade         atomic.Bool
	failAWrites     atomic.Bool
	delayAGetNano   atomic.Int64
	delayAWriteNano atomic.Int64
}

func newInMemoryKubeAPIServer(delayA time.Duration, initialPods ...*corev1.Pod) *inMemoryKubeAPIServer {
	srv := &inMemoryKubeAPIServer{
		rev:    1,
		leases: make(map[types.NamespacedName]*coordinationv1.Lease),
		pods:   make(map[types.NamespacedName]*corev1.Pod),
	}
	srv.delayAGetNano.Store(delayA.Nanoseconds())
	srv.delayAWriteNano.Store(delayA.Nanoseconds())
	srv.failAWrites.Store(true)
	for _, p := range initialPods {
		cp := p.DeepCopy()
		cp.ResourceVersion = srv.nextRevLocked()
		srv.pods[types.NamespacedName{Namespace: cp.Namespace, Name: cp.Name}] = cp
	}
	return srv
}

func (s *inMemoryKubeAPIServer) nextRevLocked() string {
	s.rev++
	return strconv.FormatInt(s.rev, 10)
}

func (s *inMemoryKubeAPIServer) getPodLabel(ns, name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pods[types.NamespacedName{Namespace: ns, Name: name}]
	if p == nil {
		return ""
	}
	return p.Labels[leaderPodLabelKey]
}

func (s *inMemoryKubeAPIServer) markPodTerminating(ns, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pods[types.NamespacedName{Namespace: ns, Name: name}]
	if p == nil {
		return
	}
	now := metav1.Now()
	p.DeletionTimestamp = &now
	p.ResourceVersion = s.nextRevLocked()
}

func (s *inMemoryKubeAPIServer) getLeaseHolder(ns, name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.leases[types.NamespacedName{Namespace: ns, Name: name}]
	if l == nil || l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

func (s *inMemoryKubeAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	replica := r.Header.Get("X-Replica")
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

	// Swallow Event writes from leader election broadcaster.
	if len(parts) >= 5 && parts[0] == "api" && parts[1] == "v1" && parts[4] == "events" {
		w.Header().Set("Content-Type", runtime.ContentTypeJSON)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"kind":"Event","apiVersion":"v1"}`))
		return
	}

	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "coordination.k8s.io" && parts[5] == "leases" {
		s.serveLeases(w, r, replica, parts)
		return
	}
	if len(parts) >= 5 && parts[0] == "api" && parts[1] == "v1" && parts[4] == "pods" {
		s.servePods(w, r, parts)
		return
	}
	http.NotFound(w, r)
}

func (s *inMemoryKubeAPIServer) serveLeases(w http.ResponseWriter, r *http.Request, replica string, parts []string) {
	ns := parts[4]
	// Only A's Lease reads/writes through the leader-election client are
	// degraded once flipped; Pod API calls and B's Lease calls remain fast.
	isLeaderElectClient := strings.Contains(r.UserAgent(), "leader-election")
	if replica == "A" && isLeaderElectClient && s.degrade.Load() {
		delay := time.Duration(s.delayAWriteNano.Load())
		if r.Method == http.MethodGet {
			delay = time.Duration(s.delayAGetNano.Load())
		}
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		if r.Method != http.MethodGet && s.failAWrites.Load() {
			writeStatusError(w, http.StatusInternalServerError, apierrors.NewInternalError(errors.New("injected lease write failure")))
			return
		}
	}

	w.Header().Set("Content-Type", runtime.ContentTypeJSON)
	body, _ := io.ReadAll(r.Body)

	s.mu.Lock()
	defer s.mu.Unlock()

	switch r.Method {
	case http.MethodGet:
		key := types.NamespacedName{Namespace: ns, Name: parts[6]}
		existing := s.leases[key]
		if existing == nil {
			writeStatusError(w, http.StatusNotFound, apierrors.NewNotFound(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, key.Name))
			return
		}
		_ = json.NewEncoder(w).Encode(existing)
	case http.MethodPost:
		var incoming coordinationv1.Lease
		_ = json.Unmarshal(body, &incoming)
		key := types.NamespacedName{Namespace: ns, Name: incoming.Name}
		if s.leases[key] != nil {
			writeStatusError(w, http.StatusConflict, apierrors.NewAlreadyExists(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, key.Name))
			return
		}
		incoming.TypeMeta = metav1.TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"}
		incoming.Namespace = ns
		incoming.ResourceVersion = s.nextRevLocked()
		s.leases[key] = incoming.DeepCopy()
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(&incoming)
	case http.MethodPut:
		var incoming coordinationv1.Lease
		_ = json.Unmarshal(body, &incoming)
		key := types.NamespacedName{Namespace: ns, Name: parts[6]}
		existing := s.leases[key]
		if existing == nil {
			writeStatusError(w, http.StatusNotFound, apierrors.NewNotFound(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, key.Name))
			return
		}
		if incoming.ResourceVersion != existing.ResourceVersion {
			writeStatusError(w, http.StatusConflict, apierrors.NewConflict(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, key.Name, errors.New("optimistic lock conflict")))
			return
		}
		incoming.TypeMeta = metav1.TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"}
		incoming.ResourceVersion = s.nextRevLocked()
		s.leases[key] = incoming.DeepCopy()
		_ = json.NewEncoder(w).Encode(&incoming)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *inMemoryKubeAPIServer) servePods(w http.ResponseWriter, r *http.Request, parts []string) {
	ns := parts[3]
	w.Header().Set("Content-Type", runtime.ContentTypeJSON)
	body, _ := io.ReadAll(r.Body)

	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case r.Method == http.MethodGet && len(parts) == 5:
		sel, err := labels.Parse(r.URL.Query().Get("labelSelector"))
		if err != nil {
			sel = labels.Everything()
		}
		list := corev1.PodList{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"},
			ListMeta: metav1.ListMeta{ResourceVersion: strconv.FormatInt(s.rev, 10)},
		}
		for key, pod := range s.pods {
			if key.Namespace == ns && sel.Matches(labels.Set(pod.Labels)) {
				list.Items = append(list.Items, *pod.DeepCopy())
			}
		}
		_ = json.NewEncoder(w).Encode(&list)
	case r.Method == http.MethodGet && len(parts) == 6:
		key := types.NamespacedName{Namespace: ns, Name: parts[5]}
		pod := s.pods[key]
		if pod == nil {
			writeStatusError(w, http.StatusNotFound, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, key.Name))
			return
		}
		_ = json.NewEncoder(w).Encode(pod)
	case r.Method == http.MethodPatch && len(parts) == 6:
		key := types.NamespacedName{Namespace: ns, Name: parts[5]}
		existing := s.pods[key]
		if existing == nil {
			writeStatusError(w, http.StatusNotFound, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, key.Name))
			return
		}
		origJSON, _ := json.Marshal(existing)
		patchedJSON, err := strategicpatch.StrategicMergePatch(origJSON, body, corev1.Pod{})
		if err != nil {
			writeStatusError(w, http.StatusBadRequest, apierrors.NewBadRequest(err.Error()))
			return
		}
		var updated corev1.Pod
		_ = json.Unmarshal(patchedJSON, &updated)
		updated.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
		updated.ResourceVersion = s.nextRevLocked()
		s.pods[key] = updated.DeepCopy()
		_ = json.NewEncoder(w).Encode(&updated)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func writeStatusError(w http.ResponseWriter, code int, statusErr *apierrors.StatusError) {
	w.Header().Set("Content-Type", runtime.ContentTypeJSON)
	w.WriteHeader(code)
	st := statusErr.Status()
	st.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
	_ = json.NewEncoder(w).Encode(&st)
}

type replicaHeaderTransport struct {
	base    http.RoundTripper
	replica string
}

func (t replicaHeaderTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	cloned.Header.Set("X-Replica", t.replica)
	return t.base.RoundTrip(cloned)
}

func staticTestRESTMapper() meta.RESTMapper {
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		corev1.SchemeGroupVersion,
		coordinationv1.SchemeGroupVersion,
	})
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Pod"), meta.RESTScopeNamespace)
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Event"), meta.RESTScopeNamespace)
	mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), meta.RESTScopeNamespace)
	return mapper
}

func TestTwoManagersRenewalFailureStopsRPCAdmissionAndPreservesSuccessorLabel(t *testing.T) {
	const (
		ns            = "fast-sandbox-system"
		leaseDuration = 3 * time.Second
		renewDeadline = 2 * time.Second
		retryPeriod   = 300 * time.Millisecond
		delayA        = 900 * time.Millisecond
		syncInterval  = 200 * time.Millisecond
	)

	apiBackend := newInMemoryKubeAPIServer(delayA,
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-a", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-b", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
	)
	httpSrv := httptest.NewServer(apiBackend)
	t.Cleanup(httpSrv.Close)

	testScheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(testScheme))
	require.NoError(t, coordinationv1.AddToScheme(testScheme))

	type testReplica struct {
		mgr     ctrl.Manager
		tracker *leadershipTracker
		addr    atomic.Value
	}

	buildReplica := func(replicaTag, podName string) *testReplica {
		t.Helper()
		cfg := &rest.Config{
			Host:          httpSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: runtime.ContentTypeJSON},
			WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
				return replicaHeaderTransport{base: rt, replica: replicaTag}
			},
		}
		podKey := types.NamespacedName{Namespace: ns, Name: podName}
		tracker, err := newTrackedLeaseResourceLock(cfg, ns, leaderElectionLeaseName, podName, leaseDuration, renewDeadline, retryPeriod)
		require.NoError(t, err)
		t.Cleanup(tracker.Close)

		ld, rd, rp := leaseDuration, renewDeadline, retryPeriod
		grace := 5 * time.Second
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:                              testScheme,
			MapperProvider:                      func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return staticTestRESTMapper(), nil },
			Metrics:                             metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:              "0",
			PprofBindAddress:                    "0",
			GracefulShutdownTimeout:             &grace,
			LeaderElection:                      true,
			LeaderElectionID:                    leaderElectionLeaseName,
			LeaderElectionNamespace:             ns,
			LeaderElectionReleaseOnCancel:       true,
			LeaseDuration:                       &ld,
			RenewDeadline:                       &rd,
			RetryPeriod:                         &rp,
			LeaderElectionResourceLockInterface: tracker,
		})
		require.NoError(t, err)

		durableClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: testScheme, Mapper: staticTestRESTMapper()})
		require.NoError(t, err)

		rep := &testReplica{mgr: mgr, tracker: tracker}
		grpcSrv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, tracker.AdmitRPC)
		fastpathv2.RegisterFastPathServiceServer(grpcSrv, panickingFastPathService{})

		labeler := &leaderPodLabeler{
			client:       durableClient,
			self:         podKey,
			syncInterval: syncInterval,
			leaseKey:     types.NamespacedName{Namespace: ns, Name: leaderElectionLeaseName},
			tracker:      tracker,
		}
		fp := &fastPathServer{
			address:        "127.0.0.1:0",
			leaderElection: true,
			leadershipLost: tracker.Lost(),
			grpcServer:     grpcSrv,
			listenGRPC: func(ctx context.Context) (net.Listener, error) {
				lis, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if listenErr == nil {
					rep.addr.Store(lis.Addr().String())
				}
				return lis, listenErr
			},
			onServing: func(ctx context.Context) error {
				tracker.SetServing(true)
				if claimErr := labeler.Claim(ctx); claimErr != nil {
					tracker.SetServing(false)
					return claimErr
				}
				return nil
			},
			maintainWhileServing: labeler.Maintain,
			beforeShutdown: func(shutdownCtx context.Context) error {
				tracker.SetServing(false)
				return labeler.Release(shutdownCtx)
			},
			fastDrainBudget:     25 * time.Millisecond,
			gracefulStopTimeout: 500 * time.Millisecond,
		}
		require.NoError(t, mgr.Add(fp))
		return rep
	}

	repA := buildReplica("A", "fast-sandbox-controller-a")
	repB := buildReplica("B", "fast-sandbox-controller-b")

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	errChA := make(chan error, 1)
	go func() { errChA <- repA.mgr.Start(ctxA) }()

	// Wait for A to become active leader, label Pod A, and serve GetPool.
	require.Eventually(t, func() bool {
		return repA.addr.Load() != nil && apiBackend.getPodLabel(ns, "fast-sandbox-controller-a") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)

	addrA := repA.addr.Load().(string)
	existingConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer existingConnA.Close()
	respA, err := fastpathv2.NewFastPathServiceClient(existingConnA).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "before-partition"})
	require.NoError(t, err)
	require.Equal(t, "before-partition", respA.GetName())

	// Start B as warm standby.
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	errChB := make(chan error, 1)
	go func() { errChB <- repB.mgr.Start(ctxB) }()
	require.Nil(t, repB.addr.Load(), "standby B must not open FastPath listener before winning Lease")

	// Degrade A's Lease reads/writes (450ms delay each, writes failing) while
	// keeping A's Pod client and B's Lease/Pod clients fast and healthy.
	apiBackend.degrade.Store(true)

	// Wait for B to acquire the Lease, open its listener, and label Pod B.
	require.Eventually(t, func() bool {
		return apiBackend.getLeaseHolder(ns, leaderElectionLeaseName) == repB.tracker.Identity() &&
			repB.addr.Load() != nil &&
			apiBackend.getPodLabel(ns, "fast-sandbox-controller-b") == leaderPodLabelValue
	}, 6*time.Second, 20*time.Millisecond)

	// Confirm A is still blocked inside its slow ReleaseOnCancel when B takes
	// over, proving the test exercises the exact overlap window where an
	// unfenced Maintain tick used to reclaim the Service label from B.
	select {
	case earlyErr := <-errChA:
		t.Fatalf("expected manager A to still be in slow ReleaseOnCancel at B takeover, but exited early: %v", earlyErr)
	default:
	}

	// Verify A is no longer admitting RPCs (neither over the pre-existing
	// HTTP/2 connection nor on a fresh dial) immediately after B takes over,
	// even while A's slow ReleaseOnCancel is still completing.
	callCtxA, callCancelA := context.WithTimeout(t.Context(), 300*time.Millisecond)
	_, err = fastpathv2.NewFastPathServiceClient(existingConnA).GetPool(callCtxA, &fastpathv2.GetPoolRequest{PoolName: "stale-existing"})
	callCancelA()
	require.Error(t, err, "former leader A must reject RPCs on existing connections after renewal failure")

	freshConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer freshConnA.Close()
	freshCtxA, freshCancelA := context.WithTimeout(t.Context(), 300*time.Millisecond)
	_, err = fastpathv2.NewFastPathServiceClient(freshConnA).GetPool(freshCtxA, &fastpathv2.GetPoolRequest{PoolName: "stale-fresh"})
	freshCancelA()
	require.Error(t, err, "former leader A must reject fresh connections/RPCs after takeover")

	// Meanwhile B serves RPCs cleanly and owns the sole leader Pod label.
	addrB := repB.addr.Load().(string)
	connB, err := grpc.NewClient(addrB, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer connB.Close()
	respB, err := fastpathv2.NewFastPathServiceClient(connB).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "served-by-b"})
	require.NoError(t, err)
	require.Equal(t, "served-by-b", respB.GetName())

	require.Empty(t, apiBackend.getPodLabel(ns, "fast-sandbox-controller-a"))
	require.Equal(t, leaderPodLabelValue, apiBackend.getPodLabel(ns, "fast-sandbox-controller-b"))

	// Wait for A's slow ReleaseOnCancel to finish and A's manager to exit, while
	// continuously asserting A never strips B's label or re-labels itself.
	aExited := false
	deadline := time.Now().Add(4 * time.Second)
	for !aExited && time.Now().Before(deadline) {
		require.Empty(t, apiBackend.getPodLabel(ns, "fast-sandbox-controller-a"), "exiting former leader A must never re-advertise fast-sandbox.io/leader")
		require.Equal(t, leaderPodLabelValue, apiBackend.getPodLabel(ns, "fast-sandbox-controller-b"), "successor B must never lose fast-sandbox.io/leader to A")
		select {
		case mgrAErr := <-errChA:
			require.Error(t, mgrAErr)
			aExited = true
		case <-time.After(30 * time.Millisecond):
		}
	}
	require.True(t, aExited, "expected former leader A manager to exit after losing leadership")

	// Verify B remains labeled and serving after A has completely exited.
	time.Sleep(2 * syncInterval)
	require.Empty(t, apiBackend.getPodLabel(ns, "fast-sandbox-controller-a"))
	require.Equal(t, leaderPodLabelValue, apiBackend.getPodLabel(ns, "fast-sandbox-controller-b"))
	respBAfter, err := fastpathv2.NewFastPathServiceClient(connB).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "after-a-exit"})
	require.NoError(t, err)
	require.Equal(t, "after-a-exit", respBAfter.GetName())

	cancelB()
	select {
	case mgrBErr := <-errChB:
		require.NoError(t, mgrBErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for successor manager B to stop cleanly")
	}
	require.Empty(t, apiBackend.getPodLabel(ns, "fast-sandbox-controller-b"))
}

func TestTwoManagersPlannedHandoffRejectsReusedAndFreshCallsWhileDrainingSlowWebAndGRPC(t *testing.T) {
	const (
		ns            = "fast-sandbox-system"
		leaseDuration = 3 * time.Second
		renewDeadline = 2 * time.Second
		retryPeriod   = 200 * time.Millisecond
		syncInterval  = 200 * time.Millisecond
	)

	apiBackend := newInMemoryKubeAPIServer(0,
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-a", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-b", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
	)
	httpSrv := httptest.NewServer(apiBackend)
	t.Cleanup(httpSrv.Close)

	testScheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(testScheme))
	require.NoError(t, coordinationv1.AddToScheme(testScheme))

	slowWebRelease := make(chan struct{})
	slowGRPCRelease := make(chan struct{})
	svcA := &routedBlockingPoolService{
		started: map[string]chan struct{}{
			"slow-web":  make(chan struct{}, 1),
			"slow-grpc": make(chan struct{}, 1),
		},
		release: map[string]chan struct{}{
			"slow-web":  slowWebRelease,
			"slow-grpc": slowGRPCRelease,
		},
	}

	type handoffReplica struct {
		mgr      ctrl.Manager
		fp       *fastPathServer
		tracker  *leadershipTracker
		grpcAddr atomic.Value
		httpAddr atomic.Value
	}

	buildReplica := func(replicaTag, podName string, svc fastpathv2.FastPathServiceServer) *handoffReplica {
		t.Helper()
		cfg := &rest.Config{
			Host:          httpSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: runtime.ContentTypeJSON},
			WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
				return replicaHeaderTransport{base: rt, replica: replicaTag}
			},
		}
		podKey := types.NamespacedName{Namespace: ns, Name: podName}
		tracker, err := newTrackedLeaseResourceLock(cfg, ns, leaderElectionLeaseName, podName, leaseDuration, renewDeadline, retryPeriod)
		require.NoError(t, err)
		t.Cleanup(tracker.Close)

		ld, rd, rp := leaseDuration, renewDeadline, retryPeriod
		grace := 5 * time.Second
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:                              testScheme,
			MapperProvider:                      func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return staticTestRESTMapper(), nil },
			Metrics:                             metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:              "0",
			PprofBindAddress:                    "0",
			GracefulShutdownTimeout:             &grace,
			LeaderElection:                      true,
			LeaderElectionID:                    leaderElectionLeaseName,
			LeaderElectionNamespace:             ns,
			LeaderElectionReleaseOnCancel:       true,
			LeaseDuration:                       &ld,
			RenewDeadline:                       &rd,
			RetryPeriod:                         &rp,
			LeaderElectionResourceLockInterface: tracker,
		})
		require.NoError(t, err)

		durableClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: testScheme, Mapper: staticTestRESTMapper()})
		require.NoError(t, err)

		var serverAdmitting atomic.Bool
		admitRPC := func() bool {
			return serverAdmitting.Load() && tracker.AdmitRPC()
		}
		grpcSrv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, admitRPC)
		fastpathv2.RegisterFastPathServiceServer(grpcSrv, svc)
		grpcSrv.RegisterService(&testPanicStreamServiceDesc, struct{}{})

		webGRPCSrv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, admitRPC)
		fastpathv2.RegisterFastPathServiceServer(webGRPCSrv, svc)
		httpServer := newFastPathHTTPServer(8090, webGRPCSrv)
		httpServer.Server.Addr = "127.0.0.1:0"

		rep := &handoffReplica{mgr: mgr, tracker: tracker}
		labeler := &leaderPodLabeler{
			client:       durableClient,
			self:         podKey,
			syncInterval: syncInterval,
			leaseKey:     types.NamespacedName{Namespace: ns, Name: leaderElectionLeaseName},
			tracker:      tracker,
		}
		fp := &fastPathServer{
			address:        "127.0.0.1:0",
			leaderElection: true,
			leadershipLost: tracker.Lost(),
			grpcServer:     grpcSrv,
			webGRPCServer:  webGRPCSrv,
			listenGRPC: func(ctx context.Context) (net.Listener, error) {
				lis, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if listenErr == nil {
					rep.grpcAddr.Store(lis.Addr().String())
				}
				return lis, listenErr
			},
			httpServer: httpServer,
			listenHTTP: func(ctx context.Context) (net.Listener, error) {
				lis, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if listenErr == nil {
					rep.httpAddr.Store(lis.Addr().String())
				}
				return lis, listenErr
			},
			beforeServe: func(context.Context) error {
				serverAdmitting.Store(true)
				tracker.SetServing(true)
				return nil
			},
			onServing: func(ctx context.Context) error {
				if claimErr := labeler.Claim(ctx); claimErr != nil {
					serverAdmitting.Store(false)
					tracker.SetServing(false)
					return claimErr
				}
				return nil
			},
			maintainWhileServing: labeler.Maintain,
			beforeShutdown: func(shutdownCtx context.Context) error {
				serverAdmitting.Store(false)
				tracker.SetServing(false)
				return labeler.Release(shutdownCtx)
			},
			fastDrainBudget:     30 * time.Millisecond,
			gracefulStopTimeout: 4 * time.Second,
		}
		rep.fp = fp
		require.NoError(t, mgr.Add(fp))
		return rep
	}

	repA := buildReplica("A", "fast-sandbox-controller-a", svcA)
	repB := buildReplica("B", "fast-sandbox-controller-b", panickingFastPathService{})

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	mgrDoneA := make(chan error, 1)
	go func() { mgrDoneA <- repA.mgr.Start(ctxA) }()

	require.Eventually(t, func() bool {
		return repA.grpcAddr.Load() != nil &&
			repA.httpAddr.Load() != nil &&
			apiBackend.getPodLabel(ns, "fast-sandbox-controller-a") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)

	addrA := repA.grpcAddr.Load().(string)
	httpAddrA := repA.httpAddr.Load().(string)

	// Open two warm native gRPC connections BEFORE handoff: idleWarmConnA has no
	// in-flight stream so HTTP/2 GOAWAY must retire its transport immediately
	// even while slow-web is still draining; warmConnA carries slow-grpc and must
	// reject any new stream after handoff.
	idleWarmConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer idleWarmConnA.Close()
	idleWarmResp, err := fastpathv2.NewFastPathServiceClient(idleWarmConnA).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "warm-idle"})
	require.NoError(t, err)
	require.Equal(t, "warm-idle", idleWarmResp.GetName())
	require.Equal(t, connectivity.Ready, idleWarmConnA.GetState())

	warmConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer warmConnA.Close()
	warmResp, err := fastpathv2.NewFastPathServiceClient(warmConnA).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "warm"})
	require.NoError(t, err)
	require.Equal(t, "warm", warmResp.GetName())

	sendGRPCWeb := func(client *http.Client, hostPort, poolName string) (int, string, error) {
		payload, marshalErr := proto.Marshal(&fastpathv2.GetPoolRequest{PoolName: poolName})
		if marshalErr != nil {
			return 0, "", marshalErr
		}
		frame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(payload)))
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodPost,
			"http://"+hostPort+fastpathv2.FastPathService_GetPool_FullMethodName,
			bytes.NewReader(append(frame, payload...)))
		if reqErr != nil {
			return 0, "", reqErr
		}
		req.Header.Set("Content-Type", "application/grpc-web+proto")
		resp, doErr := client.Do(req)
		if doErr != nil {
			return 0, "", doErr
		}
		defer resp.Body.Close()
		body, readErr := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), readErr
	}

	warmHTTPClient := &http.Client{Timeout: 3 * time.Second}
	statusWarmWeb, bodyWarmWeb, err := sendGRPCWeb(warmHTTPClient, httpAddrA, "warm-web")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, statusWarmWeb)
	require.Contains(t, bodyWarmWeb, "grpc-status: 0")

	// Start both a slow gRPC-Web call and a slow native gRPC call on A.
	type webResult struct {
		status int
		body   string
		err    error
	}
	slowWebDone := make(chan webResult, 1)
	go func() {
		st, body, callErr := sendGRPCWeb(&http.Client{Timeout: 5 * time.Second}, httpAddrA, "slow-web")
		slowWebDone <- webResult{status: st, body: body, err: callErr}
	}()
	slowGRPCDone := make(chan error, 1)
	go func() {
		resp, callErr := fastpathv2.NewFastPathServiceClient(warmConnA).GetPool(context.Background(), &fastpathv2.GetPoolRequest{PoolName: "slow-grpc"})
		if callErr == nil && resp.GetName() != "slow-grpc" {
			slowGRPCDone <- errors.New("unexpected response name")
			return
		}
		slowGRPCDone <- callErr
	}()

	select {
	case <-svcA.started["slow-web"]:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slow gRPC-Web call to enter handler")
	}
	select {
	case <-svcA.started["slow-grpc"]:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slow native gRPC call to enter handler")
	}

	// Start standby B, then trigger planned shutdown on A while both slow calls are running.
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	mgrDoneB := make(chan error, 1)
	go func() { mgrDoneB <- repB.mgr.Start(ctxB) }()

	cancelA()

	// Manager A must release the Lease promptly despite the slow Web & gRPC calls,
	// allowing B to take over and serve traffic immediately.
	select {
	case mgrAErr := <-mgrDoneA:
		require.NoError(t, mgrAErr)
	case <-time.After(2 * time.Second):
		t.Fatal("manager A blocked Lease release on slow calls instead of detaching drain")
	}
	require.True(t, repA.fp.HasPendingDrain(), "expected slow Web & gRPC calls to still be draining on A")

	require.Eventually(t, func() bool {
		return apiBackend.getLeaseHolder(ns, leaderElectionLeaseName) == repB.tracker.Identity() &&
			repB.grpcAddr.Load() != nil &&
			repB.httpAddr.Load() != nil &&
			apiBackend.getPodLabel(ns, "fast-sandbox-controller-b") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)

	// After B holds the Lease (and while A is STILL draining slow-web and slow-grpc):
	// 0. Idle persistent native connections must already have received GOAWAY and
	//    transitioned out of Ready without waiting up to 10s for slow-web to finish.
	require.Eventually(t, func() bool {
		return idleWarmConnA.GetState() != connectivity.Ready
	}, time.Second, 10*time.Millisecond, "native HTTP/2 GOAWAY must retire idle persistent channels immediately despite slow gRPC-Web drain")

	// 1. Reused native connection to A must synchronously reject new unary and stream RPCs.
	_, err = fastpathv2.NewFastPathServiceClient(warmConnA).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "post-handoff-reused"})
	require.Error(t, err)

	stream, streamErr := warmConnA.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true}, "/test.PanicStreamService/Explode")
	if streamErr == nil {
		require.Error(t, stream.RecvMsg(&fastpathv2.PoolInfo{}))
	}

	// 2. Fresh native gRPC dial to A must fail even though slow-web is still draining.
	freshConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer freshConnA.Close()
	freshCtx, freshCancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	_, err = fastpathv2.NewFastPathServiceClient(freshConnA).GetPool(freshCtx, &fastpathv2.GetPoolRequest{PoolName: "post-handoff-fresh"})
	freshCancel()
	require.Error(t, err, "native gRPC listener on A must already be closed despite ongoing gRPC-Web drain")

	// 3. Reused/fresh gRPC-Web calls to A must also fail or return non-OK grpc-status.
	webCtxClient := &http.Client{Timeout: 250 * time.Millisecond}
	_, bodyPostWeb, postWebErr := sendGRPCWeb(webCtxClient, httpAddrA, "post-handoff-web")
	if postWebErr == nil {
		require.NotContains(t, bodyPostWeb, "grpc-status: 0", "retired leader A must reject new gRPC-Web calls")
	}

	// 4. Successor B serves both native gRPC and gRPC-Web cleanly.
	connB, err := grpc.NewClient(repB.grpcAddr.Load().(string), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer connB.Close()
	respB, err := fastpathv2.NewFastPathServiceClient(connB).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "b-native"})
	require.NoError(t, err)
	require.Equal(t, "b-native", respB.GetName())

	stB, bodyB, err := sendGRPCWeb(warmHTTPClient, repB.httpAddr.Load().(string), "b-web")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, stB)
	require.Contains(t, bodyB, "grpc-status: 0")

	// 5. Release A's already-admitted slow native and Web calls; both drain cleanly.
	close(slowWebRelease)
	close(slowGRPCRelease)
	require.NoError(t, <-slowGRPCDone)
	webRes := <-slowWebDone
	require.NoError(t, webRes.err)
	require.Equal(t, http.StatusOK, webRes.status)
	require.Contains(t, webRes.body, "grpc-status: 0")
	require.NoError(t, repA.fp.WaitForDrain())

	cancelB()
	require.NoError(t, <-mgrDoneB)
}

type persistedCreateRecord struct {
	replica   string
	requestID string
}

type recordingCreateService struct {
	fastpathv2.UnimplementedFastPathServiceServer
	replica string
	mu      *sync.Mutex
	records *[]persistedCreateRecord
}

func (r *recordingCreateService) CreateSandbox(_ context.Context, req *fastpathv2.CreateSandboxRequest) (*fastpathv2.CreateSandboxResponse, error) {
	r.mu.Lock()
	*r.records = append(*r.records, persistedCreateRecord{
		replica:   r.replica,
		requestID: req.GetRequestId(),
	})
	r.mu.Unlock()
	return &fastpathv2.CreateSandboxResponse{
		Sandbox: &fastpathv2.SandboxInfo{
			Identity: &fastpathv2.SandboxIdentity{Name: req.GetRequestId(), Uid: r.replica + "-" + req.GetRequestId()},
		},
	}, nil
}

func (r *recordingCreateService) GetPool(_ context.Context, req *fastpathv2.GetPoolRequest) (*fastpathv2.PoolInfo, error) {
	return &fastpathv2.PoolInfo{Name: req.GetPoolName()}, nil
}

func TestTwoManagersFractionalDurationEncodedBoundAllowsOnlySuccessorWritesAfterTakeover(t *testing.T) {
	// Even if a caller bypasses CLI validation and passes fractional 1900ms /
	// 1650ms / 100ms (which client-go encodes as leaseDurationSeconds=1),
	// leadershipTracker must clamp its local bound to the encoded 1s duration so
	// only successor B can commit CreateSandbox writes after takeover.
	const (
		ns            = "fast-sandbox-system"
		leaseDuration = 1900 * time.Millisecond
		renewDeadline = 1650 * time.Millisecond
		retryPeriod   = 100 * time.Millisecond
		delayA        = 800 * time.Millisecond
		syncInterval  = 150 * time.Millisecond
	)

	apiBackend := newInMemoryKubeAPIServer(delayA,
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-a", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-b", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
	)
	httpSrv := httptest.NewServer(apiBackend)
	t.Cleanup(httpSrv.Close)

	testScheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(testScheme))
	require.NoError(t, coordinationv1.AddToScheme(testScheme))

	var storeMu sync.Mutex
	var persisted []persistedCreateRecord

	type writeReplica struct {
		mgr     ctrl.Manager
		tracker *leadershipTracker
		addr    atomic.Value
	}

	build := func(tag, podName string) *writeReplica {
		t.Helper()
		cfg := &rest.Config{
			Host:          httpSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: runtime.ContentTypeJSON},
			WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
				return replicaHeaderTransport{base: rt, replica: tag}
			},
		}
		podKey := types.NamespacedName{Namespace: ns, Name: podName}
		tracker, err := newTrackedLeaseResourceLock(cfg, ns, leaderElectionLeaseName, podName, leaseDuration, renewDeadline, retryPeriod)
		require.NoError(t, err)
		t.Cleanup(tracker.Close)

		ld, rd, rp := leaseDuration, renewDeadline, retryPeriod
		grace := 5 * time.Second
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:                              testScheme,
			MapperProvider:                      func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return staticTestRESTMapper(), nil },
			Metrics:                             metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:              "0",
			PprofBindAddress:                    "0",
			GracefulShutdownTimeout:             &grace,
			LeaderElection:                      true,
			LeaderElectionID:                    leaderElectionLeaseName,
			LeaderElectionNamespace:             ns,
			LeaderElectionReleaseOnCancel:       true,
			LeaseDuration:                       &ld,
			RenewDeadline:                       &rd,
			RetryPeriod:                         &rp,
			LeaderElectionResourceLockInterface: tracker,
		})
		require.NoError(t, err)

		durableClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: testScheme, Mapper: staticTestRESTMapper()})
		require.NoError(t, err)

		var serverAdmitting atomic.Bool
		admitRPC := func() bool { return serverAdmitting.Load() && tracker.AdmitRPC() }
		grpcSrv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, admitRPC)
		fastpathv2.RegisterFastPathServiceServer(grpcSrv, &recordingCreateService{
			replica: tag,
			mu:      &storeMu,
			records: &persisted,
		})

		rep := &writeReplica{mgr: mgr, tracker: tracker}
		labeler := &leaderPodLabeler{
			client:       durableClient,
			self:         podKey,
			syncInterval: syncInterval,
			leaseKey:     types.NamespacedName{Namespace: ns, Name: leaderElectionLeaseName},
			tracker:      tracker,
		}
		fp := &fastPathServer{
			address:        "127.0.0.1:0",
			leaderElection: true,
			leadershipLost: tracker.Lost(),
			grpcServer:     grpcSrv,
			listenGRPC: func(ctx context.Context) (net.Listener, error) {
				lis, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if listenErr == nil {
					rep.addr.Store(lis.Addr().String())
				}
				return lis, listenErr
			},
			beforeServe: func(context.Context) error {
				serverAdmitting.Store(true)
				tracker.SetServing(true)
				return nil
			},
			onServing: func(ctx context.Context) error {
				if claimErr := labeler.Claim(ctx); claimErr != nil {
					serverAdmitting.Store(false)
					tracker.SetServing(false)
					return claimErr
				}
				return nil
			},
			maintainWhileServing: labeler.Maintain,
			beforeShutdown: func(shutdownCtx context.Context) error {
				serverAdmitting.Store(false)
				tracker.SetServing(false)
				return labeler.Release(shutdownCtx)
			},
			fastDrainBudget:     25 * time.Millisecond,
			gracefulStopTimeout: 500 * time.Millisecond,
		}
		require.NoError(t, mgr.Add(fp))
		return rep
	}

	repA := build("A", "fast-sandbox-controller-a")
	repB := build("B", "fast-sandbox-controller-b")

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	errChA := make(chan error, 1)
	go func() { errChA <- repA.mgr.Start(ctxA) }()

	require.Eventually(t, func() bool {
		return repA.addr.Load() != nil && apiBackend.getPodLabel(ns, "fast-sandbox-controller-a") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)

	addrA := repA.addr.Load().(string)
	existingConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer existingConnA.Close()
	_, err = fastpathv2.NewFastPathServiceClient(existingConnA).CreateSandbox(t.Context(), &fastpathv2.CreateSandboxRequest{RequestId: "pre-takeover"})
	require.NoError(t, err)

	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	errChB := make(chan error, 1)
	go func() { errChB <- repB.mgr.Start(ctxB) }()

	apiBackend.degrade.Store(true)

	require.Eventually(t, func() bool {
		return apiBackend.getLeaseHolder(ns, leaderElectionLeaseName) == repB.tracker.Identity() &&
			repB.addr.Load() != nil &&
			apiBackend.getPodLabel(ns, "fast-sandbox-controller-b") == leaderPodLabelValue
	}, 5*time.Second, 10*time.Millisecond)

	// Record post-takeover write attempts across A (existing + fresh) and B.
	storeMu.Lock()
	persisted = nil
	storeMu.Unlock()

	callCtx1, cancelCall1 := context.WithTimeout(t.Context(), 250*time.Millisecond)
	_, err = fastpathv2.NewFastPathServiceClient(existingConnA).CreateSandbox(callCtx1, &fastpathv2.CreateSandboxRequest{RequestId: "from-a-existing"})
	cancelCall1()
	require.Error(t, err)

	freshConnA, err := grpc.NewClient(addrA, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer freshConnA.Close()
	callCtx2, cancelCall2 := context.WithTimeout(t.Context(), 250*time.Millisecond)
	_, err = fastpathv2.NewFastPathServiceClient(freshConnA).CreateSandbox(callCtx2, &fastpathv2.CreateSandboxRequest{RequestId: "from-a-fresh"})
	cancelCall2()
	require.Error(t, err)

	connB, err := grpc.NewClient(repB.addr.Load().(string), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer connB.Close()
	_, err = fastpathv2.NewFastPathServiceClient(connB).CreateSandbox(t.Context(), &fastpathv2.CreateSandboxRequest{RequestId: "from-b"})
	require.NoError(t, err)

	storeMu.Lock()
	gotRecords := append([]persistedCreateRecord(nil), persisted...)
	storeMu.Unlock()
	require.Equal(t, []persistedCreateRecord{{replica: "B", requestID: "from-b"}}, gotRecords, "only successor B may persist requests after takeover")

	cancelB()
	require.NoError(t, <-errChB)
	cancelA()
	<-errChA
}

func TestTwoManagersStaleReleaseAfterWriteRecoveryDoesNotClearSuccessorLease(t *testing.T) {
	// Reproduces client-go release() refreshing LeaseLock's ResourceVersion with
	// B's Lease while checking le.IsLeader() against A's stale observedRecord:
	// restoring A's writes after B takes over must NOT clear B's Lease or cause B
	// to step down.
	const (
		ns            = "fast-sandbox-system"
		leaseDuration = 3 * time.Second
		renewDeadline = 2700 * time.Millisecond
		retryPeriod   = 100 * time.Millisecond
		syncInterval  = 200 * time.Millisecond
	)

	apiBackend := newInMemoryKubeAPIServer(0,
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-a", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-b", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
	)
	apiBackend.delayAGetNano.Store((1050 * time.Millisecond).Nanoseconds())
	apiBackend.delayAWriteNano.Store(0)
	apiBackend.failAWrites.Store(true)

	httpSrv := httptest.NewServer(apiBackend)
	t.Cleanup(httpSrv.Close)

	testScheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(testScheme))
	require.NoError(t, coordinationv1.AddToScheme(testScheme))

	type releaseReplica struct {
		mgr     ctrl.Manager
		tracker *leadershipTracker
		addr    atomic.Value
	}

	build := func(tag, podName string) *releaseReplica {
		t.Helper()
		cfg := &rest.Config{
			Host:          httpSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: runtime.ContentTypeJSON},
			WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
				return replicaHeaderTransport{base: rt, replica: tag}
			},
		}
		podKey := types.NamespacedName{Namespace: ns, Name: podName}
		tracker, err := newTrackedLeaseResourceLock(cfg, ns, leaderElectionLeaseName, podName, leaseDuration, renewDeadline, retryPeriod)
		require.NoError(t, err)
		t.Cleanup(tracker.Close)

		ld, rd, rp := leaseDuration, renewDeadline, retryPeriod
		grace := 5 * time.Second
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:                              testScheme,
			MapperProvider:                      func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return staticTestRESTMapper(), nil },
			Metrics:                             metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:              "0",
			PprofBindAddress:                    "0",
			GracefulShutdownTimeout:             &grace,
			LeaderElection:                      true,
			LeaderElectionID:                    leaderElectionLeaseName,
			LeaderElectionNamespace:             ns,
			LeaderElectionReleaseOnCancel:       true,
			LeaseDuration:                       &ld,
			RenewDeadline:                       &rd,
			RetryPeriod:                         &rp,
			LeaderElectionResourceLockInterface: tracker,
		})
		require.NoError(t, err)

		durableClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: testScheme, Mapper: staticTestRESTMapper()})
		require.NoError(t, err)

		var serverAdmitting atomic.Bool
		admitRPC := func() bool { return serverAdmitting.Load() && tracker.AdmitRPC() }
		grpcSrv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, admitRPC)
		fastpathv2.RegisterFastPathServiceServer(grpcSrv, panickingFastPathService{})

		rep := &releaseReplica{mgr: mgr, tracker: tracker}
		labeler := &leaderPodLabeler{
			client:       durableClient,
			self:         podKey,
			syncInterval: syncInterval,
			leaseKey:     types.NamespacedName{Namespace: ns, Name: leaderElectionLeaseName},
			tracker:      tracker,
		}
		fp := &fastPathServer{
			address:        "127.0.0.1:0",
			leaderElection: true,
			leadershipLost: tracker.Lost(),
			grpcServer:     grpcSrv,
			listenGRPC: func(ctx context.Context) (net.Listener, error) {
				lis, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if listenErr == nil {
					rep.addr.Store(lis.Addr().String())
				}
				return lis, listenErr
			},
			beforeServe: func(context.Context) error {
				serverAdmitting.Store(true)
				tracker.SetServing(true)
				return nil
			},
			onServing: func(ctx context.Context) error {
				if claimErr := labeler.Claim(ctx); claimErr != nil {
					serverAdmitting.Store(false)
					tracker.SetServing(false)
					return claimErr
				}
				return nil
			},
			maintainWhileServing: labeler.Maintain,
			beforeShutdown: func(shutdownCtx context.Context) error {
				serverAdmitting.Store(false)
				tracker.SetServing(false)
				return labeler.Release(shutdownCtx)
			},
			fastDrainBudget:     25 * time.Millisecond,
			gracefulStopTimeout: 500 * time.Millisecond,
		}
		require.NoError(t, mgr.Add(fp))
		return rep
	}

	repA := build("A", "fast-sandbox-controller-a")
	repB := build("B", "fast-sandbox-controller-b")

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	errChA := make(chan error, 1)
	go func() { errChA <- repA.mgr.Start(ctxA) }()

	require.Eventually(t, func() bool {
		return repA.addr.Load() != nil && apiBackend.getPodLabel(ns, "fast-sandbox-controller-a") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)

	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	errChB := make(chan error, 1)
	go func() { errChB <- repB.mgr.Start(ctxB) }()

	// Degrade A (1.05s GET delay, failing PUTs) until B takes over, then restore
	// A's writes while A's release() GET is in flight / completing.
	apiBackend.degrade.Store(true)

	require.Eventually(t, func() bool {
		return apiBackend.getLeaseHolder(ns, leaderElectionLeaseName) == repB.tracker.Identity() &&
			repB.addr.Load() != nil &&
			apiBackend.getPodLabel(ns, "fast-sandbox-controller-b") == leaderPodLabelValue
	}, 6*time.Second, 15*time.Millisecond)

	// Restore A's write path right after B takes over so an unfenced empty-holder
	// release PUT from A would succeed with B's newly fetched ResourceVersion.
	apiBackend.failAWrites.Store(false)
	apiBackend.delayAGetNano.Store(0)

	connB, err := grpc.NewClient(repB.addr.Load().(string), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer connB.Close()
	clientB := fastpathv2.NewFastPathServiceClient(connB)

	resp, err := clientB.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "at-takeover"})
	require.NoError(t, err)
	require.Equal(t, "at-takeover", resp.GetName())

	// Wait for A to finish its release attempt and exit.
	select {
	case mgrAErr := <-errChA:
		require.Error(t, mgrAErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for former leader A to exit")
	}

	// Run across multiple B renewal intervals after A's exit: B's Lease must
	// never be cleared, B must not step down, and B must keep serving RPCs.
	checkUntil := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(checkUntil) {
		require.Equal(t, repB.tracker.Identity(), apiBackend.getLeaseHolder(ns, leaderElectionLeaseName), "stale release from A must not clear B's Lease")
		require.Equal(t, leaderPodLabelValue, apiBackend.getPodLabel(ns, "fast-sandbox-controller-b"))
		select {
		case unexpectedErr := <-errChB:
			t.Fatalf("successor B stepped down unexpectedly after A's release: %v", unexpectedErr)
		default:
		}
		checkResp, checkErr := clientB.GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "steady"})
		require.NoError(t, checkErr)
		require.Equal(t, "steady", checkResp.GetName())
		time.Sleep(50 * time.Millisecond)
	}

	cancelB()
	require.NoError(t, <-errChB)
}

type slowCreateLockStub struct {
	staticLockStub
	createDelay time.Duration
}

func (s slowCreateLockStub) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	if s.createDelay > 0 {
		time.Sleep(s.createDelay)
	}
	return nil
}

func TestLeadershipTrackerRejectsInitialCreateExceedingEncodedLeaseDuration(t *testing.T) {
	lock := &slowCreateLockStub{
		staticLockStub: staticLockStub{id: "pod-a_uuid"},
		createDelay:    1050 * time.Millisecond,
	}
	tracker := newLeadershipTracker(lock, time.Second, 800*time.Millisecond, 100*time.Millisecond)
	t.Cleanup(tracker.Close)

	err := tracker.Create(t.Context(), resourcelock.LeaderElectionRecord{
		HolderIdentity:    "pod-a_uuid",
		LeaderTransitions: 0,
	})
	require.ErrorContains(t, err, "expired before initial create completed")
	require.False(t, tracker.IsActive(), "initial create exceeding leaseDuration must not activate leadership")

	// A subsequent timely acquisition attempt still succeeds cleanly.
	lock.createDelay = 0
	require.NoError(t, tracker.Create(t.Context(), resourcelock.LeaderElectionRecord{
		HolderIdentity:    "pod-a_uuid",
		LeaderTransitions: 1,
	}))
	require.True(t, tracker.IsActive())
}

func TestTwoManagersTerminatingSelfPodRelinquishesLeaseWithoutSIGTERM(t *testing.T) {
	const (
		ns            = "fast-sandbox-system"
		leaseDuration = 3 * time.Second
		renewDeadline = 2 * time.Second
		retryPeriod   = 200 * time.Millisecond
		syncInterval  = 100 * time.Millisecond
	)

	apiBackend := newInMemoryKubeAPIServer(0,
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-a", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
		&corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: "fast-sandbox-controller-b", Namespace: ns, Labels: map[string]string{"app": "fast-sandbox-controller"}},
		},
	)
	httpSrv := httptest.NewServer(apiBackend)
	t.Cleanup(httpSrv.Close)

	testScheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(testScheme))
	require.NoError(t, coordinationv1.AddToScheme(testScheme))

	type termReplica struct {
		mgr     ctrl.Manager
		tracker *leadershipTracker
		addr    atomic.Value
	}

	build := func(tag, podName string) *termReplica {
		t.Helper()
		cfg := &rest.Config{
			Host:          httpSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: runtime.ContentTypeJSON},
			WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
				return replicaHeaderTransport{base: rt, replica: tag}
			},
		}
		podKey := types.NamespacedName{Namespace: ns, Name: podName}
		tracker, err := newTrackedLeaseResourceLock(cfg, ns, leaderElectionLeaseName, podName, leaseDuration, renewDeadline, retryPeriod)
		require.NoError(t, err)
		t.Cleanup(tracker.Close)

		ld, rd, rp := leaseDuration, renewDeadline, retryPeriod
		grace := 5 * time.Second
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:                              testScheme,
			MapperProvider:                      func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return staticTestRESTMapper(), nil },
			Metrics:                             metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:              "0",
			PprofBindAddress:                    "0",
			GracefulShutdownTimeout:             &grace,
			LeaderElection:                      true,
			LeaderElectionID:                    leaderElectionLeaseName,
			LeaderElectionNamespace:             ns,
			LeaderElectionReleaseOnCancel:       true,
			LeaseDuration:                       &ld,
			RenewDeadline:                       &rd,
			RetryPeriod:                         &rp,
			LeaderElectionResourceLockInterface: tracker,
		})
		require.NoError(t, err)

		durableClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: testScheme, Mapper: staticTestRESTMapper()})
		require.NoError(t, err)

		var serverAdmitting atomic.Bool
		admitRPC := func() bool { return serverAdmitting.Load() && tracker.AdmitRPC() }
		grpcSrv := newFastPathGRPCServer(nil, nil, fastPathKeepaliveConfig{}, admitRPC)
		fastpathv2.RegisterFastPathServiceServer(grpcSrv, panickingFastPathService{})

		rep := &termReplica{mgr: mgr, tracker: tracker}
		labeler := &leaderPodLabeler{
			client:       durableClient,
			self:         podKey,
			syncInterval: syncInterval,
			leaseKey:     types.NamespacedName{Namespace: ns, Name: leaderElectionLeaseName},
			tracker:      tracker,
		}
		fp := &fastPathServer{
			address:        "127.0.0.1:0",
			leaderElection: true,
			leadershipLost: tracker.Lost(),
			grpcServer:     grpcSrv,
			listenGRPC: func(ctx context.Context) (net.Listener, error) {
				lis, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if listenErr == nil {
					rep.addr.Store(lis.Addr().String())
				}
				return lis, listenErr
			},
			beforeServe: func(context.Context) error {
				serverAdmitting.Store(true)
				tracker.SetServing(true)
				return nil
			},
			onServing: func(ctx context.Context) error {
				if claimErr := labeler.Claim(ctx); claimErr != nil {
					serverAdmitting.Store(false)
					tracker.SetServing(false)
					return claimErr
				}
				return nil
			},
			maintainWhileServing: labeler.Maintain,
			stopAdmission: func() {
				serverAdmitting.Store(false)
				tracker.SetServing(false)
			},
			beforeShutdown:      labeler.Release,
			fastDrainBudget:     25 * time.Millisecond,
			gracefulStopTimeout: 500 * time.Millisecond,
		}
		require.NoError(t, mgr.Add(fp))
		return rep
	}

	repA := build("A", "fast-sandbox-controller-a")
	repB := build("B", "fast-sandbox-controller-b")

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	errChA := make(chan error, 1)
	go func() { errChA <- repA.mgr.Start(ctxA) }()

	require.Eventually(t, func() bool {
		return repA.addr.Load() != nil && apiBackend.getPodLabel(ns, "fast-sandbox-controller-a") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)

	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	errChB := make(chan error, 1)
	go func() { errChB <- repB.mgr.Start(ctxB) }()

	// Mark Pod A terminating WITHOUT cancelling ctxA (stalled kubelet never sends
	// SIGTERM): A must detect DeletionTimestamp, step down, and release the Lease
	// so standby B promotes automatically.
	apiBackend.markPodTerminating(ns, "fast-sandbox-controller-a")

	select {
	case mgrAErr := <-errChA:
		require.Error(t, mgrAErr)
	case <-time.After(3 * time.Second):
		t.Fatal("leader A did not relinquish leadership after self Pod became terminating")
	}

	require.Eventually(t, func() bool {
		return apiBackend.getLeaseHolder(ns, leaderElectionLeaseName) == repB.tracker.Identity() &&
			repB.addr.Load() != nil &&
			apiBackend.getPodLabel(ns, "fast-sandbox-controller-b") == leaderPodLabelValue
	}, 3*time.Second, 20*time.Millisecond)
	require.Empty(t, apiBackend.getPodLabel(ns, "fast-sandbox-controller-a"))

	connB, err := grpc.NewClient(repB.addr.Load().(string), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer connB.Close()
	resp, err := fastpathv2.NewFastPathServiceClient(connB).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "promoted-after-terminating"})
	require.NoError(t, err)
	require.Equal(t, "promoted-after-terminating", resp.GetName())

	cancelB()
	require.NoError(t, <-errChB)
}
