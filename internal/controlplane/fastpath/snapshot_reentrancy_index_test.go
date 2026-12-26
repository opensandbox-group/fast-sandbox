package fastpath

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/reconciler"
)

func reentrancySnapshot(namespace, name string, source apiv1alpha2.SandboxRef, template string, phase apiv1alpha2.SandboxSnapshotPhase) apiv1alpha2.SandboxSnapshot {
	return apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{SandboxRef: source, TemplateName: template},
		Status:     apiv1alpha2.SandboxSnapshotStatus{Phase: phase},
	}
}

func newSnapshotReentrancyCache(tb testing.TB, snapshots []apiv1alpha2.SandboxSnapshot) client.Client {
	tb.Helper()
	scheme := runtime.NewScheme()
	require.NoError(tb, apiv1alpha2.AddToScheme(scheme))
	gv := apiv1alpha2.GroupVersion
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("SandboxSnapshot"), meta.RESTScopeNamespace)
	list := apiv1alpha2.SandboxSnapshotList{
		TypeMeta: metav1.TypeMeta{APIVersion: gv.String(), Kind: "SandboxSnapshotList"},
		ListMeta: metav1.ListMeta{ResourceVersion: "1"},
		Items:    snapshots,
	}
	payload, err := json.Marshal(list)
	require.NoError(tb, err)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/apis/"+gv.String()+"/sandboxsnapshots" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("sendInitialEvents") == "true" {
			// This fixture serves a regular list followed by an idle watch.
			http.Error(w, "streaming lists are unsupported", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		_, _ = w.Write(payload)
	}))
	tb.Cleanup(api.Close)

	config := &rest.Config{Host: api.URL}
	routeCache, err := cache.New(config, cache.Options{Scheme: scheme, Mapper: mapper})
	require.NoError(tb, err)
	require.NoError(tb, reconciler.IndexSnapshotNonTerminal(tb.Context(), routeCache))
	ctx, cancel := context.WithCancel(tb.Context())
	done := make(chan error, 1)
	go func() { done <- routeCache.Start(ctx) }()
	tb.Cleanup(func() {
		cancel()
		require.NoError(tb, <-done)
	})
	syncCtx, cancelSync := context.WithTimeout(ctx, 15*time.Second)
	defer cancelSync()
	require.True(tb, routeCache.WaitForCacheSync(syncCtx), "snapshot informer did not sync")
	cachedClient, err := client.New(config, client.Options{
		Scheme: scheme, Mapper: mapper, Cache: &client.CacheOptions{Reader: routeCache},
	})
	require.NoError(tb, err)
	return cachedClient
}

func TestSnapshotReentrancyIndexMatchesFullList(t *testing.T) {
	const active = apiv1alpha2.SandboxSnapshotPhaseCreating
	const publishing = apiv1alpha2.SandboxSnapshotPhasePublishing
	source := apiv1alpha2.SandboxRef{Namespace: "default", Name: "box", UID: "source-uid"}
	otherSource := apiv1alpha2.SandboxRef{Namespace: "other", Name: "box", UID: "other-uid"}
	legacySource := apiv1alpha2.SandboxRef{Namespace: source.Namespace, Name: source.Name, UID: "old-uid"}
	wrongName := apiv1alpha2.SandboxRef{Namespace: source.Namespace, Name: "another-box", UID: source.UID}
	wrongNamespace := apiv1alpha2.SandboxRef{Namespace: "other", Name: source.Name, UID: source.UID}
	sandbox := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{Namespace: source.Namespace, Name: source.Name, UID: source.UID}}
	selfKey := snapshotSelfKey("default", "request")
	deleting := reentrancySnapshot("other", "deleting", otherSource, "app", active)
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{"test.example/hold"}
	sourceConflict := reentrancySnapshot("other", "source-holder", source, "another-app", active)
	templateConflict := reentrancySnapshot("other", "template-holder", otherSource, "app", active)

	tests := []struct {
		name      string
		template  string
		snapshots []apiv1alpha2.SandboxSnapshot
		messages  []string
	}{
		{"replay", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "request", source, "app", active)}, nil},
		{"same request ID in another namespace", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("other", "request", otherSource, "app", active)}, []string{
			`template name "app" is held by snapshot other/request in phase "Creating"; retry after it terminates`,
		}},
		{"cross-namespace source and both fences on one object", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("other", "both", source, "app", active)}, []string{
			`Sandbox already has snapshot "both" in phase "Creating"; retry once it reaches Publishing`,
		}},
		{"cross-namespace template", "app", []apiv1alpha2.SandboxSnapshot{templateConflict}, []string{
			`template name "app" is held by snapshot other/template-holder in phase "Creating"; retry after it terminates`,
		}},
		{"multiple conflicts", "app", []apiv1alpha2.SandboxSnapshot{templateConflict, sourceConflict}, []string{
			`template name "app" is held by snapshot other/template-holder in phase "Creating"; retry after it terminates`,
			`Sandbox already has snapshot "source-holder" in phase "Creating"; retry once it reaches Publishing`,
		}},
		{"old UID", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "old", legacySource, "another-app", active)}, nil},
		{"same UID and different source name", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "wrong-name", wrongName, "another-app", active)}, nil},
		{"same UID and different source namespace", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "wrong-namespace", wrongNamespace, "another-app", active)}, nil},
		{"empty template", "", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("other", "no-template", otherSource, "", active)}, nil},
		{"empty template with source conflict", "", []apiv1alpha2.SandboxSnapshot{sourceConflict}, []string{
			`Sandbox already has snapshot "source-holder" in phase "Creating"; retry once it reaches Publishing`,
		}},
		{"publishing releases source", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "publishing", source, "another-app", publishing)}, nil},
		{"publishing holds template", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "publishing", source, "app", publishing)}, []string{
			`template name "app" is held by snapshot default/publishing in phase "Publishing"; retry after it terminates`,
		}},
		{"terminal", "app", []apiv1alpha2.SandboxSnapshot{
			reentrancySnapshot("default", "success", source, "app", apiv1alpha2.SandboxSnapshotPhaseSucceeded),
			reentrancySnapshot("other", "failed", source, "app", apiv1alpha2.SandboxSnapshotPhaseFailed),
		}, nil},
		{"empty phase", "app", []apiv1alpha2.SandboxSnapshot{reentrancySnapshot("default", "accepted", source, "app", "")}, []string{
			`Sandbox already has snapshot "accepted" in phase ""; retry once it reaches Publishing`,
		}},
		{"non-terminal deletion", "app", []apiv1alpha2.SandboxSnapshot{deleting}, []string{
			`template name "app" is held by snapshot other/deleting in phase "Creating"; retry after it terminates`,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &Server{RouteCache: newSnapshotReentrancyCache(t, tt.snapshots)}
			fullErr := server.checkSnapshotReentrancyUnfiltered(t.Context(), sandbox, tt.template, selfKey)
			indexedErr := server.checkSnapshotReentrancy(t.Context(), sandbox, tt.template, selfKey)
			require.Equal(t, status.Code(fullErr), status.Code(indexedErr))
			if len(tt.messages) == 0 {
				require.NoError(t, fullErr)
				require.NoError(t, indexedErr)
			} else {
				require.Equal(t, codes.FailedPrecondition, status.Code(indexedErr))
				require.Contains(t, tt.messages, status.Convert(fullErr).Message())
				require.Contains(t, tt.messages, status.Convert(indexedErr).Message())
			}
		})
	}
}

func BenchmarkSnapshotReentrancy(b *testing.B) {
	const template = "requested-template"
	sandbox := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "box", UID: "source-uid"}}
	selfKey := snapshotSelfKey(sandbox.Namespace, "request")
	for _, size := range []int{1_000, 10_000} {
		for _, distribution := range []string{"dispersed", "dispersed-active", "cross-namespace-conflict", "hot-source-and-template"} {
			b.Run(fmt.Sprintf("%s/%d", distribution, size), func(b *testing.B) {
				snapshots := make([]apiv1alpha2.SandboxSnapshot, size)
				for i := range snapshots {
					key := fmt.Sprintf("history-%d", i)
					source := apiv1alpha2.SandboxRef{Namespace: "other", Name: key, UID: types.UID(key)}
					snapshots[i] = reentrancySnapshot("other", key, source, key, apiv1alpha2.SandboxSnapshotPhaseSucceeded)
					switch {
					case distribution == "hot-source-and-template":
						snapshots[i].Spec.SandboxRef = apiv1alpha2.SandboxRef{Namespace: sandbox.Namespace, Name: sandbox.Name, UID: sandbox.UID}
						snapshots[i].Spec.TemplateName = template
					case distribution == "dispersed-active" && i%100 == 0:
						snapshots[i].Status.Phase = apiv1alpha2.SandboxSnapshotPhaseCreating
					}
				}
				code := codes.OK
				indexedCandidates := 0
				switch distribution {
				case "cross-namespace-conflict":
					snapshots[0].Spec.TemplateName = template
					snapshots[0].Status.Phase = apiv1alpha2.SandboxSnapshotPhaseCreating
					code = codes.FailedPrecondition
					indexedCandidates = 1
				case "dispersed-active":
					indexedCandidates = size / 100
				}
				reader := newSnapshotReentrancyCache(b, snapshots)
				server := &Server{RouteCache: reader}
				for _, path := range []struct {
					name       string
					check      func(context.Context, *apiv1alpha2.Sandbox, string, string) error
					candidates int
				}{
					{"full", server.checkSnapshotReentrancyUnfiltered, size},
					{"indexed", server.checkSnapshotReentrancy, indexedCandidates},
				} {
					b.Run(path.name, func(b *testing.B) {
						ctx := b.Context()
						candidates := 0
						server.RouteCache = snapshotListClient{Client: reader, list: func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
							err := reader.List(ctx, list, opts...)
							candidates += len(list.(*apiv1alpha2.SandboxSnapshotList).Items)
							return err
						}}
						require.Equal(b, code, status.Code(path.check(ctx, sandbox, template, selfKey)))
						require.Equal(b, path.candidates, candidates)
						server.RouteCache = reader

						b.ReportAllocs()
						for b.Loop() {
							_ = path.check(ctx, sandbox, template, selfKey)
						}
						b.ReportMetric(float64(candidates), "candidates/op")
					})
				}
			})
		}
	}
}
