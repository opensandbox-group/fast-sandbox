package fastpath

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	cachetest "k8s.io/client-go/tools/cache/testing"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

type sandboxListRecorder struct {
	client.Client
	options       *client.ListOptions
	continueToken string
}

func (r *sandboxListRecorder) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	r.options = (&client.ListOptions{}).ApplyOptions(opts)
	if r.continueToken != "" {
		list.SetContinue(r.continueToken)
	} else if r.options.Limit > 0 || r.options.Continue != "" {
		list.SetContinue("next")
	}
	return nil
}

func TestListSandboxesDeepCopyScope(t *testing.T) {
	for _, tc := range []struct {
		name      string
		noCache   bool
		request   *fastpathv2.ListSandboxesRequest
		wantCache bool
		wantToken string
	}{
		{name: "unpaged", wantCache: true},
		{name: "filtered", request: &fastpathv2.ListSandboxesRequest{Metadata: map[string]string{"group": "a"}}, wantCache: true},
		{name: "page size", request: &fastpathv2.ListSandboxesRequest{PageSize: 10}, wantToken: "next"},
		{name: "page token", request: &fastpathv2.ListSandboxesRequest{PageToken: "cursor"}, wantToken: "next"},
		{name: "no cache", noCache: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			durable, cached := &sandboxListRecorder{}, &sandboxListRecorder{continueToken: "continue-not-supported"}
			s := &Server{K8sClient: durable}
			if !tc.noCache {
				s.RouteCache = cached
			}
			resp, err := s.ListSandboxes(t.Context(), tc.request)
			require.NoError(t, err)
			require.Equal(t, tc.wantToken, resp.NextPageToken)
			if tc.wantCache {
				require.Nil(t, durable.options)
				require.NotNil(t, cached.options)
				require.NotNil(t, cached.options.UnsafeDisableDeepCopy)
				require.True(t, *cached.options.UnsafeDisableDeepCopy)
			} else {
				require.Nil(t, cached.options)
				require.NotNil(t, durable.options)
				require.Nil(t, durable.options.UnsafeDisableDeepCopy)
				require.Equal(t, int64(tc.request.GetPageSize()), durable.options.Limit)
				require.Equal(t, tc.request.GetPageToken(), durable.options.Continue)
			}
		})
	}
}

type sandboxListSource struct {
	*cachetest.FakeControllerSource
}

// FakeControllerSource requires a separate initial list and watch.
func (*sandboxListSource) IsWatchListSemanticsUnSupported() bool { return true }

func newSandboxListServer(t testing.TB, objects ...*apiv1alpha2.Sandbox) (*Server, *sandboxListSource) {
	t.Helper()
	src := &sandboxListSource{cachetest.NewFakeControllerSource()}
	t.Cleanup(src.Shutdown)
	for _, obj := range objects {
		src.Add(obj)
	}

	scheme := k8sruntime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{apiv1alpha2.GroupVersion})
	mapper.Add(apiv1alpha2.GroupVersion.WithKind("Sandbox"), meta.RESTScopeNamespace)
	cfg := &rest.Config{Host: "https://cache.invalid"}
	c, err := cache.New(cfg, cache.Options{
		Scheme: scheme, Mapper: mapper,
		NewInformer: func(_ toolscache.ListerWatcher, obj k8sruntime.Object, _ time.Duration, indexers toolscache.Indexers) toolscache.SharedIndexInformer {
			return toolscache.NewSharedIndexInformer(src, obj, 0, indexers)
		},
	})
	require.NoError(t, err)
	cl, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mapper, Cache: &client.CacheOptions{Reader: c}})
	require.NoError(t, err)
	_, err = c.GetInformer(t.Context(), &apiv1alpha2.Sandbox{}, cache.BlockUntilSynced(false))
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- c.Start(t.Context()) }()
	t.Cleanup(func() { require.NoError(t, <-done) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.True(t, c.WaitForCacheSync(ctx))
	return &Server{RouteCache: cl, DefaultNamespace: "default"}, src
}

func listSandbox(i int, group string) *apiv1alpha2.Sandbox {
	name := fmt.Sprintf("sandbox-%d", i)
	return &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default", Name: name, UID: types.UID("uid-" + name), Generation: 1,
			Labels:      map[string]string{metadataLabelKey("group"): group},
			Annotations: map[string]string{"owner": "test"},
		},
		Spec:   apiv1alpha2.SandboxSpec{Image: "busybox", Command: []string{"sleep"}, Args: []string{"600"}},
		Status: apiv1alpha2.SandboxStatus{Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}}},
	}
}

func TestListSandboxesConcurrentInformerUpdates(t *testing.T) {
	target := listSandbox(0, "a")
	other := listSandbox(1, "a")
	other.Namespace = "other"
	s, src := newSandboxListServer(t, target, other, listSandbox(2, "b"))
	req := &fastpathv2.ListSandboxesRequest{Metadata: map[string]string{"group": "a"}}

	const readers = 4
	const last = 32
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	seen := make(chan int64, readers)
	for range readers {
		wg.Go(func() {
			var prev int64
			for ctx.Err() == nil && prev < last {
				resp, err := s.ListSandboxes(ctx, req)
				if err != nil || len(resp.GetItems()) != 1 || resp.GetNextPageToken() != "" {
					t.Errorf("list returned %d items, nextPageToken=%q, err=%v", len(resp.GetItems()), resp.GetNextPageToken(), err)
					cancel()
					return
				}
				item := resp.Items[0]
				id := item.GetIdentity()
				if id.GetNamespace() != "default" || id.GetName() != target.Name || id.GetUid() != string(target.UID) || item.GetGeneration() < 1 || item.GetGeneration() < prev {
					t.Errorf("unexpected summary after generation %d: %v", prev, item)
					cancel()
					return
				}
				id.Name = "changed-by-caller"
				if item.Generation == prev {
					runtime.Gosched()
					continue
				}
				prev = item.Generation
				select {
				case seen <- prev:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	// Wait for every reader to observe each version so a slow informer cannot
	// turn the test into repeated reads of the initial snapshot.
	for generation := int64(1); generation <= last; generation++ {
		if generation > 1 {
			next := target.DeepCopy()
			next.Generation = generation
			next.Spec.Args[0] = fmt.Sprint(600 + generation)
			src.Modify(next)
		}
		for range readers {
			select {
			case got := <-seen:
				require.Equal(t, generation, got)
			case <-ctx.Done():
				t.Fatalf("waiting for generation %d: %v", generation, ctx.Err())
			}
		}
	}
}

func BenchmarkListSandboxes(b *testing.B) {
	for _, n := range []int{100, 1000, 5000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			objects := make([]*apiv1alpha2.Sandbox, n)
			for i := range objects {
				group := "b"
				if i%100 == 0 {
					group = "a"
				}
				objects[i] = listSandbox(i, group)
			}
			s, _ := newSandboxListServer(b, objects...)
			req := &fastpathv2.ListSandboxesRequest{}
			serial := func(b *testing.B, request *fastpathv2.ListSandboxesRequest, want int) {
				ctx := b.Context()
				b.ReportAllocs()
				for b.Loop() {
					resp, err := s.ListSandboxes(ctx, request)
					if err != nil || len(resp.GetItems()) != want {
						b.Fatalf("got %d items, want %d, err=%v", len(resp.GetItems()), want, err)
					}
				}
			}
			b.Run("all", func(b *testing.B) {
				serial(b, req, n)
			})
			b.Run("filtered", func(b *testing.B) {
				serial(b, &fastpathv2.ListSandboxesRequest{Metadata: map[string]string{"group": "a"}}, n/100)
			})
			b.Run("parallel", func(b *testing.B) {
				ctx := b.Context()
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						resp, err := s.ListSandboxes(ctx, req)
						if err != nil || len(resp.GetItems()) != n {
							b.Errorf("got %d items, want %d, err=%v", len(resp.GetItems()), n, err)
							return
						}
					}
				})
			})
		})
	}
}
