package state

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	typedapps "k8s.io/client-go/kubernetes/typed/apps/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/utils/ptr"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/mutator"
	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
	"github.com/telepresenceio/telepresence/v2/pkg/annotation"
	"github.com/telepresenceio/telepresence/v2/pkg/informer"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
)

type rateLimitedAppsClient struct {
	kubernetes.Interface
	apps typedapps.AppsV1Interface
}

func (c rateLimitedAppsClient) AppsV1() typedapps.AppsV1Interface { return c.apps }

type scriptedKubeRateLimiter struct {
	flowcontrol.RateLimiter
	blocked   flowcontrol.RateLimiter
	remaining atomic.Int32
}

func (l *scriptedKubeRateLimiter) Wait(ctx context.Context) error {
	if l.remaining.Add(-1) >= 0 {
		return l.blocked.Wait(ctx)
	}
	return l.RateLimiter.Wait(ctx)
}

func kubeClientWithRefusals(t *testing.T, count int32, onRefusal func(), objects map[string]runtime.Object) (*kubernetes.Clientset, *atomic.Int32) {
	t.Helper()
	requests := new(atomic.Int32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		obj, ok := objects[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(obj)
	}))
	t.Cleanup(server.Close)
	blocked := managerutil.NewKubeRateLimiter(0.01, 1, func(reason string) {
		if reason == managerutil.KubeWaitWouldExceedDeadline && onRefusal != nil {
			onRefusal()
		}
	})
	require.True(t, blocked.TryAccept())
	limiter := &scriptedKubeRateLimiter{RateLimiter: flowcontrol.NewTokenBucketRateLimiter(100, 100), blocked: blocked}
	limiter.remaining.Store(count)
	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL, RateLimiter: limiter})
	require.NoError(t, err)
	return client, requests
}

func TestSidecarVerificationRetriesLocalKubeLimit(t *testing.T) {
	for _, lookup := range []string{"pod", "owner", "owner remains throttled"} {
		t.Run(lookup, func(t *testing.T) {
			desired := sidecarArrivalConfig(agentconfig.ReplacePolicyIntercept)
			pod := sidecarArrivalPod(t, "app-0", "registered-pod", desired)
			pod.TypeMeta = meta.TypeMeta{APIVersion: "v1", Kind: "Pod"}
			f := newSidecarArrivalFixture(t, pod)
			f.watcher.Store(desired)
			f.register(pod.Name, pod.UID)
			rs := sidecarOwnerReplicaSet("app-rs", "work-rs", f.work.Name, f.work.UID)
			rs.TypeMeta = meta.TypeMeta{APIVersion: "apps/v1", Kind: "ReplicaSet"}
			deployment := f.work.DeepCopy()
			deployment.TypeMeta = meta.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
			count := int32(1)
			if lookup == "owner remains throttled" {
				count = 3
			}
			var refusals atomic.Int32
			live, requests := kubeClientWithRefusals(t, count, func() { refusals.Add(1) }, map[string]runtime.Object{
				"/api/v1/namespaces/testing/pods/app-0":               pod,
				"/apis/apps/v1/namespaces/testing/replicasets/app-rs": rs,
				"/apis/apps/v1/namespaces/testing/deployments/app":    deployment,
			})
			var client kubernetes.Interface
			if lookup == "pod" {
				client = &sidecarPodLookupClient{Interface: f.client, lookup: func(ctx context.Context, ns, name string) (*core.Pod, error) {
					return live.CoreV1().Pods(ns).Get(ctx, name, meta.GetOptions{})
				}}
			} else {
				client = rateLimitedAppsClient{Interface: f.client, apps: live.AppsV1()}
			}
			ctx := k8sapi.WithK8sInterface(f.ctx, client)
			got := sidecarResult(t, f.start(ctx, 4*time.Second))
			require.Equal(t, count, refusals.Load())
			if count == 3 {
				require.True(t, managerutil.IsKubeRateLimitDeadline(got.err), "%v", got.err)
				require.Empty(t, got.agents)
				require.Zero(t, requests.Load())
				require.Zero(t, f.watcher.drops.Load())
				require.Equal(t, desired, f.watcher.Get(f.work.Name, f.work.Namespace))
				return
			}
			require.NoError(t, got.err)
			require.Len(t, got.agents, 1)
			require.Equal(t, string(pod.UID), got.agents[0].PodUid)
			require.Positive(t, requests.Load())
		})
	}
}

func TestCreateSharedServiceWithLocalKubeLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int32
		code  codes.Code
	}{
		{"recovers", 1, codes.OK},
		{"remains throttled", 3, codes.Unavailable},
		{"canceled", 1, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := sharedServiceSpec()
			primary := serviceDeployment(spec.Agent, map[string]string{"app": "shared"})
			primary.Status.ReadyReplicas = 1
			secondary := serviceDeployment(spec.Agent+"-other", map[string]string{"app": "shared"})
			secondary.Spec.Replicas = ptr.To(int32(0))
			secondary.TypeMeta = meta.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
			svc := &core.Service{
				ObjectMeta: meta.ObjectMeta{Name: spec.ServiceName, Namespace: spec.Namespace, UID: types.UID(spec.ServiceUid)},
				Spec:       core.ServiceSpec{Selector: map[string]string{"app": "shared"}, Ports: []core.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8080)}}},
			}
			ctx := serviceDiscoveryContext(t, svc, primary)
			ctx = managerutil.WithEnv(ctx, &managerutil.Env{AgentInjectPolicy: agentconfig.Never, EnabledWorkloadKinds: k8sapi.Kinds{k8sapi.DeploymentKind}})
			ctx = managerutil.WithResolvedAgentImageRetriever(ctx, managerutil.ImageFromEnv(sidecarArrivalImage))
			mm := &sidecarRestoreObserver{Map: mutator.NewWatcher(), dispatch: func(context.Context, k8sapi.Workload, *agentconfig.Sidecar) error { return nil }}
			ctx = mutator.WithMap(ctx, mm)
			_, st := newServiceInterceptState(t)
			st.backgroundCtx = mutator.WithMap(t.Context(), mm)
			cfg, err := st.getOrCreateAgentConfig(ctx, k8sapi.Deployment(primary), false, true, spec, agentconfig.ReplacePolicyIntercept)
			require.NoError(t, err)
			encoded, err := agentconfig.MarshalTight(cfg)
			require.NoError(t, err)
			primary.Spec.Template.Annotations = map[string]string{annotation.Config: encoded}
			factory := informer.GetK8sFactory(ctx, spec.Namespace)
			require.NoError(t, factory.Apps().V1().Deployments().Informer().GetStore().Update(primary))
			pod := servicePod("other-pod", secondary.Name, map[string]string{"app": "shared"})
			require.NoError(t, factory.Core().V1().Pods().Informer().GetStore().Add(pod))
			st.clients.Store("client", newClientSessionState(ctx, "client", &rpc.ClientInfo{Name: "client"}, time.Now()))
			agent := serviceAgent(primary.Name, "primary", "10.0.0.1")
			st.agents.Store("primary", agent)
			requestCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			var refusals atomic.Int32
			live, requests := kubeClientWithRefusals(t, tc.count, func() {
				refusals.Add(1)
				if tc.code == codes.Canceled {
					cancel()
				}
			}, map[string]runtime.Object{"/apis/apps/v1/namespaces/default/deployments/" + secondary.Name: secondary})
			requestCtx = k8sapi.WithK8sInterface(requestCtx, rateLimitedAppsClient{Interface: k8sapi.GetK8sInterface(ctx), apps: live.AppsV1()})
			req := &rpc.CreateInterceptRequest{Session: &rpc.SessionInfo{SessionId: "client"}, InterceptSpec: spec}
			_, created, err := st.AddIntercept(requestCtx, req)
			require.Equal(t, tc.code, status.Code(err), "%v", err)
			require.Equal(t, tc.count, refusals.Load())
			require.Equal(t, string(svc.UID), spec.ServiceUid)
			if tc.code == codes.OK {
				require.Positive(t, requests.Load())
				require.ElementsMatch(t, sharedServiceWorkloads(primary.Name, secondary.Name), created.ServiceWorkloads)
				return
			}
			if tc.code == codes.Unavailable {
				require.ErrorContains(t, err, "Retry the intercept")
			}
			require.Zero(t, requests.Load())
			require.Nil(t, created)
			id := "client:" + spec.Name
			_, exists := st.GetIntercept(id)
			require.False(t, exists)
			require.Nil(t, st.ApplyAgentReview(ctx, id, agent, &rpc.ReviewInterceptRequest{Id: id, Disposition: rpc.InterceptDispositionType_ACTIVE}))
		})
	}
}

// Force client-go to reject a physical lookup before sending any request.
// A live API server cannot deterministically induce this local error.
func TestPrimaryAgentRateLimitBeforePublication(t *testing.T) {
	cfg := sidecarArrivalConfig(agentconfig.ReplacePolicyIntercept)
	pod := sidecarArrivalPod(t, "app-0", "physical", cfg)
	f := newSidecarArrivalFixture(t, pod)
	f.watcher.Store(cfg)
	_, st := newServiceInterceptState(t)
	st.backgroundCtx = f.ctx
	st.clients.Store("client", newClientSessionState(f.ctx, "client", &rpc.ClientInfo{Name: "client"}, time.Now()))
	st.agents.Store("agent", &AgentSession{AgentInfo: &rpc.AgentInfo{Name: "app", Namespace: "testing", PodName: pod.Name, PodUid: string(pod.UID)}})
	live, requests := kubeClientWithRefusals(t, 3, nil, nil)
	ctx := k8sapi.WithK8sInterface(f.ctx, &sidecarPodLookupClient{Interface: f.client, lookup: func(ctx context.Context, ns, name string) (*core.Pod, error) {
		return live.CoreV1().Pods(ns).Get(ctx, name, meta.GetOptions{})
	}})
	ctx = managerutil.WithEnv(ctx, &managerutil.Env{AgentInjectPolicy: agentconfig.OnDemand, AgentArrivalTimeout: 4 * time.Second, EnabledWorkloadKinds: k8sapi.Kinds{k8sapi.DeploymentKind}})
	req := &rpc.CreateInterceptRequest{Session: &rpc.SessionInfo{SessionId: "client"}, InterceptSpec: &rpc.InterceptSpec{
		Name: "example", Mechanism: "tcp", Agent: "app", Namespace: "testing", WorkloadKind: "Deployment", NoDefaultPort: true, ContainerName: "echo",
	}}
	_, created, err := st.AddIntercept(ctx, req)
	require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
	require.Nil(t, created)
	require.Zero(t, requests.Load())
	_, exists := st.GetIntercept("client:example")
	require.False(t, exists)
	require.Zero(t, f.watcher.drops.Load())
}
