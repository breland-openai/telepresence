package state

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	events "k8s.io/api/events/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
	"github.com/telepresenceio/telepresence/v2/pkg/informer"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
)

// A warning for app-dev must not abort an intercept waiting for app. Send an
// owned failure last on the same watch so the assertion needs no sleeps.
func TestSidecarWarningOwnership(t *testing.T) {
	for _, shared := range []bool{false, true} {
		name := "uncached"
		if shared {
			name = "shared"
		}
		t.Run(name, func(t *testing.T) {
			f := newSidecarArrivalFixture(t)
			f.work.ResourceVersion = "1"
			f.watcher.Store(sidecarArrivalConfig(agentconfig.ReplacePolicyIntercept))
			ctx := informer.WithFactory(f.ctx, "")
			factory := informer.GetK8sFactory(ctx, "testing")
			rsStore := factory.Apps().V1().ReplicaSets().Informer().GetStore()
			podStore := factory.Core().V1().Pods().Informer().GetStore()
			rs := sidecarOwnerReplicaSet("app-rs", "work-rs", "app", f.work.UID)
			other := sidecarOwnerReplicaSet("app-dev-rs", "other-rs", "app-dev", "other")
			require.NoError(t, rsStore.Add(rs))
			require.NoError(t, rsStore.Add(other))
			pod := sidecarArrivalPod(t, "app-rs-abcde", "current", nil)
			sibling := sidecarArrivalPod(t, "app-dev-rs-abcde", "sibling", nil)
			sibling.OwnerReferences = []meta.OwnerReference{sidecarOwnerReference(k8sapi.ReplicaSetKind, other.Name, other.UID)}
			require.NoError(t, podStore.Add(pod))
			require.NoError(t, podStore.Add(sibling))
			result := make(chan error, 1)
			ctx = managerutil.WithEnv(ctx, &managerutil.Env{AgentInjectPolicy: agentconfig.OnDemand, AgentArrivalTimeout: 4 * time.Second, CachedPodChecks: shared})
			go func() {
				_, _, err := f.state.ensureAgent(ctx, k8sapi.Deployment(f.work), false, false, nil, agentconfig.ReplacePolicyIntercept)
				result <- err
			}()
			sidecarAttempt(t, f)
			emit := func(ref core.ObjectReference, note string) {
				ref.Namespace = "testing"
				_, err := f.client.EventsV1().Events("testing").Create(ctx, &events.Event{
					ObjectMeta: meta.ObjectMeta{Name: note, Namespace: "testing", CreationTimestamp: meta.Now()},
					Regarding:  ref, Type: "Warning", Reason: "Failed", Note: note,
				}, meta.CreateOptions{})
				require.NoError(t, err)
			}
			emit(core.ObjectReference{Kind: "Pod", Name: sibling.Name, UID: sibling.UID}, "sibling-pod")
			emit(core.ObjectReference{Kind: "ReplicaSet", Name: other.Name, UID: other.UID}, "sibling-revision")
			emit(core.ObjectReference{Kind: "Pod", Name: pod.Name, UID: "old"}, "recreated-pod")
			emit(core.ObjectReference{Kind: "Deployment", Name: "app", UID: "old"}, "recreated-deployment")
			emit(core.ObjectReference{Kind: "Pod", Name: "app-unknown", UID: "unknown"}, "unknown-pod")
			if shared {
				emit(core.ObjectReference{Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID}, "owned-revision")
			} else {
				emit(core.ObjectReference{Kind: "Pod", Name: pod.Name, UID: pod.UID}, "owned-pod")
			}
			select {
			case err := <-result:
				require.ErrorContains(t, err, "owned-")
			case <-time.After(3 * time.Second):
				t.Fatal("owned warning did not end wait")
			}
			for _, action := range f.client.Actions() {
				require.False(t, action.Matches("get", "pods") || action.Matches("get", "replicasets"), "warning checks must use the informer cache")
			}
		})
	}
}
