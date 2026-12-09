package mutator

import (
	"context"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/telepresenceio/telepresence/v2/pkg/informer"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
)

// WarningTargetsWorkload checks the identity of the object behind a warning.
// A name prefix alone cannot distinguish app from app-dev. An unverified
// warning must not fail an agent wait, and must not trigger live API reads.
func WarningTargetsWorkload(ctx context.Context, wl k8sapi.Workload, ref core.ObjectReference) bool {
	ns := wl.GetNamespace()
	if ref.Namespace != ns || ref.UID == "" || wl.GetUID() == "" {
		return false
	}
	if ref.Kind == string(wl.GetKind()) {
		return ref.Name == wl.GetName() && ref.UID == wl.GetUID()
	}
	f := informer.GetK8sFactory(ctx, ns)
	if f == nil {
		return false
	}
	if ref.Kind == "Pod" {
		pod, err := f.Core().V1().Pods().Lister().Pods(ns).Get(ref.Name)
		if err != nil || pod.UID != ref.UID || pod.DeletionTimestamp != nil {
			return false
		}
		owner := meta.GetControllerOf(pod)
		if owner == nil {
			return false
		}
		kind, valid := liveControllerKind(*owner)
		if !valid {
			return false
		}
		if kind == wl.GetKind() {
			return owner.Name == wl.GetName() && owner.UID == wl.GetUID()
		}
		ref = core.ObjectReference{Kind: owner.Kind, Name: owner.Name, UID: owner.UID}
	}
	if ref.Kind != string(k8sapi.ReplicaSetKind) || (wl.GetKind() != k8sapi.DeploymentKind && wl.GetKind() != k8sapi.RolloutKind) {
		return false
	}
	rs, err := f.Apps().V1().ReplicaSets().Lister().ReplicaSets(ns).Get(ref.Name)
	if err != nil || rs.UID != ref.UID || rs.DeletionTimestamp != nil {
		return false
	}
	owner := meta.GetControllerOf(rs)
	if owner == nil {
		return false
	}
	kind, valid := liveControllerKind(*owner)
	return valid && kind == wl.GetKind() && owner.Name == wl.GetName() && owner.UID == wl.GetUID()
}
