package intercept

import (
	"time"

	core "k8s.io/api/core/v1"

	"github.com/telepresenceio/telepresence/v2/pkg/tmconfig"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/check"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/cli"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/managers"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/rt"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/workloads"
)

// Revoke exercises the administrative command queue on a private manager.
type Revoke struct{ rt.Suite }

func init() {
	rt.Register(&Revoke{}, rt.InArea("intercept"), rt.NeedsManager(managers.Default))
}

func (s *Revoke) Test_RevokeIntercept() {
	t, ctx := s.T(), s.Ctx()
	s.Manager()
	ns := rt.PrivateUnmanagedNamespace(rt.Env{Ctx: ctx, T: t, R: s.R()}, "revoke")
	rt.Get(t, rt.SecondaryManager(managers.Default, ns))
	wl := rt.Get(t, rt.WorkloadFixture(ns, workloads.Echo("revoke")))
	// Revoke needs ConfigMap update permission. Use the fixture's own
	// kubeconfig instead of impersonating the developer service account.
	conn := rt.Mutate(t, rt.ConnectionFixture(ns, rt.ConnNamed("revoke"), rt.ConnManagerNamespace(ns), rt.ConnExtraArgs("--as=")))
	defer conn.Disconnect(t)
	lsA, lsB := s.LocalEcho(), s.LocalEcho()
	a := conn.InterceptNamed(t, wl.Name+"-a", wl, rt.ToLocal(lsA, "http"), cli.MountFalse(), cli.HTTPHeader(headerKey, coexistHeaderA))
	b := conn.InterceptNamed(t, wl.Name+"-b", wl, rt.ToLocal(lsB, "http"), cli.MountFalse(), cli.HTTPHeader(headerKey, coexistHeaderB))
	defer b.Detach(t)
	url := wl.ServiceURL()
	rt.RoutedToLocal(t, url, lsA, check.WithHeader(headerKey, coexistHeaderA))
	rt.RoutedToLocal(t, url, lsB, check.WithHeader(headerKey, coexistHeaderB))

	s.Require().NotEmpty(a.Intercept.ID)
	_, _, err := s.CLI().Run(ctx, "revoke", a.Intercept.ID, "--use", "revoke")
	s.Require().NoError(err)
	rt.RoutedToCluster(t, url, check.WithHeader(headerKey, coexistHeaderA))
	s.Require().Eventually(func() bool {
		var cm core.ConfigMap
		if s.R().KubectlJSON(ctx, ns, &cm, "get", "configmap", tmconfig.CfgConfigMapName) != nil {
			return false
		}
		var commands tmconfig.AdminCommandList
		data := cm.Data[tmconfig.AdminCommandsFileName]
		return data != "" && commands.UnmarshalYAML([]byte(data)) == nil && len(commands) == 0
	}, 30*time.Second, time.Second, "manager did not acknowledge revoke")
	rt.RoutedToLocal(t, url, lsB, check.WithHeader(headerKey, coexistHeaderB))
}
