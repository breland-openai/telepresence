package auth

import (
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/managers"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/rt"
)

// AuthDefaultMode proves that a traffic-manager installed without
// security.authentication.mode accepts clients authenticated by a Kubernetes proxy.
type AuthDefaultMode struct {
	rt.Suite
}

func init() {
	rt.Register(&AuthDefaultMode{}, rt.InArea("auth"), rt.NeedsManager(managers.Default))
}

// Test_UnsetModeAcceptsProxyAudienceToken uses a credential with an audience
// meant for a proxy, which the manager's Kubernetes TokenReview cannot validate.
func (s *AuthDefaultMode) Test_UnsetModeAcceptsProxyAudienceToken() {
	t := s.T()
	ctx := s.Ctx()
	r := s.R()
	ns := s.AppNamespace()
	s.Manager()

	s.Require().Empty(managers.Default.Values.Security.Authentication.Mode, "the Default spec must leave the mode unset")

	mode, err := r.Kubectl(ctx, managers.ManagerNamespace, "get", "statefulset", "traffic-manager", "-o",
		`jsonpath={.spec.template.spec.containers[*].env[?(@.name=="AUTHENTICATION_MODE")].value}`)
	s.Require().NoError(err)
	s.Equal("permissive", strings.TrimSpace(mode), "the chart default must render a permissive traffic-manager")

	token, err := r.Kubectl(ctx, managers.ManagerNamespace, "create", "token", managers.TestServiceAccount,
		"--audience", "rtest-devbox-kube-proxy")
	s.Require().NoError(err)
	s.Require().NotEmpty(strings.TrimSpace(token))
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+strings.TrimSpace(token))

	mc, closeFn, err := rt.ManagerClient(rt.Env{Ctx: ctx, T: t, R: r}, managers.ManagerNamespace)
	s.Require().NoError(err)
	defer closeFn()

	session, err := mc.ArriveAsClient(ctx, &manager.ClientInfo{
		Name:      "rtest-auth-default-mode",
		Namespace: ns,
		InstallId: "rtest-auth-default-mode",
		Product:   "telepresence",
		Version:   "v" + r.Version().String(),
	})
	s.Require().NoError(err, "ArriveAsClient with a proxy audience token")
	defer func() { _, _ = mc.Depart(ctx, session) }()
	s.NotEmpty(session.GetSessionId())
}
