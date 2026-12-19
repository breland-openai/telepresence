package connect

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/pkg/client"
	"github.com/telepresenceio/telepresence/v2/pkg/client/agentpf"
	"github.com/telepresenceio/telepresence/v2/pkg/client/k8s"
	"github.com/telepresenceio/telepresence/v2/pkg/client/portforward"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/managers"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/rt"
	"github.com/telepresenceio/telepresence/v2/regression_test/framework/workloads"
)

type PortForwardRecovery struct{ rt.Suite }

func init() {
	rt.Register(&PortForwardRecovery{}, rt.InArea("connect"), rt.NeedsManager(managers.Default))
}

func (s *PortForwardRecovery) Test_FirstStreamFailureRecovers() {
	wl := s.Workload(workloads.Echo("portforward-recovery"))
	ctx, cancel := context.WithTimeout(s.Ctx(), time.Minute)
	defer cancel()
	cfg, proxy := s.apiProxy(ctx)
	api, err := kubernetes.NewForConfig(cfg)
	s.Require().NoError(err)
	ctx = k8sapi.WithK8sInterface(ctx, api)
	pap, err := portforward.ResolveSvcToPod(ctx, wl.SvcName, wl.Namespace, strconv.Itoa(wl.Port))
	s.Require().NoError(err)
	var upgrades atomic.Int32
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.StatusCode == http.StatusSwitchingProtocols && upgrades.Add(1) == 1 {
			// Close the real API-server transport after its upgrade, before
			// the client can open its first port-forward stream.
			return resp.Body.Close()
		}
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	config := client.GetDefaultConfig()
	config.Cluster().ForceSPDY = true
	ctx = client.WithConfig(ctx, config)
	ctx = portforward.WithRestConfig(ctx, &rest.Config{Host: server.URL})
	dial := portforward.Dialer(ctx)
	conn, err := dial(ctx, pap.String())
	if conn != nil {
		_ = conn.Close()
	}
	s.Require().ErrorContains(err, "error creating error stream")
	s.Require().Equal(int32(1), upgrades.Load())

	// The next request uses the same cache and pod identity. It must open
	// a fresh API-server transport and reach the real echo pod.
	ht := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dial(ctx, pap.String())
	}}
	defer ht.CloseIdleConnections()
	hc := &http.Client{Transport: ht, Timeout: 10 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wl.ServiceURL(), nil)
	s.Require().NoError(err)
	resp, err := hc.Do(req)
	s.Equal(int32(2), upgrades.Load(), "recovery must open a fresh transport")
	s.Require().NoError(err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	s.Require().NoError(err)
	s.Equal(http.StatusOK, resp.StatusCode)
	s.Contains(string(body), wl.Name)
}

func (s *PortForwardRecovery) apiProxy(ctx context.Context) (*rest.Config, *httputil.ReverseProxy) {
	rawConfig, err := s.R().Kubectl(ctx, "", "config", "view", "--raw", "--minify", "--flatten", "-o", "json")
	s.Require().NoError(err)
	cfg, err := clientcmd.RESTConfigFromKubeConfig([]byte(rawConfig))
	s.Require().NoError(err)
	cfg.NextProtos = []string{"http/1.1"}
	target, err := url.Parse(cfg.Host)
	s.Require().NoError(err)
	transport, err := rest.TransportFor(cfg)
	s.Require().NoError(err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport

	return cfg, proxy
}

// Test_MissingAgentRetries feeds a stale snapshot and observes missing-pod
// responses through the API server without racing a workload deletion.
func (s *PortForwardRecovery) Test_MissingAgentRetries() {
	wl := s.Workload(workloads.Echo("missing-agent"))
	ctx, cancel := context.WithTimeout(s.Ctx(), time.Minute)
	defer cancel()
	_, proxy := s.apiProxy(ctx)
	var misses atomic.Int32
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.StatusCode == http.StatusNotFound {
			misses.Add(1)
		}
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	config := client.GetDefaultConfig()
	config.Cluster().ForceSPDY = true
	clusterCtx := portforward.WithRestConfig(client.WithConfig(ctx, config), &rest.Config{Host: server.URL})
	cl := &k8s.Cluster{Kubeconfig: &k8s.Kubeconfig{Context: clusterCtx, Namespace: wl.Namespace}}
	cs := agentpf.NewClients(cl, &manager.SessionInfo{SessionId: "test"}, nil, nil)
	ip := netip.MustParseAddr("192.0.2.1")
	ai := &manager.AgentPodInfo{Namespace: wl.Namespace, PodName: "missing-agent-retired", PodId: "11111111-1111-1111-1111-111111111111", PodIp: ip.AsSlice(), ApiPort: 10000}
	s.Require().NoError(cs.ApplyPodsDelta(true, map[string]*manager.AgentPodInfo{ai.PodName + "." + wl.Namespace: ai}, nil))
	for range 2 {
		s.Require().Error(cs.WaitForIP(ctx, 2*time.Second, wl.Namespace, ip))
		s.Require().EqualValues(1, misses.Load())
	}
}
