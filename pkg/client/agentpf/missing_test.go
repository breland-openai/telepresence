package agentpf

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
	"k8s.io/client-go/rest"

	"github.com/telepresenceio/telepresence/rpc/v2/agent"

	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	tpClient "github.com/telepresenceio/telepresence/v2/pkg/client"
	"github.com/telepresenceio/telepresence/v2/pkg/client/portforward"
)

type replacementAgent struct{ agent.UnimplementedAgentServer }

func (replacementAgent) Version(context.Context, *emptypb.Empty) (*manager.VersionInfo2, error) {
	return &manager.VersionInfo2{}, nil
}

// A real rollout cannot reliably force a delayed removal and immediate
// reuse of both the pod name and IP within a single retry window.
func TestMissingPodBackoff(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","message":"pods \"echo\" not found","code":404,"details":{"name":"echo","kind":"pods"}}`))
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cs := newTestClients(portforward.WithRestConfig(tpClient.WithConfig(ctx, tpClient.GetDefaultConfig()), &rest.Config{Host: srv.URL}), "alpha")
	ip := netip.MustParseAddr("10.244.0.7")
	ai := podInfo("echo", "alpha", ip.String())
	ai.ApiPort = 10000
	ai.PodId = "11111111-1111-1111-1111-111111111111"
	set := func(info *manager.AgentPodInfo) {
		require.NoError(t, cs.ApplyPodsDelta(true, map[string]*manager.AgentPodInfo{"echo.alpha": info}, nil))
	}
	set(ai)
	wait := func() { require.Error(t, cs.WaitForIP(ctx, 500*time.Millisecond, "alpha", ip)) }
	wait()
	first := requests.Load()
	require.Positive(t, first)
	set(ai)
	wait()
	require.Equal(t, first, requests.Load())
	next := podInfo("echo", "alpha", ip.String())
	next.ApiPort = 10000
	next.PodId = "22222222-2222-2222-2222-222222222222"
	key := agentPodKey(ai)
	cs.snapshotMu.RLock()
	until := cs.missingUntil[key]
	cs.snapshotMu.RUnlock()
	require.WithinRange(t, until, time.Now().Add(10*time.Second), time.Now().Add(30*time.Second))

	// Expiration permits another probe even without a watch event.
	cs.snapshotMu.Lock()
	cs.missingUntil[key] = time.Now().Add(-time.Second)
	cs.snapshotMu.Unlock()
	wait()
	require.Greater(t, requests.Load(), first)

	// Supply a healthy agent for the next physical pod, keeping the name and IP.
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	agent.RegisterAgentServer(server, replacementAgent{})
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	var dials atomic.Int32
	cs.pfDialerFactory = fakePFDialerFactory(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}, &dials)
	set(next)
	defer func() { require.NoError(t, cs.ApplyPodsDelta(true, nil, nil)) }()
	require.NoError(t, cs.WaitForIP(ctx, 2*time.Second, "alpha", ip))
	set(next)
	require.NoError(t, cs.WaitForIP(ctx, 2*time.Second, "alpha", ip))
	require.EqualValues(t, 1, dials.Load())
	cs.snapshotMu.RLock()
	_, stale := cs.missingUntil[key]
	cs.snapshotMu.RUnlock()
	require.False(t, stale)
}
