package agentpf

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"

	"github.com/telepresenceio/telepresence/rpc/v2/manager"
)

type testQUICListener struct{ *quic.Listener }

func (l testQUICListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept(context.Background())
	if err != nil {
		return nil, err
	}
	stream, err := c.AcceptStream(c.Context())
	if err != nil {
		return nil, err
	}
	return newQuicStreamConn(stream, c), nil
}

// Hold a real streaming RPC across the resolver update. A transport label alone
// cannot tell us whether gRPC drained the port-forward or broke the active RPC.
func TestAgentRecoversQUICWithoutDroppingStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	serve := func(l net.Listener, state healthpb.HealthCheckResponse_ServingStatus) *health.Server {
		h := health.NewServer()
		h.SetServingStatus("", state)
		s := grpc.NewServer()
		healthpb.RegisterHealthServer(s, h)
		go func() { _ = s.Serve(l) }()
		t.Cleanup(s.Stop)
		return h
	}
	pf := bufconn.Listen(1024 * 1024)
	old := serve(pf, healthpb.HealthCheckResponse_NOT_SERVING)
	cert, key := testCertAndKeyPEM(t)
	pair, err := tls.X509KeyPair(cert, key)
	require.NoError(t, err)
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{"test"}}, nil)
	require.NoError(t, err)
	serve(testQUICListener{listener}, healthpb.HealthCheckResponse_SERVING)
	owner := newTestClients(ctx, "alpha")
	var calls atomic.Int32
	owner.pfDialerFactory = fakePFDialerFactory(func(ctx context.Context, _ string) (net.Conn, error) { return pf.DialContext(ctx) }, &calls)
	owner.setManagerClient(&fakeManagerClient{ep: &manager.QuicTunnelEndpoint{Enabled: true, Host: "127.0.0.1", Port: int32(listener.Addr().(*net.UDPAddr).Port), CaPem: cert, ClientCertPem: cert, ClientKeyPem: key, Alpn: "test"}})
	ac := &client{Cluster: owner.Cluster, owner: owner}
	// Simulate a latched dial failure, then release the retry only after the RPC starts.
	ac.quicDead.Store(true)
	retry := make(chan struct{}, 1)
	r, dial := ac.agentTransport(podKey{name: "agent", namespace: "alpha"}, "agent.test", func(ctx context.Context) bool {
		select {
		case <-ctx.Done():
			return false
		case <-retry:
			return true
		}
	})
	conn, err := grpc.NewClient(fmt.Sprintf("%s:///pod/agent.alpha:1234~11111111-1111-1111-1111-111111111111", r.Scheme()), grpc.WithResolvers(r), grpc.WithContextDialer(dial), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	cli := healthpb.NewHealthClient(conn)
	watch, err := cli.Watch(ctx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	first, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_NOT_SERVING, first.Status)
	retry <- struct{}{}
	require.Eventually(t, func() bool {
		resp, err := cli.Check(ctx, &healthpb.HealthCheckRequest{})
		return err == nil && resp.Status == healthpb.HealthCheckResponse_SERVING
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, transportQUIC, ac.transport.Load())
	old.SetServingStatus("", healthpb.HealthCheckResponse_UNKNOWN)
	next, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_UNKNOWN, next.Status)
	require.EqualValues(t, 1, calls.Load())
}
