package trafficmgr

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/connector"
	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/pkg/client"
)

type abortRecorder struct {
	manager.ManagerClient
	requests []*manager.AbortInterceptRequest
	err      error
}

func (r *abortRecorder) AbortIntercept(ctx context.Context, req *manager.AbortInterceptRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || time.Until(deadline) > 5*time.Second {
		return nil, status.Error(codes.DeadlineExceeded, "cleanup needs an independent bounded context")
	}
	r.requests = append(r.requests, req)
	return &emptypb.Empty{}, r.err
}

// A live cluster cannot deterministically drop just the creating client's watch update.
func TestAbortGenerationWithoutWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mc := &abortRecorder{}
	owner := &manager.SessionInfo{SessionId: "one"}
	created := &manager.InterceptInfo{ClientSession: owner, Id: "one:api", Spec: &manager.InterceptSpec{Name: "api"}, Generation: "first"}
	require.NoError(t, abortGeneration(ctx, mc, owner, created))
	require.Len(t, mc.requests, 1)
	require.Equal(t, "first", mc.requests[0].Generation)
	require.Same(t, owner, mc.requests[0].Session)
	require.Equal(t, "api", mc.requests[0].Name)
	require.Error(t, abortGeneration(ctx, mc, &manager.SessionInfo{SessionId: "other"}, created))
	require.Len(t, mc.requests, 1)
	// An old manager must never receive a second, unconditional remove.
	mc.err = status.Error(codes.Unimplemented, "unsupported")
	require.Equal(t, codes.Unimplemented, status.Code(abortGeneration(ctx, mc, owner, created)))
	require.Len(t, mc.requests, 2)
}

type missedWatchManager struct {
	manager.UnimplementedManagerServer
	aborted chan *manager.AbortInterceptRequest
}

func (*missedWatchManager) GetQuicTunnelEndpoint(context.Context, *manager.SessionInfo) (*manager.QuicTunnelEndpoint, error) {
	return &manager.QuicTunnelEndpoint{Enabled: true}, nil
}

func (*missedWatchManager) PrepareIntercept(context.Context, *manager.CreateInterceptRequest) (*manager.PreparedIntercept, error) {
	return &manager.PreparedIntercept{ContainerPort: 8080, Protocol: "TCP"}, nil
}

func (*missedWatchManager) CreateIntercept(_ context.Context, r *manager.CreateInterceptRequest) (*manager.InterceptInfo, error) {
	return &manager.InterceptInfo{ClientSession: r.Session, Spec: r.InterceptSpec, Id: r.Session.SessionId + ":" + r.InterceptSpec.Name, Generation: "original"}, nil
}

func (m *missedWatchManager) AbortIntercept(_ context.Context, r *manager.AbortInterceptRequest) (*emptypb.Empty, error) {
	m.aborted <- r
	return &emptypb.Empty{}, nil
}

// Exercise the actual create, timeout and deferred cleanup over an in-memory
// gRPC transport, with no watch update delivered to the user daemon.
func TestAddInterceptMissedWatch(t *testing.T) {
	m := &missedWatchManager{aborted: make(chan *manager.AbortInterceptRequest, 2)}
	s := newIngestTestSession(t, dialTestManager(t, m))
	cfg := client.GetDefaultConfig()
	cfg.Cluster().ManagerAddress = "tls://traffic-manager.example.com:8443"
	cfg.Intercept().MountsRoot = t.TempDir()
	cfg.Timeouts().PrivateIntercept = 400 * time.Millisecond
	s.Context = client.WithConfig(s.Context, cfg)
	s.SetMappedNamespaces([]string{"default"})
	s.interceptWaiters = make(map[string]*awaitIntercept)
	s.workloads = map[string]map[workloadInfoKey]workloadInfo{"default": {}}
	req := &rpc.CreateInterceptRequest{
		Spec: &manager.InterceptSpec{Name: "api", Agent: "api", TargetHost: "127.0.0.1", TargetPort: 8080},
	}
	if runtime.GOOS != "windows" {
		req.MountPoint = "true"
	}
	_, err := s.AddIntercept(s, req)
	require.ErrorContains(t, err, "failed to establish intercept")
	require.Empty(t, s.interceptWaiters)
	require.Empty(t, s.currentIntercepts)
	require.Len(t, m.aborted, 1)
	r := <-m.aborted
	require.Equal(t, "original", r.Generation)
	require.Equal(t, "api", r.Name)
	require.Equal(t, "test-session", r.Session.SessionId)
	if runtime.GOOS != "windows" {
		require.NotEqual(t, "true", req.MountPoint)
		require.NoDirExists(t, req.MountPoint)
	}
}
