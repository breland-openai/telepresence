package manager

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authnv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/types"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/telepresenceio/clog/testutil"
	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/auth"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/config"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/mutator"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/state"
	testdata "github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/test"
	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
	"github.com/telepresenceio/telepresence/v2/pkg/log"
	"github.com/telepresenceio/telepresence/v2/pkg/tunnel"
)

func TestExpiredAgentClosesWatchesAndReconnects(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	ctx, cancel := context.WithTimeout(testutil.NewContext(t, true), 15*time.Second)
	defer cancel()
	conn, mgr, sctx := getTestClientConnAndService(ctx, t, nil)
	defer conn.Close()
	client := rpc.NewManagerClient(conn)
	agent := testdata.GetTestAgents(t)["hello"]
	id := tunnel.SessionID(state.AgentSessionIDPrefix + agent.PodUid)
	_, err := mgr.State().RestoreAgent(sctx, id, agent, nil, time.Now().Add(-2*time.Minute))
	require.NoError(t, err)
	session := &rpc.SessionInfo{SessionId: string(id)}
	deltaWatch, err := client.WatchInterceptsDelta(ctx, session)
	require.NoError(t, err)
	_, err = deltaWatch.Recv()
	require.NoError(t, err)
	fullWatch, err := client.WatchIntercepts(ctx, session)
	require.NoError(t, err)
	_, err = fullWatch.Recv()
	require.NoError(t, err)

	_, err = deltaWatch.Recv()
	require.ErrorIs(t, err, io.EOF)
	_, err = fullWatch.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.Nil(t, mgr.State().GetAgent(id))
	require.False(t, mutator.GetMap(sctx).IsInactive(types.UID(agent.PodUid)))

	_, err = client.ReconnectAgent(ctx, &rpc.ReconnectAgentRequest{Session: session, Agent: agent})
	require.NoError(t, err)
	deltaWatch, err = client.WatchInterceptsDelta(ctx, session)
	require.NoError(t, err)
	_, err = deltaWatch.Recv()
	require.NoError(t, err)
	_, err = client.Remain(ctx, &rpc.RemainRequest{Session: session})
	require.NoError(t, err)
}

func TestReconnectAgentRejectsInactivePod(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	ctx := testutil.NewContext(t, true)
	conn, mgr, sctx := getTestClientConnAndService(ctx, t, nil)
	defer conn.Close()
	agent := testdata.GetTestAgents(t)["hello"]
	mutator.GetMap(sctx).Inactivate(types.UID(agent.PodUid))
	_, err := rpc.NewManagerClient(conn).ReconnectAgent(ctx, &rpc.ReconnectAgentRequest{
		Session: &rpc.SessionInfo{SessionId: state.AgentSessionIDPrefix + agent.PodUid},
		Agent:   agent,
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Zero(t, mgr.State().CountAgents())
}

// A live cluster cannot reliably time a transient rejection between token
// rotation, the next heartbeat, and a waiting intercept's first review.
func TestAgentRPCsAfterTokenRotation(t *testing.T) {
	for _, delay := range []time.Duration{20 * time.Second, 55 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testAgentRPCsAfterTokenRotation(t, delay)
			})
		})
	}
}

// The bound pod stays active throughout the test. Avoid starting the
// eviction work queue on the simulated clock.
type rotationPodMap struct{ mutator.Map }

func (rotationPodMap) RefuseAgent(types.UID) bool       { return false }
func (rotationPodMap) IsInactive(types.UID) bool        { return false }
func (rotationPodMap) SetRevealHandler(func(types.UID)) {}

func testAgentRPCsAfterTokenRotation(t *testing.T, delay time.Duration) {
	ci := fake.NewClientset()
	ctx := k8sapi.WithK8sInterface(t.Context(), ci)
	ctx = mutator.WithMap(ctx, rotationPodMap{})
	ctx = managerutil.WithEnv(ctx, &managerutil.Env{AuthenticationMode: auth.ModePermissive, ClientConnectionTTL: time.Hour})
	ctx, cancel := context.WithCancel(ctx)
	group := log.NewGroup(ctx)
	defer func() {
		cancel()
		require.NoError(t, group.Wait())
	}()
	st := state.NewState(ctx, group, nil)
	s := &service{state: st, configWatcher: config.NewWatcher("ambassador"), authMode: auth.ModePermissive}
	agent := testdata.GetTestAgents(t)["hello"]
	owner := agentPrincipal(agent)
	id, err := st.AddAgent(ctx, agent, owner, time.Now())
	require.NoError(t, err)
	session := &rpc.SessionInfo{SessionId: string(id)}
	client := &rpc.SessionInfo{SessionId: "client"}
	waiting := &rpc.InterceptInfo{
		Id: "client:hello", ClientSession: client, Disposition: rpc.InterceptDispositionType_WAITING,
		Spec: &rpc.InterceptSpec{Name: "hello", Agent: agent.Name, Namespace: agent.Namespace, WorkloadKind: "Deployment", Mechanism: "tcp"},
	}
	require.NoError(t, st.RestoreIntercepts(ctx, []*rpc.InterceptInfo{waiting}, time.Now()))

	start := time.Now()
	var reviews atomic.Int32
	k8sapi.InstallFakeTokenReviews(ci, func(token string, _ []string) *authnv1.TokenReviewStatus {
		if token == "rotated" {
			reviews.Add(1)
		}
		if token == "invalid" || token == "rotated" && time.Since(start) < delay+time.Second {
			return &authnv1.TokenReviewStatus{Error: "invalid bearer token"}
		}
		uid := owner.PodUID
		if token == "other" {
			uid = "other-pod"
		}
		return &authnv1.TokenReviewStatus{
			Authenticated: true,
			Audiences:     []string{agentconfig.ManagerTokenAudience},
			User: authnv1.UserInfo{
				Username: owner.Username,
				Extra: map[string]authnv1.ExtraValue{
					"authentication.kubernetes.io/pod-name": {owner.PodName},
					"authentication.kubernetes.io/pod-uid":  {uid},
				},
			},
		}
	})
	a := auth.NewAuthenticator(ci, auth.WithInternalReviewAdmission(auth.DefaultInternalReviewLimits()))
	unary := internalAuthInterceptors(a, s.authMode).Unary
	call := func(token, method string, req any) context.Context {
		c := metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
		var authenticated context.Context
		_, err := unary(c, req, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
			authenticated = ctx
			return nil, nil
		})
		require.NoError(t, err)
		return authenticated
	}
	heartbeat := func(token string) error {
		req := &rpc.RemainRequest{Session: session}
		_, err := s.Remain(call(token, rpc.Manager_Remain_FullMethodName, req), req)
		return err
	}
	review := func(token string) error {
		req := &rpc.ReviewInterceptRequest{Session: session, Id: waiting.Id, Disposition: rpc.InterceptDispositionType_ACTIVE}
		_, err := s.ReviewIntercept(call(token, rpc.Manager_ReviewIntercept_FullMethodName, req), req)
		return err
	}

	require.NoError(t, heartbeat("original"))
	time.Sleep(delay)
	metrics := &rpc.TunnelMetrics{ClientSessionId: client.SessionId}
	rejected := call("rotated", rpc.Manager_ReportMetrics_FullMethodName, metrics)
	require.Nil(t, auth.PrincipalFrom(rejected))
	_, err = s.ReportMetrics(rejected, metrics)
	require.NoError(t, err)

	time.Sleep(time.Minute - delay)
	require.Nil(t, auth.PrincipalFrom(call("rotated", rpc.Manager_Remain_FullMethodName, &rpc.RemainRequest{Session: client})))
	require.NoError(t, heartbeat("rotated"))
	time.Sleep(time.Second)
	for _, token := range []string{"other", "invalid"} {
		require.Equal(t, codes.PermissionDenied, status.Code(heartbeat(token)))
		require.Equal(t, codes.PermissionDenied, status.Code(review(token)))
	}
	stored, ok := st.GetIntercept(waiting.Id)
	require.True(t, ok)
	require.Equal(t, rpc.InterceptDispositionType_WAITING, stored.Disposition)
	before := reviews.Load()
	require.NoError(t, review("rotated"))
	require.Greater(t, reviews.Load(), before, "review must use its own cache, independent of Remain")
	stored, ok = st.GetIntercept(waiting.Id)
	require.True(t, ok)
	require.Equal(t, rpc.InterceptDispositionType_ACTIVE, stored.Disposition)
}
