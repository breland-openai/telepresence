package state

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/types"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/mutator"
	testdata "github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/test"
	"github.com/telepresenceio/telepresence/v2/pkg/tunnel"
)

func TestExpiredAgentSessionCanReconnect(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	now := time.Now()
	info := testdata.GetTestAgents(t)["hello"]
	id, err := st.AddAgent(ctx, info, nil, now.Add(-2*agentSessionTTL))
	require.NoError(t, err)
	old := st.GetAgent(id)
	done, err := st.SessionDone(id)
	require.NoError(t, err)
	st.intercepts.Store("intercept", &Intercept{InterceptInfo: &rpc.InterceptInfo{
		Id:          "intercept",
		Disposition: rpc.InterceptDispositionType_ACTIVE,
		PodName:     info.PodName,
		PodIp:       info.PodIp,
		Spec: &rpc.InterceptSpec{
			Agent:     info.Name,
			Namespace: info.Namespace,
			Mechanism: "tcp",
		},
	}})

	st.expireSessions(now.Add(-agentSessionTTL), now.Add(-agentSessionTTL))
	requireClosedAgentSession(t, done)
	require.Nil(t, st.GetAgent(id))
	require.False(t, mutator.GetMap(ctx).IsInactive(types.UID(info.PodUid)))
	intercept, ok := st.intercepts.Load("intercept")
	require.True(t, ok)
	require.Equal(t, rpc.InterceptDispositionType_NO_AGENT, intercept.Disposition)

	restoredID, err := st.RestoreAgent(ctx, id, info, nil, now)
	require.NoError(t, err)
	require.Equal(t, id, restoredID)
	replacement := st.GetAgent(id)
	require.NotNil(t, replacement)
	require.NotSame(t, old, replacement)
	// A registration that finishes after replacement must not renew either session.
	oldMark, newMark := old.lastMarked(), replacement.lastMarked()
	_, err = st.finishAgentRegistration(ctx, old, now.Add(time.Minute), time.Now())
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Equal(t, oldMark, old.lastMarked())
	require.Equal(t, newMark, replacement.lastMarked())
	intercept, ok = st.intercepts.Load("intercept")
	require.True(t, ok)
	require.Equal(t, rpc.InterceptDispositionType_WAITING, intercept.Disposition)

	// A delayed Depart or GC observation belongs to the old session.
	st.RemoveAgentSession(old)
	st.expireAgentSession(old, now.Add(agentSessionTTL))
	require.Same(t, replacement, st.GetAgent(id))
	require.False(t, mutator.GetMap(ctx).IsInactive(types.UID(info.PodUid)))
	select {
	case <-replacement.done():
		t.Fatal("replacement session was canceled")
	default:
	}
}

// A test cluster cannot advance only the manager's wall clock.
func TestSessionGCForwardJump(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	const elapsed = 20 * time.Second
	const jump = time.Hour
	start := time.Now()
	now := start.Add(elapsed + jump)
	old := st.AddClient(&rpc.ClientInfo{Name: "before"}, nil, start)
	fresh := st.AddClient(&rpc.ClientInfo{Name: "after"}, nil, start)
	require.True(t, st.GetClient(fresh).Mark(now))
	agent, err := st.AddAgent(ctx, testdata.GetTestAgents(t)["hello"], nil, start)
	require.NoError(t, err)

	registered := st.GetAgent(agent).lastMarked()
	st.gcSessions(now, start, elapsed, time.Minute)
	require.NotNil(t, st.GetClient(old))
	require.Equal(t, start.Add(jump).UnixNano(), st.GetClient(old).lastMarked().UnixNano())
	require.Equal(t, now.UnixNano(), st.GetClient(fresh).lastMarked().UnixNano())
	require.NotNil(t, st.GetAgent(agent))
	require.Equal(t, registered.Add(jump).UnixNano(), st.GetAgent(agent).lastMarked().UnixNano())
}

func TestAgentSessionExpiryRechecksHeartbeat(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	now := time.Now()
	info := testdata.GetTestAgents(t)["hello"]
	id, err := st.AddAgent(ctx, info, nil, now.Add(-2*agentSessionTTL))
	require.NoError(t, err)
	agent := st.GetAgent(id)
	require.True(t, agent.Mark(now))

	st.expireAgentSession(agent, now.Add(-agentSessionTTL))
	require.Same(t, agent, st.GetAgent(id))
	select {
	case <-agent.done():
		t.Fatal("session with a fresh heartbeat was canceled")
	default:
	}
}

func TestAgentReconnectWaitsForExpiredInterceptReconciliation(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	now := time.Now()
	info := testdata.GetTestAgents(t)["hello"]
	id, err := st.AddAgent(ctx, info, nil, now.Add(-2*agentSessionTTL))
	require.NoError(t, err)
	agent := st.GetAgent(id)
	st.intercepts.Store("intercept", &Intercept{InterceptInfo: &rpc.InterceptInfo{
		Id:          "intercept",
		Disposition: rpc.InterceptDispositionType_ACTIVE,
		PodName:     info.PodName,
		PodIp:       info.PodIp,
		Spec: &rpc.InterceptSpec{
			Agent:     info.Name,
			Namespace: info.Namespace,
			Mechanism: "tcp",
		},
	}})

	blocked := make(chan struct{})
	release := make(chan struct{})
	blockerDone := make(chan struct{})
	go func() {
		defer close(blockerDone)
		st.intercepts.Compute("intercept", func(intercept *Intercept, _ bool) (*Intercept, xsync.ComputeOp) {
			close(blocked)
			<-release
			return intercept, xsync.CancelOp
		})
	}()
	<-blocked
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		<-blockerDone
	})

	expired := make(chan struct{})
	go func() {
		defer close(expired)
		st.expireAgentSession(agent, now.Add(-agentSessionTTL))
	}()
	requireClosedAgentSession(t, agent.done())
	restored := make(chan error, 1)
	go func() {
		_, restoreErr := st.RestoreAgent(ctx, id, info, nil, now)
		restored <- restoreErr
	}()
	select {
	case err = <-restored:
		t.Fatalf("agent registration finished before intercept reconciliation: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err = <-restored:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("agent did not reconnect after intercept reconciliation")
	}
	<-expired
	intercept, ok := st.intercepts.Load("intercept")
	require.True(t, ok)
	require.Equal(t, rpc.InterceptDispositionType_WAITING, intercept.Disposition)
}

func TestRemovedAgentSessionRemainsInactive(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	now := time.Now()
	info := testdata.GetTestAgents(t)["hello"]
	id, err := st.AddAgent(ctx, info, nil, now)
	require.NoError(t, err)
	agent := st.GetAgent(id)

	st.RemoveSession(ctx, id)
	requireClosedAgentSession(t, agent.done())
	require.True(t, mutator.GetMap(ctx).IsInactive(types.UID(info.PodUid)))
	_, err = st.AddAgent(ctx, info, nil, now)
	require.Equal(t, codes.Aborted, status.Code(err))
	_, err = st.RestoreAgent(ctx, id, info, nil, now)
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Zero(t, st.CountAgents())
}

func requireClosedAgentSession(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("agent session was not canceled")
	}
}

func TestInactiveAgentCannotReconnectWithoutExistingSession(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	info := testdata.GetTestAgents(t)["hello"]
	mutator.GetMap(ctx).Inactivate(types.UID(info.PodUid))
	_, err := st.RestoreAgent(ctx, tunnel.SessionID(AgentSessionIDPrefix+info.PodUid), info, nil, time.Now())
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Zero(t, st.CountAgents())
}

func TestAgentRegistrationLease(t *testing.T) {
	ctx, st := newServiceInterceptState(t)
	synctest.Test(t, func(t *testing.T) {
		info := testdata.GetTestAgents(t)["hello"]
		id := AgentSessionID(info.PodUid)
		// Registration waits for the previous session to finish retiring.
		retiring := &agentRetirement{pending: 1, done: make(chan struct{})}
		st.retiringAgents = map[tunnel.SessionID]*agentRetirement{id: retiring}
		result := make(chan error, 1)
		go func() {
			_, err := st.AddAgent(ctx, info, nil, time.Now())
			result <- err
		}()
		synctest.Wait()
		time.Sleep(20 * time.Second)
		st.finishAgentRetirement(id, retiring)
		require.NoError(t, <-result)
		agent := st.GetAgent(id)
		require.NotNil(t, agent)
		// The first heartbeat is due a minute after the response, not the request.
		time.Sleep(time.Minute)
		st.expireAgentSession(agent, time.Now().Add(-agentSessionTTL))
		require.Same(t, agent, st.GetAgent(id))
		_, err := st.RestoreAgent(ctx, id, info, nil, time.Now())
		require.NoError(t, err)
		time.Sleep(time.Minute)
		st.expireAgentSession(agent, time.Now().Add(-agentSessionTTL))
		require.Same(t, agent, st.GetAgent(id))
	})
}
