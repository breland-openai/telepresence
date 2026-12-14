package state

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/telepresenceio/clog/testutil"
	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/pkg/tunnel"
)

func TestPresence(t *testing.T) {
	ctx := testutil.NewContext(t, false)
	ctx = managerutil.WithEnv(ctx, &managerutil.Env{})
	p := newTestState(t, ctx)

	now := time.Now()

	sa := p.AddClient(&rpc.ClientInfo{Name: "item-a"}, nil, now)
	sb := p.AddClient(&rpc.ClientInfo{Name: "item-b"}, nil, now)

	isPresent := func(sessionID tunnel.SessionID) bool {
		_, err := p.SessionDone(sessionID)
		return err == nil
	}

	a := assert.New(t)
	a.True(isPresent(sa))
	a.True(isPresent(sb))
	a.False(isPresent("c"))
	a.False(isPresent("d"))

	a.NotNil(p.GetClient(sa))
	a.Equal("item-a", p.GetClient(sa).Name)
	a.Nil(p.GetClient("c"))

	now = now.Add(time.Second)
	ca := p.GetClient(sa)
	require.NotNil(t, ca)

	a.True(ca.Mark(now))
	a.False(ca.Mark(now))

	cb := p.GetClient(sb)
	require.NotNil(t, cb)

	a.True(cb.Mark(now))
	a.False(cb.Mark(now))

	now = now.Add(time.Second)
	a.True(cb.Mark(now))
	sc := p.AddClient(&rpc.ClientInfo{Name: "item-c"}, nil, now)

	// A@0 B@1 C@1

	a.True(isPresent(sa))
	a.True(isPresent(sb))
	a.True(isPresent(sc))
	a.False(isPresent("d"))

	collected := make([]string, 0, 3)
	p.EachClient(func(id tunnel.SessionID, item *ClientSession) bool {
		collected = append(collected, fmt.Sprintf("%s/%v", id, item.Name))
		return true
	})
	a.Contains(collected, fmt.Sprintf("%s/item-a", sa))
	a.Contains(collected, fmt.Sprintf("%s/item-b", sb))
	a.Contains(collected, fmt.Sprintf("%s/item-c", sc))

	p.expireSessions(now, now)

	// B@1 C@1

	a.False(isPresent(sa))
	a.True(isPresent(sb))
	a.True(isPresent(sc))
	a.False(isPresent("d"))

	p.RemoveSession(ctx, sa)
	p.RemoveSession(ctx, sc)

	// B@1

	a.False(isPresent(sa))
	a.True(isPresent(sb))
	a.False(isPresent(sc))
	a.False(isPresent("d"))

	a.NotNil(p.addClient(sb, &rpc.ClientInfo{Name: "duplicate-item-b"}, nil, now))
}

// A cluster test cannot control ticker delivery while an intercept finalizer blocks.
func TestSessionGCSlowCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ttl = 24 * time.Hour
		ctx := managerutil.WithEnv(t.Context(), &managerutil.Env{ClientConnectionTTL: ttl})
		st := newTestState(t, ctx)
		start := time.Now()
		add := func(name string, mark time.Time, finalizer InterceptFinalizer) tunnel.SessionID {
			id := st.AddClient(&rpc.ClientInfo{Name: name}, nil, mark)
			key := string(id) + ":web"
			intercept := &Intercept{InterceptInfo: &rpc.InterceptInfo{
				Id: key, ClientSession: &rpc.SessionInfo{SessionId: string(id)},
				Spec: &rpc.InterceptSpec{Name: "web"}, Disposition: rpc.InterceptDispositionType_ACTIVE,
			}}
			if finalizer != nil {
				intercept.addFinalizer(finalizer)
			}
			st.intercepts.Store(key, intercept)
			return id
		}
		check := func(id tunnel.SessionID, present bool) {
			t.Helper()
			assert.Equal(t, present, st.GetClient(id) != nil, "client %s", id)
			_, ok := st.GetIntercept(string(id) + ":web")
			assert.Equal(t, present, ok, "intercept for %s", id)
		}
		block := make(chan struct{})
		old := add("expired", start.Add(-ttl), func(context.Context, *rpc.InterceptInfo) error {
			<-block
			return nil
		})
		silent := add("silent", start.Add(20*time.Second-ttl), nil)
		active := add("active", start.Add(20*time.Second-ttl), nil)
		departed := add("departed", start, nil)
		st.RemoveSession(ctx, departed)
		check(departed, false)
		synctest.Wait()
		time.Sleep(40 * time.Second)
		synctest.Wait()
		check(old, false)
		check(silent, true)
		require.True(t, st.GetClient(active).Mark(time.Now()))
		close(block)
		synctest.Wait()
		check(silent, false)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		check(active, true)
		assert.Equal(t, start.Add(40*time.Second).UnixNano(), st.GetClient(active).lastMarked().UnixNano())
	})
}
