package state

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktest "k8s.io/client-go/testing"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/pkg/cache"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
	"github.com/telepresenceio/telepresence/v2/pkg/tmconfig"
)

func TestReconcileAdminCommands(t *testing.T) {
	const ns = "test"
	before := time.Now().Add(-time.Minute)
	old := before.Add(-time.Minute)
	cmd := func(id string) tmconfig.AdminCommand {
		return tmconfig.AdminCommand{
			Name: tmconfig.RemoveIntercept, Args: []string{id}, Timestamp: before.Add(time.Second).UnixNano(), ReconcileBefore: before,
		}
	}
	commands := tmconfig.AdminCommandList{cmd("one:a"), cmd("one:a"), cmd("one:b"), cmd("one:c"), cmd("one:d")}
	commands[4].ReconcileBefore = time.Unix(0, 0)
	concurrent := cmd("two:a")
	newer := cmd("one:a")
	newer.Timestamp++
	unrelated := tmconfig.AdminCommand{Name: "other", Args: []string{"value"}, Timestamp: old.UnixNano()}
	future := cmd("one:e")
	future.Timestamp = time.Now().Add(time.Hour).UnixNano()
	remaining := tmconfig.AdminCommandList{concurrent, newer, unrelated, future, cmd("bad-id")}
	data, err := append(commands, remaining...).MarshalYAML()
	require.NoError(t, err)
	cm := &core.ConfigMap{
		ObjectMeta: meta.ObjectMeta{Name: tmconfig.CfgConfigMapName, Namespace: ns},
		Data:       map[string]string{tmconfig.AdminCommandsFileName: string(data), "other": "unchanged"},
	}
	client := fake.NewClientset(cm)
	attempts := 0
	client.PrependReactor("update", "configmaps", func(ktest.Action) (bool, runtime.Object, error) {
		attempts++
		if attempts == 1 {
			return true, nil, apierrors.NewServiceUnavailable("temporary")
		}
		return false, nil, nil
	})
	ctx := managerutil.WithEnv(k8sapi.WithK8sInterface(t.Context(), client), &managerutil.Env{ManagerNamespace: ns})
	st := &State{backgroundCtx: ctx, intercepts: cache.NewMap[string, *Intercept](interceptEqual, time.Millisecond)}
	add := func(id, session, name string, modified time.Time) *Intercept {
		ic := st.NewInterceptInfo(id, &rpc.CreateInterceptRequest{Session: &rpc.SessionInfo{SessionId: session}, InterceptSpec: &rpc.InterceptSpec{Name: name}})
		ic.ModifiedAt = timestamppb.New(modified)
		st.intercepts.Store(id, ic)
		return ic
	}
	removed := 0
	original := add("one:a", "one", "a", old)
	original.addFinalizer(func(context.Context, *rpc.InterceptInfo) error {
		removed++
		add("one:a", "one", "a", before.Add(2*time.Second))
		return nil
	})
	add("two:a", "two", "a", old)
	add("one:b", "one", "b", before.Add(time.Millisecond))
	add("one:c", "two", "c", old)
	add("one:d", "one", "d", old)
	require.NoError(t, st.RunAdminCommands(commands))
	require.Equal(t, 1, removed)
	require.Equal(t, 2, attempts)
	for _, id := range []string{"one:a", "two:a", "one:b", "one:c", "one:d"} {
		got, ok := st.GetIntercept(id)
		require.True(t, ok, id)
		require.NotSame(t, original, got)
	}
	updated, err := tmconfig.ReadConfig(ctx, ns)
	require.NoError(t, err)
	require.Equal(t, "unchanged", updated.Data["other"])
	got := make(tmconfig.AdminCommandList, 0, len(remaining)+1)
	require.NoError(t, got.UnmarshalYAML([]byte(updated.Data[tmconfig.AdminCommandsFileName])))
	for i := range remaining {
		remaining[i].ReconcileBefore = time.Time{}
	}
	require.Equal(t, remaining, got)
	// A different session appended a request with exactly the same timestamp.
	// The first acknowledgement preserved it. Its own delivery must act on it.
	// A live update can still contain an earlier recovery command. It
	// must not lose its original protection when the watch delivers it again.
	replay := commands[2]
	replay.ReconcileBefore = time.Time{}
	deliveryErr := st.RunAdminCommands(append(got, replay))
	_, kept := st.GetIntercept("one:b")
	require.True(t, kept, "overlapping snapshot replayed a retired command")
	_, exists := st.GetIntercept("two:a")
	require.False(t, exists, "concurrent removal was acknowledged without executing")
	require.Error(t, deliveryErr)
	_, exists = st.GetIntercept("one:a")
	require.True(t, exists, "replacement was removed")
	updated, err = tmconfig.ReadConfig(ctx, ns)
	require.NoError(t, err)
	require.NoError(t, got.UnmarshalYAML([]byte(updated.Data[tmconfig.AdminCommandsFileName])))
	require.Equal(t, remaining[2:], got)
	require.Error(t, st.RunAdminCommands(got))
	require.Len(t, st.adminSnapshot, 1, "only the pending future request remains in memory")
}

func TestOversizeAdminQueueRecovery(t *testing.T) {
	const ns = "test"
	cmd := tmconfig.AdminCommand{Name: tmconfig.RemoveIntercept, Args: []string{"a:" + strings.Repeat("x", 128)}, Timestamp: time.Now().UnixNano()}
	queue := make(tmconfig.AdminCommandList, 6000)
	for i := range queue {
		queue[i] = cmd
	}
	data, err := queue.MarshalYAML()
	require.NoError(t, err)
	require.Greater(t, len(data), 1<<20)
	cm := &core.ConfigMap{
		ObjectMeta: meta.ObjectMeta{Name: tmconfig.CfgConfigMapName, Namespace: ns},
		Data:       map[string]string{tmconfig.AdminCommandsFileName: string(data)},
	}
	client := fake.NewClientset(cm)
	ctx := managerutil.WithEnv(k8sapi.WithK8sInterface(t.Context(), client), &managerutil.Env{ManagerNamespace: ns})
	st := &State{backgroundCtx: ctx, intercepts: cache.NewMap[string, *Intercept](interceptEqual, time.Millisecond)}
	require.NoError(t, st.RunAdminCommands(queue))
	updated, err := tmconfig.ReadConfig(ctx, ns)
	require.NoError(t, err)
	require.Equal(t, "[]", strings.TrimSpace(updated.Data[tmconfig.AdminCommandsFileName]))
}

func TestQuietAdminSnapshotRetriesAcknowledgment(t *testing.T) {
	const ns = "test"
	cmd := tmconfig.AdminCommand{Name: tmconfig.RemoveIntercept, Args: []string{"one:a"}, Timestamp: time.Now().UnixNano()}
	queue := tmconfig.AdminCommandList{cmd}
	data, err := queue.MarshalYAML()
	require.NoError(t, err)
	cm := &core.ConfigMap{
		ObjectMeta: meta.ObjectMeta{Name: tmconfig.CfgConfigMapName, Namespace: ns},
		Data:       map[string]string{tmconfig.AdminCommandsFileName: string(data)},
	}
	client := fake.NewClientset(cm)
	attempts := 0
	client.PrependReactor("update", "configmaps", func(ktest.Action) (bool, runtime.Object, error) {
		attempts++
		switch attempts {
		case 1:
			return true, nil, apierrors.NewTooManyRequests("temporary", 0)
		case 2, 3, 4:
			return true, nil, apierrors.NewServiceUnavailable("temporary")
		default:
			return false, nil, nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = managerutil.WithEnv(k8sapi.WithK8sInterface(ctx, client), &managerutil.Env{ManagerNamespace: ns})
	st := &State{backgroundCtx: ctx, intercepts: cache.NewMap[string, *Intercept](interceptEqual, time.Millisecond)}
	require.NoError(t, st.RunAdminCommands(queue))
	require.Equal(t, 5, attempts)
	updated, err := tmconfig.ReadConfig(ctx, ns)
	require.NoError(t, err)
	require.Equal(t, "[]", strings.TrimSpace(updated.Data[tmconfig.AdminCommandsFileName]))
}

func TestCancelThrottledAcknowledgement(t *testing.T) {
	client := fake.NewClientset()
	ctx, cancel := context.WithCancel(k8sapi.WithK8sInterface(t.Context(), client))
	defer cancel()
	tried := make(chan struct{}, 1)
	client.PrependReactor("get", "configmaps", func(ktest.Action) (bool, runtime.Object, error) {
		tried <- struct{}{}
		return true, nil, apierrors.NewTooManyRequests("busy", 60)
	})
	cmd := tmconfig.AdminCommand{Name: tmconfig.RemoveIntercept, Args: []string{"one:a"}, Timestamp: time.Now().UnixNano()}
	key, valid := cmd.RemovalKey()
	require.True(t, valid)
	done := make(chan error, 1)
	go func() { done <- tmconfig.ClearProcessedCommands(ctx, "test", map[tmconfig.RemovalKey]bool{key: true}) }()
	select {
	case <-tried:
	case <-time.After(time.Second):
		t.Fatal("no acknowledgement attempt")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("retry ignored shutdown")
	}
}

func TestFutureAdminCommand(t *testing.T) {
	for _, mode := range []string{"quiet", "redelivery"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const ns = "test"
				queue := tmconfig.AdminCommandList{{Name: tmconfig.RemoveIntercept, Args: []string{"one:a"}, Timestamp: time.Now().Add(time.Second).UnixNano()}}
				data, err := queue.MarshalYAML()
				require.NoError(t, err)
				client := fake.NewClientset(&core.ConfigMap{ObjectMeta: meta.ObjectMeta{Name: tmconfig.CfgConfigMapName, Namespace: ns}, Data: map[string]string{tmconfig.AdminCommandsFileName: string(data)}})
				ctx, cancel := context.WithCancel(managerutil.WithEnv(k8sapi.WithK8sInterface(t.Context(), client), &managerutil.Env{ManagerNamespace: ns}))
				defer cancel()
				st := &State{backgroundCtx: ctx, intercepts: cache.NewMap[string, *Intercept](interceptEqual, time.Millisecond)}
				add := func() *Intercept {
					ic := st.NewInterceptInfo("one:a", &rpc.CreateInterceptRequest{Session: &rpc.SessionInfo{SessionId: "one"}, InterceptSpec: &rpc.InterceptSpec{Name: "a"}})
					st.intercepts.Store("one:a", ic)
					return ic
				}
				add()
				if mode == "quiet" {
					updates := make(chan tmconfig.AdminCommandList, 1)
					updates <- queue
					go func() { _ = st.watchAdminCommands(ctx, updates) }()
					synctest.Wait()
				} else {
					require.NoError(t, st.RunAdminCommands(queue))
				}
				time.Sleep(time.Millisecond)
				replacement := add()
				cm, err := tmconfig.ReadConfig(ctx, ns)
				require.NoError(t, err)
				require.Equal(t, string(data), cm.Data[tmconfig.AdminCommandsFileName])
				time.Sleep(time.Second)
				synctest.Wait()
				if mode == "redelivery" {
					require.NoError(t, st.RunAdminCommands(queue))
				}
				cm, err = tmconfig.ReadConfig(ctx, ns)
				require.NoError(t, err)
				require.Equal(t, "[]", strings.TrimSpace(cm.Data[tmconfig.AdminCommandsFileName]))
				got, ok := st.GetIntercept("one:a")
				require.True(t, ok)
				require.Same(t, replacement, got)
			})
		})
	}
}
