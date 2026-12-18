package state

import (
	"context"
	"strings"
	"testing"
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
	remaining := tmconfig.AdminCommandList{concurrent, newer, unrelated}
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
		add("one:a", "one", "a", before.Add(time.Second))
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
	var got tmconfig.AdminCommandList
	require.NoError(t, got.UnmarshalYAML([]byte(updated.Data[tmconfig.AdminCommandsFileName])))
	for i := range remaining {
		remaining[i].ReconcileBefore = time.Time{}
	}
	require.Equal(t, remaining, got)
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
