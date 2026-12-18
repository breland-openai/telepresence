package config

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	ktest "k8s.io/client-go/testing"

	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
	"github.com/telepresenceio/telepresence/v2/pkg/tmconfig"
)

func TestConfigWatchRecovery(t *testing.T) {
	const ns = "test"
	cm := &core.ConfigMap{
		ObjectMeta: meta.ObjectMeta{Namespace: ns, Name: tmconfig.CfgConfigMapName, ResourceVersion: "5"},
		Data:       map[string]string{tmconfig.ClientConfigFileName: "{}"},
	}
	client := fake.NewClientset(cm)
	ctx, cancel := context.WithCancel(k8sapi.WithK8sInterface(t.Context(), client))
	defer cancel()
	first, second := watch.NewRaceFreeFake(), watch.NewRaceFreeFake()
	watches := make(chan string, 4)
	attempts := 0
	client.PrependWatchReactor("configmaps", func(a ktest.Action) (bool, watch.Interface, error) {
		attempts++
		watches <- a.(ktest.WatchAction).GetWatchRestrictions().ResourceVersion
		switch attempts {
		case 1:
			return true, first, nil
		case 2:
			return true, nil, apierrors.NewServiceUnavailable("temporary")
		default:
			return true, second, nil
		}
	})
	w := NewWatcher(ns)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	next := func() string {
		t.Helper()
		select {
		case rv := <-watches:
			return rv
		case err := <-done:
			t.Fatalf("watcher exited: %v", err)
		case <-time.After(6 * time.Second):
			t.Fatal("watch did not restart")
		}
		return ""
	}
	initial := next()
	active := time.Now()
	first.Stop()
	next()
	pending := tmconfig.AdminCommandList{{Name: tmconfig.RemoveIntercept, Args: []string{"session:item"}, Timestamp: time.Now().UnixNano()}}
	data, err := pending.MarshalYAML()
	require.NoError(t, err)
	cm.Data[tmconfig.AdminCommandsFileName] = string(data)
	cm.ResourceVersion = "9"
	_, err = client.CoreV1().ConfigMaps(ns).Update(ctx, cm, meta.UpdateOptions{})
	require.NoError(t, err)
	require.Equal(t, "9", next())
	require.Equal(t, "5", initial)
	select {
	case got := <-w.AdminCommandChannel():
		require.Len(t, got, 1)
		require.False(t, got[0].ReconcileBefore.Before(active))
		require.False(t, got[0].ReconcileBefore.After(time.Unix(0, pending[0].Timestamp)))
		pending[0].ReconcileBefore = got[0].ReconcileBefore
		require.Equal(t, pending, got)
	case <-time.After(time.Second):
		t.Fatal("missed commands during reconnect")
	}
	cancel()
	require.NoError(t, <-done)
	require.True(t, second.IsStopped())
}

func TestWatchRestartsAfterExpiredVersion(t *testing.T) {
	const ns = "test"
	cm := &core.ConfigMap{
		ObjectMeta: meta.ObjectMeta{Name: tmconfig.CfgConfigMapName, Namespace: ns, ResourceVersion: "1"},
		Data:       map[string]string{tmconfig.AdminCommandsFileName: "- name: removeIntercept\n  args: [one:item]\n  timestamp: 10\n"},
	}
	client := fake.NewClientset(cm)
	ctx, cancel := context.WithCancel(k8sapi.WithK8sInterface(t.Context(), client))
	defer cancel()
	first := watch.NewRaceFreeFake()
	second := watch.NewRaceFreeFake()
	calls := 0
	client.PrependWatchReactor("configmaps", func(ktest.Action) (bool, watch.Interface, error) {
		calls++
		if calls == 1 {
			return true, first, nil
		}
		return true, second, nil
	})
	w := NewWatcher(ns)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	read := func() tmconfig.AdminCommandList {
		t.Helper()
		select {
		case batch := <-w.AdminCommandChannel():
			return batch
		case <-time.After(5 * time.Second):
			t.Fatal("no command snapshot")
		}
		return nil
	}
	batch := read()
	require.Len(t, batch, 1)
	require.Equal(t, time.Unix(0, 0), batch[0].ReconcileBefore)
	first.Error(&meta.Status{Code: 410})
	// A failed acknowledgment may leave the snapshot unchanged.
	require.Len(t, read(), 1)
	require.True(t, first.IsStopped())
	for _, stamp := range []string{"11", "12"} {
		next := cm.DeepCopy()
		next.Data[tmconfig.AdminCommandsFileName] = strings.ReplaceAll(next.Data[tmconfig.AdminCommandsFileName], "timestamp: 10", "timestamp: "+stamp)
		second.Modify(next)
	}
	require.Equal(t, int64(11), read()[0].Timestamp)
	require.Equal(t, int64(12), read()[0].Timestamp)
	cancel()
	require.NoError(t, <-done)
}

func TestCancelWhileRetryingConfigGet(t *testing.T) {
	client := fake.NewClientset()
	ctx, cancel := context.WithCancel(k8sapi.WithK8sInterface(t.Context(), client))
	defer cancel()
	called := make(chan struct{}, 1)
	client.PrependReactor("get", "configmaps", func(ktest.Action) (bool, runtime.Object, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		return true, nil, apierrors.NewServiceUnavailable("temporary")
	})
	w := NewWatcher("test")
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	<-called
	<-called
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("watch retry ignored cancellation")
	}
}
