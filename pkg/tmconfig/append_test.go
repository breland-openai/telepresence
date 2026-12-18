package tmconfig

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktest "k8s.io/client-go/testing"

	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
)

func TestAddCommandConflicts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		cancel   bool
	}{
		{"concurrent", 6, false}, {"limit", 20, false}, {"cancel", 1, true}, {"ambiguous", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := &core.ConfigMap{ObjectMeta: meta.ObjectMeta{Name: CfgConfigMapName, Namespace: "test"}, Data: map[string]string{"other": "keep"}}
			f := fake.NewClientset(cm)
			ctx, cancel := context.WithCancel(k8sapi.WithK8sInterface(t.Context(), f))
			defer cancel()
			cmd := AdminCommand{Name: RemoveIntercept, Args: []string{"session:item"}, Timestamp: 42}
			var expected AdminCommandList
			calls := 0
			f.PrependReactor("update", "configmaps", func(a ktest.Action) (bool, runtime.Object, error) {
				calls++
				if tc.failures == 0 {
					return true, nil, context.DeadlineExceeded
				}
				if calls > tc.failures {
					return false, nil, nil
				}
				if tc.cancel {
					cancel()
				}
				other := cmd
				other.Timestamp -= int64(calls)
				expected = append(expected, other)
				data, err := expected.MarshalYAML()
				require.NoError(t, err)
				cm.Data[AdminCommandsFileName] = string(data)
				require.NoError(t, f.Tracker().Update(a.GetResource(), cm, "test"))
				return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), cm.Name, nil)
			})
			start := time.Now()
			err := AddCommand(ctx, "test", cmd)
			switch tc.name {
			case "limit":
				require.True(t, apierrors.IsConflict(err))
				require.Equal(t, 9, calls)
				require.Less(t, time.Since(start), 5*time.Second)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, calls)
			case "ambiguous":
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 1, calls)
			default:
				require.NoError(t, err)
				got, err := ReadConfig(ctx, "test")
				require.NoError(t, err)
				require.Equal(t, "keep", got.Data["other"])
				var queue AdminCommandList
				require.NoError(t, queue.UnmarshalYAML([]byte(got.Data[AdminCommandsFileName])))
				require.Equal(t, append(expected, cmd), queue)
			}
		})
	}
}
