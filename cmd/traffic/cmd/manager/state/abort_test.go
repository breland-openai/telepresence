package state

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/pkg/cache"
)

// The cluster suite cannot interleave name reuse with a finalizer deterministically.
func TestAbortInterceptGeneration(t *testing.T) {
	st := &State{backgroundCtx: t.Context(), intercepts: cache.NewMap[string, *Intercept](interceptEqual, time.Millisecond)}
	const id = "one:api"
	create := func() *Intercept {
		return st.NewInterceptInfo(id, &rpc.CreateInterceptRequest{
			Session:       &rpc.SessionInfo{SessionId: "one"},
			InterceptSpec: &rpc.InterceptSpec{Name: "api"},
		})
	}
	original, replacement := create(), create()
	require.NotEmpty(t, original.Generation)
	require.NotEqual(t, original.Generation, replacement.Generation)
	finalized := 0
	original.addFinalizer(func(context.Context, *rpc.InterceptInfo) error {
		finalized++
		st.intercepts.Store(id, replacement)
		return nil
	})
	st.intercepts.Store(id, original)
	st.UpdateIntercept(id, func(ic *Intercept) { ic.Disposition = rpc.InterceptDispositionType_ACTIVE })
	removed, err := st.AbortIntercept("one", "api", "")
	require.False(t, removed)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	removed, err = st.AbortIntercept("one", "api", original.Generation)
	require.NoError(t, err)
	require.True(t, removed)
	removed, err = st.AbortIntercept("one", "api", original.Generation)
	require.False(t, removed)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	got, ok := st.GetIntercept(id)
	require.True(t, ok)
	require.Same(t, replacement, got)
	require.Equal(t, 1, finalized)
	removed, err = st.AbortIntercept("one", "api", replacement.Generation)
	require.NoError(t, err)
	require.True(t, removed)
	removed, err = st.AbortIntercept("one", "api", replacement.Generation)
	require.NoError(t, err)
	require.False(t, removed)
}

func TestAbortInterceptChildReuse(t *testing.T) {
	st := &State{backgroundCtx: t.Context(), intercepts: cache.NewMap[string, *Intercept](interceptEqual, time.Millisecond)}
	const id = "one:api-8080-tcp"
	req := &rpc.CreateInterceptRequest{
		Session:       &rpc.SessionInfo{SessionId: "one"},
		InterceptSpec: &rpc.InterceptSpec{Name: "api-8080-tcp"},
	}
	first := st.NewInterceptInfo(id, req)
	replacement := st.NewInterceptInfo(id, req)
	st.intercepts.Store(id, replacement)
	require.NoError(t, st.childFinalizer(first)(t.Context(), nil))
	got, ok := st.GetIntercept(id)
	require.True(t, ok)
	require.Same(t, replacement, got)
	require.NoError(t, st.childFinalizer(replacement)(t.Context(), nil))
	_, ok = st.GetIntercept(id)
	require.False(t, ok)
}
