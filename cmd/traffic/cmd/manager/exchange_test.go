package manager

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/auth"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/state"
)

func TestClientExchange(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	t.Setenv("TELEPRESENCE_TOKEN_EXCHANGE_KEYS", `{"a":"`+base64.StdEncoding.EncodeToString(pub)+`"}`)
	t.Setenv("TELEPRESENCE_TOKEN_EXCHANGE_ISSUER", "issuer")
	t.Setenv("TELEPRESENCE_TOKEN_EXCHANGE_AUDIENCE", "cluster-one")
	// No reviewer: a failed verification must never fall back to TokenReview.
	i := auth.NewInterceptor(nil, auth.ModePermissive)
	require.NoError(t, i.ConfigureClientExchange())
	now := time.Now().Unix()
	uid := uuid.NewString()
	sub := "aad:sp:" + uuid.NewString() + ":" + uid
	mint := func(overrides map[string]any) string {
		claims := map[string]any{"iss": "issuer", "aud": "cluster-one", "sub": sub, "uid": uid, "groups": []string{"developers"}, "iat": now, "exp": now + 300}
		for k, v := range overrides {
			claims[k] = v
		}
		body, err := json.Marshal(claims)
		require.NoError(t, err)
		enc := base64.RawURLEncoding.EncodeToString
		signed := enc([]byte(`{"typ":"JWT","kid":"a","alg":"EdDSA"}`)) + "." + enc(body)
		return "tpd1." + signed + "." + enc(ed25519.Sign(key, []byte(signed)))
	}
	invoke := func(method, token string) (context.Context, error) {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token))
		var result context.Context
		_, err := i.Unary()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) { result = ctx; return nil, nil })
		return result, err
	}
	good := mint(nil)
	ctx, err := invoke(rpc.Manager_ArriveAsClient_FullMethodName, good)
	require.NoError(t, err)
	p := auth.PrincipalFrom(ctx)
	require.True(t, p.Exchanged())
	require.Equal(t, sub, p.Username)
	require.Equal(t, uid, p.UID)
	require.Equal(t, []string{"developers"}, p.Groups)
	require.False(t, p.ManagerAudience)
	require.Empty(t, p.PodUID)
	client := &state.ClientSession{}
	client.SetPrincipal(p)
	rotated, err := invoke(rpc.Manager_Remain_FullMethodName, mint(map[string]any{"exp": now + 240}))
	require.NoError(t, err)
	require.NoError(t, state.ClientOwnershipError(rotated, "session", client))
	other, err := invoke(rpc.Manager_Remain_FullMethodName, mint(map[string]any{"sub": "aad:sp:" + uuid.NewString() + ":" + uid}))
	require.NoError(t, err)
	require.Equal(t, codes.PermissionDenied, status.Code(state.ClientOwnershipError(other, "session", client)))
	svc := &service{authMode: auth.ModePermissive}
	require.Equal(t, codes.PermissionDenied, status.Code(svc.requireAgentAudience(ctx)))
	denied := status.Error(codes.PermissionDenied, "denied")
	require.ErrorIs(t, svc.authorized(ctx, "connect", func(*auth.Principal) error { return denied }), denied)
	for _, method := range []string{
		rpc.Manager_ArriveAsAgent_FullMethodName, rpc.Manager_ReconnectAgent_FullMethodName, rpc.Manager_WatchInterceptRoutes_FullMethodName,
		rpc.Manager_WatchQuicBackends_FullMethodName, rpc.Manager_GetQuicAgentCert_FullMethodName, rpc.Manager_ReviewIntercept_FullMethodName,
	} {
		_, err = invoke(method, good)
		require.Equal(t, codes.Unauthenticated, status.Code(err), method)
	}
	for _, invalid := range []string{
		mint(map[string]any{"iss": "other"}), mint(map[string]any{"aud": "cluster-two"}), mint(map[string]any{"iat": now - 100, "exp": now}),
		mint(map[string]any{"exp": now + 301}), mint(map[string]any{"uid": uuid.NewString()}), mint(map[string]any{"groups": []string{"system:masters"}}),
		mint(map[string]any{"pod": "unexpected"}), good + "a", "tpd1.invalid",
	} {
		_, err = invoke(rpc.Manager_ArriveAsClient_FullMethodName, invalid)
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	}
}
