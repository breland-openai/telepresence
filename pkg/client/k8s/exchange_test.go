package k8s

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	empty "google.golang.org/protobuf/types/known/emptypb"
	"k8s.io/client-go/rest"

	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/auth"
)

type exchangeManager struct {
	manager.UnimplementedManagerServer
}

func (*exchangeManager) Version(context.Context, *empty.Empty) (*manager.VersionInfo2, error) {
	return &manager.VersionInfo2{AuthSupported: true}, nil
}

func TestExchangeHandshake(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	t.Setenv("TELEPRESENCE_TOKEN_EXCHANGE_KEYS", `{"first":"`+base64.StdEncoding.EncodeToString(pub)+`"}`)
	t.Setenv("TELEPRESENCE_TOKEN_EXCHANGE_ISSUER", "proxy")
	t.Setenv("TELEPRESENCE_TOKEN_EXCHANGE_AUDIENCE", "telepresence:test")
	interceptor := auth.NewInterceptor(nil, auth.ModePermissive)
	require.NoError(t, interceptor.ConfigureClientExchange())
	var requests atomic.Int32
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/clusters/test/telepresence/token", r.URL.Path)
		assert.Equal(t, "Bearer original", r.Header.Get("Authorization"))
		assert.Zero(t, r.ContentLength)
		now := time.Now().Unix()
		// Large group lists must survive the actual gRPC metadata transport.
		groups := strings.Repeat(`"example-group",`, 800) + `"last"`
		claims := fmt.Sprintf(`{"iss":"proxy","aud":"telepresence:test","sub":"aad:sp:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
 "uid":"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb","groups":[%s],"iat":%d,"exp":%d}`, groups, now, now+240)
		enc := base64.RawURLEncoding.EncodeToString
		signing := enc([]byte(`{"alg":"EdDSA","typ":"JWT","kid":"first"}`)) + "." + enc([]byte(claims))
		fmt.Fprintf(w, `{"token":"tpd1.%s.%s","expires_at":%d}`, signing, enc(ed25519.Sign(key, []byte(signing))), now+240)
	}))
	defer proxy.Close()
	kc := &Kubeconfig{RestConfig: &rest.Config{Host: proxy.URL + "/clusters/test", BearerToken: "original"}}
	cfg := exchangeConfig{endpoint: kc.RestConfig.Host + "/telepresence/token", namespace: "manager"}
	creds, err := cfg.credentials(kc, "manager")
	require.NoError(t, err)
	creds.client.Transport = proxy.Client().Transport
	dial := func(server *grpc.Server) manager.ManagerClient {
		lis := bufconn.Listen(1 << 20)
		manager.RegisterManagerServer(server, &exchangeManager{})
		go func() { _ = server.Serve(lis) }()
		t.Cleanup(server.Stop)
		conn, err := grpc.NewClient("passthrough:///test", grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(creds), grpc.WithChainUnaryInterceptor(requireExchange))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return manager.NewManagerClient(conn)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	rpc := dial(grpc.NewServer(grpc.UnaryInterceptor(interceptor.Unary())))
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() { _, callErr := rpc.Version(ctx, &empty.Empty{}); assert.NoError(t, callErr) })
	}
	wg.Wait()
	require.EqualValues(t, 1, requests.Load())
	require.Equal(t, "original", kc.RestConfig.BearerToken)
	creds.mu.Lock()
	creds.cached.Expires = time.Now().Unix() + 10
	creds.mu.Unlock()
	_, err = rpc.Version(ctx, &empty.Empty{})
	require.NoError(t, err)
	require.EqualValues(t, 2, requests.Load())
	_, err = dial(grpc.NewServer()).Version(ctx, &empty.Empty{})
	require.ErrorContains(t, err, "did not verify")
}

func TestExchangeFailClosed(t *testing.T) {
	var hits atomic.Int32
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "/redirect", http.StatusTemporaryRedirect)
	}))
	defer proxy.Close()
	kc := &Kubeconfig{RestConfig: &rest.Config{Host: proxy.URL + "/clusters/test", BearerToken: "original"}}
	cfg := exchangeConfig{endpoint: kc.RestConfig.Host + "/telepresence/token", namespace: "manager"}
	_, err := cfg.credentials(kc, "other")
	require.Error(t, err)
	creds, err := cfg.credentials(kc, "manager")
	require.NoError(t, err)
	creds.client.Transport = proxy.Client().Transport
	md, err := creds.GetRequestMetadata(t.Context())
	require.ErrorIs(t, err, errExchange)
	require.Nil(t, md)
	require.EqualValues(t, 1, hits.Load())
	require.True(t, cfg.enabled(kc))
	require.False(t, exchangeConfig{}.enabled(kc))
	kc.RestConfig.Host = proxy.URL + "/clusters/other"
	require.False(t, cfg.enabled(kc))
	_, err = cfg.credentials(kc, "manager")
	require.Error(t, err)
}
