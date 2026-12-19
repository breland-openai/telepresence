package portforward

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/telepresenceio/telepresence/v2/pkg/client"
)

// An API server cannot reliably return two independently chosen errors
// for WebSocket and SPDY. Exercise both real upgrade paths on loopback.
func TestAgentUpgradeEvidence(t *testing.T) {
	const missing = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","message":"pods \"echo\" not found","code":404,"details":{"name":"echo","kind":"pods"}}`
	const denied = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","message":"pods \"echo\" is forbidden: denied","code":403}`
	wrongKind := strings.Replace(missing, `"kind":"pods"`, `"kind":"services"`, 1)
	wrongName := strings.Replace(missing, `"name":"echo"`, `"name":"other"`, 1)
	for _, tc := range []struct {
		name                    string
		getCode                 int
		get                     string
		postCode                int
		post                    string
		force, manager, missing bool
	}{
		{"mixed", 404, missing, 403, "", false, false, true},
		{"both missing", 404, missing, 404, missing, false, false, true},
		{"manager", 404, missing, 403, "", false, true, false},
		{"explicit SPDY", 404, missing, 403, "", true, false, false},
		{"explicit SPDY missing", 404, "", 404, missing, true, false, true},
		{"generic", 404, "not found", 403, "", false, false, false},
		{"other kind", 404, wrongKind, 403, "", false, false, false},
		{"other name", 404, wrongName, 403, "", false, false, false},
		{"other SPDY kind", 404, "", 404, wrongKind, true, false, false},
		{"forbidden", 403, denied, 403, denied, false, false, false},
		{"fallback forbidden", 404, missing, 403, denied, false, false, false},
		{"gateway timeout", 404, missing, 504, "", false, false, false},
		{"gateway first", 504, "", 403, "", false, false, false},
		{"fallback succeeds", 404, missing, 101, "", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets, posts atomic.Int32
			var success http.Handler
			if tc.postCode == 101 {
				backend := startPortForwardServer(t, nil)
				defer backend.Close()
				success = backend.Config.Handler
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					gets.Add(1)
					w.WriteHeader(tc.getCode)
					_, _ = w.Write([]byte(tc.get))
					return
				}
				posts.Add(1)
				if success != nil {
					success.ServeHTTP(w, r)
					return
				}
				w.WriteHeader(tc.postCode)
				_, _ = w.Write([]byte(tc.post))
			}))
			defer srv.Close()
			cfg := client.GetDefaultConfig()
			cfg.Cluster().ForceSPDY = tc.force
			ctx := client.WithConfig(t.Context(), cfg)
			pc, err := newPodDialer(ctx, "uid", &config{restConfig: &rest.Config{Host: srv.URL}, agent: !tc.manager}, "echo", "default")
			if success != nil {
				require.NoError(t, err)
				_ = pc.streamConn.Close()
			} else {
				require.Error(t, err)
			}
			var marker *MissingPodError
			if tc.missing {
				require.ErrorAs(t, err, &marker)
			} else {
				require.NotErrorAs(t, err, &marker)
			}
			if tc.post == denied {
				require.ErrorContains(t, err, "forbidden: denied")
			}
			if tc.force {
				require.Zero(t, gets.Load())
			} else {
				require.EqualValues(t, 1, gets.Load())
			}
			require.EqualValues(t, 1, posts.Load())
		})
	}
}
