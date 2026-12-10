package k8s

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"k8s.io/client-go/transport"

	"github.com/telepresenceio/telepresence/rpc/v2/manager"
)

type exchangeConfig struct {
	endpoint, namespace string
}

// Capture trusted process settings before connect requests can update the environment.
//
//nolint:gochecknoglobals // immutable startup configuration
var startupExchange = machineExchange(exchangeConfig{endpoint: os.Getenv("TELEPRESENCE_TOKEN_EXCHANGE_URL"), namespace: os.Getenv("TELEPRESENCE_TOKEN_EXCHANGE_NAMESPACE")})

func (cfg exchangeConfig) enabled(kc *Kubeconfig) bool {
	if cfg.endpoint == "" && cfg.namespace == "" {
		return false
	}
	// Invalid or incomplete startup config must not quietly downgrade.
	if kc == nil || kc.RestConfig == nil || cfg.namespace == "" || !strings.HasSuffix(cfg.endpoint, "/telepresence/token") {
		return true
	}
	return cfg.endpoint == strings.TrimSuffix(kc.RestConfig.Host, "/")+"/telepresence/token"
}

// ExchangeRequired reports whether this connection must use client exchange.
func (kf *Kubeconfig) ExchangeRequired() bool { return startupExchange.enabled(kf) }

// ExchangeRequiredFlag is a fail-closed protocol marker, never a credential
// or URL. Older root daemons reject unknown flags instead of downgrading.
const ExchangeRequiredFlag = "telepresence-require-token-exchange"

func (cfg exchangeConfig) credentials(kc *Kubeconfig, namespace string) (*exchangeCredentials, error) {
	if kc == nil || kc.RestConfig == nil || cfg.namespace == "" || cfg.namespace != namespace {
		return nil, errors.New("client exchange requires a pinned manager namespace")
	}
	rc := kc.RestConfig
	u, err := url.Parse(cfg.endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" ||
		rc.Insecure || rc.Impersonate.UserName != "" || cfg.endpoint != strings.TrimSuffix(rc.Host, "/")+"/telepresence/token" {
		return nil, errors.New("client exchange requires the configured HTTPS Kubernetes proxy and cluster")
	}
	parts := strings.Split(u.Path, "/")
	if len(parts) != 5 || parts[1] != "clusters" || parts[2] == "" || parts[2] == "." || parts[2] == ".." || parts[3] != "telepresence" || parts[4] != "token" {
		return nil, errors.New("invalid client exchange endpoint")
	}
	source := newManagerTokenSource(kc)
	// client-go may initialize BearerToken from BearerTokenFile. Read the
	// rotating source rather than keeping the initial value indefinitely.
	if rc.BearerTokenFile != "" {
		source = &oauth2TokenSource{ts: transport.NewCachedFileTokenSource(rc.BearerTokenFile)}
	}
	if source == nil {
		return nil, errors.New("client exchange requires a proxy bearer credential")
	}
	return &exchangeCredentials{endpoint: cfg.endpoint, source: source, client: &http.Client{
		Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

type exchangeResult struct {
	Token   string `json:"token"`
	Expires int64  `json:"expires_at"`
}

type exchangeCredentials struct {
	endpoint   string
	source     managerTokenSource
	client     *http.Client
	mu         sync.Mutex
	cached     exchangeResult
	pending    chan struct{}
	retryAfter time.Time
}

var errExchange = errors.New("traffic-manager credential exchange failed")

// RequireTransportSecurity is false only for the existing Kubernetes
// port-forward. The independent exchange request always uses HTTPS.
func (*exchangeCredentials) RequireTransportSecurity() bool { return false }

// GetRequestMetadata never falls back to anonymous, x509, or proxy credentials.
func (c *exchangeCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if time.Now().Unix()+15 < c.cached.Expires {
			token := c.cached.Token
			c.mu.Unlock()
			return map[string]string{"authorization": "Bearer " + token}, nil
		}
		if ch := c.pending; ch != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ch:
				continue
			}
		}
		if time.Now().Before(c.retryAfter) {
			c.mu.Unlock()
			return nil, errExchange
		}
		c.pending = make(chan struct{})
		c.mu.Unlock()
		result, err := c.exchange(ctx)
		c.mu.Lock()
		if err == nil {
			c.cached = result
		} else if ctx.Err() == nil {
			c.retryAfter = time.Now().Add(time.Second)
		}
		close(c.pending)
		c.pending = nil
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

func (c *exchangeCredentials) exchange(ctx context.Context) (exchangeResult, error) {
	var empty exchangeResult
	token, err := c.source.Token(ctx)
	if err != nil || token == "" {
		return empty, errExchange
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, nil)
	if err != nil {
		return empty, errExchange
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.client.Do(req)
	if err != nil {
		return empty, errExchange
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return empty, errExchange
	}
	const maxToken = 128 << 10
	const maxResponse = maxToken + 1024
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	var result exchangeResult
	if err != nil || len(raw) > maxResponse || json.Unmarshal(raw, &result, json.RejectUnknownMembers(true)) != nil {
		return empty, errExchange
	}
	now := time.Now().Unix()
	if result.Expires <= now+15 || result.Expires > now+300 || !strings.HasPrefix(result.Token, "tpd1.") ||
		len(result.Token) > maxToken || strings.ContainsAny(result.Token, " \r\n\t") || result.Token == token {
		return empty, errExchange
	}
	return result, nil
}

// Require a positive acknowledgement: older permissive managers otherwise
// treat an unknown token as anonymous and appear to connect successfully.
func requireExchange(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if method != manager.Manager_Version_FullMethodName {
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	var header metadata.MD
	if err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Header(&header))...); err != nil {
		return err
	}
	if v := header.Get("tp-client-exchange"); len(v) != 1 || v[0] != "tpd1" {
		return errors.New("traffic-manager did not verify the exchanged credential")
	}
	return nil
}
