package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/token/cache"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/kubernetes"

	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
)

// ErrInvalidToken is returned by Authenticate when the Kubernetes API server rejects the bearer token.
var ErrInvalidToken = errors.New("invalid bearer token")

// errTooManyReviews is returned when review admission rejects a TokenReview.
// The token cache does not store errors, so the next call reviews afresh.
var errTooManyReviews = errors.New("too many authentication attempts")

const (
	podNameExtraKey = "authentication.kubernetes.io/pod-name"
	podUIDExtraKey  = "authentication.kubernetes.io/pod-uid"

	successCacheTTL = 2 * time.Minute
	failureCacheTTL = 10 * time.Second

	// A rejected client token can cost two TokenReviews on every retry.
	// Bound the delay after a transient status error to one minute.
	internalFailureCacheTTL = time.Minute

	// knownTokenTTL is how long an accepted token stays in the known set
	// after its last successful review.
	knownTokenTTL      = 5 * successCacheTTL
	knownTokenCapacity = 4096
)

// Authenticator validates bearer tokens using cached Kubernetes TokenReviews, or,
// first, a store of tokens minted by the x509 auth listener.
type Authenticator struct {
	token         authenticator.Token
	managerToken  authenticator.Token
	minted        *MintedTokens
	reviewer      *tokenReviewer
	metrics       *Metrics
	reviewMetrics *tokenReviewMetrics
}

// Option configures an Authenticator constructed by NewAuthenticator.
type Option func(*Authenticator)

// WithMintedTokens makes the Authenticator recognize tokens minted by the x509 auth
// listener, ahead of the TokenReview path.
func WithMintedTokens(m *MintedTokens) Option {
	return func(a *Authenticator) {
		a.minted = m
	}
}

// WithMetrics makes the Authenticator record cache hits, first/fallback TokenReview
// calls, invalid tokens, and API-server failures on m. Each listener uses its
// own Authenticator and metrics label.
func WithMetrics(m *Metrics) Option {
	return func(a *Authenticator) {
		a.metrics = m
	}
}

// InternalReviewLimits bounds TokenReviews from uncached internal credentials.
type InternalReviewLimits struct {
	QPS           float32       `env:"QPS"`
	Burst         int           `env:"BURST"`
	MaxConcurrent int           `env:"MAX_CONCURRENT"`
	MaxWaiting    int           `env:"MAX_WAITING"`
	MaxWait       time.Duration `env:"MAX_WAIT"`
}

// DefaultInternalReviewLimits returns the Traffic Manager startup defaults.
func DefaultInternalReviewLimits() InternalReviewLimits {
	return InternalReviewLimits{
		QPS: 100, Burst: 200, MaxConcurrent: 128, MaxWaiting: 200, MaxWait: time.Second,
	}
}

// WithReviewAdmission bounds TokenReviews from the external listener.
func WithReviewAdmission() Option {
	return func(a *Authenticator) {
		t := a.reviewer
		t.limiter = rate.NewLimiter(rate.Limit(externalAuthQPS), externalAuthBurst)
		t.sem = make(chan struct{}, externalMaxConcurrentAuth)
		t.knownLimiter = rate.NewLimiter(rate.Limit(externalAuthQPS), externalAuthBurst)
		t.knownSem = make(chan struct{}, externalMaxConcurrentAuth)
		t.known = &knownTokens{}
	}
}

// WithInternalReviewAdmission holds a slot through a credential's audience checks.
func WithInternalReviewAdmission(limits InternalReviewLimits) Option {
	return func(a *Authenticator) {
		t := a.reviewer
		t.limiter = rate.NewLimiter(rate.Limit(limits.QPS), limits.Burst)
		t.sem = make(chan struct{}, limits.MaxConcurrent)
		a.token = cache.New(t, false, successCacheTTL, internalFailureCacheTTL)
		t.waiters = make(chan struct{}, limits.MaxWaiting)
		t.maxWait = limits.MaxWait
		t.knownLimiter = rate.NewLimiter(rate.Limit(limits.QPS), limits.Burst)
		t.knownSem = make(chan struct{}, limits.MaxConcurrent)
		t.knownWaiters = make(chan struct{}, limits.MaxWaiting)
		t.known = &knownTokens{}
	}
}

// NewAuthenticator creates an Authenticator that validates tokens with the TokenReview API of ci.
func NewAuthenticator(ci kubernetes.Interface, opts ...Option) *Authenticator {
	reviewer := &tokenReviewer{client: ci}
	a := &Authenticator{
		managerToken:  cache.New(authenticator.TokenFunc(reviewer.authenticateManager), false, successCacheTTL, failureCacheTTL),
		reviewer:      reviewer,
		metrics:       unregisteredMetrics(),
		reviewMetrics: newTokenReviewMetrics(),
	}
	for _, opt := range opts {
		opt(a)
	}
	if a.token == nil {
		a.token = cache.New(reviewer, false, successCacheTTL, failureCacheTTL)
	}
	// The reviewer only needs metrics wired once opts (which may set a.metrics) have
	// all run.
	reviewer.metrics = a.metrics
	reviewer.reviewMetrics = a.reviewMetrics
	return a
}

// ForAgentRPC returns a separate token cache with a ten-second rejection
// lifetime. Each call shares the listener's reviewer, limits, and metrics.
func (a *Authenticator) ForAgentRPC() *Authenticator {
	agent := *a
	agent.token = cache.New(a.reviewer, false, successCacheTTL, failureCacheTTL)
	return &agent
}

// Authenticate validates a bearer token and returns the caller's Principal. A token
// minted by the x509 auth listener is recognized without a TokenReview call.
func (a *Authenticator) Authenticate(ctx context.Context, token string) (*Principal, error) {
	if a.minted != nil {
		if p, ok := a.minted.Lookup(token); ok {
			return p, nil
		}
	}
	return a.authenticateReviewed(ctx, token, a.token)
}

// AuthenticateManagerKubernetes validates only a Kubernetes-issued token for the
// traffic-manager audience. Its independent cache never reuses ordinary client
// authentication, which also accepts Kubernetes API-audience and x509-minted tokens.
func (a *Authenticator) AuthenticateManagerKubernetes(ctx context.Context, token string) (*Principal, error) {
	p, err := a.authenticateReviewed(ctx, token, a.managerToken)
	if err == nil && !p.ManagerAudience {
		return nil, ErrInvalidToken
	}
	return p, err
}

func (a *Authenticator) authenticateReviewed(ctx context.Context, token string, tokenCache authenticator.Token) (*Principal, error) {
	resp, ok, err := a.reviewCounted(ctx, token, tokenCache)
	if err != nil {
		return nil, fmt.Errorf("token review: %w", err)
	}
	if !ok {
		a.metrics.InvalidTokens.Inc()
		return nil, ErrInvalidToken
	}
	p := principalFromInfo(resp.User)
	p.ManagerAudience = slices.Contains(resp.Audiences, agentconfig.ManagerTokenAudience)
	return p, nil
}

// knownTokens is a bounded set of hashes of tokens that passed a review. An
// entry expires knownTokenTTL after its last successful review.
type knownTokens struct {
	mu      sync.Mutex
	expires map[[sha256.Size]byte]time.Time
}

func (k *knownTokens) has(hash [sha256.Size]byte) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	exp, ok := k.expires[hash]
	return ok && time.Now().Before(exp)
}

func (k *knownTokens) add(hash [sha256.Size]byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	if _, ok := k.expires[hash]; !ok && len(k.expires) >= knownTokenCapacity {
		var oldest [sha256.Size]byte
		var oldestExp time.Time
		for h, exp := range k.expires {
			if !now.Before(exp) {
				delete(k.expires, h)
			} else if oldestExp.IsZero() || exp.Before(oldestExp) {
				oldest, oldestExp = h, exp
			}
		}
		if len(k.expires) >= knownTokenCapacity {
			delete(k.expires, oldest)
		}
	}
	if k.expires == nil {
		k.expires = make(map[[sha256.Size]byte]time.Time)
	}
	k.expires[hash] = now.Add(knownTokenTTL)
}

func (k *knownTokens) remove(hash [sha256.Size]byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.expires, hash)
}

// reviewCounted authenticates the token, counting a cache hit when the call completed
// without a new TokenReview. Concurrent calls can mask a hit, so the metric is a
// proportional signal, not an exact count.
func (a *Authenticator) reviewCounted(reviewCtx context.Context, token string, tokenCache authenticator.Token) (*authenticator.Response, bool, error) {
	before := a.reviewer.calls.Load()
	resp, ok, err := tokenCache.AuthenticateToken(reviewCtx, token)
	if a.reviewer.calls.Load() == before {
		a.metrics.CacheHits.Inc()
	}
	return resp, ok, err
}

func principalFromInfo(info user.Info) *Principal {
	p := &Principal{
		Username: info.GetName(),
		UID:      info.GetUID(),
		Groups:   info.GetGroups(),
	}
	extra := info.GetExtra()
	if len(extra) > 0 {
		p.Extra = extra
	}
	if v := extra[podNameExtraKey]; len(v) > 0 {
		p.PodName = v[0]
	}
	if v := extra[podUIDExtraKey]; len(v) > 0 {
		p.PodUID = v[0]
	}
	return p
}

// tokenReviewer implements authenticator.Token by delegating to the Kubernetes TokenReview API.
type tokenReviewer struct {
	client kubernetes.Interface
	// metrics is set by NewAuthenticator once its options have run; it is
	// never nil.
	metrics       *Metrics
	reviewMetrics *tokenReviewMetrics
	// calls counts AuthenticateToken invocations -- i.e. cache misses.
	calls atomic.Uint64
	// The external listener holds a slot per review. The internal listener
	// holds it for a credential's sequential audience checks.
	limiter      *rate.Limiter
	sem          chan struct{}
	waiters      chan struct{} // non-nil for the internal listener
	knownLimiter *rate.Limiter
	knownSem     chan struct{}
	knownWaiters chan struct{}
	known        *knownTokens
	maxWait      time.Duration
}

func (t *tokenReviewer) AuthenticateToken(ctx context.Context, token string) (*authenticator.Response, bool, error) {
	return t.authenticate(ctx, token, false)
}

func (t *tokenReviewer) authenticateManager(ctx context.Context, token string) (*authenticator.Response, bool, error) {
	return t.authenticate(ctx, token, true)
}

func (t *tokenReviewer) authenticate(ctx context.Context, token string, managerOnly bool) (*authenticator.Response, bool, error) {
	t.calls.Add(1)
	limiter, slots, waiters := t.limiter, t.sem, t.waiters
	if t.known != nil && t.known.has(sha256.Sum256([]byte(token))) {
		limiter, slots, waiters = t.knownLimiter, t.knownSem, t.knownWaiters
	}
	if waiters != nil {
		if err := acquireInternalVerification(ctx, slots, waiters, t.maxWait); err != nil {
			if errors.Is(err, errTooManyReviews) {
				t.metrics.RateLimited.Inc()
			}
			return nil, false, err
		}
		// Keep this slot through the fallback so a new miss cannot crowd
		// out a credential whose manager-audience check already ran.
		defer func() { <-slots }()
	}
	resp, ok, err := t.review(ctx, token, []string{agentconfig.ManagerTokenAudience}, "manager", limiter, slots, waiters != nil)
	if managerOnly || err != nil || ok {
		return resp, ok, err
	}
	// API-audience client credentials share one cached decision with the manager-audience attempt.
	auds, _ := authenticator.AudiencesFrom(ctx)
	return t.review(ctx, token, auds, "api", limiter, slots, waiters != nil)
}

func (t *tokenReviewer) review(
	ctx context.Context, token string, audiences []string, audienceLabel string,
	limiter *rate.Limiter, slots chan struct{}, internal bool,
) (*authenticator.Response, bool, error) {
	if internal {
		// Every HTTP review, including an audience fallback, pays for a
		// rate token. Only active credential checks can wait here.
		if err := limiter.Wait(ctx); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, false, ctxErr
			}
			t.metrics.RateLimited.Inc()
			return nil, false, errTooManyReviews
		}
	} else if limiter != nil {
		if !limiter.Allow() {
			t.metrics.RateLimited.Inc()
			return nil, false, errTooManyReviews
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			t.metrics.RateLimited.Inc()
			return nil, false, errTooManyReviews
		}
	}
	review := &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: audiences},
	}
	start := time.Now()
	result, err := t.client.AuthenticationV1().TokenReviews().Create(ctx, review, metav1.CreateOptions{})
	if audienceLabel == "manager" {
		t.metrics.FirstReviews.Inc()
	} else {
		t.metrics.FallbackReviews.Inc()
	}
	if err != nil {
		t.metrics.APIFailures.Inc()
	}
	outcome := "error"
	if err == nil {
		outcome = "rejected"
		if result.Status.Authenticated {
			outcome = "authenticated"
		}
	}
	t.reviewMetrics.observe(audienceLabel, outcome, time.Since(start))
	if err != nil {
		return nil, false, err
	}
	status := result.Status
	hash := sha256.Sum256([]byte(token))
	if !status.Authenticated {
		// A review scoped to an audience can fail for a token that is valid
		// for the API server's own audience.
		if t.known != nil && audienceLabel == "api" {
			t.known.remove(hash)
		}
		return nil, false, nil
	}
	if t.known != nil {
		t.known.add(hash)
	}
	extra := make(map[string][]string, len(status.User.Extra))
	for k, v := range status.User.Extra {
		extra[k] = v
	}
	resp := &authenticator.Response{
		User: &user.DefaultInfo{
			Name:   status.User.Username,
			UID:    status.User.UID,
			Groups: status.User.Groups,
			Extra:  extra,
		},
		Audiences: status.Audiences,
	}
	return resp, true, nil
}

// acquireInternalVerification bounds both active cache misses and the
// backlog waiting to start. Each active miss sends at most one TokenReview
// at a time, including when a second audience must be checked.
func acquireInternalVerification(ctx context.Context, slots, waiters chan struct{}, maxWait time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case slots <- struct{}{}:
		return nil
	default:
	}
	select {
	case waiters <- struct{}{}:
		defer func() { <-waiters }()
	default:
		return errTooManyReviews
	}
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	select {
	case slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errTooManyReviews
	}
}
