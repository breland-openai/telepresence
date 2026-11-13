package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	authnv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
)

// This file covers ExternalInterceptor (external.go): the admission controls that must
// run before a bearer token can trigger a TokenReview (concurrency cap, QPS/burst
// limiter, oversized-metadata rejection), and the transport-principal credential rules
// (both-presented rejection, stale CA generation, expired certificate).

func externalCtxWithBearer(token string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(authorizationHeader, bearerPrefix+token))
}

func externalCtxWithTransportPrincipal(tp *TransportPrincipal) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{AuthInfo: &externalAuthInfo{TransportPrincipal: tp}})
}

func TestExternalInterceptor_BothCredentialsRejected(t *testing.T) {
	ci := fake.NewClientset()
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		return &authnv1.TokenReviewStatus{Authenticated: true, User: authnv1.UserInfo{Username: "u", UID: "1"}}
	})
	ext := NewExternalInterceptor(NewInterceptor(NewAuthenticator(ci), ModeEnforcing), nil, nil)

	ctx := externalCtxWithBearer("good")
	ctx = peer.NewContext(ctx, &peer.Peer{AuthInfo: &externalAuthInfo{
		TransportPrincipal: &TransportPrincipal{Principal: &Principal{Username: "cert-user"}, NotAfter: time.Now().Add(time.Hour)},
	}})

	_, err := ext.authenticate(ctx, "/telepresence.manager.Manager/Connect")
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Contains(t, err.Error(), "present exactly one")
}

func TestReviewAdmission_RateLimit_ResourceExhausted(t *testing.T) {
	ci := fake.NewClientset()
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		return &authnv1.TokenReviewStatus{Authenticated: false}
	})
	a := NewAuthenticator(ci, WithReviewAdmission())
	// A burst of exactly two, with no refill, isolates the limiter from real
	// time: the first bad token consumes both (audience probe + fallback).
	a.reviewer.limiter = rate.NewLimiter(0, 2)
	ext := NewExternalInterceptor(NewInterceptor(a, ModeEnforcing), nil, nil)

	_, err1 := ext.authenticate(externalCtxWithBearer("bad-1"), "/m")
	require.Error(t, err1)
	assert.Equal(t, codes.Unauthenticated, status.Code(err1), "the first call's reviews consume the budget")

	_, err2 := ext.authenticate(externalCtxWithBearer("bad-2"), "/m")
	require.Error(t, err2)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err2), "the second call's review must be rejected by admission")
}

func TestReviewAdmission_ConcurrencyCap_ResourceExhausted(t *testing.T) {
	ci := fake.NewClientset()
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		return &authnv1.TokenReviewStatus{Authenticated: false}
	})
	a := NewAuthenticator(ci, WithReviewAdmission())
	a.reviewer.sem = make(chan struct{}, 1)
	a.reviewer.sem <- struct{}{} // occupy the only slot, as a concurrent review would.
	ext := NewExternalInterceptor(NewInterceptor(a, ModeEnforcing), nil, nil)

	_, err := ext.authenticate(externalCtxWithBearer("any"), "/m")
	require.Error(t, err)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
}

func TestReviewAdmission_InternalMode(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mode        Mode
		method      string
		wantCode    codes.Code
		unavailable bool
	}{
		{name: "permissive", mode: ModePermissive, method: "/m", wantCode: codes.OK, unavailable: true},
		{name: "enforcing", mode: ModeEnforcing, method: "/m", wantCode: codes.ResourceExhausted},
		{name: "permissive routing observer", mode: ModePermissive, method: watchInterceptRoutesMethod, wantCode: codes.ResourceExhausted},
		{name: "disabled routing observer", mode: ModeDisabled, method: watchInterceptRoutesMethod, wantCode: codes.ResourceExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := NewAuthenticator(fake.NewClientset(), WithInternalReviewAdmission(DefaultInternalReviewLimits()))
			a.reviewer.limiter = rate.NewLimiter(0, 0)
			i := NewInterceptor(a, tc.mode)

			ctx, err := i.authenticate(externalCtxWithBearer("token"), tc.method)
			assert.Equal(t, tc.wantCode, status.Code(err))
			assert.Equal(t, tc.unavailable, AuthUnavailable(ctx))
			assert.Nil(t, PrincipalFrom(ctx))
		})
	}
}

func TestInternalReviewAdmissionWaitsForCapacity(t *testing.T) {
	ci := fake.NewClientset()
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		return &authnv1.TokenReviewStatus{Authenticated: true, User: authnv1.UserInfo{Username: "test-user"}}
	})
	a := NewAuthenticator(ci, WithInternalReviewAdmission(DefaultInternalReviewLimits()))
	r := a.reviewer
	r.sem = make(chan struct{}, 1)
	r.sem <- struct{}{}
	done := make(chan error, 1)
	go func() {
		_, err := a.Authenticate(t.Context(), "valid")
		done <- err
	}()
	require.Eventually(t, func() bool { return len(r.waiters) == 1 }, time.Second, time.Millisecond)
	require.Empty(t, ci.Actions())
	<-r.sem
	require.NoError(t, <-done)
	require.Len(t, ci.Actions(), 1)
	require.Empty(t, r.sem)
	require.Empty(t, r.waiters)
}

func TestInternalReviewAdmissionReleasesWaiters(t *testing.T) {
	r := NewAuthenticator(fake.NewClientset(), WithInternalReviewAdmission(DefaultInternalReviewLimits())).reviewer
	r.sem = make(chan struct{}, 1)
	r.waiters = make(chan struct{}, 1)
	r.sem <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- acquireInternalVerification(ctx, r.sem, r.waiters, r.maxWait) }()
	require.Eventually(t, func() bool { return len(r.waiters) == 1 }, time.Second, time.Millisecond)
	require.ErrorIs(t, acquireInternalVerification(t.Context(), r.sem, r.waiters, r.maxWait), errTooManyReviews)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Empty(t, r.waiters)
	<-r.sem
}

func TestInternalReviewAdmissionBoundsWaitingTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := InternalReviewLimits{QPS: 15, Burst: 20, MaxConcurrent: 1, MaxWaiting: 2, MaxWait: 250 * time.Millisecond}
		r := NewAuthenticator(fake.NewClientset(), WithInternalReviewAdmission(limits)).reviewer
		r.sem <- struct{}{}
		start := time.Now()
		require.ErrorIs(t, acquireInternalVerification(t.Context(), r.sem, r.waiters, r.maxWait), errTooManyReviews)
		require.Equal(t, limits.MaxWait, time.Since(start))
		require.Empty(t, r.waiters)
		<-r.sem
	})
}

func TestInternalReviewAdmissionReleasesActiveSlotOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ci := fake.NewClientset()
		r := NewAuthenticator(ci, WithInternalReviewAdmission(DefaultInternalReviewLimits())).reviewer
		r.limiter = rate.NewLimiter(rate.Every(time.Second), 1)
		require.True(t, r.limiter.Allow())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := r.AuthenticateToken(ctx, "token")
			done <- err
		}()
		synctest.Wait()
		require.Len(t, r.sem, 1)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Empty(t, ci.Actions())
		require.Empty(t, r.sem)
	})
}

func TestInternalReviewAdmissionFinishesBothAudiences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ci := fake.NewClientset()
		k8sapi.InstallFakeTokenReviews(ci, func(_ string, audiences []string) *authnv1.TokenReviewStatus {
			return &authnv1.TokenReviewStatus{Authenticated: len(audiences) == 0, User: authnv1.UserInfo{Username: "test-user"}}
		})
		a := NewAuthenticator(ci, WithInternalReviewAdmission(DefaultInternalReviewLimits()))
		a.reviewer.sem = make(chan struct{}, 1)
		const interval = 400 * time.Millisecond
		a.reviewer.limiter = rate.NewLimiter(rate.Every(interval), 1)
		require.True(t, a.reviewer.limiter.Allow())
		start := time.Now()
		done := make(chan error, 1)
		go func() { _, err := a.Authenticate(t.Context(), "api-only"); done <- err }()
		synctest.Wait()
		require.Len(t, a.reviewer.sem, 1)
		require.Empty(t, ci.Actions())
		time.Sleep(interval)
		synctest.Wait()
		require.Len(t, ci.Actions(), 1)
		require.Len(t, a.reviewer.sem, 1, "the same credential owns its slot during the fallback")
		require.NoError(t, <-done)
		require.Equal(t, 2*interval, time.Since(start))
		require.Len(t, ci.Actions(), 2)
		require.Empty(t, a.reviewer.sem)
	})
}

func TestReviewAdmission_CachedTokenUnthrottled(t *testing.T) {
	ci := fake.NewClientset()
	k8sapi.InstallFakeTokenReviews(ci, func(token string, audiences []string) *authnv1.TokenReviewStatus {
		if token == "good" && len(audiences) == 0 {
			return &authnv1.TokenReviewStatus{Authenticated: true, User: authnv1.UserInfo{Username: "alice", UID: "u1"}}
		}
		return &authnv1.TokenReviewStatus{Authenticated: false}
	})
	a := NewAuthenticator(ci, WithReviewAdmission())
	// The first call's audience probe and fallback consume the whole budget.
	a.reviewer.limiter = rate.NewLimiter(0, 2)
	ext := NewExternalInterceptor(NewInterceptor(a, ModeEnforcing), nil, nil)

	for i := 0; i < 50; i++ {
		ctx, err := ext.authenticate(externalCtxWithBearer("good"), "/m")
		require.NoError(t, err)
		require.NotNil(t, PrincipalFrom(ctx))
	}
}

func TestExternalInterceptor_OversizedMetadata(t *testing.T) {
	ci := fake.NewClientset()
	var calls atomic.Int32
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		calls.Add(1)
		return &authnv1.TokenReviewStatus{Authenticated: false}
	})
	ext := NewExternalInterceptor(NewInterceptor(NewAuthenticator(ci), ModeEnforcing), nil, nil)

	huge := strings.Repeat("a", externalMaxAuthMetadataLen+1)
	_, err := ext.authenticate(externalCtxWithBearer(huge), "/m")
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Equal(t, int32(0), calls.Load(), "an oversized authorization value must never reach TokenReview")
}

func TestExternalInterceptor_TransportPrincipal_ExpiredCertificate(t *testing.T) {
	ext := NewExternalInterceptor(NewInterceptor(NewAuthenticator(fake.NewClientset()), ModeEnforcing), nil, nil)
	tp := &TransportPrincipal{
		Principal: &Principal{Username: "cert-user"},
		NotAfter:  time.Now().Add(-time.Minute),
	}
	_, err := ext.authenticate(externalCtxWithTransportPrincipal(tp), "/m")
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Contains(t, err.Error(), "expired")
}

func TestExternalInterceptor_TransportPrincipal_StaleCAGeneration(t *testing.T) {
	ci := fake.NewClientset(configMapWithData(generateCAPEM(t, "ca-1")))
	pool := NewClientCAPool(context.Background(), ci)
	_, gen1 := pool.Snapshot()

	_, err := ci.CoreV1().ConfigMaps(clientCAConfigMapNamespace).Update(
		context.Background(), configMapWithData(generateCAPEM(t, "ca-2")), metav1.UpdateOptions{})
	require.NoError(t, err)
	pool.reload(context.Background())
	_, gen2 := pool.Snapshot()
	require.NotEqual(t, gen1, gen2)

	ext := NewExternalInterceptor(NewInterceptor(NewAuthenticator(fake.NewClientset()), ModeEnforcing), pool, nil)
	tp := &TransportPrincipal{
		Principal:    &Principal{Username: "cert-user"},
		CAGeneration: gen1,
		NotAfter:     time.Now().Add(time.Hour),
	}
	_, err = ext.authenticate(externalCtxWithTransportPrincipal(tp), "/m")
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Contains(t, err.Error(), "superseded")
}

func TestExternalInterceptor_TransportPrincipal_CurrentGenerationSucceeds(t *testing.T) {
	ci := fake.NewClientset(configMapWithData(generateCAPEM(t, "ca-1")))
	pool := NewClientCAPool(context.Background(), ci)
	_, gen := pool.Snapshot()

	ext := NewExternalInterceptor(NewInterceptor(NewAuthenticator(fake.NewClientset()), ModeEnforcing), pool, nil)
	tp := &TransportPrincipal{
		Principal:    &Principal{Username: "cert-user", UID: "u1"},
		CAGeneration: gen,
		NotAfter:     time.Now().Add(time.Hour),
	}
	newCtx, err := ext.authenticate(externalCtxWithTransportPrincipal(tp), "/m")
	require.NoError(t, err)
	p := PrincipalFrom(newCtx)
	require.NotNil(t, p)
	assert.Equal(t, "cert-user", p.Username)
}

func TestExternalInterceptor_NoCredentialsRejected(t *testing.T) {
	ext := NewExternalInterceptor(NewInterceptor(NewAuthenticator(fake.NewClientset()), ModeEnforcing), nil, nil)
	_, err := ext.authenticate(context.Background(), "/m")
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

// TestIdleConn_TimerFires_ClosesConnection verifies that an idleConn whose idle timer
// fires before MarkAuthenticated is called closes the underlying connection.
func TestIdleConn_TimerFires_ClosesConnection(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()

	fired := make(chan struct{})
	ic := &idleConn{Conn: server}
	ic.timer = time.AfterFunc(5*time.Millisecond, func() {
		_ = server.Close()
		close(fired)
	})

	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("idle timer never fired")
	}
	_, err := ic.Read(make([]byte, 1))
	assert.Error(t, err)
}

// TestIdleConn_MarkAuthenticated_PreventsClose verifies that calling MarkAuthenticated
// before the idle timer fires cancels it, leaving the connection open.
func TestIdleConn_MarkAuthenticated_PreventsClose(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	defer server.Close()

	fired := make(chan struct{})
	ic := &idleConn{Conn: server}
	ic.timer = time.AfterFunc(5*time.Millisecond, func() {
		_ = server.Close()
		close(fired)
	})
	ic.MarkAuthenticated()

	select {
	case <-fired:
		t.Fatal("idle timer must not fire after MarkAuthenticated")
	case <-time.After(50 * time.Millisecond):
	}
}

// TestCertCache_ReloadsOnMtimeChange verifies that certCache.get reloads the certificate
// when the file's mtime changes, and serves the cached value otherwise -- the mechanism
// that lets the external listener pick up a rotated Secret without a manager restart.
func TestCertCache_ReloadsOnMtimeChange(t *testing.T) {
	dir := t.TempDir()
	writeTestCert(t, dir, "first")

	cc := newCertCache(dir)
	got1, err := cc.get()
	require.NoError(t, err)

	// Re-fetching without touching the files must return the cached certificate.
	got2, err := cc.get()
	require.NoError(t, err)
	assert.Same(t, got1, got2)

	writeTestCert(t, dir, "second")
	future := time.Now().Add(time.Hour)
	require.NoError(t, os.Chtimes(filepath.Join(dir, "tls.crt"), future, future))

	got3, err := cc.get()
	require.NoError(t, err)
	assert.NotEqual(t, got1.Certificate[0], got3.Certificate[0], "a changed mtime must trigger a reload")
}

// writeTestCert writes a throwaway self-signed certificate and key, distinguished by
// commonName, as tls.crt/tls.key in dir.
func writeTestCert(t *testing.T, dir, commonName string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tls.crt"), certPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tls.key"), keyPEM, 0o600))
}

// TestReviewAdmission_UnknownTokenFlood: with admission, distinct unknown
// tokens are reviewed only up to the budget and the rest fail fast with
// ResourceExhausted, whichever interceptor sits in front of the Authenticator.
func TestReviewAdmission_UnknownTokenFlood(t *testing.T) {
	ci := fake.NewClientset()
	var reviews atomic.Int32
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		reviews.Add(1)
		return &authnv1.TokenReviewStatus{Authenticated: false}
	})
	a := NewAuthenticator(ci, WithReviewAdmission())
	a.reviewer.limiter = rate.NewLimiter(0, 10)
	i := NewInterceptor(a, ModeEnforcing)

	var limited int
	for n := 0; n < 100; n++ {
		_, err := i.authenticate(externalCtxWithBearer(fmt.Sprintf("random-%d", n)), "/m")
		require.Error(t, err)
		if status.Code(err) == codes.ResourceExhausted {
			limited++
		}
	}
	assert.LessOrEqual(t, int(reviews.Load()), 10)
	assert.GreaterOrEqual(t, limited, 90)
}

// TestReviewAdmission_PermissiveRefusesThrottled: a token that cannot be
// reviewed because the budget is spent is refused in permissive mode, while
// a call without a token is still served.
func TestReviewAdmission_PermissiveRefusesThrottled(t *testing.T) {
	ci := fake.NewClientset()
	k8sapi.InstallFakeTokenReviews(ci, func(string, []string) *authnv1.TokenReviewStatus {
		return &authnv1.TokenReviewStatus{Authenticated: false}
	})
	a := NewAuthenticator(ci, WithReviewAdmission())
	a.reviewer.limiter = rate.NewLimiter(0, 2)
	i := NewInterceptor(a, ModePermissive)

	_, err := i.authenticate(externalCtxWithBearer("bad-1"), "/m")
	require.NoError(t, err, "an invalid token is served unauthenticated in permissive mode")

	_, err = i.authenticate(externalCtxWithBearer("bad-2"), "/m")
	require.Error(t, err)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))

	_, err = i.authenticate(context.Background(), "/m")
	require.NoError(t, err, "a call without a token is served")
}
