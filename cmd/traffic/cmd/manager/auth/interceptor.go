package auth

import (
	"context"
	"errors"
	"strings"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/telepresenceio/clog"
)

const (
	versionMethod = "/telepresence.manager.Manager/Version"
	// watchQuicBackendsMethod is consumed by the quic-forwarder, which runs without
	// cluster credentials.
	watchQuicBackendsMethod    = "/telepresence.manager.Manager/WatchQuicBackends"
	watchInterceptRoutesMethod = "/telepresence.manager.Manager/WatchInterceptRoutes"
	healthMethodPrefix         = "/grpc.health.v1.Health/"
	authorizationHeader        = "authorization"
	bearerPrefix               = "bearer "
	bearerPrefixLen            = len(bearerPrefix)
)

// unauthenticatedMessage is returned to callers rejected in ModeEnforcing for
// presenting no bearer token at all.
const unauthenticatedMessage = "this traffic-manager requires an authenticated caller; the telepresence client must present a Kubernetes bearer token"

// Interceptor authenticates bearer tokens on incoming gRPC calls. Its behavior is
// governed by a Mode: ModeDisabled skips general authentication, ModePermissive
// authenticates without generally rejecting failures, and ModeEnforcing rejects
// calls that lack a valid token. Internal routing observers always require a
// Kubernetes token for the traffic-manager audience. Canceled calls never reach
// application handlers.
type Interceptor struct {
	exchange                *exchangeVerifier
	auth                    *Authenticator
	mode                    Mode
	invalidTokenWarnings    *rate.Limiter
	reviewAdmissionWarnings *rate.Limiter
}

// NewInterceptor creates an Interceptor that authenticates calls using a, behaving
// according to mode.
func NewInterceptor(a *Authenticator, mode Mode) *Interceptor {
	return &Interceptor{
		auth:                    a,
		mode:                    mode,
		invalidTokenWarnings:    rate.NewLimiter(rate.Every(10*time.Second), 1),
		reviewAdmissionWarnings: rate.NewLimiter(rate.Every(10*time.Second), 1),
	}
}

// Unary returns a grpc.UnaryServerInterceptor that authenticates the call.
func (i *Interceptor) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		if i.skip(ctx, info.FullMethod) {
			return handler(ctx, req)
		}
		ctx, err := i.authenticate(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		if info.FullMethod == versionMethod && PrincipalFrom(ctx).Exchanged() {
			if err := grpc.SetHeader(ctx, metadata.Pairs("tp-client-exchange", "tpd1")); err != nil {
				return nil, err
			}
		}
		return handler(ctx, req)
	}
}

// Stream returns a grpc.StreamServerInterceptor that authenticates the call.
func (i *Interceptor) Stream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := ss.Context().Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		if i.skip(ss.Context(), info.FullMethod) {
			return handler(srv, ss)
		}
		ctx, err := i.authenticate(ss.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		return handler(srv, &authenticatedStream{ServerStream: ss, ctx: ctx})
	}
}

func skipAuth(method string) bool {
	return method == versionMethod || method == watchQuicBackendsMethod || strings.HasPrefix(method, healthMethodPrefix)
}

func alwaysAuthenticate(method string) bool {
	return method == watchInterceptRoutesMethod
}

// authenticate reads the bearer token from ctx's incoming metadata and returns a context carrying
// the resulting Principal. In ModePermissive, a missing or invalid token is logged and the call is
// served unauthenticated. In ModeEnforcing, a missing or invalid token is rejected and an
// infrastructure failure is reported as Unavailable. In both modes, a token that could not be
// reviewed because the review limit was reached is rejected with ResourceExhausted.
// Routing observers always require authentication. A canceled authentication wait returns
// the caller's context status in either mode.
func (i *Interceptor) authenticate(ctx context.Context, method string) (context.Context, error) {
	enforcing := i.mode == ModeEnforcing || alwaysAuthenticate(method)
	token, present := bearerTokenFrom(ctx)
	if strings.HasPrefix(token, exchangePrefix) {
		if len(metadata.ValueFromIncomingContext(ctx, authorizationHeader)) != 1 {
			return ctx, status.Error(codes.Unauthenticated, unauthenticatedMessage)
		}
		return i.authenticateExchange(ctx, method, token)
	}
	if token == "" {
		if present {
			clog.Debugf(ctx, "ignoring malformed authorization metadata for %s", method)
		} else {
			clog.Tracef(ctx, "unauthenticated call to %s", method)
		}
		if enforcing {
			return ctx, status.Error(codes.Unauthenticated, unauthenticatedMessage)
		}
		return ctx, nil
	}
	var p *Principal
	var err error
	if alwaysAuthenticate(method) {
		p, err = i.auth.AuthenticateManagerKubernetes(ctx, token)
	} else {
		p, err = i.auth.Authenticate(ctx, token)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctx, status.FromContextError(ctxErr).Err()
	}
	switch {
	case err == nil:
		return WithPrincipal(ctx, p), nil
	case errors.Is(err, ErrInvalidToken):
		if i.invalidTokenWarnings.Allow() {
			clog.Warnf(ctx, "call to %s presented an invalid bearer token (warnings rate-limited)", method)
		}
		if enforcing {
			return ctx, status.Error(codes.Unauthenticated, unauthenticatedMessage)
		}
	case errors.Is(err, errTooManyReviews):
		if i.reviewAdmissionWarnings.Allow() {
			clog.Warnf(ctx, "call to %s was rejected by review admission (warnings rate-limited)", method)
		}
		return ctx, status.Error(codes.ResourceExhausted, "too many authentication attempts")
	default:
		clog.Errorf(ctx, "token authentication unavailable for %s: %v", method, err)
		if enforcing {
			return ctx, status.Errorf(codes.Unavailable, "unable to authenticate caller: %v", err)
		}
		ctx = WithAuthUnavailable(ctx)
	}
	return ctx, nil
}

// bearerTokenFrom extracts the bearer token from the "authorization" metadata key. present is true
// when the key was set, even if the value didn't parse as a bearer token.
func bearerTokenFrom(ctx context.Context) (token string, present bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	vs := md.Get(authorizationHeader)
	if len(vs) == 0 {
		return "", false
	}
	v := vs[0]
	if len(v) < bearerPrefixLen || !strings.EqualFold(v[:bearerPrefixLen], bearerPrefix) {
		return "", true
	}
	return strings.TrimSpace(v[bearerPrefixLen:]), true
}

type authenticatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *authenticatedStream) Context() context.Context {
	return s.ctx
}

func (i *Interceptor) skip(ctx context.Context, method string) bool {
	if !skipAuth(method) && (i.mode != ModeDisabled || alwaysAuthenticate(method)) {
		return false
	}
	token, _ := bearerTokenFrom(ctx)
	return !strings.HasPrefix(token, exchangePrefix)
}
