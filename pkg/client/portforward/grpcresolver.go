package portforward

import (
	"context"
	"fmt"

	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/serviceconfig"
)

const (
	K8sPFScheme = "k8spf"
)

// resolverBuilder is a grpc resolver.Builder for the k8spf scheme. A target
// is resolved to a pod address exactly once, when the ClientConn is built,
// and the connection stays pinned to that pod for its entire lifetime. When
// the pod goes away, the connection dies with it; establishing a new
// connection, against a fresh resolution, is the caller's responsibility.
type resolverBuilder struct {
	context.Context
	watch func(context.Context, func() error)
}

func NewResolver(ctx context.Context) resolver.Builder {
	return resolverBuilder{Context: ctx}
}

// NewRefreshingResolver keeps the resolved pod identity fixed. Calling refresh
// gives pick_first a new address generation. gRPC drains the previous transport,
// so established RPCs can finish while new ones use the new dial.
func NewRefreshingResolver(ctx context.Context, watch func(context.Context, func() error)) resolver.Builder {
	return resolverBuilder{Context: ctx, watch: watch}
}

type transportGeneration struct{}

func (p resolverBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (rs resolver.Resolver, err error) {
	if target.URL.Host != "" {
		return nil, fmt.Errorf("invalid (non-empty) authority: %v", target.URL.Host)
	}
	if target.URL.Scheme != K8sPFScheme {
		return nil, fmt.Errorf("invalid scheme: %v", target.URL.Scheme)
	}
	var state resolver.State
	pa, err := resolve(p.Context, target.Endpoint())
	if err == nil {
		state = pa.state()
	} else {
		state = resolver.State{ServiceConfig: &serviceconfig.ParseResult{Err: err}}
	}
	if err := cc.UpdateState(state); err != nil {
		return nil, err
	}
	if p.watch == nil || pa == nil {
		return &noopResolver{}, nil
	}
	ctx, cancel := context.WithCancel(p.Context)
	go func() {
		var generation uint64
		p.watch(ctx, func() error {
			generation++
			next := pa.state()
			next.Addresses[0].Attributes = attributes.New(transportGeneration{}, generation)
			return cc.UpdateState(next)
		})
	}()
	return &watchResolver{cancel: cancel}, nil
}

func (p resolverBuilder) Scheme() string {
	return K8sPFScheme
}

type noopResolver struct{}

func (noopResolver) ResolveNow(_ resolver.ResolveNowOptions) {}

func (noopResolver) Close() {}

type watchResolver struct {
	noopResolver
	cancel context.CancelFunc
}

func (r *watchResolver) Close() { r.cancel() }
