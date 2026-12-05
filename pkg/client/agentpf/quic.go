package agentpf

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"

	"github.com/telepresenceio/clog"
	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/pkg/client/portforward"
	"github.com/telepresenceio/telepresence/v2/pkg/tunnel"
)

// Transport names reported by client.transport, surfaced through Clients.Transports() for
// the `telepresence status` output.
const (
	transportQUIC        = "quic"
	transportPortForward = "grpc"
)

// quicDialTimeout bounds a single opportunistic QUIC dial (or stream-open, for a cached
// connection) to an agent's forwarder-fronted endpoint, so an unreachable forwarder/agent
// cannot delay the port-forward fallback for this dial attempt.
const quicDialTimeout = 3 * time.Second

// quicEndpoint holds the parsed, ready-to-use pieces of a manager.QuicTunnelEndpoint
// descriptor: the forwarder address to dial and a TLS config template. ServerName is
// overridden per agent (its quic_sni), so it is not part of the template. cache is the
// owning clients' session-lifetime tls.ClientSessionCache (see quicEndpointCache),
// shared across every agent SNI so a reconnect to any agent can resume.
type quicEndpoint struct {
	addr  string
	pool  *x509.CertPool
	cert  tls.Certificate
	alpn  string
	cache tls.ClientSessionCache
}

// tlsConfig returns the client TLS configuration to use when dialing this endpoint on
// behalf of the agent identified by sni.
func (e *quicEndpoint) tlsConfig(sni string) *tls.Config {
	return &tls.Config{
		RootCAs:            e.pool,
		ServerName:         sni,
		Certificates:       []tls.Certificate{e.cert},
		NextProtos:         []string{e.alpn},
		ClientSessionCache: e.cache,
	}
}

// The second result suppresses retries for unsupported or disabled endpoints.
func fetchQuicEndpoint(
	ctx context.Context,
	mc manager.ManagerClient,
	session *manager.SessionInfo,
	preferredAddr string,
	cache tls.ClientSessionCache,
) (*quicEndpoint, bool) {
	dialCtx, cancel := context.WithTimeout(ctx, quicDialTimeout)
	defer cancel()
	ep, err := mc.GetQuicTunnelEndpoint(dialCtx, session)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			clog.Debug(ctx, "traffic-manager does not implement GetQuicTunnelEndpoint; agent connections will use port-forward")
		} else {
			clog.Debugf(ctx, "unable to fetch QUIC tunnel endpoint for agent connections: %v", err)
		}
		switch status.Code(err) {
		case codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument:
			return nil, true
		default:
			return nil, false
		}
	}
	if !ep.Enabled {
		clog.Debug(ctx, "traffic-manager has no QUIC tunnel endpoint exposed; agent connections will use port-forward")
		return nil, true
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ep.CaPem) {
		clog.Info(ctx, "unable to use QUIC tunnel endpoint for agent connections: no valid CA certificate in descriptor")
		return nil, true
	}
	cert, err := tls.X509KeyPair(ep.ClientCertPem, ep.ClientKeyPem)
	if err != nil {
		clog.Infof(ctx, "unable to use QUIC tunnel endpoint for agent connections: invalid client certificate: %v", err)
		return nil, true
	}
	alpn := ep.Alpn
	if alpn == "" {
		alpn = tunnel.QuicALPN
	}
	addr := preferredAddr
	if addr == "" {
		addr = net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))
	}
	return &quicEndpoint{
		addr:  addr,
		pool:  pool,
		cert:  cert,
		alpn:  alpn,
		cache: cache,
	}, false
}

// Agents share the descriptor and its refresh budget. A manager rotation can
// invalidate credentials even when the forwarder address is unchanged.
type quicEndpointCache struct {
	mu        sync.Mutex
	ep        *quicEndpoint
	permanent bool
	fetched   time.Time
	cache     tls.ClientSessionCache
}

func (c *quicEndpointCache) get(ctx context.Context, mc manager.ManagerClient, session *manager.SessionInfo, preferredAddr string) *quicEndpoint {
	ep, _ := c.load(ctx, mc, session, preferredAddr, false)
	return ep
}

func (c *quicEndpointCache) load(ctx context.Context, mc manager.ManagerClient, session *manager.SessionInfo, preferredAddr string, refresh bool) (*quicEndpoint, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.permanent || (!refresh && c.ep != nil) || time.Since(c.fetched) < 30*time.Second {
		return c.ep, c.permanent
	}
	if mc == nil {
		return nil, false
	}
	c.ep, c.permanent = fetchQuicEndpoint(ctx, mc, session, preferredAddr, c.cache)
	c.fetched = time.Now()
	return c.ep, c.permanent
}

// reset clears the cached descriptor, including a cached negative result, so the next
// get call re-fetches. Used when the rootd session's manager-bound QUIC re-probe
// recovers after a manager restart: the cached descriptor may carry a CA and
// session-scoped client certificate issued by a manager process that no longer exists,
// which would make every agent QUIC dial fail identically until re-fetched.
func (c *quicEndpointCache) reset() {
	c.mu.Lock()
	c.ep = nil
	c.permanent = false
	c.fetched = time.Time{}
	c.mu.Unlock()
}

// gRPC invokes this dialer for initial connections and transparent redials.
func agentDialer(
	sni string,
	quicDead *atomic.Bool,
	transport *atomic.Value,
	epFor func(ctx context.Context) *quicEndpoint,
	dialQUIC func(ctx context.Context, ep *quicEndpoint, sni string) (net.Conn, error),
	dialFallback func(ctx context.Context, address string) (net.Conn, error),
	logFail func(error),
) func(ctx context.Context, address string) (net.Conn, error) {
	return func(ctx context.Context, address string) (net.Conn, error) {
		if sni != "" && !quicDead.Load() {
			if ep := epFor(ctx); ep != nil {
				c, err := dialQUIC(ctx, ep, sni)
				if err == nil {
					transport.Store(transportQUIC)
					return c, nil
				}
				if quicDead.CompareAndSwap(false, true) && logFail != nil {
					logFail(err)
				}
			}
		}
		transport.Store(transportPortForward)
		return dialFallback(ctx, address)
	}
}

// quicStreamConn adapts a QUIC stream to a net.Conn so it can be handed to grpc.NewClient
// via grpc.WithContextDialer: gRPC's own HTTP/2 framing then rides that single stream for
// the life of the gRPC transport built on it. Read, Write, Close and the deadline methods
// are the stream's; a QUIC stream has no address of its own, so LocalAddr/RemoteAddr are
// taken from the connection it was opened on.
type quicStreamConn struct {
	*quic.Stream
	conn *quic.Conn
}

func newQuicStreamConn(stream *quic.Stream, conn *quic.Conn) net.Conn {
	return &quicStreamConn{Stream: stream, conn: conn}
}

func (c *quicStreamConn) LocalAddr() net.Addr  { return c.conn.LocalAddr() }
func (c *quicStreamConn) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }

// Close fully terminates the stream. quic.Stream.Close finishes only the send
// direction; the receive direction must be released explicitly or the stream never
// terminates and keeps its bookkeeping in quic-go alive for the life of the
// connection.
func (c *quicStreamConn) Close() error {
	c.CancelRead(0)
	return c.Stream.Close()
}

// One cache per gRPC ClientConn. A retiring resolver cannot close a newer
// client's QUIC connection, even if both point at the same pod.
type agentQUIC struct {
	mu     sync.Mutex
	conn   *quic.Conn
	closed bool
	wake   chan struct{}
}

func (q *agentQUIC) connect(ctx context.Context, ep *quicEndpoint, sni string) (*quic.Conn, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil, net.ErrClosed
	}
	conn := q.conn
	if conn != nil && conn.Context().Err() != nil {
		conn = nil
	}
	if conn == nil {
		dialCtx, cancel := context.WithTimeout(ctx, quicDialTimeout)
		defer cancel()
		qCfg := &quic.Config{
			MaxIdleTimeout:  time.Minute,
			KeepAlivePeriod: 15 * time.Second,
		}
		// quic.DialAddr gives the connection a UDP socket -- and thus a client
		// source address -- of its own. That is a requirement, not a convenience:
		// the forwarder routes every packet of an established flow by its client
		// source address alone, so one socket must never carry more than one QUIC
		// connection (see "The forwarder" in
		// docs/reference/quic-transport-architecture.md). A quic.Transport shared
		// across agents would violate this.
		newConn, err := quic.DialAddr(dialCtx, ep.addr, ep.tlsConfig(sni), qCfg)
		if err != nil {
			return nil, fmt.Errorf("dial QUIC endpoint %s (sni %s): %w", ep.addr, sni, err)
		}
		q.conn = newConn
		conn = newConn
	}
	return conn, nil
}

func (q *agentQUIC) dial(ctx context.Context, ep *quicEndpoint, sni string) (net.Conn, error) {
	conn, err := q.connect(ctx, ep, sni)
	if err != nil {
		return nil, err
	}
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		q.mu.Lock()
		if q.conn == conn {
			q.conn = nil
		}
		q.mu.Unlock()
		_ = conn.CloseWithError(0, "unable to open stream")
		return nil, fmt.Errorf("open QUIC stream to %s (sni %s): %w", ep.addr, sni, err)
	}
	return newQuicStreamConn(stream, conn), nil
}

func (q *agentQUIC) close() {
	q.mu.Lock()
	q.closed = true
	conn := q.conn
	q.conn = nil
	q.mu.Unlock()
	if conn != nil {
		_ = conn.CloseWithError(0, "agent client closed")
	}
}

// Never rotate a working port-forward just to try UDP. Complete an authenticated
// QUIC handshake first, then let the next gRPC dial reuse that connection.
func (q *agentQUIC) watch(ctx context.Context, ac *client, sni string, refresh func() error, wait func(context.Context) bool) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		}
		for wait(ctx) {
			if ac.transport.Load() != transportPortForward {
				break
			}
			owner := ac.owner
			ep, permanent := owner.quicEP.load(ctx, owner.managerClient(), owner.session, owner.preferredQuicAddr(), true)
			if permanent {
				break
			}
			if ep == nil {
				continue
			}
			if _, err := q.connect(ctx, ep, sni); err != nil {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			ac.quicDead.Store(false)
			if err := refresh(); err != nil {
				clog.Debugf(ctx, "unable to refresh agent transport: %v", err)
				continue
			}
			break
		}
	}
}

func (ac *client) agentTransport(key podKey, sni string, wait func(context.Context) bool) (resolver.Builder, func(context.Context, string) (net.Conn, error)) {
	pf := wrapPortForwardDialer(ac.owner, key, ac.owner.pfDialerFactory(ac.Cluster))
	if sni == "" {
		return portforward.NewResolver(ac.Cluster), func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := pf(ctx, addr)
			if err == nil {
				ac.transport.Store(transportPortForward)
			}
			return conn, err
		}
	}
	q := &agentQUIC{wake: make(chan struct{}, 1)}
	r := portforward.NewRefreshingResolver(ac.Cluster, func(ctx context.Context, refresh func() error) {
		defer q.close()
		q.watch(ctx, ac, sni, refresh, wait)
	})
	fallback := func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := pf(ctx, addr)
		if err == nil {
			select {
			case q.wake <- struct{}{}:
			default:
			}
		}
		return conn, err
	}
	return r, agentDialer(sni, &ac.quicDead, &ac.transport, ac.owner.quicEndpointFor, q.dial, fallback,
		func(err error) { clog.Infof(ac, "%s: QUIC dial failed, falling back to port-forward: %v", ac, err) })
}
