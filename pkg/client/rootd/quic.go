package rootd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/telepresenceio/clog"
	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/pkg/client/internal/quicretry"
	"github.com/telepresenceio/telepresence/v2/pkg/tunnel"
	"github.com/telepresenceio/telepresence/v2/pkg/types"
	"github.com/telepresenceio/telepresence/v2/pkg/usg"
)

// quicDialTimeout bounds the opportunistic probe/dial of the traffic-manager's QUIC
// tunnel endpoint. It exists so that a manager with no endpoint, or an endpoint behind
// a firewall that silently drops UDP, cannot delay session startup.
const quicDialTimeout = 3 * time.Second

// quicCandidateStagger is the pause between starting successive candidate dials
// (happy-eyeballs style): the manager orders candidates by its own preference, so the
// first one usually completes its handshake before a later one even starts, and an
// unreachable one costs at most this much delay rather than the full dial timeout.
const quicCandidateStagger = 250 * time.Millisecond

// transportUsageTopic is the usage report topic for tunnel transport observability:
// once when startQuicTunnel resolves (quic active, or grpc with a reason), and again
// if quicFallbackProvider later trips (reason "fallback"). Never carries the endpoint
// address; see the usg package doc for what's safe to report.
const transportUsageTopic = "session.transport"

// reportTransport enqueues a transportUsageTopic usage report. reason is omitted for
// a successful QUIC dial (transport == TransportQUIC); every grpc-transport outcome
// carries one. resumed adds a "resumed" entry, and only ever as "true": its mere
// presence answers whether TLS session resumption is landing in the field, so a
// non-resumed dial simply omits the key rather than spelling out "false".
func reportTransport(ctx context.Context, transport, reason string, resumed bool) {
	kv := []string{"transport", transport}
	if reason != "" {
		kv = append(kv, "reason", reason)
	}
	if resumed {
		kv = append(kv, "resumed", "true")
	}
	usg.Quick(ctx, transportUsageTopic, kv...)
}

// quicProbeResult is the outcome of one probeQuicTunnel attempt: conn/addr on success,
// or reason/err on failure. reason is in the same vocabulary as transportUsageTopic
// ("rpc-error", "unimplemented", "disabled", "tls-error", "dial-failed").
type quicProbeResult struct {
	conn   *quic.Conn
	addr   string
	reason string
	err    error
}

// Always fetch a fresh descriptor: a manager restart rotates the CA and client certificate.
func (s *session) probeQuicTunnel(ctx context.Context) quicProbeResult {
	dialCtx, cancel := context.WithTimeout(ctx, quicDialTimeout)
	defer cancel()

	ep, err := s.managerClient().GetQuicTunnelEndpoint(dialCtx, s.session)
	if err != nil {
		// An older traffic-manager doesn't implement this RPC at all; that's the
		// expected case when QUIC hasn't been rolled out yet, so it's not worth a
		// log line above debug.
		reason := "rpc-error"
		if status.Code(err) == codes.Unimplemented {
			reason = "unimplemented"
		} else {
			clog.Debugf(ctx, "unable to fetch QUIC tunnel endpoint: %v", err)
		}
		return quicProbeResult{reason: reason, err: err}
	}
	if !ep.Enabled {
		clog.Debug(ctx, "traffic-manager has no QUIC tunnel endpoint exposed")
		return quicProbeResult{reason: "disabled", err: errors.New("QUIC tunnel endpoint disabled")}
	}

	tlsConf, err := s.quicTLSConfig(ep)
	if err != nil {
		clog.Infof(ctx, "unable to use QUIC tunnel endpoint: %v", err)
		return quicProbeResult{reason: "tls-error", err: err}
	}

	// The connection is expected to be idle whenever no tunnel streams are active, so
	// it must be kept alive; without this, quic-go's idle timeout tears it down and the
	// session falls back to the port-forwarded transport until the next re-probe.
	// The client always offers EnableDatagrams, but RFC 9221 datagram carriage is opt-in
	// and OFF unless the manager enables it (TELEPRESENCE_QUIC_ENABLE_DATAGRAMS): support
	// is negotiated, so a manager that never offers it means every payload keeps arriving
	// on the stream, exactly as an older manager that can't offer it at all would.
	qCfg := &quic.Config{
		MaxIdleTimeout:  time.Minute,
		KeepAlivePeriod: 15 * time.Second,
		EnableDatagrams: true,
	}
	conn, addr, err := dialQuicCandidates(dialCtx, quicCandidateAddrs(ep), tlsConf, qCfg)
	if err != nil {
		clog.Infof(ctx, "unable to dial QUIC tunnel endpoint: %v", err)
		return quicProbeResult{reason: "dial-failed", err: err}
	}
	return quicProbeResult{conn: conn, addr: addr}
}

func (r quicProbeResult) retryable() bool {
	switch r.reason {
	case "dial-failed":
		return true
	case "rpc-error":
		switch status.Code(r.err) {
		case codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument:
			return false
		}
		return true
	}
	return false
}

// New streams switch providers after recovery. Existing port-forwards keep serving.
func (s *session) startQuicTunnel(ctx context.Context, probe func(context.Context) quicProbeResult) {
	r := probe(ctx)
	state := quicActive
	if r.err != nil {
		reportTransport(ctx, TransportGRPC, r.reason, false)
		if !r.retryable() {
			return
		}
		state = quicRetry
	} else if !s.activateQuicTunnel(ctx, r.conn, r.addr, "") {
		return
	}

	for state != quicStop {
		immediate := false
		if state == quicActive {
			select {
			case <-ctx.Done():
				return
			case <-s.quicReprobeTrigger:
			}
			// Only an established, stalled connection can use a spare immediately.
			s.quicMu.Lock()
			immediate = quicLive(s.quicConn.Load()) && !quicLive(s.parkedQuic)
			s.quicMu.Unlock()
		}
		if !immediate && !quicretry.Wait(ctx) {
			return
		}
		state = s.attemptReprobe(ctx, probe)
	}
}

// activateQuicTunnel installs conn as the session's active QUIC tunnel connection: new
// manager-bound tunnel streams are served over it until a future trip to fallback, and
// agent QUIC connections resolve it as their preferred forwarder candidate (see
// SetPreferredQuicAddr). Used both for the initial dial (reason "") and for a
// post-fallback recovery (reason "reprobe"; see reportTransport).
func (s *session) activateQuicTunnel(ctx context.Context, conn *quic.Conn, addr, reason string) bool {
	s.quicMu.Lock()
	defer s.quicMu.Unlock()
	if atomic.LoadInt32(&s.closing) != 0 || ctx.Err() != nil {
		if conn != nil {
			_ = conn.CloseWithError(0, "session closed")
		}
		return false
	}
	active := s.quicConn.Load()
	// Reusing a connection must not start a second datagram reader.
	if conn != active && conn != s.parkedQuic {
		tunnel.StartDatagramReceiver(ctx, conn, s.datagramCounters)
	}
	if s.parkedQuic == conn {
		s.parkedQuic = nil
	}
	if quicLive(active) && active != conn {
		s.parkedQuic = active
	}
	// conn is nil only in tests exercising the reprobe bookkeeping with a scripted
	// prober that never dials a real connection; production always calls this with the
	// connection probeQuicTunnel just dialed.
	var resumed bool
	if conn != nil {
		resumed = conn.ConnectionState().TLS.DidResume
	}
	clog.Debugf(ctx, "QUIC tunnel TLS session resumed: %t", resumed)
	clog.Infof(ctx, "QUIC tunnel transport active (%s)", addr)
	s.quicConn.Store(conn)
	s.setTransportStatus(TransportQUIC, addr)
	s.quicTunnelProvider.Store(newQuicFallbackProvider(ctx, tunnel.NewQuicProvider(conn), func() tunnel.Provider {
		return tunnel.ManagerProvider(s.managerClient())
	}, conn, s.onQuicFallback(ctx)))
	reportTransport(ctx, TransportQUIC, reason, resumed)
	return true
}

func quicLive(c *quic.Conn) bool { return c != nil && c.Context().Err() == nil }

// Keepalives bypass flow control. Only a real StreamOK proves the manager
// can send stream data again. An empty UDP tunnel to the manager's loopback
// sends no application packet. Port zero on the source cannot match a VIF flow.
func (s *session) canOpenQuicTunnel(ctx context.Context, c *quic.Conn) bool {
	ctx, cancel := context.WithTimeout(ctx, quicDialTimeout)
	defer cancel()
	qs, err := c.OpenStreamSync(ctx)
	if err != nil {
		return false
	}
	defer qs.CancelRead(0)
	id := tunnel.NewConnID(types.ProtoUDP, netip.AddrPortFrom(netip.IPv4Unspecified(), 0), netip.MustParseAddrPort("127.0.0.1:9"))
	_, err = tunnel.NewClientStream(ctx, tunnel.TunToClient, tunnel.NewQuicClientStream(c, qs), id, tunnel.SessionID(s.session.SessionId), 0, quicDialTimeout)
	if err != nil {
		qs.CancelWrite(0)
		return false
	}
	// Let the manager finish its DialOK before releasing the receive side.
	_ = qs.Close()
	deadline, _ := ctx.Deadline()
	_ = qs.SetReadDeadline(deadline)
	_, _ = io.Copy(io.Discard, qs)
	return true
}

// A buffered signal lets a failing stream request recovery without blocking.
func (s *session) onQuicFallback(ctx context.Context) func() {
	return func() {
		s.setTransportStatus(TransportGRPCFallback, "")
		reportTransport(ctx, TransportGRPC, "fallback", false)
		select {
		case s.quicReprobeTrigger <- struct{}{}:
		default:
		}
	}
}

type quicProbeState int

const (
	quicStop quicProbeState = iota
	quicRetry
	quicActive
)

func (s *session) attemptReprobe(ctx context.Context, probe func(context.Context) quicProbeResult) quicProbeState {
	// When both connections have stalled, stay on gRPC until one can
	// complete setup again. Never evict a stream that an app may resume.
	s.quicMu.Lock()
	active, parked := s.quicConn.Load(), s.parkedQuic
	s.quicMu.Unlock()
	if quicLive(active) && quicLive(parked) {
		for _, c := range []*quic.Conn{parked, active} {
			if s.canOpenQuicTunnel(ctx, c) {
				if s.activateQuicTunnel(ctx, c, c.RemoteAddr().String(), "reuse") {
					return quicActive
				}
				return quicStop
			}
		}
		return quicRetry
	}
	r := probe(ctx)
	if r.err != nil {
		if r.retryable() {
			return quicRetry
		}
		return quicStop
	}
	if !s.activateQuicTunnel(ctx, r.conn, r.addr, "reprobe") {
		return quicStop
	}
	if s.agentClients != nil {
		s.agentClients.ResetQuicEndpoint()
	}
	return quicActive
}

// quicTLSConfig builds the client TLS configuration for the QUIC tunnel connection from
// a QuicTunnelEndpoint descriptor: the server is verified against exactly the CA
// bundle handed out over the (RBAC-authenticated) port-forwarded connection, never
// against the system trust store, and the session-scoped client certificate is
// presented so the manager can bind the QUIC connection to the session.
//
// s.quicSessionCache is attached so a later dial against the same manager process can
// resume; it is re-attached on every call (rather than baked in once) because ep, and
// therefore the rest of this config, is re-fetched fresh on every probe -- see
// probeQuicTunnel -- while the cache instance itself stays the same for the life of the
// session.
func (s *session) quicTLSConfig(ep *manager.QuicTunnelEndpoint) (*tls.Config, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ep.CaPem) {
		return nil, errors.New("no valid CA certificate in QUIC tunnel endpoint descriptor")
	}
	cert, err := tls.X509KeyPair(ep.ClientCertPem, ep.ClientKeyPem)
	if err != nil {
		return nil, fmt.Errorf("invalid client certificate for QUIC tunnel endpoint: %w", err)
	}
	alpn := ep.Alpn
	if alpn == "" {
		alpn = tunnel.QuicALPN
	}
	return &tls.Config{
		RootCAs:            pool,
		ServerName:         ep.ServerName,
		Certificates:       []tls.Certificate{cert},
		NextProtos:         []string{alpn},
		ClientSessionCache: s.quicSessionCache,
	}, nil
}

// quicCandidateAddrs returns the ordered host:port candidates to probe, from
// ep.Candidates when the manager advertised any, falling back to a single candidate
// built from the legacy host/port fields (a manager built before this field existed
// always duplicates the first candidate there anyway; see the proto comment on
// QuicTunnelEndpoint.candidates).
func quicCandidateAddrs(ep *manager.QuicTunnelEndpoint) []string {
	if len(ep.Candidates) == 0 {
		return []string{net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))}
	}
	addrs := make([]string, len(ep.Candidates))
	for i, c := range ep.Candidates {
		addrs[i] = net.JoinHostPort(c.Host, strconv.Itoa(int(c.Port)))
	}
	return addrs
}

// dialQuicCandidates dials every address in addrs concurrently, starts staggered by
// quicCandidateStagger in list order (happy-eyeballs style), and returns the
// connection and address of the first handshake to complete.
//
// Every dial uses quic.DialAddr, which gives each connection a UDP socket -- and thus
// a client source address -- of its own. That is a requirement, not a convenience:
// the forwarder routes every packet of an established flow by its client source
// address alone, so one socket must never carry more than one QUIC connection (see
// "The forwarder" in docs/reference/quic-transport-architecture.md). A shared
// quic.Transport across dials would violate this. Every other dial --
// whether still stagger-waiting, mid-handshake, or already connected -- is closed in
// the background once a winner is chosen or ctx is done; the caller's ctx bounds how
// long that cleanup can take, not this call, which returns as soon as it has a winner
// or every candidate has failed.
func dialQuicCandidates(ctx context.Context, addrs []string, tlsConf *tls.Config, qCfg *quic.Config) (*quic.Conn, string, error) {
	type dialResult struct {
		conn *quic.Conn
		addr string
		err  error
	}
	results := make(chan dialResult, len(addrs))
	for i, addr := range addrs {
		go func(i int, addr string) {
			if i > 0 {
				select {
				case <-ctx.Done():
					results <- dialResult{addr: addr, err: ctx.Err()}
					return
				case <-time.After(time.Duration(i) * quicCandidateStagger):
				}
			}
			conn, err := quic.DialAddr(ctx, addr, tlsConf, qCfg)
			results <- dialResult{conn: conn, addr: addr, err: err}
		}(i, addr)
	}

	var firstErr error
	for consumed := 1; consumed <= len(addrs); consumed++ {
		r := <-results
		if r.err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", r.addr, r.err)
			}
			continue
		}
		// Drain the remaining results off the main path so this call doesn't wait on
		// stragglers; every one of them respects ctx, so this goroutine outlives the
		// caller by at most the remaining dial budget.
		go func(remaining int) {
			for ; remaining > 0; remaining-- {
				if rr := <-results; rr.conn != nil {
					_ = rr.conn.CloseWithError(0, "")
				}
			}
		}(len(addrs) - consumed)
		return r.conn, r.addr, nil
	}
	return nil, "", firstErr
}

// managerTunnelProvider returns the Provider to use for a manager-bound tunnel stream:
// the QUIC-with-fallback wrapper when a QUIC tunnel connection was dialed at session
// start, otherwise the port-forwarded gRPC provider. Agent tunnels are unaffected; they
// never route over QUIC (see design doc, "Where it plugs in").
func (s *session) managerTunnelProvider() tunnel.Provider {
	if p := s.quicTunnelProvider.Load(); p != nil {
		return p
	}
	return tunnel.ManagerProvider(s.managerClient())
}

// quicConnCloser is the subset of *quic.Conn that quicFallbackProvider needs in order
// to shut the connection down once QUIC is marked dead. Narrowed to an interface so
// tests can supply a fake.
type quicConnCloser interface {
	CloseWithError(quic.ApplicationErrorCode, string) error
}

// quicFallbackProvider routes new flows to gRPC once its connection fails
// or a StreamOK times out. A setup timeout leaves established flows intact.
// Only a failure before sending StreamInfo can fall back for the same call.
type quicFallbackProvider struct {
	logCtx     context.Context
	quic       tunnel.Provider
	fallback   func() tunnel.Provider
	conn       quicConnCloser
	dead       atomic.Bool
	onFallback func()
}

// newQuicFallbackProvider wraps quicP with a fallback to a provider obtained from
// fallback on connection failure; see quicFallbackProvider's doc for how a
// tripped instance is recovered from. onFallback, if non-nil, is invoked
// exactly once at that point (guarded by the same dead-flag CAS that decides whether
// to close conn and log), so callers can use it to update observable state without
// their own synchronization.
func newQuicFallbackProvider(logCtx context.Context, quicP tunnel.Provider, fallback func() tunnel.Provider, conn quicConnCloser, onFallback func()) *quicFallbackProvider {
	return &quicFallbackProvider{
		logCtx:     logCtx,
		quic:       quicP,
		fallback:   fallback,
		conn:       conn,
		onFallback: onFallback,
	}
}

// A queued StreamOK can be blocked by an unrelated unread response. Route
// only new flows elsewhere. The manager may have already dialed this one.
func (p *quicFallbackProvider) stalled(ctx context.Context, id tunnel.ConnID) {
	if p.dead.CompareAndSwap(false, true) {
		clog.Warnf(ctx, "QUIC tunnel setup timed out for %s, moving new streams off this connection", id)
		if p.onFallback != nil {
			p.onFallback()
		}
	}
}

func (p *quicFallbackProvider) Tunnel(ctx context.Context, opts ...grpc.CallOption) (tunnel.GRPCClientStream, error) {
	if p.dead.Load() {
		return p.fallback().Tunnel(ctx, opts...)
	}
	// Opening a QUIC stream can wait for peer stream credit. No request has
	// been sent yet, so this one flow can use gRPC without disturbing its peers.
	openCtx, cancel := context.WithTimeout(ctx, quicDialTimeout)
	st, err := p.quic.Tunnel(openCtx, opts...)
	cancel()
	if err == nil {
		return st, nil
	}
	if ctx.Err() != nil {
		// The caller gave up on this stream; that says nothing about the health of
		// the QUIC path, so it must not trigger the permanent fallback.
		return nil, err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return p.fallback().Tunnel(ctx, opts...)
	}
	if p.dead.CompareAndSwap(false, true) {
		clog.Warnf(p.logCtx, "QUIC tunnel transport failed, falling back to port-forwarded gRPC: %v", err)
		if p.conn != nil {
			_ = p.conn.CloseWithError(0, "quic tunnel transport failed")
		}
		if p.onFallback != nil {
			p.onFallback()
		}
	}
	return p.fallback().Tunnel(ctx, opts...)
}
