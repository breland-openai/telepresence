package tunnel

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/telepresenceio/telepresence/v2/pkg/types"
)

func TestQuicFrame_RoundTrip(t *testing.T) {
	for _, payload := range [][]byte{
		[]byte("hello world"),
		{},
		bytes.Repeat([]byte{0xaa}, 65536),
	} {
		buf := &bytes.Buffer{}
		require.NoError(t, writeFrame(buf, payload))
		got, err := readFrame(buf)
		require.NoError(t, err)
		assert.Equal(t, payload, got)
	}
}

func TestQuicFrame_CleanEOFAtBoundary(t *testing.T) {
	_, err := readFrame(bytes.NewReader(nil))
	assert.ErrorIs(t, err, io.EOF)
}

func TestQuicFrame_MidFrameEOFIsNotEOF(t *testing.T) {
	// Only 2 of the 4 length-prefix bytes are present.
	_, err := readFrame(bytes.NewReader([]byte{0, 0}))
	require.Error(t, err)
	assert.False(t, errors.Is(err, io.EOF))
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)

	// The length prefix is intact but the payload is truncated.
	lb := make([]byte, 4, 9)
	binary.BigEndian.PutUint32(lb, 10)
	_, err = readFrame(bytes.NewReader(append(lb, []byte("short")...)))
	require.Error(t, err)
	assert.False(t, errors.Is(err, io.EOF))
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestQuicFrame_OversizeRejected(t *testing.T) {
	lb := make([]byte, 4)
	binary.BigEndian.PutUint32(lb, maxFrameSize+1)
	_, err := readFrame(bytes.NewReader(lb))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds maximum")

	err = writeFrame(&bytes.Buffer{}, make([]byte, maxFrameSize+1))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds maximum")
}

// generateQuicTLSConfig returns a bare-bones self-signed server TLS config for use with quic-go,
// configured for QuicALPN.
func generateQuicTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := x509.Certificate{SerialNumber: big.NewInt(1)}
	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, priv.Public(), priv)
	require.NoError(t, err)
	return &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{certDER},
			PrivateKey:  priv,
		}},
		NextProtos: []string{QuicALPN},
	}
}

func TestQuicE2E(t *testing.T) {
	ctx, cancel := testContext(t, 10*time.Second)
	defer cancel()

	ln, err := quic.ListenAddr("127.0.0.1:0", generateQuicTLSConfig(t), nil)
	require.NoError(t, err)
	defer ln.Close()

	id := NewConnID(types.ProtoTCP,
		netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), 1001),
		netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 168, 0, 1}), 8080))
	si := SessionID(uuid.New().String())

	serverStreamCh := make(chan Stream, 1)
	serverErrCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept(ctx)
		if err != nil {
			serverErrCh <- err
			return
		}
		qs, err := conn.AcceptStream(ctx)
		if err != nil {
			serverErrCh <- err
			return
		}
		s, err := NewServerStream(ctx, ManagerToClient, NewQuicServerStream(conn, qs))
		if err != nil {
			serverErrCh <- err
			return
		}
		serverStreamCh <- s
	}()

	clientTLSConf := &tls.Config{
		InsecureSkipVerify: true, // no CA to verify against in this test
		NextProtos:         []string{QuicALPN},
	}
	conn, err := quic.DialAddr(ctx, ln.Addr().String(), clientTLSConf, &quic.Config{
		InitialStreamReceiveWindow: 4 << 10,
		MaxStreamReceiveWindow:     4 << 10,
	})
	require.NoError(t, err)
	defer func() {
		_ = conn.CloseWithError(0, "")
	}()

	provider := NewQuicProvider(conn)
	cs, err := provider.Tunnel(ctx)
	require.NoError(t, err)

	client, err := NewClientStream(ctx, ClientToManager, cs, id, si, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, Version, client.PeerVersion())

	var server Stream
	select {
	case server = <-serverStreamCh:
	case err := <-serverErrCh:
		t.Fatalf("server side failed: %v", err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for server stream")
	}
	assert.Equal(t, id, server.ID())
	assert.Equal(t, si, server.SessionID())
	assert.Equal(t, Version, server.PeerVersion())

	payload := []byte("ping")
	require.NoError(t, client.Send(ctx, NewMessage(Normal, payload)))
	m, err := server.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, payload, m.Payload())

	reply := []byte("pong")
	require.NoError(t, server.Send(ctx, NewMessage(Normal, reply)))
	m, err = client.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, reply, m.Payload())

	require.NoError(t, client.CloseSend(ctx))
	_, err = server.Receive(ctx)
	assert.ErrorIs(t, err, io.EOF)

	t.Run("idle timeout interrupts a backpressured QUIC send", func(t *testing.T) {
		socket, peer := openCleanupTCPPair(t)
		endpoint := NewConnEndpointTTL(server, socket, func() {}, 250*time.Millisecond, nil, nil)
		endpoint.Start(ctx)

		// The client has half-closed its request and stopped consuming the
		// response. Send more than the stream's receive window.
		_, err := peer.Write(make([]byte, 64<<10))
		require.NoError(t, err)
		requireCleanupDone(t, endpoint, socket)
		require.NoError(t, conn.Context().Err())
	})
}

// TestQuicE2E_Datagrams exercises a UDP flow whose transport negotiated RFC 9221
// datagrams end to end: a payload that fits rides a datagram (counted on both ends),
// an oversized one falls back to the stream and still arrives, and a datagram for a
// ConnID with no registered flow is dropped and counted rather than delivered or
// erroring.
func TestQuicE2E_Datagrams(t *testing.T) {
	ctx, cancel := testContext(t, 10*time.Second)
	defer cancel()

	qCfg := &quic.Config{EnableDatagrams: true}
	ln, err := quic.ListenAddr("127.0.0.1:0", generateQuicTLSConfig(t), qCfg)
	require.NoError(t, err)
	defer ln.Close()

	id := NewConnID(types.ProtoUDP,
		netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), 1001),
		netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 168, 0, 1}), 53))
	si := SessionID(uuid.New().String())

	serverStreamCh := make(chan Stream, 1)
	serverErrCh := make(chan error, 1)
	serverCounters := &DatagramCounters{}
	go func() {
		sConn, err := ln.Accept(ctx)
		if err != nil {
			serverErrCh <- err
			return
		}
		StartDatagramReceiver(ctx, sConn, serverCounters)
		qs, err := sConn.AcceptStream(ctx)
		if err != nil {
			serverErrCh <- err
			return
		}
		s, err := NewServerStream(ctx, ManagerToClient, NewQuicServerStream(sConn, qs))
		if err != nil {
			serverErrCh <- err
			return
		}
		AttachDatagramRoute(s)
		serverStreamCh <- s
	}()

	clientTLSConf := &tls.Config{
		InsecureSkipVerify: true, // no CA to verify against in this test
		NextProtos:         []string{QuicALPN},
	}
	conn, err := quic.DialAddr(ctx, ln.Addr().String(), clientTLSConf, qCfg)
	require.NoError(t, err)
	defer func() {
		_ = conn.CloseWithError(0, "")
	}()
	clientCounters := &DatagramCounters{}
	StartDatagramReceiver(ctx, conn, clientCounters)

	provider := NewQuicProvider(conn)
	cs, err := provider.Tunnel(ctx)
	require.NoError(t, err)

	client, err := NewClientStream(ctx, ClientToManager, cs, id, si, 0, 0)
	require.NoError(t, err)
	AttachDatagramRoute(client)

	var server Stream
	select {
	case server = <-serverStreamCh:
	case err := <-serverErrCh:
		t.Fatalf("server side failed: %v", err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for server stream")
	}

	// A payload that fits comfortably inside one QUIC packet rides the datagram path.
	payload := []byte("ping-over-datagram")
	require.NoError(t, client.Send(ctx, NewMessage(Normal, payload)))
	m, err := server.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, payload, m.Payload())

	require.Eventually(t, func() bool {
		sent, _, _, _, _ := clientCounters.Snapshot()
		return sent == 1
	}, time.Second, 10*time.Millisecond, "client did not record a sent datagram")
	require.Eventually(t, func() bool {
		_, received, _, _, _ := serverCounters.Snapshot()
		return received == 1
	}, time.Second, 10*time.Millisecond, "server did not record a received datagram")

	// A payload too large for one QUIC datagram falls back to the stream and still
	// arrives.
	big := bytes.Repeat([]byte{0xbb}, 128*1024)
	require.NoError(t, client.Send(ctx, NewMessage(Normal, big)))
	m, err = server.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, big, m.Payload())

	require.Eventually(t, func() bool {
		_, _, fallback, _, _ := clientCounters.Snapshot()
		return fallback == 1
	}, time.Second, 10*time.Millisecond, "client did not record a stream fallback")

	// A datagram for a ConnID with no registered flow is dropped, not delivered, and
	// not an error.
	deadID := NewConnID(types.ProtoUDP,
		netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), 9999),
		netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 168, 0, 1}), 9999))
	require.NoError(t, conn.SendDatagram(EncodeDatagram(deadID, []byte("nobody home"))))

	require.Eventually(t, func() bool {
		_, _, _, unknown, _ := serverCounters.Snapshot()
		return unknown == 1
	}, time.Second, 10*time.Millisecond, "server did not record the dead-ConnID datagram as unknown-conn")

	require.NoError(t, client.CloseSend(ctx))
}

func TestIsPeerClosed(t *testing.T) {
	peer := &quic.StreamError{StreamID: 4, ErrorCode: 0, Remote: true}
	assert.True(t, IsPeerClosed(peer))
	assert.True(t, IsPeerClosed(fmt.Errorf("write: %w", peer)))
	assert.False(t, IsPeerClosed(&quic.StreamError{StreamID: 4, ErrorCode: 0, Remote: false}))
	assert.False(t, IsPeerClosed(&quic.StreamError{StreamID: 4, ErrorCode: 1, Remote: true}))
	assert.False(t, IsPeerClosed(errors.New("other")))
}

func TestQuicDrainsResponseWhenAppCloses(t *testing.T) {
	ctx, cancel := testContext(t, 5*time.Second)
	defer cancel()
	ln, err := quic.ListenAddr("127.0.0.1:0", generateQuicTLSConfig(t), nil)
	require.NoError(t, err)
	defer ln.Close()
	c, err := quic.DialAddr(ctx, ln.Addr().String(), &tls.Config{InsecureSkipVerify: true, NextProtos: []string{QuicALPN}}, &quic.Config{MaxStreamReceiveWindow: 512 << 10})
	require.NoError(t, err)
	defer func() { _ = c.CloseWithError(0, "") }()
	peer, err := ln.Accept(ctx)
	require.NoError(t, err)
	raw, err := NewQuicProvider(c).Tunnel(ctx)
	require.NoError(t, err)
	app, local := net.Pipe()
	defer app.Close()
	defer local.Close()
	require.NoError(t, app.SetDeadline(time.Now().Add(4*time.Second)))
	done := make(chan error, 1)
	go func() {
		id := NewConnID(types.ProtoTCP, netip.MustParseAddrPort("127.0.0.1:1001"), netip.MustParseAddrPort("127.0.0.1:8080"))
		s, err := NewClientStream(ctx, TunToClient, raw, id, "test", 0, 0)
		if err != nil {
			done <- err
			return
		}
		child, stop := context.WithCancel(ctx)
		ep := NewConnEndpoint(s, local, stop, nil, nil)
		ep.Start(child)
		<-ep.Done()
		done <- nil
	}()
	qs, err := peer.AcceptStream(ctx)
	require.NoError(t, err)
	s, err := NewServerStream(ctx, ClientToManager, NewQuicServerStream(peer, qs))
	require.NoError(t, err)
	require.NoError(t, s.Send(ctx, NewMessage(Normal, []byte("response"))))
	// net.Pipe blocks the local write until the app reads the rest or closes.
	_, err = io.ReadFull(app, make([]byte, 1))
	require.NoError(t, err)
	require.NoError(t, app.Close())
	// Send more than the stream window and the reader queue can hold. The
	// receiver must keep reading even after the local writer has failed.
	require.NoError(t, qs.SetWriteDeadline(time.Now().Add(3*time.Second)))
	chunk := NewMessage(Normal, make([]byte, 16<<10))
	for i := 0; i < 128; i++ {
		require.NoError(t, s.Send(ctx, chunk))
	}
	require.NoError(t, s.CloseSend(ctx))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("endpoint did not finish")
	}
}

// A peer can read StreamInfo and leave the connection alive without replying.
func TestQuicInitialStreamTimeout(t *testing.T) {
	ctx, cancel := testContext(t, 10*time.Second)
	defer cancel()
	ln, err := quic.ListenAddr("127.0.0.1:0", generateQuicTLSConfig(t), &quic.Config{MaxIncomingStreams: 1})
	require.NoError(t, err)
	defer ln.Close()
	conn, err := quic.DialAddr(ctx, ln.Addr().String(), &tls.Config{InsecureSkipVerify: true, NextProtos: []string{QuicALPN}}, nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseWithError(0, "") }()
	peer, err := ln.Accept(ctx)
	require.NoError(t, err)
	id := NewConnID(types.ProtoTCP, netip.MustParseAddrPort("127.0.0.1:1001"), netip.MustParseAddrPort("192.0.2.1:8081"))
	for _, test := range []string{"timeout", "cancel", "healthy"} {
		t.Run(test, func(t *testing.T) {
			setup, stop := context.WithCancel(ctx)
			defer stop()
			raw, err := NewQuicProvider(conn).Tunnel(setup)
			require.NoError(t, err)
			budget := 250 * time.Millisecond
			if test == "cancel" {
				budget = 0 // Only caller cancellation can end this handshake.
			}
			result := make(chan error, 1)
			go func() {
				s, err := NewClientStream(setup, ClientToManager, raw, id, "session", 0, budget)
				if err == nil {
					_, err = s.Receive(ctx)
				}
				result <- err
			}()
			incoming, err := peer.AcceptStream(ctx)
			require.NoError(t, err)
			// Match the manager: release both directions when this handler returns.
			defer incoming.CancelRead(0)
			defer func() { _ = incoming.Close() }()
			server := NewQuicServerStream(peer, incoming)
			if test == "healthy" {
				s, err := NewServerStream(ctx, ManagerToClient, server)
				require.NoError(t, err)
				time.Sleep(2 * budget)
				require.NoError(t, s.Send(ctx, NewMessage(Normal, []byte("ok"))))
			} else {
				_, err = server.Recv()
				require.NoError(t, err)
				if test == "cancel" {
					stop()
				}
			}
			select {
			case err := <-result:
				switch test {
				case "healthy":
					require.NoError(t, err)
				case "timeout":
					require.ErrorIs(t, err, context.DeadlineExceeded)
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("stream setup did not finish")
			}
		})
	}
}
