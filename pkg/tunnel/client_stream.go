package tunnel

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type GRPCClientStream interface {
	GRPCStream
	CloseSend() error
}

func NewClientStream(ctx context.Context, tag Tag, grpcStream GRPCClientStream, id ConnID, sessionID SessionID, callDelay, dialTimeout time.Duration) (result Stream, err error) {
	// A silent QUIC peer can hold a TCP forwarder slot forever. Bound only
	// the initial exchange; an established stream may outlive the dial budget.
	if q, ok := grpcStream.(*quicClientStream); ok {
		if budget := dialTimeout + callDelay; budget > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, budget)
			defer cancel()
		}
		// Raw QUIC reads and writes do not observe the per-flow context.
		stop := context.AfterFunc(ctx, q.abort)
		defer func() {
			if !stop() {
				result, err = nil, fmt.Errorf("initial QUIC tunnel handshake: %w", ctx.Err())
			}
			if err != nil {
				q.CloseRecv()
			}
		}()
	}

	s := &clientStream{stream: newStream(tag, grpcStream)}
	s.id = id
	s.roundtripLatency = callDelay
	s.dialTimeout = dialTimeout
	s.sessionID = sessionID

	if err := s.Send(ctx, StreamInfoMessage(id, sessionID, callDelay, dialTimeout)); err != nil {
		_ = s.CloseSend(ctx)
		return nil, err
	}
	m, err := s.Receive(ctx)
	if err != nil {
		_ = s.CloseSend(ctx)
		return nil, fmt.Errorf("failed to read initial StreamOK message: %w", err)
	}
	if m.Code() != streamOK {
		_ = s.CloseSend(ctx)
		return nil, errors.New("initial message was not StreamOK")
	}
	s.peerVersion = getVersion(m)
	return s, nil
}

type clientStream struct {
	stream
}

func (s *clientStream) CloseSend(_ context.Context) error {
	return s.grpcStream.(GRPCClientStream).CloseSend()
}
