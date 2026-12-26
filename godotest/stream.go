package godotest

import (
	"context"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

const frameTimeout = 10 * time.Second

// Stream is one subscription to an actor, without a network transport.
type Stream struct {
	// HeadSeq is the last committed sequence when the subscription started.
	HeadSeq uint64

	t      testing.TB
	ctx    context.Context
	cancel context.CancelFunc
	in     chan *actor.Frame
	out    chan *actor.Frame
	done   chan struct{}
	err    error // set before done closes
}

// Subscribe opens a stream on one tag, replaying events after the given
// sequence, and consumes the "subscribed" reply. The stream ends with ctx, with
// Close or when the harness closes.
func (h *Harness) Subscribe(ctx context.Context, key actor.Key, tag string, after uint64) *Stream {
	h.t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	s := &Stream{t: h.t, ctx: ctx, cancel: cancel, in: make(chan *actor.Frame, 1),
		out: make(chan *actor.Frame, 64), done: make(chan struct{})}
	s.in <- &actor.Frame{Type: "subscribe", Namespace: key.Namespace, ActorId: key.ID, Tag: tag, AfterSeq: after}
	go func() {
		defer close(s.done)
		defer cancel()
		s.err = h.Manager.ServeStream(ctx, wire{s}, nil)
	}()
	h.t.Cleanup(s.Close)
	s.HeadSeq = s.Next().GetHeadSeq()
	return s
}

// Send sends a frame, such as an "invoke" or "ping".
func (s *Stream) Send(f *actor.Frame) {
	s.t.Helper()
	select {
	case s.in <- f:
	case <-s.done:
		s.t.Fatalf("godotest: send %q: stream ended: %v", f.GetType(), s.err)
	}
}

// Next returns the next frame. It fails the test if the stream ends or nothing
// arrives within ten seconds.
func (s *Stream) Next() *actor.Frame {
	s.t.Helper()
	select {
	case f := <-s.out:
		return f
	case <-s.done:
	case <-time.After(frameTimeout):
		s.t.Fatalf("godotest: no frame within %v", frameTimeout)
	}
	select {
	case f := <-s.out: // delivered before the stream ended
		return f
	default:
		s.t.Fatalf("godotest: stream ended: %v", s.err)
		return nil
	}
}

// WantEvent fails the test unless the next frame is this durable event.
func (s *Stream) WantEvent(seq uint64, kind, payload string) {
	s.t.Helper()
	if f := s.Next(); f.GetSeq() != seq || f.GetType() != kind || string(f.GetPayload()) != payload {
		s.t.Fatalf("godotest: frame = #%d %q %q, want #%d %q %q", f.GetSeq(), f.GetType(), f.GetPayload(), seq, kind, payload)
	}
}

// Close ends the stream and waits until the actor has released it.
func (s *Stream) Close() {
	s.cancel()
	<-s.done
}

type wire struct{ s *Stream }

func (w wire) Send(f *actor.Frame) error {
	select {
	case w.s.out <- f:
		return nil
	case <-w.s.ctx.Done():
		return w.s.ctx.Err()
	}
}

func (w wire) Recv() (*actor.Frame, error) {
	select {
	case f := <-w.s.in:
		return f, nil
	case <-w.s.ctx.Done():
		return nil, w.s.ctx.Err()
	}
}
