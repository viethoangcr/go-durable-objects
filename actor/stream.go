package actor

import (
	"context"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Wire permits one reader and one writer concurrently. Returning from the
// transport handler must interrupt blocked I/O.
type Wire interface {
	Send(*Frame) error
	Recv() (*Frame, error)
}

// Endpoint is one side of a stream bridge.
type Endpoint interface {
	Wire
	Done() <-chan struct{}
	Close()
}

// StreamRoute selects a local incarnation by epoch or returns an open proxy.
type StreamRoute func(ctx context.Context, first *Frame, local func(epoch uint64) (Endpoint, error)) (Endpoint, error)

type streamSlot struct{ cancel context.CancelFunc }

func (m *Manager) live() bool {
	select {
	case <-m.fenced:
		return false
	default:
	}
	p, ok := m.pub.(interface{ Live() bool })
	return !ok || p.Live()
}

func (m *Manager) subscribe(ctx context.Context, f *Frame, epoch uint64) (Endpoint, error) {
	if m.registry[f.Namespace].Streams == nil {
		return nil, ErrNotFound
	}
	ctx, cancel := context.WithCancel(ctx)
	s := &subscription{manager: m, ctx: ctx, cancel: cancel, key: Key{f.Namespace, f.ActorId},
		tag: f.Tag, tags: f.Tags, attachment: f.Attachment, cursor: f.AfterSeq, out: make(chan *Frame, 64)}
	if err := s.readPage(epoch, true); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func validFrame(f *Frame) bool {
	if f == nil || f.Type == "" || f.Seq != 0 || f.HeadSeq != 0 || len(f.Payload) > maxPayload ||
		len(f.Attachment) > maxAttachment || !validTag(f.Tag) || len(f.Tags) > 16 || proto.Size(f) > maxFrame {
		return false
	}
	for _, tag := range f.Tags {
		if !validTag(tag) || tag == "" {
			return false
		}
	}
	return true
}

// ServeStream bounds admission before the first frame, including proxy-only
// streams and clients that never finish the handshake.
func (m *Manager) ServeStream(parent context.Context, wire Wire, route StreamRoute) (err error) {
	parent, done := m.tel.Start(parent, "stream")
	defer func() { done(err) }()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	slot := &streamSlot{cancel}
	m.mu.Lock()
	if m.closed || m.drainingStreams {
		m.mu.Unlock()
		return ErrUnavailable
	}
	if len(m.streams) >= m.opts.Admission.MaxStreams {
		m.mu.Unlock()
		m.tel.Rejections.WithLabelValues("overloaded").Inc()
		return ErrOverloaded
	}
	m.streams[slot] = struct{}{}
	m.tel.Streams.Inc()
	defer m.tel.Streams.Dec()
	m.wg.Add(1)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.streams, slot)
		m.mu.Unlock()
		m.wg.Done()
	}()
	f, err := firstFrame(ctx, wire)
	if err != nil {
		return err
	}
	if err := m.validateKey(ctx, Key{f.Namespace, f.ActorId}); err != nil {
		return err
	}
	if route == nil && m.registry[f.Namespace].Streams == nil {
		return ErrNotFound
	}
	if !m.live() {
		return ErrUnavailable
	}
	local := func(epoch uint64) (Endpoint, error) { return m.subscribe(ctx, f, epoch) }
	timer := time.AfterFunc(30*time.Second, cancel)
	var endpoint Endpoint
	if route == nil {
		endpoint, err = local(0)
	} else {
		endpoint, err = route(ctx, f, local)
	}
	timer.Stop()
	if err != nil {
		return err
	}
	defer endpoint.Close()
	return m.bridge(ctx, cancel, wire, endpoint)
}

func firstFrame(ctx context.Context, wire Wire) (*Frame, error) {
	first := make(chan *Frame, 1)
	refused := make(chan error, 1)
	go func() {
		f, err := wire.Recv()
		if denied, ok := errors.AsType[*accessError](err); ok {
			refused <- denied
			return
		}
		if err != nil {
			f = nil
		}
		first <- f
	}()
	select {
	case <-ctx.Done():
		return nil, ErrUnavailable
	case <-time.After(10 * time.Second):
		if w, ok := wire.(*authorizedWire); ok && w.received.Load() {
			return nil, ErrUnavailable // the hook is slow, not the client
		}
		return nil, ErrInvalid
	case err := <-refused:
		return nil, err
	case f := <-first:
		if !validFrame(f) || f.Type != "subscribe" {
			return nil, ErrInvalid
		}
		return f, nil
	}
}

func (m *Manager) bridge(ctx context.Context, cancel context.CancelFunc, wire Wire, endpoint Endpoint) error {
	result := make(chan error, 2)
	go func() {
		for ctx.Err() == nil {
			msg, err := wire.Recv()
			if errors.Is(err, io.EOF) {
				return // gRPC half-close: keep the subscription readable
			}
			if denied, ok := errors.AsType[*accessError](err); ok {
				result <- denied
				return
			}
			if err != nil || !validFrame(msg) || msg.Namespace != "" || msg.ActorId != "" ||
				msg.AfterSeq != 0 || len(msg.Tags) != 0 || msg.Type == "subscribe" {
				result <- ErrInvalid
				return
			}
			if ctx.Err() != nil || !m.live() {
				result <- ErrUnavailable
				return
			}
			if err := endpoint.Send(msg); err != nil {
				result <- err
				return
			}
		}
	}()
	go func() {
		for ctx.Err() == nil {
			msg, err := endpoint.Recv()
			if err != nil {
				result <- err
				return
			}
			if !m.live() || ctx.Err() != nil {
				result <- ErrUnavailable
				return
			}
			// A gRPC Send can block indefinitely on flow control. Returning
			// from the handler cancels it, even if no further events arrive.
			timeout := time.AfterFunc(10*time.Second, cancel)
			err = wire.Send(msg)
			timeout.Stop()
			if err != nil {
				result <- ErrUnavailable
				return
			}
		}
	}()
	select {
	case <-ctx.Done():
	case <-endpoint.Done():
	case err := <-result:
		return err
	}
	return ErrUnavailable
}

// DrainStreams stops admission and spreads existing disconnects across window.
func (m *Manager) DrainStreams(ctx context.Context, window time.Duration) {
	m.mu.Lock()
	m.drainingStreams = true
	slots := make([]*streamSlot, 0, len(m.streams))
	for slot := range m.streams {
		slots = append(slots, slot)
	}
	m.mu.Unlock()
	start := time.Now()
	for i, slot := range slots {
		if i > 0 && window > 0 {
			at := start.Add(window * time.Duration(i) / time.Duration(len(slots)-1))
			select {
			case <-ctx.Done():
			case <-time.After(time.Until(at)):
			}
		}
		slot.cancel()
	}
}

// StreamStatus maps a stream error to its public gRPC status.
func StreamStatus(err error) error {
	switch {
	case errors.Is(err, ErrInvalid), errors.Is(err, ErrNotFound), errors.Is(err, ErrConflict), errors.Is(err, ErrOverloaded),
		errors.Is(err, ErrUnauthenticated), errors.Is(err, ErrForbidden):
		code, _, message := classify(err)
		return status.Error(code, message)
	default:
		return status.Error(codes.Unavailable, "stream disconnected; resume from last contiguous sequence")
	}
}

// Stream serves the bidirectional ActorService.Stream RPC.
func (s Server) Stream(w grpc.BidiStreamingServer[Frame, Frame]) error {
	ctx, err := s.authenticate(s.Manager.tel.Incoming(w.Context()), func() Credentials { return grpcCredentials(w.Context()) })
	if err != nil {
		return StreamStatus(err)
	}
	return StreamStatus(s.serveStream(ctx, w, TransportGRPCStream, Key{}))
}
