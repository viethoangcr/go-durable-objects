package actor

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"sync"
	"unicode/utf8"

	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/protobuf/proto"
)

// Frame is one stream protocol message.
type Frame = pb.StreamMessage

const (
	maxFrame      = 32 << 10
	maxPayload    = 16 << 10
	maxAttachment = 4096
	queueBytes    = 256 << 10
)

// StreamConfig opts a namespace into subscriptions. Ping and Pong are
// application frame types, independent of WebSocket control frames.
type StreamConfig struct {
	Ping, Pong string
}

func (c StreamConfig) valid() bool {
	return validTag(c.Ping) && validTag(c.Pong) && (c.Ping == "") == (c.Pong == "") &&
		!slices.Contains([]string{"attach", "ephemeral.broadcast", "invoke", "subscribe"}, c.Ping)
}

// StreamInfo snapshots a connected stream's routing tags and attachment.
type StreamInfo struct {
	Tag        string
	Tags       []string
	Attachment []byte
}

type streamHub struct {
	mu      sync.Mutex
	members map[*subscription]struct{}
}

type subscription struct {
	ctx        context.Context
	cancel     context.CancelFunc
	manager    *Manager
	actor      *instance
	key        Key
	tag        string
	tags       []string
	attachment []byte
	out        chan *Frame
	queued     int

	// Only the single reader advances replay and live delivery.
	started      bool
	cursor, head uint64
	page         []*Frame
}

func validTag(tag string) bool { return len(tag) <= 128 && utf8.ValidString(tag) }

func validateEphemeralFrame(tag, kind string, payload []byte) (*Frame, error) {
	if !validTag(tag) || kind == "" || len(kind) > 128 || !utf8.ValidString(kind) || len(payload) > maxPayload {
		return nil, ErrInvalid
	}
	f := &Frame{Tag: tag, Type: kind, Payload: bytes.Clone(payload)}
	if proto.Size(f) > maxFrame {
		return nil, ErrInvalid
	}
	return f, nil
}

// BroadcastEphemeral dispatches a zero-sequence frame directly to currently
// connected local subscribers of key without entering the actor mailbox or
// touching SQLite or object storage. Returns nil if key is not currently
// resident locally.
func (m *Manager) BroadcastEphemeral(key Key, tag, kind string, payload []byte) error {
	if err := m.validateKey(context.Background(), key); err != nil {
		return err
	}
	def, ok := m.registry[key.Namespace]
	if !ok || def.Streams == nil {
		return ErrNotFound
	}
	f, err := validateEphemeralFrame(tag, kind, payload)
	if err != nil {
		return err
	}
	m.mu.Lock()
	a := m.actors[key]
	if a != nil && a.closed {
		a = nil
	}
	m.mu.Unlock()
	if a == nil {
		return nil
	}
	a.hub.broadcast(f)
	return nil
}

func (h *streamHub) accept(s *subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.members == nil {
		h.members = make(map[*subscription]struct{})
	}
	h.members[s] = struct{}{}
}

func (h *streamHub) empty() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.members) == 0
}

func (h *streamHub) stop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.members {
		s.cancel()
	}
	clear(h.members)
}

func (s *subscription) matches(tag string) bool {
	return tag == "" || s.tag == tag || slices.Contains(s.tags, tag)
}

// GetStreams snapshots local owner-side attachments. Tags are routing hints,
// not authorization. An empty tag returns all connected streams.
func (m *Manager) GetStreams(key Key, tag string) []StreamInfo {
	m.mu.Lock()
	a := m.actors[key]
	m.mu.Unlock()
	if a == nil {
		return nil
	}
	a.hub.mu.Lock()
	defer a.hub.mu.Unlock()
	var result []StreamInfo
	for s := range a.hub.members {
		if s.matches(tag) && s.ctx.Err() == nil {
			result = append(result, StreamInfo{s.tag, slices.Clone(s.tags), bytes.Clone(s.attachment)})
		}
	}
	return result
}

func (h *streamHub) broadcast(f *Frame) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.members {
		if f.Seq != 0 && s.tag == f.Tag || f.Seq == 0 && s.matches(f.Tag) {
			s.offerLocked(f)
		}
	}
}

// The hub never waits for a writer. Frames are immutable and may be shared.
func (s *subscription) offerLocked(f *Frame) {
	size := proto.Size(f)
	if size <= maxFrame && size <= queueBytes-s.queued {
		select {
		case s.out <- f:
			s.queued += size
			return
		default:
		}
	}
	delete(s.actor.hub.members, s)
	s.cancel()
}

func (s *subscription) Close() {
	s.cancel()
	if s.actor != nil {
		h := &s.actor.hub
		h.mu.Lock()
		delete(h.members, s)
		h.mu.Unlock()
	}
}

func (s *subscription) Done() <-chan struct{} { return s.ctx.Done() }

func (s *subscription) Send(f *Frame) error {
	if s.ctx.Err() != nil || !s.manager.live() {
		return ErrUnavailable
	}
	cfg := s.actor.def.Streams
	var reply *Frame
	switch f.Type {
	case cmp.Or(cfg.Ping, "ping"):
		reply = &Frame{Type: cmp.Or(cfg.Pong, "pong"), Payload: f.Payload}
	case "attach":
		reply = &Frame{Type: "attached", Attachment: f.Attachment}
	case "ephemeral.broadcast":
		s.actor.hub.broadcast(&Frame{Type: f.Type, Tag: f.Tag, Payload: f.Payload})
		return nil
	case "invoke":
		req := &Request{Namespace: s.key.Namespace, ActorId: s.key.ID, Method: f.Method,
			Payload: f.Payload, IdempotencyKey: f.IdempotencyKey}
		r, err := s.manager.invokeAt(s.ctx, req, 0, s)
		if err != nil {
			return err
		}
		reply = &Frame{Type: "result", Payload: r.Payload, IdempotencyKey: f.IdempotencyKey}
	default:
		return ErrInvalid
	}
	h := &s.actor.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	if f.Type == "attach" {
		s.attachment = f.Attachment
	}
	s.offerLocked(reply)
	return nil
}

func (s *subscription) Recv() (*Frame, error) {
	if !s.started {
		s.started = true
		return &Frame{Type: "subscribed", HeadSeq: s.head, Tag: s.tag}, nil
	}
	for s.ctx.Err() == nil {
		var f *Frame
		if s.cursor < s.head {
			if len(s.page) == 0 {
				if err := s.readPage(0, false); err != nil {
					return nil, err
				}
			}
			f, s.page = s.page[0], s.page[1:]
		} else {
			select {
			case <-s.ctx.Done():
				return nil, ErrUnavailable
			case f = <-s.out:
				s.actor.hub.mu.Lock()
				s.queued -= proto.Size(f)
				s.actor.hub.mu.Unlock()
			}
			if f.Seq == 0 {
				return f, nil
			}
			if f.Seq <= s.cursor {
				continue // a live notification overlapped the replay snapshot
			}
		}
		if f.Seq != s.cursor+1 {
			return nil, ErrUnavailable
		}
		s.cursor++
		return f, nil
	}
	return nil, ErrUnavailable
}
