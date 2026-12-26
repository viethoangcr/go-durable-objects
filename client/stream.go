package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	maxFrameBytes   = 128 << 10
	maxPayloadBytes = 16 << 10
	pingInterval    = 15 * time.Second
	silenceLimit    = 45 * time.Second // also covers the server's 30s open limit
	writeTimeout    = 10 * time.Second
)

// StreamOptions selects one actor timeline.
type StreamOptions struct {
	Namespace string
	ActorID   string
	// Tag is the durable timeline. Tags adds ephemeral audiences.
	Tag        string
	Tags       []string
	Attachment []byte
	// AfterSeq is the last durable event already applied. It belongs to one actor
	// generation.
	AfterSeq uint64
	// Reconnect resumes from the cursor after a disconnect, with the client's
	// backoff, until the context ends. Otherwise the first disconnect is final.
	Reconnect bool
	// OnDisconnect, if set, observes each failure before a reconnect. It runs on
	// the connection goroutine and must not block.
	OnDisconnect func(error)
	// BufferEvents and BufferBytes bound events that are not acknowledged yet.
	// Zero means 1024 events and 256 KiB of payload.
	BufferEvents int
	BufferBytes  int
}

// Event is a durable event, or an ephemeral message when Seq is zero.
type Event struct {
	Seq     uint64
	Type    string
	Tag     string
	Payload []byte
}

type frame struct {
	Type       string   `json:"type"`
	Tag        string   `json:"tag,omitempty"`
	Tags       []string `json:"tags,omitempty"`
	Payload    []byte   `json:"payload,omitempty"`
	Attachment []byte   `json:"attachment,omitempty"`
	AfterSeq   uint64   `json:"afterSeq,omitempty,string"`
	Seq        uint64   `json:"seq,omitempty,string"`
	HeadSeq    uint64   `json:"headSeq,omitempty,string"`
}

// Stream follows one timeline. Call Next and Ack from one goroutine.
type Stream struct {
	client    *Client
	opts      StreamOptions
	url       string
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	changed   chan struct{} // an event was queued
	drained   chan struct{} // the queue became empty
	ephemeral chan Event
	writing   sync.Mutex

	mu     sync.Mutex
	conn   *websocket.Conn // nil unless subscribed
	queue  []Event         // cursor+1 through tail
	bytes  int
	cursor uint64
	tail   uint64
	head   uint64
	err    error
}

// Subscribe starts following a timeline until ctx ends or Close is called.
// Connection failures are reported by Next. To change the actor through the same
// service, use Call: it reports the status that a stream cannot.
func (c *Client) Subscribe(ctx context.Context, opts StreamOptions) (*Stream, error) {
	target, err := c.url(opts.Namespace, opts.ActorID, "ws")
	if err != nil {
		return nil, err
	}
	if opts.BufferEvents < 0 || opts.BufferBytes < 0 {
		return nil, invalid("buffer limits must not be negative")
	}
	setDefault(&opts.BufferEvents, 1024)
	setDefault(&opts.BufferBytes, 256<<10)
	opts.Tags, opts.Attachment = slices.Clone(opts.Tags), bytes.Clone(opts.Attachment)
	ctx, cancel := context.WithCancel(ctx)
	s := &Stream{
		client: c, opts: opts, url: "ws" + strings.TrimPrefix(target, "http"), ctx: ctx, cancel: cancel,
		done: make(chan struct{}), changed: make(chan struct{}, 1), drained: make(chan struct{}, 1),
		ephemeral: make(chan Event, 64), cursor: opts.AfterSeq, tail: opts.AfterSeq, head: opts.AfterSeq,
	}
	go func() {
		err := s.run()
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.ephemeral)
		close(s.done)
	}()
	return s, nil
}

// Next returns the oldest durable event that is not acknowledged, waiting for
// one if needed. Until Ack, it returns the same event again. Queued events are
// returned before the error that ended the stream.
func (s *Stream) Next(ctx context.Context) (Event, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Event{}, err
		}
		s.mu.Lock()
		if len(s.queue) > 0 && s.ctx.Err() == nil {
			event := s.queue[0]
			s.mu.Unlock()
			return event, nil
		}
		err := s.err
		s.mu.Unlock()
		if err != nil {
			return Event{}, err
		}
		select {
		case <-ctx.Done():
		case <-s.changed:
		case <-s.done:
		}
	}
}

// Ack advances the cursor after the application applied the event from Next.
// Acknowledging an older event again does nothing; skipping one is an error.
func (s *Stream) Ack(seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq <= s.cursor {
		return nil
	}
	if seq != s.cursor+1 || len(s.queue) == 0 {
		return invalid("only the event returned by Next can be acknowledged")
	}
	s.bytes -= len(s.queue[0].Payload)
	s.queue[0] = Event{}
	s.queue = s.queue[1:]
	s.cursor = seq
	if len(s.queue) == 0 {
		notify(s.drained)
	}
	return nil
}

// Cursor returns the last acknowledged sequence.
func (s *Stream) Cursor() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor
}

// Head returns the newest sequence known to exist. Replay has caught up when
// Cursor reaches it.
func (s *Stream) Head() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return max(s.head, s.tail)
}

// Ephemeral returns messages that have no sequence and are never replayed. It
// holds 64 messages, drops new ones when full and closes with the stream.
func (s *Stream) Ephemeral() <-chan Event { return s.ephemeral }

// Broadcast sends one ephemeral message to streams of this actor that match tag,
// including this one; an empty tag matches all. It is never retried and fails
// with ErrUnavailable while disconnected.
func (s *Stream) Broadcast(tag string, payload []byte) error {
	if len(payload) > maxPayloadBytes {
		return &Error{Kind: ErrTooLarge}
	}
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return &Error{Kind: ErrUnavailable}
	}
	if err := s.write(conn, frame{Type: "ephemeral.broadcast", Tag: tag, Payload: payload}); err != nil {
		return &Error{Kind: ErrUnavailable, Cause: err}
	}
	return nil
}

// Close disconnects and waits for the connection to end. Cursor and Ack still
// work, so an event being applied can be finished.
func (s *Stream) Close() {
	s.cancel()
	<-s.done
}

func (s *Stream) run() error {
	for failures := 0; ; {
		tail, start := s.position(), time.Now()
		err := s.session()
		if s.ctx.Err() != nil {
			return s.ctx.Err()
		}
		if !s.opts.Reconnect || !err.retry {
			return err
		}
		if s.opts.OnDisconnect != nil {
			s.opts.OnDisconnect(err)
		}
		if errors.Is(err, ErrBufferFull) {
			// Reconnecting sooner would only fill the buffer again.
			if err := s.waitDrained(); err != nil {
				return err
			}
			failures = 0
			continue
		}
		if s.position() > tail || time.Since(start) > pingInterval {
			failures = 0
		}
		failures++
		if err := sleep(s.ctx, s.client.cfg.Retry.backoff(failures)); err != nil {
			return err
		}
	}
}

func (s *Stream) position() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tail
}

func (s *Stream) waitDrained() error {
	for {
		s.mu.Lock()
		empty := len(s.queue) == 0
		s.mu.Unlock()
		if empty {
			return nil
		}
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-s.drained:
		}
	}
}

// session runs one connection and returns why it ended.
func (s *Stream) session() *Error {
	cursor, head := s.Cursor(), s.Head()
	conn, first, err := s.open(cursor)
	if err != nil {
		if cursor > 0 && isPolicyClose(err) && s.regressed(head) {
			return &Error{Kind: ErrGenerationChanged}
		}
		return err
	}
	defer conn.Close()
	if first.HeadSeq < head {
		return &Error{Kind: ErrGenerationChanged}
	}
	defer context.AfterFunc(s.ctx, func() {
		conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
		conn.Close()
	})()

	s.mu.Lock()
	s.conn, s.head = conn, first.HeadSeq
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.conn = nil
		s.mu.Unlock()
	}()
	stop := make(chan struct{})
	defer close(stop)
	go keepAlive(conn, stop)
	for {
		f, err := read(conn)
		if err != nil {
			// The subscription was accepted, so a policy close here means expired
			// credentials or a refused broadcast. A new connection can succeed.
			err.retry = true
			return err
		}
		if f.Seq == 0 {
			select {
			case s.ephemeral <- f.event():
			default:
			}
			continue
		}
		if err := s.receive(f); err != nil {
			return err
		}
	}
}

func (s *Stream) receive(f frame) *Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.Seq <= s.tail {
		return nil
	}
	if f.Seq != s.tail+1 {
		return &Error{Kind: ErrGap, retry: true}
	}
	if len(s.queue) >= s.opts.BufferEvents || len(s.queue) > 0 && s.bytes+len(f.Payload) > s.opts.BufferBytes {
		return &Error{Kind: ErrBufferFull, retry: true}
	}
	s.queue = append(s.queue, f.event())
	s.bytes += len(f.Payload)
	s.tail = f.Seq
	notify(s.changed)
	return nil
}

// open connects, subscribes and returns the subscribed reply.
func (s *Stream) open(after uint64) (*websocket.Conn, frame, *Error) {
	header := make(http.Header)
	if err := s.client.addHeaders(s.ctx, header, s.opts.Namespace, s.opts.ActorID); err != nil {
		return nil, frame{}, &Error{Cause: err, retry: true}
	}
	conn, res, err := s.client.dialer.DialContext(s.ctx, s.url, header)
	if err != nil {
		if res != nil {
			return nil, frame{}, upgradeError(res.StatusCode)
		}
		return nil, frame{}, &Error{Kind: ErrUnavailable, Cause: err, retry: true}
	}
	defer context.AfterFunc(s.ctx, func() { conn.Close() })()
	conn.SetReadLimit(maxFrameBytes)
	conn.SetReadDeadline(time.Now().Add(silenceLimit))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(silenceLimit)) })
	err = s.write(conn, frame{Type: "subscribe", Tag: s.opts.Tag, Tags: s.opts.Tags, Attachment: s.opts.Attachment, AfterSeq: after})
	if err != nil {
		conn.Close()
		return nil, frame{}, &Error{Kind: ErrUnavailable, Cause: err, retry: true}
	}
	first, failure := read(conn)
	if failure == nil && first.Type != "subscribed" {
		failure = &Error{Kind: ErrUnavailable, Cause: errors.New("unexpected first frame"), retry: true}
	}
	if failure != nil {
		conn.Close()
		return nil, frame{}, failure
	}
	return conn, first, nil
}

// regressed reports whether the timeline is now shorter than head. The server
// refuses a cursor above the new head with the same close code as any other bad
// subscription, so ask for the head from zero.
func (s *Stream) regressed(head uint64) bool {
	conn, first, err := s.open(0)
	if err != nil {
		return false
	}
	conn.Close()
	return first.HeadSeq < head
}

func (s *Stream) write(conn *websocket.Conn, f frame) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return conn.WriteJSON(f)
}

func read(conn *websocket.Conn) (frame, *Error) {
	var f frame
	_, raw, err := conn.ReadMessage()
	if err == nil {
		conn.SetReadDeadline(time.Now().Add(silenceLimit))
		if err = json.Unmarshal(raw, &f); err == nil {
			return f, nil
		}
	}
	e := &Error{Kind: ErrUnavailable, Cause: err, retry: true}
	if websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		e.Kind, e.retry = ErrInvalid, false
	} else if websocket.IsCloseError(err, websocket.CloseTryAgainLater) {
		e.Kind = ErrOverloaded
	}
	return frame{}, e
}

func upgradeError(status int) *Error {
	e := statusError(status)
	e.Unknown = false
	e.retry = e.retry || status >= http.StatusInternalServerError
	return e
}

func isPolicyClose(err *Error) bool {
	return websocket.IsCloseError(err.Cause, websocket.ClosePolicyViolation)
}

func keepAlive(conn *websocket.Conn, stop <-chan struct{}) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout))
		}
	}
}

func (f frame) event() Event {
	return Event{Seq: f.Seq, Type: f.Type, Tag: f.Tag, Payload: f.Payload}
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
