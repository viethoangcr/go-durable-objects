package client

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// timeline serves one scripted session per connection and records each cursor.
func timeline(t *testing.T, sessions ...func(*websocket.Conn)) (string, chan uint64) {
	t.Helper()
	cursors := make(chan uint64, 32)
	n := make(chan int, 1)
	n <- 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var upgrade websocket.Upgrader
		conn, err := upgrade.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var f frame
		if err := conn.ReadJSON(&f); err != nil || f.Type != "subscribe" {
			t.Errorf("first frame = %+v, %v", f, err)
			return
		}
		i := <-n
		n <- i + 1
		cursors <- f.AfterSeq
		sessions[min(i, len(sessions)-1)](conn)
	}))
	t.Cleanup(server.Close)
	return server.URL, cursors
}

func subscribed(conn *websocket.Conn, head uint64, seqs ...uint64) {
	conn.WriteJSON(frame{Type: "subscribed", HeadSeq: head})
	for _, seq := range seqs {
		conn.WriteJSON(frame{Type: "changed", Seq: seq, Payload: []byte("data")})
	}
}

func hangUp(conn *websocket.Conn, code int) {
	conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
}

func hold(conn *websocket.Conn) { conn.ReadMessage() }

func subscribe(t *testing.T, url string, opts StreamOptions) *Stream {
	t.Helper()
	opts.Namespace, opts.ActorID = "inventory", "acme:widget"
	s, err := newClient(t, Config{BaseURL: url}).Subscribe(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func next(t *testing.T, s *Stream) (Event, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return s.Next(ctx)
}

func apply(t *testing.T, s *Stream, seqs ...uint64) {
	t.Helper()
	for _, seq := range seqs {
		event, err := next(t, s)
		if err != nil || event.Seq != seq {
			t.Fatalf("Next = %+v, %v, want seq %d", event, err, seq)
		}
		if err := s.Ack(seq); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStreamResumesFromTheAcknowledgedCursor(t *testing.T) {
	url, cursors := timeline(t,
		func(c *websocket.Conn) { subscribed(c, 3, 1, 2, 3); hangUp(c, 1012) },
		func(c *websocket.Conn) { hangUp(c, 1013) },
		func(c *websocket.Conn) { subscribed(c, 3, 2, 3, 4, 4, 6) }, // duplicates, then a gap
		func(c *websocket.Conn) { subscribed(c, 6, 5, 6); hold(c) },
	)
	failures := make(chan error, 8)
	s := subscribe(t, url, StreamOptions{Reconnect: true, OnDisconnect: func(err error) { failures <- err }})
	event, err := next(t, s)
	if again, _ := next(t, s); err != nil || again.Seq != event.Seq {
		t.Fatalf("an unacknowledged event was not returned again: %+v, %v", again, err)
	}
	if err := s.Ack(2); !errors.Is(err, ErrInvalid) {
		t.Errorf("skipping an event = %v", err)
	}
	apply(t, s, 1, 2, 3, 4, 5, 6)
	if err := s.Ack(1); err != nil || s.Cursor() != 6 || s.Head() != 6 {
		t.Errorf("cursor = %d, head = %d, %v", s.Cursor(), s.Head(), err)
	}
	for _, want := range []error{ErrUnavailable, ErrOverloaded, ErrGap} {
		if err := <-failures; !errors.Is(err, want) {
			t.Errorf("disconnect = %v, want %v", err, want)
		}
	}
	got := []uint64{<-cursors, <-cursors, <-cursors, <-cursors}
	if got[0] != 0 || !slices.IsSorted(got) || got[3] > 4 {
		t.Errorf("subscribed after %v", got)
	}
}

func TestStreamWithoutReconnectEnds(t *testing.T) {
	url, _ := timeline(t, func(c *websocket.Conn) { subscribed(c, 1, 1); hangUp(c, 1012) })
	s := subscribe(t, url, StreamOptions{})
	apply(t, s, 1)
	if _, err := next(t, s); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Next = %v", err)
	}
}

func TestStreamGenerationChange(t *testing.T) {
	reject := func(c *websocket.Conn) { hangUp(c, 1008) }
	for name, tt := range map[string]struct {
		sessions []func(*websocket.Conn)
		after    uint64
		want     error
	}{
		"shorter timeline":     {[]func(*websocket.Conn){func(c *websocket.Conn) { subscribed(c, 9); hangUp(c, 1012) }, func(c *websocket.Conn) { subscribed(c, 7) }}, 5, ErrGenerationChanged},
		"cursor above head":    {[]func(*websocket.Conn){reject, func(c *websocket.Conn) { subscribed(c, 4) }}, 5, ErrGenerationChanged},
		"rejected for another": {[]func(*websocket.Conn){reject, func(c *websocket.Conn) { subscribed(c, 5) }}, 5, ErrInvalid},
		"rejected from zero":   {[]func(*websocket.Conn){reject}, 0, ErrInvalid},
	} {
		t.Run(name, func(t *testing.T) {
			url, _ := timeline(t, tt.sessions...)
			s := subscribe(t, url, StreamOptions{AfterSeq: tt.after, Reconnect: true})
			if _, err := next(t, s); !errors.Is(err, tt.want) || s.Cursor() != tt.after {
				t.Errorf("Next = %v, cursor %d", err, s.Cursor())
			}
		})
	}
}

func TestStreamBufferIsBounded(t *testing.T) {
	for name, tt := range map[string]struct {
		head, fits uint64
		payload    int
	}{
		"events": {maxQueuedEvents + 2, maxQueuedEvents, 1},
		"bytes":  {6, 4, maxQueuedBytes / 4},
	} {
		t.Run(name, func(t *testing.T) {
			send := func(c *websocket.Conn, from uint64) {
				subscribed(c, tt.head)
				for seq := from; seq <= tt.head; seq++ {
					c.WriteJSON(frame{Type: "changed", Seq: seq, Payload: make([]byte, tt.payload)})
				}
				hold(c)
			}
			url, cursors := timeline(t,
				func(c *websocket.Conn) { send(c, 1) },
				func(c *websocket.Conn) { send(c, tt.fits+1) })
			full := make(chan error, 1)
			s := subscribe(t, url, StreamOptions{Reconnect: true, OnDisconnect: func(err error) { full <- err }})
			if err := <-full; !errors.Is(err, ErrBufferFull) {
				t.Fatalf("disconnect = %v", err)
			}
			for seq := range tt.head {
				apply(t, s, seq+1)
			}
			if first, second := <-cursors, <-cursors; first != 0 || second != tt.fits {
				t.Errorf("subscribed after %d, then %d", first, second)
			}
		})
	}
}

func TestStreamIgnoresEphemeralMessages(t *testing.T) {
	url, _ := timeline(t, func(c *websocket.Conn) {
		subscribed(c, 2, 1)
		c.WriteJSON(frame{Type: "ephemeral.broadcast", Payload: []byte("typing")})
		c.WriteJSON(frame{Type: "changed", Seq: 2})
		hold(c)
	})
	apply(t, subscribe(t, url, StreamOptions{}), 1, 2)
}

func TestStreamCancellation(t *testing.T) {
	url, _ := timeline(t, func(c *websocket.Conn) { subscribed(c, 2, 1, 2); hold(c) })
	ctx, cancel := context.WithCancel(t.Context())
	s, err := newClient(t, Config{BaseURL: url}).Subscribe(ctx, StreamOptions{Namespace: "a", ActorID: "b", Reconnect: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := next(t, s); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := next(t, s); !errors.Is(err, context.Canceled) {
		t.Errorf("Next = %v", err)
	}
	s.Close()
	if err := s.Ack(1); err != nil || s.Cursor() != 1 {
		t.Errorf("the event being applied could not be acknowledged: %v", err)
	}
	waiting := subscribe(t, url, StreamOptions{AfterSeq: 2})
	ctx, cancel = context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := waiting.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Next with a deadline = %v", err)
	}
}

func TestStreamFrameJSON(t *testing.T) {
	out, err := json.Marshal(frame{Type: "changed"})
	if err != nil || string(out) != `{"type":"changed"}` {
		t.Fatalf("zero frame = %s, %v; want {\"type\":\"changed\"}", out, err)
	}
	var f frame
	if err := json.Unmarshal([]byte(`{"type":"changed","seq":"1","headSeq":"3"}`), &f); err != nil || f.Seq != 1 || f.HeadSeq != 3 {
		t.Fatalf("decoded frame = %+v, %v", f, err)
	}
}

func TestStreamUpgradeRefused(t *testing.T) {
	url, requests := backend(t, reply(503), reply(401))
	c := newClient(t, Config{BaseURL: url, Headers: func(_ context.Context, h http.Header) error {
		h.Set("Authorization", "Bearer x")
		return nil
	}})
	s, err := c.Subscribe(t.Context(), StreamOptions{Namespace: "inventory", ActorID: "a/b", Reconnect: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := next(t, s); !errors.Is(err, ErrUnauthenticated) {
		t.Errorf("Next = %v", err)
	}
	got := requests()
	if len(got) != 2 || !strings.HasSuffix(got[1].path, "/inventory/a%2Fb/ws") || got[1].header.Get("Authorization") != "Bearer x" {
		t.Errorf("upgrades = %+v", got)
	}
}
