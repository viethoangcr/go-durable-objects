package actor

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Turns send ephemeral frames only once their reply is due, and leave
// no trace of them in the database.
func TestEmitEphemeral(t *testing.T) {
	reg := func(window time.Duration) Registry {
		def := fixture()["test"]
		def.Streams = &StreamConfig{}
		def.WriteBehindWindow = window
		add := def.Methods["add"].Handle
		def.Methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
			r, err := add(ctx, turn, req)
			if err == nil {
				err = turn.EmitEphemeral("", "count", r.Payload)
			}
			if req.IdempotencyKey == "rollback" {
				return nil, ErrInvalid
			}
			return r, err
		}}
		def.Methods["events"] = Method{ReadOnly: true, Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			var n int
			err := turn.SQL.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE name='_do_events'").Scan(&n)
			return &Response{Payload: []byte(strconv.Itoa(n))}, err
		}}
		return Registry{"test": def}
	}

	t.Run("published", func(t *testing.T) {
		entered, release := make(chan struct{}, 8), make(chan struct{}, 8)
		sess := &wbSession{}
		m := manager(t, reg(0), wbPub{sess}, Options{})
		s := subscribe(t, m, 0, "")
		sess.onPublish = func() { entered <- struct{}{}; <-release }
		done := invokeAsync(t.Context(), m, request("add", "a"))
		await(t, entered)
		s.actor.hub.mu.Lock()
		queued := len(s.out)
		s.actor.hub.mu.Unlock()
		if queued != 0 {
			t.Fatal("frame sent before publication")
		}
		close(release)
		if r := await(t, done); r.err != nil {
			t.Fatal(r.err)
		}
		receive(t, s, "count", 0, "1")
		if _, err := m.Invoke(t.Context(), request("add", "rollback")); err == nil {
			t.Fatal("want error")
		}
		expect(t, m, "add", "a", "1") // a replay sends nothing
		expect(t, m, "add", "b", "2")
		receive(t, s, "count", 0, "2")
		expect(t, m, "events", "", "0")
	})

	t.Run("provisional", func(t *testing.T) {
		sess := &wbSession{}
		m := manager(t, reg(time.Minute), wbPub{sess}, Options{})
		s := subscribe(t, m, 0, "")
		expect(t, m, "add", "a", "1") // migrates, so it is durable
		receive(t, s, "count", 0, "1")
		before := sess.publishes.Load()
		r, err := m.Invoke(t.Context(), request("add", "b"))
		if err != nil || r.Metadata["provisional"] != "true" {
			t.Fatalf("want a provisional reply, got %v, %v", r, err)
		}
		receive(t, s, "count", 0, "2")
		if n := sess.publishes.Load(); n != before {
			t.Fatalf("EmitEphemeral forced %d publications", n-before)
		}
	})
}

// A document's presence list lives in stream attachments: a read-only method
// can return it and announce a change without publishing anything.
func TestTurnStreams(t *testing.T) {
	def := fixture()["test"]
	def.Streams = &StreamConfig{}
	def.Methods["who"] = Method{ReadOnly: true, Handle: func(_ context.Context, turn *Turn, req *Request) (*Response, error) {
		var names []string
		for _, s := range turn.Streams(string(req.Payload)) {
			names = append(names, string(s.Attachment))
		}
		slices.Sort(names)
		return &Response{Payload: []byte(strconv.Quote(strings.Join(names, ",")))}, turn.EmitEphemeral("", "looked", nil)
	}}
	sess := &wbSession{}
	m := manager(t, Registry{"test": def}, wbPub{sess}, Options{Durability: DurabilityOptions{OpenFresh: true}})
	who := func(tag, want string) {
		t.Helper()
		r, err := m.Invoke(t.Context(), &Request{Namespace: "test", ActorId: "one", Method: "who", Payload: []byte(tag)})
		if err != nil || string(r.Payload) != strconv.Quote(want) {
			t.Fatalf("who(%q) = %s, %v; want %q", tag, r.GetPayload(), err, want)
		}
	}
	join := func(name, tag string) Endpoint {
		t.Helper()
		e, err := m.subscribe(t.Context(), &Frame{Namespace: "test", ActorId: "one", Tags: []string{tag}, Attachment: []byte(name)}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.Close)
		if _, err := e.Recv(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	who("", "")
	ann, bob := join("ann", "editors"), join("bob", "viewers")
	who("", "ann,bob")
	receive(t, ann, "looked", 0, "")
	who("viewers", "bob")
	if err := bob.Send(&Frame{Type: "attach", Attachment: []byte("bobby")}); err != nil {
		t.Fatal(err)
	}
	who("", "ann,bobby")
	bob.Close()
	who("", "ann")
	if n := sess.publishes.Load(); n != 0 {
		t.Fatalf("presence made %d publications", n)
	}
}

func TestStreamHelpersNeedStreams(t *testing.T) {
	def := fixture()["test"]
	def.Methods["try"] = Method{ReadOnly: true, Handle: func(_ context.Context, turn *Turn, _ *Request) (*Response, error) {
		if turn.Streams("") != nil {
			t.Error("listed streams in a namespace without them")
		}
		return nil, turn.EmitEphemeral("", "x", nil)
	}}
	m := manager(t, Registry{"test": def}, NewVolatile(1<<20), Options{})
	if _, err := m.Invoke(t.Context(), request("try", "")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("EmitEphemeral = %v", err)
	}
}
