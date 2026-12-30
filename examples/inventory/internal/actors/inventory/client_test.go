package inventory

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/client"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func dial(t *testing.T, cfg client.Config) *client.Client {
	t.Helper()
	c, err := client.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func follow(t *testing.T, c *client.Client, id string, after uint64, reconnect bool) *client.Stream {
	t.Helper()
	s, err := c.Subscribe(t.Context(), client.StreamOptions{Namespace: "inventory", ActorID: id, Tag: stockTag, AfterSeq: after, Reconnect: reconnect})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func applyNext(t *testing.T, s *client.Stream) client.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	event, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Ack(event.Seq); err != nil {
		t.Fatal(err)
	}
	return event
}

func TestClientFixtures(t *testing.T) {
	contract := loadJSON[contractFile](t, "../../../contract/contract.json")
	fixtures := loadJSON[fixtureFile](t, "../../../contract/fixtures.json")
	web, _ := serve(t, open(t, Definition(), godotest.Options{}).Manager)
	c := dial(t, client.Config{BaseURL: web})

	kinds := map[int]error{400: client.ErrInvalid, 404: client.ErrNotFound, 409: client.ErrConflict}
	for _, f := range fixtures.Requests {
		res, err := c.Call(t.Context(), client.Operation{
			Namespace: contract.Namespace, ActorID: fixtures.ActorID, Method: f.Method, Key: f.Key, Payload: []byte(f.Payload),
			ReadOnly: contract.Operations["inventory."+f.Method].Access == "read",
		})
		if !errors.Is(err, kinds[f.Status]) || string(res.Payload) != f.Result || res.Provisional || errors.Is(err, client.ErrUnknownOutcome) {
			t.Errorf("%s: %q, %v", f.Name, res.Payload, err)
		}
	}

	for _, f := range fixtures.Streams {
		t.Run(f.Name, func(t *testing.T) {
			s := follow(t, c, fixtures.ActorID, parseFrame(t, f.Send[0]).AfterSeq, false)
			if f.GRPCCode != "" {
				if _, err := s.Next(t.Context()); !errors.Is(err, client.ErrGenerationChanged) {
					t.Errorf("Next = %v", err)
				}
				return
			}
			// Mutations go through Call, which reports their status.
			invoke := parseFrame(t, f.Send[1])
			res, err := c.Call(t.Context(), client.Operation{
				Namespace: contract.Namespace, ActorID: fixtures.ActorID, Method: invoke.Method, Key: invoke.IdempotencyKey, Payload: invoke.Payload,
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, raw := range f.Receive {
				want := parseFrame(t, raw)
				if want.Type == "result" && string(res.Payload) != string(want.Payload) {
					t.Errorf("result = %s, want %s", res.Payload, want.Payload)
				}
				if want.Seq == 0 {
					continue
				}
				if e := applyNext(t, s); e.Seq != want.Seq || e.Type != want.Type || e.Tag != want.Tag || string(e.Payload) != string(want.Payload) {
					t.Errorf("event = %+v, want %v", e, want)
				}
			}
		})
	}

	for _, f := range fixtures.PathSegments[1:] {
		res, err := c.Call(t.Context(), restockOperation(f.ID, "restock-1"))
		if err != nil || string(res.Payload) != `{"available":10}` {
			t.Errorf("%s: %q, %v", f.ID, res.Payload, err)
		}
	}
}

func restockOperation(id, key string) client.Operation {
	return client.Operation{Namespace: "inventory", ActorID: id, Method: "restock", Key: key, Payload: []byte(`{"quantity":10}`)}
}

type loseReplies struct {
	http.RoundTripper
	n atomic.Int32 // replies still to lose
}

func (l *loseReplies) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := l.RoundTripper.RoundTrip(r)
	if err == nil && l.n.Add(-1) >= 0 {
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
		return nil, io.ErrUnexpectedEOF
	}
	return res, err
}

func TestClientFaults(t *testing.T) {
	h := open(t, Definition(), godotest.Options{})
	var overloads, stalls atomic.Int32
	api := actor.Server{Manager: h.Manager, Auth: actor.AuthOptions{
		Authenticate: func(context.Context, actor.Credentials) (actor.Identity, error) {
			return actor.Identity{Service: "test"}, nil
		},
		Authorize: func(ctx context.Context, _ actor.Identity, _ actor.Operation) error {
			if overloads.Add(-1) >= 0 {
				return actor.ErrOverloaded
			}
			if stalls.Add(-1) >= 0 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
	}}
	web := httptest.NewServer(api.HTTP())
	t.Cleanup(web.Close)
	lost := &loseReplies{}
	retry := client.RetryOptions{BaseDelay: time.Millisecond, AttemptTimeout: 500 * time.Millisecond}
	wrap := func(rt http.RoundTripper) http.RoundTripper { lost.RoundTripper = rt; return lost }
	c := dial(t, client.Config{BaseURL: web.URL, WrapTransport: wrap, Retry: retry})

	for name, inject := range map[string]*atomic.Int32{"overload": &overloads, "timeout": &stalls, "lost reply": &lost.n} {
		inject.Store(1)
		res, err := c.Call(t.Context(), restockOperation(name, "restock-1"))
		if err != nil || res.Attempts != 2 || string(res.Payload) != `{"available":10}` {
			t.Errorf("%s: %+v, %v", name, res, err)
		}
		inject.Store(0)
	}

	// An exhausted call is settled later by the same operation.
	retry.MaxAttempts = 2
	c = dial(t, client.Config{BaseURL: web.URL, WrapTransport: wrap, Retry: retry})
	pending := restockOperation("settle", "restock-1")
	lost.n.Store(2)
	if _, err := c.Call(t.Context(), pending); !errors.Is(err, client.ErrUnknownOutcome) {
		t.Fatalf("exhausted call = %v", err)
	}
	stored, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	var loaded client.Operation
	if err := json.Unmarshal(stored, &loaded); err != nil {
		t.Fatal(err)
	}
	if res, err := c.Call(t.Context(), loaded); err != nil || string(res.Payload) != `{"available":10}` {
		t.Errorf("settled call = %q, %v", res.Payload, err)
	}
}

func TestClientResumesAfterDisconnects(t *testing.T) {
	web, _ := serve(t, open(t, Definition(), godotest.Options{}).Manager)
	var mu sync.Mutex
	var conns []net.Conn
	c := dial(t, client.Config{
		BaseURL: web,
		Retry:   client.RetryOptions{BaseDelay: time.Millisecond},
		Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := new(net.Dialer).DialContext(ctx, network, addr)
			mu.Lock()
			defer mu.Unlock()
			conns = append(conns, conn)
			return conn, err
		}},
	})
	s := follow(t, c, "live", 0, true)
	for seq := range uint64(3) {
		if _, err := c.Call(t.Context(), restockOperation("live", "restock-"+string(rune('1'+seq)))); err != nil {
			t.Fatal(err)
		}
		if e := applyNext(t, s); e.Seq != seq+1 {
			t.Fatalf("event = %+v, want seq %d", e, seq+1)
		}
		mu.Lock()
		for _, conn := range conns {
			conn.Close()
		}
		conns = nil
		mu.Unlock()
	}
}
