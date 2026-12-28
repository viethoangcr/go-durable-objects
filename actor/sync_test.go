package actor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func syncManager(t *testing.T) (*Manager, *wbSession) {
	def := fixture()["test"]
	def.WriteBehindWindow = time.Minute
	add := def.Methods["add"].Handle
	def.Methods["finish"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
		if err := turn.RequireDurable(); err != nil {
			return nil, err
		}
		return add(ctx, turn, req)
	}}
	sess := &wbSession{}
	m := manager(t, Registry{"test": def}, wbPub{sess}, Options{Durability: DurabilityOptions{LeaseBoundedReads: true}})
	expect(t, m, "add", "first", "1") // migrates, so it is durable
	return m, sess
}

// Each case buffers one provisional write, then needs exactly one publication
// covering it before the reply.
func TestRequireDurablePerCall(t *testing.T) {
	for _, tc := range []struct {
		name, method, key, want string
		ctx                     func(context.Context) context.Context
	}{
		{"turn", "finish", "new", "3", nil},
		{"write", "add", "new", "3", WithRequireDurable},
		{"replay", "add", "buffered", "2", WithRequireDurable},
		{"read", "get", "", "2", WithRequireDurable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, sess := syncManager(t)
			r, err := m.Invoke(t.Context(), request("add", "buffered"))
			if err != nil || r.Metadata["provisional"] != "true" {
				t.Fatalf("want a provisional reply, got %v, %v", r, err)
			}
			before, ctx := sess.publishes.Load(), t.Context()
			if tc.ctx != nil {
				ctx = tc.ctx(ctx)
			}
			r, err = m.Invoke(ctx, request(tc.method, tc.key))
			if err != nil || string(r.Payload) != tc.want || r.Metadata["provisional"] != "" {
				t.Fatalf("got %v, %v", r, err)
			}
			if n := sess.publishes.Load() - before; n != 1 {
				t.Fatalf("%d publications before the reply, want 1", n)
			}
		})
	}
}

func TestActorSyncHeader(t *testing.T) {
	m, _ := syncManager(t)
	server := Server{Manager: m}
	for i, tc := range []struct {
		value       string
		code        int
		provisional bool
	}{{"", 200, true}, {"false", 200, true}, {"true", 200, false}, {"1", 200, false}, {"yes", 400, false}} {
		key := "h" + string(rune('a'+i))
		req := httptest.NewRequest(http.MethodPost, "/v1/actors/test/one/add", strings.NewReader(""))
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("X-Actor-Sync", tc.value)
		w := httptest.NewRecorder()
		server.HTTP().ServeHTTP(w, req)
		if w.Code != tc.code || (w.Header().Get("X-Actor-Provisional") == "true") != tc.provisional {
			t.Errorf("HTTP %q: status %d, headers %v", tc.value, w.Code, w.Header())
		}
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-actor-sync", tc.value))
		r, err := server.Invoke(ctx, request("add", "g"+key))
		if (status.Code(err) == codes.InvalidArgument) != (tc.code == 400) || (r.GetMetadata()["provisional"] == "true") != tc.provisional {
			t.Errorf("gRPC %q: %v, %v", tc.value, r, err)
		}
	}
}

func TestRequireDurableRejectedOnEphemeral(t *testing.T) {
	reg := ephemeralFixture()
	reg["test"].Methods["finish"] = Method{Handle: func(_ context.Context, turn *Turn, _ *Request) (*Response, error) {
		return nil, turn.RequireDurable()
	}}
	m := manager(t, reg, noAcquire{t}, Options{})
	if _, err := m.Invoke(t.Context(), request("finish", "")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Turn.RequireDurable = %v", err)
	}
	if _, err := m.Invoke(WithRequireDurable(t.Context()), request("add", "")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("WithRequireDurable = %v", err)
	}
	expect(t, m, "get", "", "0")
}
