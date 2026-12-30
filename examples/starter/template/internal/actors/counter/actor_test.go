package counter

import (
	"context"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func request(method, key, payload string) *actor.Request {
	return &actor.Request{Namespace: Namespace, ActorId: "acme:visits", Method: method, IdempotencyKey: key, Payload: []byte(payload)}
}

func expect(t *testing.T, h *godotest.Harness, req *actor.Request, want string) {
	t.Helper()
	if got := string(h.MustInvoke(t.Context(), req).GetPayload()); got != want {
		t.Fatalf("%s = %s, want %s", req.GetMethod(), got, want)
	}
}

func TestAdd(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	expect(t, h, request("add", "add-1", `{"amount":3}`), `{"value":3,"changes":1}`)
	expect(t, h, request("add", "add-1", `{"amount":3}`), `{"value":3,"changes":1}`) // replayed, not applied again
	h.WantError(t.Context(), request("add", "add-1", `{"amount":4}`), actor.ErrConflict)
	h.WantError(t.Context(), request("add", "add-2", `{"amount":0}`), actor.ErrInvalid)
	h.WantError(t.Context(), request("add", "", `{"amount":1}`), actor.ErrInvalid)
	expect(t, h, request("get", "", ""), `{"value":3,"changes":1}`)
}

// Data written by the previous release must survive each new migration.
func TestMigrationKeepsState(t *testing.T) {
	t.Parallel()
	store := godotest.NewStore()
	previous := actor.Definition{Migrations: migrations[:1], Methods: map[string]actor.Method{
		"set": {Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			_, err := turn.SQL.ExecContext(ctx, "UPDATE counter SET value=3")
			return &actor.Response{}, err
		}},
	}}
	h := godotest.New(t, actor.Registry{Namespace: previous}, godotest.Options{Publisher: store})
	h.MustInvoke(t.Context(), request("set", "set-1", ""))
	h.Close()

	h = godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{Publisher: store})
	expect(t, h, request("add", "add-1", `{"amount":2}`), `{"value":5,"changes":1}`)
}
