package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func open(t *testing.T, def actor.Definition, opts godotest.Options) *godotest.Harness {
	t.Helper()
	return godotest.New(t, actor.Registry{"inventory": def}, opts)
}

func request(id, method, key, payload string) *actor.Request {
	return &actor.Request{Namespace: "inventory", ActorId: id, Method: method, IdempotencyKey: key, Payload: []byte(payload)}
}

func expect(t *testing.T, h *godotest.Harness, id, method, key, payload string, want Stock) {
	t.Helper()
	res := h.MustInvoke(t.Context(), request(id, method, key, payload))
	var got Stock
	if err := json.Unmarshal(res.GetPayload(), &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("%s %s = %+v, want %+v", id, method, got, want)
	}
}

func TestRestock(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{"inventory": inventory()}, godotest.Options{})
	res := h.MustInvoke(t.Context(), request("widget", "restock", "restock-1", `{"quantity":10}`))
	if got := string(res.GetPayload()); got != `{"available":10}` {
		t.Fatalf("restock = %s", got)
	}
}

func TestRejectedRequests(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		method, key, payload string
		want                 error
	}{
		"zero quantity":  {"reserve", "order-1", `{"quantity":0}`, actor.ErrInvalid},
		"malformed":      {"reserve", "order-1", `{`, actor.ErrInvalid},
		"missing key":    {"reserve", "", `{"quantity":1}`, actor.ErrInvalid},
		"unknown method": {"refund", "order-1", `{"quantity":1}`, actor.ErrNotFound},
		"reused key":     {"restock", "restock-1", `{"quantity":11}`, actor.ErrConflict},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := open(t, inventory(), godotest.Options{}) // fails this subtest, not its parent
			expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, Stock{Available: 10})
			h.WantError(t.Context(), request("widget", test.method, test.key, test.payload), test.want)
			expect(t, h, "widget", "get", "", "", Stock{Available: 10})
		})
	}
}

func TestReplayAndConflict(t *testing.T) {
	t.Parallel()
	h := open(t, inventory(), godotest.Options{})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, Stock{Available: 10})
	first := Stock{Outcome: outcomeReserved, Available: 7, ReservationID: 1}
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":3}`, first)
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":3}`, first)
	h.WantError(t.Context(), request("widget", "reserve", "order-1", `{"quantity":4}`), actor.ErrConflict)
	expect(t, h, "widget", "get", "", "", Stock{Available: 7})
}

func TestOutOfStockIsReplayed(t *testing.T) {
	t.Parallel()
	h := open(t, inventory(), godotest.Options{})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":2}`, Stock{Available: 2})
	rejected := Stock{Outcome: outcomeOutOfStock, Available: 2}
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":5}`, rejected)
	expect(t, h, "widget", "restock", "restock-2", `{"quantity":3}`, Stock{Available: 5})
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":5}`, rejected)
	expect(t, h, "widget", "reserve", "order-2", `{"quantity":5}`, Stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestRollbackLeavesKeyUnused(t *testing.T) {
	t.Parallel()
	errFailed := errors.New("failed after writing")
	fail := true
	def := inventory()
	reserve := def.Methods["reserve"].Handle
	def.Methods["reserve"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		res, err := reserve(ctx, turn, req)
		if fail {
			return nil, errFailed
		}
		return res, err
	}}
	h := open(t, def, godotest.Options{})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":5}`, Stock{Available: 5})
	h.WantError(t.Context(), request("widget", "reserve", "order-1", `{"quantity":5}`), errFailed)
	expect(t, h, "widget", "get", "", "", Stock{Available: 5})
	fail = false
	// ID 1 shows that the failed attempt's reservation row was rolled back.
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":5}`, Stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestActorsAreIsolated(t *testing.T) {
	t.Parallel()
	h := open(t, inventory(), godotest.Options{})
	expect(t, h, "widget", "restock", "same-key", `{"quantity":10}`, Stock{Available: 10})
	expect(t, h, "gadget", "restock", "same-key", `{"quantity":4}`, Stock{Available: 4})
	expect(t, h, "widget", "get", "", "", Stock{Available: 10})
}

func TestMigrationKeepsState(t *testing.T) {
	t.Parallel()
	store := godotest.NewStore()
	previous := inventory()
	previous.Migrations = migrations[:1]
	h := open(t, previous, godotest.Options{Publisher: store})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, Stock{Available: 10})
	h.Close()

	h = open(t, inventory(), godotest.Options{Publisher: store})
	expect(t, h, "widget", "reserve", "order-1", `{"quantity":4}`, Stock{Outcome: outcomeReserved, Available: 6, ReservationID: 1})
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":10}`, Stock{Available: 10})
}

func TestStockEvents(t *testing.T) {
	t.Parallel()
	h := open(t, inventory(), godotest.Options{})
	stream := h.Subscribe(t.Context(), actor.Key{Namespace: "inventory", ID: "widget"}, stockTag, 0)
	expect(t, h, "widget", "restock", "restock-1", `{"quantity":2}`, Stock{Available: 2})
	stream.WantEvent(1, stockChanged, `{"available":2}`)
}
