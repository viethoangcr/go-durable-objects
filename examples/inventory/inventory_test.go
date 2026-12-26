package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
)

func open(t *testing.T, pub actor.Publisher, def actor.Definition) *actor.Manager {
	t.Helper()
	m, err := actor.NewManager(actor.Registry{"inventory": def}, pub, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func call(t *testing.T, m *actor.Manager, id, method, key, payload string) (stock, error) {
	t.Helper()
	res, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: "inventory", ActorId: id, Method: method, IdempotencyKey: key, Payload: []byte(payload),
	})
	if err != nil {
		return stock{}, err
	}
	var s stock
	if err := json.Unmarshal(res.GetPayload(), &s); err != nil {
		t.Fatal(err)
	}
	return s, nil
}

func expect(t *testing.T, m *actor.Manager, id, method, key, payload string, want stock) {
	t.Helper()
	if got, err := call(t, m, id, method, key, payload); err != nil || got != want {
		t.Fatalf("%s %s = %+v, %v; want %+v", id, method, got, err, want)
	}
}

func TestReplayAndConflict(t *testing.T) {
	m := open(t, actor.NewVolatile(16<<20), inventory())
	expect(t, m, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
	first := stock{Outcome: outcomeReserved, Available: 7, ReservationID: 1}
	expect(t, m, "widget", "reserve", "order-1", `{"quantity":3}`, first)
	expect(t, m, "widget", "reserve", "order-1", `{"quantity":3}`, first)
	if _, err := call(t, m, "widget", "reserve", "order-1", `{"quantity":4}`); !errors.Is(err, actor.ErrConflict) {
		t.Fatalf("reused key = %v, want ErrConflict", err)
	}
	expect(t, m, "widget", "get", "", "", stock{Available: 7})
}

func TestOutOfStockIsReplayed(t *testing.T) {
	m := open(t, actor.NewVolatile(16<<20), inventory())
	expect(t, m, "widget", "restock", "restock-1", `{"quantity":2}`, stock{Available: 2})
	rejected := stock{Outcome: outcomeOutOfStock, Available: 2}
	expect(t, m, "widget", "reserve", "order-1", `{"quantity":5}`, rejected)
	expect(t, m, "widget", "restock", "restock-2", `{"quantity":3}`, stock{Available: 5})
	expect(t, m, "widget", "reserve", "order-1", `{"quantity":5}`, rejected)
	expect(t, m, "widget", "reserve", "order-2", `{"quantity":5}`, stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestRollbackLeavesKeyUnused(t *testing.T) {
	errFailed := errors.New("failed after writing")
	fail := true
	def := inventory()
	def.Methods["reserve"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		res, err := reserve(ctx, turn, req)
		if fail {
			return nil, errFailed
		}
		return res, err
	}}
	m := open(t, actor.NewVolatile(16<<20), def)
	expect(t, m, "widget", "restock", "restock-1", `{"quantity":5}`, stock{Available: 5})
	if _, err := call(t, m, "widget", "reserve", "order-1", `{"quantity":5}`); !errors.Is(err, errFailed) {
		t.Fatalf("failed reserve = %v, want errFailed", err)
	}
	expect(t, m, "widget", "get", "", "", stock{Available: 5})
	fail = false
	// ID 1 shows that the failed attempt's reservation row was rolled back.
	expect(t, m, "widget", "reserve", "order-1", `{"quantity":5}`, stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestActorsAreIsolated(t *testing.T) {
	m := open(t, actor.NewVolatile(16<<20), inventory())
	expect(t, m, "widget", "restock", "same-key", `{"quantity":10}`, stock{Available: 10})
	expect(t, m, "gadget", "restock", "same-key", `{"quantity":4}`, stock{Available: 4})
	expect(t, m, "widget", "get", "", "", stock{Available: 10})
}

func TestMigrationKeepsState(t *testing.T) {
	pub := actor.NewVolatile(16 << 20)
	previous := inventory()
	previous.Migrations = migrations[:1]
	m := open(t, pub, previous)
	expect(t, m, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
	m.Close()

	m = open(t, pub, inventory())
	expect(t, m, "widget", "reserve", "order-1", `{"quantity":4}`, stock{Outcome: outcomeReserved, Available: 6, ReservationID: 1})
	expect(t, m, "widget", "restock", "restock-1", `{"quantity":10}`, stock{Available: 10})
}
