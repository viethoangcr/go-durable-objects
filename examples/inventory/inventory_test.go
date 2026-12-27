package main

import (
	"context"
	"errors"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
)

func open(t *testing.T, pub actor.Publisher, def actor.Definition) *actor.Manager {
	t.Helper()
	m, err := actor.NewManager(actor.Registry{inventoryNamespace: def}, pub, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func expectStock(t *testing.T, label string, got Stock, err error, want Stock) {
	t.Helper()
	if err != nil || got != want {
		t.Fatalf("%s = %+v, %v; want %+v", label, got, err, want)
	}
}

func TestReplayAndConflict(t *testing.T) {
	m := open(t, actor.NewVolatile(16<<20), inventory())
	got, err := Restock.Call(t.Context(), m, "widget", "restock-1", QuantityChange{Quantity: 10})
	expectStock(t, "widget restock", got, err, Stock{Available: 10})

	first := Stock{Outcome: outcomeReserved, Available: 7, ReservationID: 1}
	got, err = Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 3})
	expectStock(t, "widget reserve", got, err, first)
	got, err = Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 3})
	expectStock(t, "widget reserve replay", got, err, first)

	if _, err := Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 4}); !errors.Is(err, actor.ErrConflict) {
		t.Fatalf("reused key = %v, want ErrConflict", err)
	}
	got, err = Get.Call(t.Context(), m, "widget", struct{}{})
	expectStock(t, "widget get", got, err, Stock{Available: 7})
}

func TestOutOfStockIsReplayed(t *testing.T) {
	m := open(t, actor.NewVolatile(16<<20), inventory())
	got, err := Restock.Call(t.Context(), m, "widget", "restock-1", QuantityChange{Quantity: 2})
	expectStock(t, "widget restock", got, err, Stock{Available: 2})

	rejected := Stock{Outcome: outcomeOutOfStock, Available: 2}
	got, err = Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 5})
	expectStock(t, "widget reserve out of stock", got, err, rejected)

	got, err = Restock.Call(t.Context(), m, "widget", "restock-2", QuantityChange{Quantity: 3})
	expectStock(t, "widget restock-2", got, err, Stock{Available: 5})

	got, err = Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 5})
	expectStock(t, "widget reserve out of stock replay", got, err, rejected)

	got, err = Reserve.Call(t.Context(), m, "widget", "order-2", QuantityChange{Quantity: 5})
	expectStock(t, "widget reserve ok", got, err, Stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestRollbackLeavesKeyUnused(t *testing.T) {
	errFailed := errors.New("failed after writing")
	fail := true
	def := inventory()
	def.Methods["reserve"] = Reserve.BindTurn(func(ctx context.Context, turn *actor.Turn, req QuantityChange) (Stock, error) {
		res, err := reserve(ctx, turn, req)
		if fail {
			return Stock{}, errFailed
		}
		return res, err
	}).Method
	m := open(t, actor.NewVolatile(16<<20), def)

	got, err := Restock.Call(t.Context(), m, "widget", "restock-1", QuantityChange{Quantity: 5})
	expectStock(t, "widget restock", got, err, Stock{Available: 5})

	if _, err := Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 5}); !errors.Is(err, errFailed) {
		t.Fatalf("failed reserve = %v, want errFailed", err)
	}
	got, err = Get.Call(t.Context(), m, "widget", struct{}{})
	expectStock(t, "widget get", got, err, Stock{Available: 5})

	fail = false
	// ID 1 shows that the failed attempt's reservation row was rolled back.
	got, err = Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 5})
	expectStock(t, "widget reserve retry", got, err, Stock{Outcome: outcomeReserved, ReservationID: 1})
}

func TestActorsAreIsolated(t *testing.T) {
	m := open(t, actor.NewVolatile(16<<20), inventory())
	got, err := Restock.Call(t.Context(), m, "widget", "same-key", QuantityChange{Quantity: 10})
	expectStock(t, "widget restock", got, err, Stock{Available: 10})
	got, err = Restock.Call(t.Context(), m, "gadget", "same-key", QuantityChange{Quantity: 4})
	expectStock(t, "gadget restock", got, err, Stock{Available: 4})
	got, err = Get.Call(t.Context(), m, "widget", struct{}{})
	expectStock(t, "widget get", got, err, Stock{Available: 10})
}

func TestMigrationKeepsState(t *testing.T) {
	pub := actor.NewVolatile(16 << 20)
	previous := inventory()
	previous.Migrations = migrations[:1]
	m := open(t, pub, previous)
	got, err := Restock.Call(t.Context(), m, "widget", "restock-1", QuantityChange{Quantity: 10})
	expectStock(t, "widget restock v1", got, err, Stock{Available: 10})
	m.Close()

	m = open(t, pub, inventory())
	got, err = Reserve.Call(t.Context(), m, "widget", "order-1", QuantityChange{Quantity: 4})
	expectStock(t, "widget reserve v2", got, err, Stock{Outcome: outcomeReserved, Available: 6, ReservationID: 1})
	got, err = Restock.Call(t.Context(), m, "widget", "restock-1", QuantityChange{Quantity: 10})
	expectStock(t, "widget restock replay v2", got, err, Stock{Available: 10})
}
