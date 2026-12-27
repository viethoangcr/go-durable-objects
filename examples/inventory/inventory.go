package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/actor/typed"
)

// Names and limits published in contract/contract.json.
const (
	inventoryNamespace = "inventory"
	stockTag           = "stock"
	stockChanged       = "stock.changed"
	outcomeReserved    = "reserved"
	outcomeOutOfStock  = "out_of_stock"
	maxInputBytes      = 1024
	maxQuantity        = 1_000_000
)

// migrations is append-only: add a script to change the schema, and never edit
// or reorder one that has been deployed.
var migrations = []string{
	`CREATE TABLE stock(available INTEGER NOT NULL);
	 INSERT INTO stock VALUES(0)`,
	`CREATE TABLE reservations(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)`,
}

// QuantityChange is the request payload for restock and reserve.
type QuantityChange struct {
	Quantity int64 `json:"quantity"`
}

// Stock is the result of every method and the stock.changed payload.
type Stock struct {
	Outcome       string `json:"outcome,omitempty"` // reserve only
	Available     int64  `json:"available"`
	ReservationID int64  `json:"reservation_id,omitempty"`
}

// Typed method contracts for the inventory actor namespace. Both server
// bindings and Go callers (in-process or over HTTP) share these specs.
var (
	Restock = typed.Mutation[QuantityChange, Stock](inventoryNamespace, "restock", typed.WithMaxInputBytes(maxInputBytes))
	Reserve = typed.Mutation[QuantityChange, Stock](inventoryNamespace, "reserve", typed.WithRequireDurable(), typed.WithMaxInputBytes(maxInputBytes))
	Get     = typed.Query[struct{}, Stock](inventoryNamespace, "get")
)

func inventory() actor.Definition {
	return actor.Definition{
		Migrations: migrations,
		Methods: typed.Methods(
			Restock.BindTurn(restock),
			Reserve.BindTurn(reserve),
			Get.Bind(get),
		),
		Streams: &actor.StreamConfig{},
	}
}

func restock(ctx context.Context, turn *actor.Turn, req QuantityChange) (Stock, error) {
	if err := validateQuantity(req.Quantity); err != nil {
		return Stock{}, err
	}
	var s Stock
	if err := turn.SQL.QueryRowContext(ctx, "UPDATE stock SET available=available+? RETURNING available", req.Quantity).Scan(&s.Available); err != nil {
		return Stock{}, err
	}
	if err := emitStock(ctx, turn, s); err != nil {
		return Stock{}, err
	}
	return s, nil
}

// reserve takes the stock, records the reservation and emits the event in one
// transaction. Running out of stock is a committed result, not an error, so a
// retry with the same key replays the same answer.
func reserve(ctx context.Context, turn *actor.Turn, req QuantityChange) (Stock, error) {
	if err := validateQuantity(req.Quantity); err != nil {
		return Stock{}, err
	}
	s := Stock{Outcome: outcomeReserved}
	err := turn.SQL.QueryRowContext(ctx, "UPDATE stock SET available=available-? WHERE available>=? RETURNING available", req.Quantity, req.Quantity).Scan(&s.Available)
	if errors.Is(err, sql.ErrNoRows) {
		s.Outcome = outcomeOutOfStock
		if err := turn.SQL.QueryRowContext(ctx, "SELECT available FROM stock").Scan(&s.Available); err != nil {
			return Stock{}, err
		}
		return s, nil
	}
	if err != nil {
		return Stock{}, err
	}
	if err := turn.SQL.QueryRowContext(ctx, "INSERT INTO reservations(quantity) VALUES(?) RETURNING id", req.Quantity).Scan(&s.ReservationID); err != nil {
		return Stock{}, err
	}
	if err := emitStock(ctx, turn, Stock{Available: s.Available, ReservationID: s.ReservationID}); err != nil {
		return Stock{}, err
	}
	return s, nil
}

func emitStock(ctx context.Context, turn *actor.Turn, s Stock) error {
	payload, err := json.Marshal(s)
	if err != nil {
		return err
	}
	_, err = turn.EmitBroadcast(ctx, stockTag, stockChanged, payload)
	return err
}

func get(ctx context.Context, sql actor.SQL, _ struct{}) (Stock, error) {
	var s Stock
	if err := sql.QueryRowContext(ctx, "SELECT available FROM stock").Scan(&s.Available); err != nil {
		return Stock{}, err
	}
	return s, nil
}

func validateQuantity(quantity int64) error {
	if quantity < 1 || quantity > maxQuantity {
		return actor.ErrInvalid
	}
	return nil
}
