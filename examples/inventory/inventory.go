package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// errInsufficient wraps actor.ErrInvalid so HTTP callers receive a 400, which
// is safe to treat as final, instead of a 500.
var errInsufficient = fmt.Errorf("insufficient stock: %w", actor.ErrInvalid)

// migrations is append-only: add a script to change the schema, and never edit
// or reorder one that has been deployed.
var migrations = []string{
	`CREATE TABLE stock(available INTEGER NOT NULL);
	 INSERT INTO stock VALUES(0)`,
	`CREATE TABLE reservations(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)`,
}

type change struct {
	Quantity int64 `json:"quantity"`
}

type stock struct {
	Available     int64 `json:"available"`
	ReservationID int64 `json:"reservation_id,omitempty"`
}

func inventory() actor.Definition {
	return actor.Definition{
		Migrations: migrations,
		Methods: map[string]actor.Method{
			"restock": {Handle: restock},
			"reserve": {Handle: reserve},
			"get":     {ReadOnly: true, Handle: get},
		},
	}
}

func restock(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
	quantity, err := parseQuantity(req)
	if err != nil {
		return nil, err
	}
	var s stock
	if err := turn.SQL.QueryRowContext(ctx, "UPDATE stock SET available=available+? RETURNING available", quantity).Scan(&s.Available); err != nil {
		return nil, err
	}
	return reply(s)
}

// reserve records the reservation and takes the stock in one transaction.
// Returning an error rolls back both statements and leaves the key unused.
func reserve(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
	quantity, err := parseQuantity(req)
	if err != nil {
		return nil, err
	}
	var s stock
	if err := turn.SQL.QueryRowContext(ctx, "INSERT INTO reservations(quantity) VALUES(?) RETURNING id", quantity).Scan(&s.ReservationID); err != nil {
		return nil, err
	}
	if err := turn.SQL.QueryRowContext(ctx, "UPDATE stock SET available=available-? RETURNING available", quantity).Scan(&s.Available); err != nil {
		return nil, err
	}
	if s.Available < 0 {
		return nil, errInsufficient
	}
	return reply(s)
}

func get(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
	var s stock
	if err := turn.SQL.QueryRowContext(ctx, "SELECT available FROM stock").Scan(&s.Available); err != nil {
		return nil, err
	}
	return reply(s)
}

func parseQuantity(req *actor.Request) (int64, error) {
	var c change
	if err := json.Unmarshal(req.GetPayload(), &c); err != nil || c.Quantity < 1 || c.Quantity > 1_000_000 {
		return 0, actor.ErrInvalid
	}
	return c.Quantity, nil
}

func reply(s stock) (*actor.Response, error) {
	payload, err := json.Marshal(s)
	return &actor.Response{Payload: payload}, err
}
