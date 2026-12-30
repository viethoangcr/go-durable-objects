// Package inventory defines the inventory actor: one item's stock per actor.
package inventory

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json/v2"
	"errors"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "inventory"

// Names and limits published in contract/contract.json.
const (
	stockTag          = "stock"
	stockChanged      = "stock.changed"
	outcomeReserved   = "reserved"
	outcomeOutOfStock = "out_of_stock"
	maxInputBytes     = 1024
	maxQuantity       = 1_000_000
)

var (
	//go:embed migrations/001_init.sql
	migration001 string
	//go:embed migrations/002_reservations.sql
	migration002 string
)

// migrations is append-only: add a script to change the schema, and never edit
// or reorder one that has been deployed.
var migrations = []string{migration001, migration002}

type change struct {
	Quantity int64 `json:"quantity"`
}

// stock is the result of every method and the stock.changed payload.
type stock struct {
	Outcome       string `json:"outcome,omitempty"` // reserve only
	Available     int64  `json:"available"`
	ReservationID int64  `json:"reservation_id,omitzero"`
}

// Definition returns the migrations and methods to register.
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: migrations,
		Methods: map[string]actor.Method{
			"restock": {Handle: restock},
			"reserve": {RequireDurable: true, Handle: reserve},
			"get":     {ReadOnly: true, Handle: get},
		},
		Streams: &actor.StreamConfig{},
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
	if err := emitStock(ctx, turn, s); err != nil {
		return nil, err
	}
	return reply(s)
}

// reserve takes the stock, records the reservation and emits the event in one
// transaction. Running out of stock is a committed result, not an error, so a
// retry with the same key replays the same answer.
func reserve(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
	quantity, err := parseQuantity(req)
	if err != nil {
		return nil, err
	}
	s := stock{Outcome: outcomeReserved}
	err = turn.SQL.QueryRowContext(ctx, "UPDATE stock SET available=available-? WHERE available>=? RETURNING available", quantity, quantity).Scan(&s.Available)
	if errors.Is(err, sql.ErrNoRows) {
		s.Outcome = outcomeOutOfStock
		if err := turn.SQL.QueryRowContext(ctx, "SELECT available FROM stock").Scan(&s.Available); err != nil {
			return nil, err
		}
		return reply(s)
	}
	if err != nil {
		return nil, err
	}
	if err := turn.SQL.QueryRowContext(ctx, "INSERT INTO reservations(quantity) VALUES(?) RETURNING id", quantity).Scan(&s.ReservationID); err != nil {
		return nil, err
	}
	if err := emitStock(ctx, turn, stock{Available: s.Available, ReservationID: s.ReservationID}); err != nil {
		return nil, err
	}
	return reply(s)
}

func emitStock(ctx context.Context, turn *actor.Turn, s stock) error {
	payload, err := json.Marshal(s)
	if err != nil {
		return err
	}
	_, err = turn.EmitBroadcast(ctx, stockTag, stockChanged, payload)
	return err
}

func get(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
	if len(req.GetPayload()) > 0 {
		return nil, actor.ErrInvalid
	}
	var s stock
	if err := turn.SQL.QueryRowContext(ctx, "SELECT available FROM stock").Scan(&s.Available); err != nil {
		return nil, err
	}
	return reply(s)
}

func parseQuantity(req *actor.Request) (int64, error) {
	var c change
	if len(req.GetPayload()) > maxInputBytes {
		return 0, actor.ErrInvalid
	}
	if err := json.Unmarshal(req.GetPayload(), &c); err != nil || c.Quantity < 1 || c.Quantity > maxQuantity {
		return 0, actor.ErrInvalid
	}
	return c.Quantity, nil
}

func reply(s stock) (*actor.Response, error) {
	payload, err := json.Marshal(s)
	return &actor.Response{Payload: payload}, err
}
