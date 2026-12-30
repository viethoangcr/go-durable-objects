// Package counter defines this application's actor. Replace it with your own.
package counter

import (
	"context"
	_ "embed"
	"encoding/json/v2"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage. Do not change it
// once data exists.
const Namespace = "counter"

const (
	maxInputBytes = 1024
	maxAmount     = 1_000_000
)

var (
	//go:embed migrations/001_init.sql
	migration001 string
	//go:embed migrations/002_changes.sql
	migration002 string
)

// migrations run in order, once per actor. Append new ones; never edit, reorder
// or remove one that has been deployed.
var migrations = []string{migration001, migration002}

type state struct {
	Value   int64 `json:"value"`
	Changes int64 `json:"changes"`
}

// Definition returns the migrations and methods to register.
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: migrations,
		Methods: map[string]actor.Method{
			"add": {RequireDurable: true, Handle: add},
			"get": {ReadOnly: true, Handle: get},
		},
	}
}

// add runs in one SQLite transaction. An error rolls it back. Never call the
// network from a handler.
func add(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
	var in struct {
		Amount int64 `json:"amount"`
	}
	if len(req.GetPayload()) > maxInputBytes {
		return nil, actor.ErrInvalid
	}
	if err := json.Unmarshal(req.GetPayload(), &in); err != nil || in.Amount < 1 || in.Amount > maxAmount {
		return nil, actor.ErrInvalid
	}
	return query(ctx, turn, "UPDATE counter SET value=value+?, changes=changes+1 RETURNING value, changes", in.Amount)
}

func get(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
	return query(ctx, turn, "SELECT value, changes FROM counter")
}

// query replies with the state returned by one statement.
func query(ctx context.Context, turn *actor.Turn, statement string, args ...any) (*actor.Response, error) {
	var s state
	if err := turn.SQL.QueryRowContext(ctx, statement, args...).Scan(&s.Value, &s.Changes); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(s)
	return &actor.Response{Payload: payload}, err
}
