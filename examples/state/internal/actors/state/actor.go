// Package state defines a generic actor: one JSON document per actor, whose
// meaning only the caller knows.
package state

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "state"

const changed = "state.changed"

//go:embed migrations/001_init.sql
var migration001 string

type document struct {
	Revision int64          `json:"revision"`
	State    jsontext.Value `json:"state"`
}

type commitRequest struct {
	Revision int64          `json:"revision"` // the one the caller read
	State    jsontext.Value `json:"state"`
	Event    jsontext.Value `json:"event"` // optional
}

type commitResult struct {
	Revision int64 `json:"revision"`
}

// Definition returns the migrations and methods to register.
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: []string{migration001},
		Methods: map[string]actor.Method{
			"get":    {ReadOnly: true, Retryable: true, Handle: get},
			"commit": {Retryable: true, RequireDurable: true, Handle: commit},
		},
		Streams: &actor.StreamConfig{},
	}
}

func get(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
	var d document
	if err := turn.SQL.QueryRowContext(ctx, "SELECT revision, body FROM state").Scan(&d.Revision, (*[]byte)(&d.State)); err != nil {
		return nil, err
	}
	return reply(d)
}

// commit replaces the state if the caller read the latest revision. A stale
// revision is an error, not a result: the rollback leaves the key unused, so the
// caller can send a new state under the same key, and nothing is stored.
func commit(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
	var in commitRequest
	if err := json.Unmarshal(req.GetPayload(), &in, json.RejectUnknownMembers(true)); err != nil || in.State == nil {
		return nil, actor.ErrInvalid
	}
	var out commitResult
	err := turn.SQL.QueryRowContext(ctx, "UPDATE state SET revision=revision+1, body=? WHERE revision=? RETURNING revision",
		string(in.State), in.Revision).Scan(&out.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, actor.ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	if in.Event != nil {
		if _, err := turn.EmitBroadcast(ctx, "", changed, in.Event); err != nil {
			return nil, err
		}
	}
	return reply(out)
}

func reply(v any) (*actor.Response, error) {
	payload, err := json.Marshal(v)
	return &actor.Response{Payload: payload}, err
}
