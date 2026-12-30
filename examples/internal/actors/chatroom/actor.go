// Package chatroom provides one ordered, durable message log per room.
package chatroom

import (
	"context"
	_ "embed"
	"strconv"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "chatroom"

// migration001 keeps its deployed text, without a final newline: servers from
// before migration digests compare it byte for byte.
//
//go:embed migrations/001_init.sql
var migration001 string

// Definition returns the chat room actor definition.
func Definition() actor.Definition {
	send := actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
		if len(req.Payload) == 0 {
			return nil, actor.ErrInvalid
		}
		seq, err := t.EmitBroadcast(ctx, "", "message.created", req.Payload)
		if err != nil {
			return nil, err
		}
		if _, err := t.SQL.ExecContext(ctx, "INSERT INTO messages VALUES(?,?)", seq, req.Payload); err != nil {
			return nil, err
		}
		return &actor.Response{Payload: []byte(strconv.FormatUint(seq, 10))}, nil
	}}
	return actor.Definition{
		Migrations: []string{migration001},
		Methods:    map[string]actor.Method{"send_message": send},
		Streams:    &actor.StreamConfig{},
	}
}
