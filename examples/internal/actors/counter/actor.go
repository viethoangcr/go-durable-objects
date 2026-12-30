// Package counter provides a counter that can defer an increment with an alarm.
package counter

import (
	"context"
	_ "embed"
	"strconv"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "counter"

// migration001 keeps its deployed text, without a final newline: servers from
// before migration digests compare it byte for byte.
//
//go:embed migrations/001_init.sql
var migration001 string

// Definition returns the counter actor definition, without alarms.
func Definition() actor.Definition {
	return actor.Definition{
		Migrations: []string{migration001},
		Methods: map[string]actor.Method{
			"get":       method("SELECT n FROM counter", true),
			"increment": method("UPDATE counter SET n=n+1 RETURNING n", false),
		},
	}
}

// method replies with the number returned by one statement.
func method(query string, readOnly bool) actor.Method {
	return actor.Method{ReadOnly: readOnly, Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		var value int64
		if err := t.SQL.QueryRowContext(ctx, query).Scan(&value); err != nil {
			return nil, err
		}
		return &actor.Response{Payload: []byte(strconv.FormatInt(value, 10))}, nil
	}}
}
