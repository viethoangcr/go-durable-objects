package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
	"github.com/viethoangcr/go-durable-objects/examples/editor"
)

func newStandaloneApp(cfg godo.Config) (*godo.App, error) {
	cfg.Diagnostics.Telemetry = true
	cfg.Server.HTTPWrap = func(h http.Handler) http.Handler { return buildPublicMux(h) }
	app, err := godo.New(cfg)
	if err != nil {
		return nil, err
	}
	reg := counter()
	if cfg.Alarms.Enabled {
		enableAlarms(reg)
	}
	if cfg.Volatile || cfg.Alarms.Enabled {
		reg[agents.Namespace] = agents.Definition(app.Invoke, !cfg.Volatile)
	}
	if err := app.RegisterAll(reg); err != nil {
		return nil, err
	}
	return app, nil
}

func applyWriteBehind(registry actor.Registry, raw string) error {
	if raw == "" {
		return nil
	}
	var policy map[string]string
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		return fmt.Errorf("invalid WRITE_BEHIND_WINDOWS JSON: %w", err)
	}
	for ns, val := range policy {
		def, ok := registry[ns]
		if !ok {
			return fmt.Errorf("unknown namespace %q in WRITE_BEHIND_WINDOWS", ns)
		}
		d, err := time.ParseDuration(val)
		if err != nil || d < 0 {
			return fmt.Errorf("invalid write-behind duration %q for %q", val, ns)
		}
		def.WriteBehindWindow = d
		registry[ns] = def
	}
	return nil
}

func counter() actor.Registry {
	method := func(query string, readOnly bool) actor.Method {
		return actor.Method{ReadOnly: readOnly, Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			var value int64
			if err := t.SQL.QueryRowContext(ctx, query).Scan(&value); err != nil {
				return nil, err
			}
			return &actor.Response{Payload: []byte(strconv.FormatInt(value, 10))}, nil
		}}
	}
	return actor.Registry{"document": editor.Definition(), "chatroom": chatroom(), "counter": {
		Migrations: []string{"CREATE TABLE counter(n INTEGER NOT NULL); INSERT INTO counter VALUES(0)"},
		Methods: map[string]actor.Method{
			"get":       method("SELECT n FROM counter", true),
			"increment": method("UPDATE counter SET n=n+1 RETURNING n", false),
		},
	}}
}

func chatroom() actor.Definition {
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
		Migrations: []string{"CREATE TABLE messages(seq INTEGER PRIMARY KEY, body BLOB NOT NULL)"},
		Methods:    map[string]actor.Method{"send_message": send},
		Streams:    &actor.StreamConfig{},
	}
}
