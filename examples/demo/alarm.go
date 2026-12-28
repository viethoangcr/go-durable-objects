package demo

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strconv"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// EnableAlarms lets a counter defer one increment until both the alarm and an
// optional minimum count are reached. The condition is part of the scheduling
// turn.
func EnableAlarms(registry actor.Registry) {
	def := registry["counter"]
	def.Methods["set_alarm"] = actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
		var input struct {
			At      int64 `json:"at_ms"`
			Minimum int64 `json:"minimum"`
		}
		if json.Unmarshal(req.Payload, &input) != nil || input.At <= 0 {
			return nil, actor.ErrInvalid
		}
		if _, err := t.SQL.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS deferred_increment(id INTEGER PRIMARY KEY, minimum INTEGER NOT NULL);
			INSERT OR REPLACE INTO deferred_increment VALUES(1,?)`, input.Minimum); err != nil {
			return nil, err
		}
		return nil, t.SetAlarm(ctx, time.UnixMilli(input.At))
	}}
	def.Methods["delete_alarm"] = actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		return nil, t.DeleteAlarm(ctx)
	}}
	def.Methods["get_alarm"] = actor.Method{Retryable: true, ReadOnly: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		at, err := t.GetAlarm(ctx)
		if err != nil || at.IsZero() {
			return nil, err
		}
		return &actor.Response{Payload: []byte(strconv.FormatInt(at.UnixMilli(), 10))}, nil
	}}
	def.Alarm = func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
		return func(ctx context.Context, t *actor.Turn) error {
			var ready bool
			if err := t.SQL.QueryRowContext(ctx, "SELECT n>=minimum FROM counter,deferred_increment WHERE id=1").Scan(&ready); err != nil {
				return err
			}
			if !ready {
				return errors.New("counter below minimum")
			}
			_, err := t.SQL.ExecContext(ctx, "UPDATE counter SET n=n+1")
			return err
		}, nil
	}
	registry["counter"] = def
}
