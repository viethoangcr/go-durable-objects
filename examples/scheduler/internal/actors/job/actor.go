// Package job defines the job actor: one scheduled job per actor, one-time or cron.
package job

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "job"

const (
	maxInputBytes = 64 << 10
	maxErrorBytes = 500
	keepRuns      = 20
	runTimeout    = time.Minute
	lastRetry     = 6 // the runtime drops an alarm that fails after this retry
)

//go:embed migrations/001_init.sql
var migration001 string

// Invoke forwards one actor request to the runtime.
type Invoke func(context.Context, *actor.Request) (*actor.Response, error)

// Task is one run of a job.
type Task struct {
	ID      string         `json:"id"` // the same for every attempt of this run
	Due     time.Time      `json:"due"`
	Payload jsontext.Value `json:"payload,omitzero"`
}

// Run does the work of a task. It can be called again for a task that already
// succeeded, so the receiver must ignore an ID that it has seen. It must honor the
// context and must not panic.
type Run func(context.Context, Task) error

// schedule is the input: either At or Cron.
type schedule struct {
	At       time.Time      `json:"at,omitzero"`
	Cron     string         `json:"cron,omitzero"`
	TimeZone string         `json:"time_zone,omitzero"`
	Payload  jsontext.Value `json:"payload,omitzero"`
}

type state struct {
	Cron     string         `json:"cron,omitzero"`
	TimeZone string         `json:"time_zone,omitzero"`
	Payload  jsontext.Value `json:"payload,omitzero"`
	NextRun  int64          `json:"next_run"`
	NextDue  time.Time      `json:"next_due,omitzero"` // zero when no run is planned
	Runs     []finished     `json:"runs"`              // newest first
}

type finished struct {
	Run      int64     `json:"run"`
	Due      time.Time `json:"due"`
	Finished time.Time `json:"finished"`
	Attempts int       `json:"attempts"`
	Error    string    `json:"error,omitzero"`
}

// Definition returns the actor to register.
func Definition(invoke Invoke, run Run) actor.Definition {
	return actor.Definition{
		Migrations: []string{migration001},
		Methods: map[string]actor.Method{
			"get":      {ReadOnly: true, Retryable: true, Handle: get},
			"schedule": {Retryable: true, Handle: put},
			"cancel":   {Retryable: true, Handle: cancel},
		},
		Alarm: alarm(invoke, run),
	}
}

// put creates the job or replaces its schedule.
func put(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
	var in schedule
	if len(req.GetPayload()) > maxInputBytes ||
		json.Unmarshal(req.GetPayload(), &in, json.RejectUnknownMembers(true)) != nil ||
		in.At.IsZero() == (in.Cron == "") || (in.Cron == "" && in.TimeZone != "") {
		return nil, actor.ErrInvalid
	}
	due := in.At
	if in.Cron != "" {
		var err error
		if due, err = next(in.Cron, in.TimeZone, time.Now()); err != nil {
			return nil, actor.ErrInvalid
		}
	}
	// A new run number, because a run of the old schedule may be in progress.
	if _, err := t.SQL.ExecContext(ctx, `INSERT INTO job VALUES(1,?,?,?,1,NULL) ON CONFLICT(id) DO UPDATE
		SET cron=excluded.cron, time_zone=excluded.time_zone, payload=excluded.payload, run=run+1`,
		in.Cron, in.TimeZone, []byte(in.Payload)); err != nil {
		return nil, err
	}
	if err := plan(ctx, t, due); err != nil {
		return nil, err
	}
	return get(ctx, t, req)
}

// cancel plans no more runs. It cannot stop a run that is in progress.
func cancel(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
	if err := plan(ctx, t, time.Time{}); err != nil {
		return nil, err
	}
	return get(ctx, t, req)
}

func get(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
	s := state{Runs: []finished{}}
	var payload []byte
	var due sql.NullInt64
	err := t.SQL.QueryRowContext(ctx, `SELECT cron, time_zone, payload, run, due_ms FROM job`).
		Scan(&s.Cron, &s.TimeZone, &payload, &s.NextRun, &due)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, actor.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	s.Payload = payload
	if due.Valid {
		s.NextDue = time.UnixMilli(due.Int64).UTC()
	}
	rows, err := t.SQL.QueryContext(ctx, `SELECT run, due_ms, finished_ms, attempts, error FROM runs ORDER BY run DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var r finished
		var dueMS, finishedMS int64
		if err := rows.Scan(&r.Run, &dueMS, &finishedMS, &r.Attempts, &r.Error); err != nil {
			return nil, err
		}
		r.Due, r.Finished = time.UnixMilli(dueMS).UTC(), time.UnixMilli(finishedMS).UTC()
		s.Runs = append(s.Runs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(s)
	return &actor.Response{Payload: body}, err
}

// alarm does the work outside the database, then saves the result and plans the next
// run in one turn. The runtime skips that turn if the schedule changed meanwhile.
func alarm(invoke Invoke, run Run) actor.AlarmHandler {
	return func(ctx context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
		failure := attempt(ctx, info.Key, invoke, run)
		if failure != nil && info.RetryCount < lastRetry {
			return nil, failure // the runtime tries again after 2 to 64 seconds
		}
		// The last failure is saved as a result. Returning it would drop the alarm,
		// and a cron job would never run again.
		return func(ctx context.Context, t *actor.Turn) error {
			return finish(ctx, t, info.RetryCount+1, failure)
		}, nil
	}
}

func attempt(ctx context.Context, key actor.Key, invoke Invoke, run Run) error {
	resp, err := invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"})
	if err != nil {
		return err
	}
	var s state
	if err := json.Unmarshal(resp.GetPayload(), &s); err != nil {
		return err
	}
	if s.NextDue.IsZero() || s.NextDue.After(time.Now()) {
		return nil // canceled or replaced since the alarm rang
	}
	ctx, stop := context.WithTimeout(ctx, runTimeout)
	defer stop()
	return run(ctx, Task{ID: fmt.Sprintf("%s/%d", key.ID, s.NextRun), Due: s.NextDue, Payload: s.Payload})
}

func finish(ctx context.Context, t *actor.Turn, attempts int, failure error) error {
	var message string
	if failure != nil {
		message = failure.Error()
		message = strings.ToValidUTF8(message[:min(len(message), maxErrorBytes)], "")
	}
	now := time.Now()
	if _, err := t.SQL.ExecContext(ctx, `INSERT INTO runs SELECT run, due_ms, ?, ?, ? FROM job`,
		now.UnixMilli(), attempts, message); err != nil {
		return err
	}
	if _, err := t.SQL.ExecContext(ctx, `DELETE FROM runs WHERE run NOT IN
		(SELECT run FROM runs ORDER BY run DESC LIMIT ?)`, keepRuns); err != nil {
		return err
	}
	var spec, zone string
	if err := t.SQL.QueryRowContext(ctx, `UPDATE job SET run=run+1 RETURNING cron, time_zone`).Scan(&spec, &zone); err != nil {
		return err
	}
	if spec == "" {
		return plan(ctx, t, time.Time{})
	}
	// From now, not from the last due time: after an outage a job runs once, not once
	// for each run that it missed.
	due, err := next(spec, zone, now)
	if err != nil {
		return err
	}
	return plan(ctx, t, due)
}

// plan saves when the next run is due and sets the alarm to it. A zero time means never.
func plan(ctx context.Context, t *actor.Turn, due time.Time) error {
	if due.IsZero() {
		if _, err := t.SQL.ExecContext(ctx, `UPDATE job SET due_ms=NULL`); err != nil {
			return err
		}
		return t.DeleteAlarm(ctx)
	}
	if _, err := t.SQL.ExecContext(ctx, `UPDATE job SET due_ms=?`, due.UnixMilli()); err != nil {
		return err
	}
	return t.SetAlarm(ctx, due)
}

// next returns the first time after now that matches the cron expression.
func next(spec, zone string, now time.Time) (time.Time, error) {
	if strings.Contains(spec, "TZ=") { // the library accepts it, but time_zone is the one way
		return time.Time{}, errors.New("set time_zone instead")
	}
	if zone == "Local" { // differs between servers
		return time.Time{}, errors.New("unknown time zone")
	}
	location, err := time.LoadLocation(zone) // empty is UTC
	if err != nil {
		return time.Time{}, err
	}
	s, err := cron.ParseStandard(spec)
	if err != nil {
		return time.Time{}, err
	}
	due := s.Next(now.In(location))
	if due.IsZero() { // such as 30 February
		return time.Time{}, errors.New("never due")
	}
	return due, nil
}
