// Package booking defines the booking actor: the seats of one show per actor.
package booking

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json/v2"
	"regexp"
	"slices"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Namespace identifies these actors in URLs and in storage.
const Namespace = "booking"

const (
	seatsChanged  = "seats.changed"
	maxInputBytes = 1024
)

// Outcomes are committed results, so a retry with the same key gets the same answer.
const (
	held     = "held"
	taken    = "taken"
	released = "released"
	sold     = "sold"
	expired  = "expired"
)

//go:embed migrations/001_init.sql
var migration001 string

var (
	validSeat     = regexp.MustCompile(`^[A-F][1-8]$`)
	validCustomer = regexp.MustCompile(`^[a-zA-Z0-9_-]{16,64}$`)
)

type input struct {
	Customer string   `json:"customer"`
	Seats    []string `json:"seats"`
}

type result struct {
	Outcome string `json:"outcome"`
}

type seat struct {
	Seat     string `json:"seat"`
	Sold     bool   `json:"sold"`
	Mine     bool   `json:"mine"`
	TimeLeft int64  `json:"time_left_ms,omitzero"`
}

// Definition returns the actor to register. A seat that nobody buys within holdFor is
// free again.
func Definition(holdFor time.Duration) actor.Definition {
	return actor.Definition{
		Migrations: []string{migration001},
		Methods: map[string]actor.Method{
			"get":     {ReadOnly: true, Retryable: true, Handle: get},
			"hold":    {Retryable: true, Handle: change(1, holdFor, hold)},
			"release": {Retryable: true, Handle: change(1, holdFor, release)},
			"buy":     {Retryable: true, Handle: change(48, holdFor, buy)},
		},
		Streams: &actor.StreamConfig{},
		Alarm:   alarm,
	}
}

// get returns the seats that are not free. It never returns customer IDs, because
// whoever knows one can buy its seats.
func get(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
	in, err := parse(req, 0)
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	rows, err := t.SQL.QueryContext(ctx, `SELECT seat, held_until_ms IS NULL, customer=?, coalesce(held_until_ms-?, 0)
		FROM seats WHERE held_until_ms IS NULL OR held_until_ms>? ORDER BY seat`, in.Customer, now, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seats := []seat{}
	for rows.Next() {
		var s seat
		if err := rows.Scan(&s.Seat, &s.Sold, &s.Mine, &s.TimeLeft); err != nil {
			return nil, err
		}
		seats = append(seats, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return reply(seats)
}

// update changes the seats in one transaction and returns the outcome.
type update func(ctx context.Context, t *actor.Turn, in input, now time.Time, holdFor time.Duration) (string, error)

// change runs an update, sets the alarm and tells the browsers, in the same turn.
func change(maxSeats int, holdFor time.Duration, apply update) func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
	return func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
		in, err := parse(req, maxSeats)
		if err != nil {
			return nil, err
		}
		outcome, err := apply(ctx, t, in, time.Now(), holdFor)
		if err != nil {
			return nil, err
		}
		if err := wakeForNextHold(ctx, t); err != nil {
			return nil, err
		}
		if err := t.EmitEphemeral("", seatsChanged, nil); err != nil {
			return nil, err
		}
		return reply(result{outcome})
	}
}

// hold takes a seat that is free, or whose hold has ended. An alarm can be late, so no
// method relies on it: the time in the row decides. All seats of a customer share one
// deadline, so a new seat restarts the time of the others.
func hold(ctx context.Context, t *actor.Turn, in input, now time.Time, holdFor time.Duration) (string, error) {
	until := now.Add(holdFor).UnixMilli()
	n, err := exec(ctx, t, `INSERT INTO seats VALUES(?,?,?) ON CONFLICT(seat) DO UPDATE
		SET customer=excluded.customer, held_until_ms=excluded.held_until_ms WHERE held_until_ms<=?`,
		in.Seats[0], in.Customer, until, now.UnixMilli())
	if err != nil {
		return "", err
	}
	if n == 0 {
		return taken, nil
	}
	_, err = exec(ctx, t, `UPDATE seats SET held_until_ms=? WHERE customer=? AND held_until_ms>?`, until, in.Customer, now.UnixMilli())
	return held, err
}

func release(ctx context.Context, t *actor.Turn, in input, _ time.Time, _ time.Duration) (string, error) {
	_, err := exec(ctx, t, `DELETE FROM seats WHERE seat=? AND customer=? AND held_until_ms IS NOT NULL`, in.Seats[0], in.Customer)
	return released, err
}

// buy sells all the seats or none.
func buy(ctx context.Context, t *actor.Turn, in input, now time.Time, _ time.Duration) (string, error) {
	const mine = `seat=? AND customer=? AND held_until_ms>?`
	for _, s := range in.Seats {
		var ok bool
		if err := t.SQL.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM seats WHERE `+mine+`)`, s, in.Customer, now.UnixMilli()).Scan(&ok); err != nil {
			return "", err
		}
		if !ok {
			return expired, nil
		}
	}
	for _, s := range in.Seats {
		if _, err := exec(ctx, t, `UPDATE seats SET held_until_ms=NULL WHERE `+mine, s, in.Customer, now.UnixMilli()); err != nil {
			return "", err
		}
	}
	return sold, nil
}

// alarm frees the seats whose time is up. It calls no other service, so all its work is
// in the turn that it returns.
func alarm(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
	return func(ctx context.Context, t *actor.Turn) error {
		if _, err := exec(ctx, t, `DELETE FROM seats WHERE held_until_ms<=?`, time.Now().UnixMilli()); err != nil {
			return err
		}
		if err := wakeForNextHold(ctx, t); err != nil {
			return err
		}
		return t.EmitEphemeral("", seatsChanged, nil)
	}, nil
}

// wakeForNextHold sets the actor's one alarm to the hold that ends first. Setting an
// alarm costs a write to storage, so it leaves one that is already right.
func wakeForNextHold(ctx context.Context, t *actor.Turn) error {
	var next sql.NullInt64
	if err := t.SQL.QueryRowContext(ctx, `SELECT min(held_until_ms) FROM seats`).Scan(&next); err != nil {
		return err
	}
	if !next.Valid {
		return t.DeleteAlarm(ctx)
	}
	at := time.UnixMilli(next.Int64)
	if current, err := t.Alarm(ctx); err != nil || current.Equal(at) {
		return err
	}
	return t.SetAlarm(ctx, at)
}

// parse accepts up to maxSeats different seats, and at least one unless maxSeats is 0.
func parse(req *actor.Request, maxSeats int) (in input, err error) {
	if len(req.GetPayload()) > maxInputBytes || json.Unmarshal(req.GetPayload(), &in) != nil ||
		!validCustomer.MatchString(in.Customer) || len(in.Seats) > maxSeats || len(in.Seats) < min(maxSeats, 1) {
		return in, actor.ErrInvalid
	}
	slices.Sort(in.Seats)
	if len(slices.Compact(slices.Clone(in.Seats))) != len(in.Seats) ||
		slices.ContainsFunc(in.Seats, func(s string) bool { return !validSeat.MatchString(s) }) {
		return in, actor.ErrInvalid
	}
	return in, nil
}

func exec(ctx context.Context, t *actor.Turn, query string, args ...any) (int64, error) {
	res, err := t.SQL.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func reply(v any) (*actor.Response, error) {
	payload, err := json.Marshal(v)
	return &actor.Response{Payload: payload}, err
}
