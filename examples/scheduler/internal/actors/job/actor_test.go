package job

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

var key = actor.Key{Namespace: Namespace, ID: "report"}

type fixture struct {
	*godotest.Harness
	t     *testing.T
	rang  func()                      // what happens between the alarm and its run
	run   func(context.Context) error // what the receiver does
	tasks []string
	keys  int
}

// run tests with a fake clock, which starts at midnight UTC on 1 January 2000.
func run(t *testing.T, test func(f *fixture)) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := &fixture{t: t, rang: func() {}, run: func(context.Context) error { return nil }}
		f.Harness = godotest.New(t, actor.Registry{Namespace: Definition(
			func(ctx context.Context, req *actor.Request) (*actor.Response, error) {
				f.rang()
				return f.Invoke(ctx, req)
			},
			func(ctx context.Context, task Task) error {
				f.tasks = append(f.tasks, fmt.Sprintf("%s %s %s", task.ID, task.Due.Format(time.RFC3339), task.Payload))
				return f.run(ctx)
			})}, godotest.Options{})
		test(f)
	})
}

func (f *fixture) request(method, payload string) *actor.Request {
	f.keys++
	return &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: method,
		IdempotencyKey: fmt.Sprint(f.keys), Payload: []byte(payload)}
}

func (f *fixture) call(method, payload string) (s state) {
	f.t.Helper()
	if err := json.Unmarshal(f.MustInvoke(f.t.Context(), f.request(method, payload)).GetPayload(), &s); err != nil {
		f.t.Fatal(err)
	}
	return s
}

func (f *fixture) ring() {
	f.t.Helper()
	if err := f.DeliverAlarm(f.t.Context(), key); err != nil {
		f.t.Fatal(err)
	}
}

// wantNext checks the saved time and the alarm. An empty want means that neither is set.
func (f *fixture) wantNext(want string) {
	f.t.Helper()
	var saved, alarm string
	if s := f.call("get", ""); !s.NextDue.IsZero() {
		saved = s.NextDue.Format(time.RFC3339)
	}
	if at, ok := f.NextAlarm(key); ok {
		alarm = at.UTC().Format(time.RFC3339)
	}
	if saved != want || alarm != want {
		f.t.Fatalf("next run = %q, alarm = %q, want %q", saved, alarm, want)
	}
}

func (f *fixture) wantTasks(want ...string) {
	f.t.Helper()
	if !slices.Equal(f.tasks, want) {
		f.t.Fatalf("tasks = %q, want %q", f.tasks, want)
	}
}

func TestOneTimeJobRunsOnce(t *testing.T) {
	run(t, func(f *fixture) {
		f.call("schedule", `{"at":"2000-01-01T09:00:00+07:00","payload":{"to":"ann"}}`)
		f.wantNext("2000-01-01T02:00:00Z")
		f.Reactivate(f.t.Context(), key) // the alarm wakes an actor that left memory
		f.ring()
		f.wantTasks(`report/1 2000-01-01T02:00:00Z {"to":"ann"}`)
		f.wantNext("")
		f.call("schedule", `{"at":"2000-01-01T00:00:00Z"}`) // in the past: run now, with a new ID
		f.ring()
		f.wantTasks(`report/1 2000-01-01T02:00:00Z {"to":"ann"}`, `report/3 2000-01-01T00:00:00Z null`)
	})
}

func TestCronFollowsItsTimeZoneAndSkipsMissedRuns(t *testing.T) {
	run(t, func(f *fixture) {
		f.call("schedule", `{"cron":"0 8-11 * * *","time_zone":"Asia/Ho_Chi_Minh"}`) // UTC+7
		f.wantNext("2000-01-01T01:00:00Z")
		f.ring()
		f.wantNext("2000-01-01T02:00:00Z")
		time.Sleep(2 * time.Hour) // an outage until 03:00
		f.ring()
		f.wantTasks("report/1 2000-01-01T01:00:00Z null", "report/2 2000-01-01T02:00:00Z null")
		f.wantNext("2000-01-01T04:00:00Z")
	})
}

func TestCronSurvivesFailedRuns(t *testing.T) {
	run(t, func(f *fixture) {
		f.call("schedule", `{"cron":"@hourly"}`)
		f.run = func(context.Context) error { return errors.New("receiver is down") }
		for range lastRetry + 1 {
			f.ring()
		}
		// Every attempt has the same ID, so the receiver can drop a repeated one.
		f.wantTasks(slices.Repeat([]string{"report/1 2000-01-01T01:00:00Z null"}, 7)...)
		f.wantNext("2000-01-01T02:00:00Z")
		f.run = func(context.Context) error { return nil }
		f.ring()
		runs := f.call("get", "").Runs
		if len(runs) != 2 || runs[0].Run != 2 || runs[0].Attempts != 1 || runs[0].Error != "" ||
			runs[1].Run != 1 || runs[1].Attempts != 7 || runs[1].Error != "receiver is down" {
			f.t.Fatalf("runs = %+v", runs)
		}
	})
}

func TestChangeDuringARunWins(t *testing.T) {
	run(t, func(f *fixture) {
		f.call("schedule", `{"cron":"@hourly"}`)
		f.run = func(context.Context) error { f.call("schedule", `{"at":"2000-01-01T03:00:00Z"}`); return nil }
		f.ring()
		f.wantNext("2000-01-01T03:00:00Z")
		f.run = func(context.Context) error { f.call("cancel", ""); return errors.New("no retry after this") }
		f.ring()
		f.wantNext("")
		f.wantTasks("report/1 2000-01-01T01:00:00Z null", "report/2 2000-01-01T03:00:00Z null")
	})
}

func TestChangeJustBeforeARunStopsIt(t *testing.T) {
	run(t, func(f *fixture) {
		f.call("schedule", `{"cron":"@hourly"}`)
		f.rang = func() { f.call("schedule", `{"at":"2000-01-02T00:00:00Z"}`) }
		f.ring()
		f.wantTasks()
		f.wantNext("2000-01-02T00:00:00Z")
		f.rang = func() { f.call("cancel", "") }
		f.ring()
		f.wantTasks()
		f.wantNext("")
	})
}

func TestSlowRunFailsAfterAMinute(t *testing.T) {
	run(t, func(f *fixture) {
		f.call("schedule", `{"cron":"@hourly"}`)
		var took time.Duration
		f.run = func(ctx context.Context) error {
			start := time.Now()
			<-ctx.Done()
			took = time.Since(start)
			return ctx.Err()
		}
		f.ring()
		if took != time.Minute {
			f.t.Fatalf("run ended after %v, want 1m", took)
		}
	})
}

func TestInvalidRequests(t *testing.T) {
	run(t, func(f *fixture) {
		f.WantError(f.t.Context(), f.request("get", ""), actor.ErrNotFound)
		f.WantError(f.t.Context(), f.request("cancel", ""), actor.ErrNotFound)
		for _, payload := range []string{
			``, `{}`, `{"corn":"@daily"}`, `{"at":"tomorrow"}`,
			`{"at":"2000-01-02T00:00:00Z","cron":"@daily"}`,
			`{"at":"2000-01-02T00:00:00Z","time_zone":"UTC"}`,
			`{"cron":"every day"}`, `{"cron":"0 0 30 2 *"}`, `{"cron":"TZ=UTC"}`,
			`{"cron":"@daily","time_zone":"Mars/Base"}`, `{"cron":"@daily","time_zone":"Local"}`,
		} {
			f.WantError(f.t.Context(), f.request("schedule", payload), actor.ErrInvalid)
		}
	})
}
