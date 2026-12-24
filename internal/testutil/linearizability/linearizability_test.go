package linearizability

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

func add(client, key string, call, ret, value int64) Attempt {
	return Attempt{Client: client, Actor: "a", Key: key, Call: call, Return: ret, Outcome: OK, Value: value}
}

func get(client string, call, ret, value int64) Attempt {
	return add(client, "", call, ret, value)
}

func failed(client, key string, call, ret int64, outcome Outcome) Attempt {
	return Attempt{Client: client, Actor: "a", Key: key, Call: call, Return: ret, Outcome: outcome}
}

func TestLinearizableHistories(t *testing.T) {
	for name, history := range map[string][]Attempt{
		"overlapping writes and reads": {
			add("w1", "k1", 1, 10, 2), add("w2", "k2", 2, 9, 1), get("r1", 3, 5, 1), get("r2", 4, 8, 2),
		},
		"touching intervals are concurrent": {
			add("w", "k1", 1, 5, 1), get("r", 5, 6, 0),
		},
		"ambiguous write took effect late": {
			failed("w", "k1", 1, 2, Unknown), get("r", 3, 4, 0), get("r", 5, 6, 1), add("w", "k2", 7, 8, 2),
		},
		"ambiguous write never took effect": {
			failed("w", "k1", 1, 2, Unknown), get("r", 3, 4, 0), add("w", "k2", 5, 6, 1), get("r", 7, 8, 1),
		},
		"ambiguous write took effect before its retry": {
			failed("w1", "k1", 1, 2, Unknown), add("w2", "k2", 3, 4, 2), add("w1", "k1", 5, 6, 1),
		},
		"replay after later writes": {
			add("w1", "k1", 1, 2, 1), add("w2", "k2", 3, 4, 2), add("w1", "k1", 5, 6, 1), get("r", 7, 8, 2),
		},
		"rejected write has no effect": {
			failed("w", "k1", 1, 2, Rejected), get("r", 3, 4, 0),
		},
		"actors are independent": {
			add("w", "k", 1, 2, 1), {Client: "w", Actor: "b", Key: "k", Call: 3, Return: 4, Outcome: OK, Value: 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := Check(history); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestViolationsWriteTimeline(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	for name, history := range map[string][]Attempt{
		// Each client alone is monotonic; only the cross-client order is wrong.
		"stale read": {
			add("w", "k1", 1, 2, 1), add("w", "k2", 3, 4, 2), get("r1", 5, 6, 2), get("r2", 7, 8, 1),
		},
		"split-brain write": {
			add("w1", "k1", 1, 2, 1), add("w1", "k2", 3, 6, 2), add("w2", "k3", 4, 5, 2),
		},
		"lost acknowledged write": {
			add("w", "k1", 1, 2, 1), add("w", "k2", 3, 4, 2), get("r", 5, 6, 1), add("w", "k3", 7, 8, 2),
		},
		"replay returned the current value": {
			add("w", "k1", 1, 2, 1), add("w", "k2", 3, 4, 2), add("w", "k1", 5, 6, 2),
		},
		"replay applied twice": {
			add("w", "k1", 1, 2, 1), add("w", "k1", 3, 4, 2), get("r", 5, 6, 2),
		},
		"ambiguous write applied twice": {
			failed("w", "k1", 1, 2, Unknown), get("r", 3, 4, 2),
		},
		"write visible before its call": {
			get("r", 1, 2, 1), failed("w", "k1", 3, 4, Unknown),
		},
		"rejected write took effect": {
			failed("w", "k1", 1, 2, Rejected), get("r", 3, 4, 1),
		},
	} {
		t.Run(name, func(t *testing.T) {
			requireTimeline(t, Check(history), "is not linearizable")
		})
	}
}

func TestUndecidedIsNotAPass(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	history := []Attempt{get("r", 100, 101, 100)}
	for i := range 40 {
		history = append(history, failed("w", fmt.Sprint(i), int64(i), int64(i), Unknown))
	}
	requireTimeline(t, check(history, 10*time.Millisecond), "is undecided (Unknown)")
	if Check(nil) == nil {
		t.Fatal("empty history passed")
	}
}

func requireTimeline(t *testing.T, err error, verdict string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), verdict) {
		t.Fatalf("got %v, want %q", err, verdict)
	}
	path := regexp.MustCompile(`timeline: (\S+\.html)$`).FindStringSubmatch(err.Error())
	if path == nil {
		t.Fatalf("no timeline path in %q", err)
	}
	html, readErr := os.ReadFile(path[1])
	if readErr != nil || !strings.Contains(string(html), "a: ") {
		t.Fatalf("timeline %s: %v", path[1], readErr)
	}
}

func TestRecorderOrdersEvents(t *testing.T) {
	var r Recorder
	first := r.Call("c1", "a", "k1")
	r.Call("c2", "a", "k2")
	first(1, OK)
	r.Call("c1", "a", "")(1, OK)
	want := []Attempt{
		add("c1", "k1", 1, 3, 1),
		{Client: "c2", Actor: "a", Key: "k2", Call: 2},
		get("c1", 4, 5, 1),
	}
	if got := r.Attempts(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestOutcomes(t *testing.T) {
	for err, want := range map[error]Outcome{
		nil: OK, actor.ErrInvalid: Rejected, actor.ErrNotFound: Rejected, actor.ErrConflict: Rejected,
		actor.ErrOverloaded: Rejected, actor.ErrUnavailable: Unknown, actor.ErrMoved: Unknown,
		context.DeadlineExceeded: Unknown, context.Canceled: Unknown,
	} {
		if got := ErrorOutcome(err); got != want {
			t.Errorf("%v: got %v, want %v", err, got, want)
		}
	}
	for status, want := range map[int]Outcome{
		200: OK, 400: Rejected, 404: Rejected, 409: Rejected, 413: Rejected, 429: Rejected,
		0: Unknown, 408: Unknown, 500: Unknown, 503: Unknown, 504: Unknown,
	} {
		if got := HTTPOutcome(status); got != want {
			t.Errorf("%d: got %v, want %v", status, got, want)
		}
	}
}
