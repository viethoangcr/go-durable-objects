package booking

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

const (
	ann = "ann-0000000000000"
	bob = "bob-0000000000000"
)

var show = actor.Key{Namespace: Namespace, ID: "friday"}

type fixture struct {
	*godotest.Harness
	t    *testing.T
	keys int
}

// run tests with a fake clock, so that no test waits for a hold to end.
func run(t *testing.T, test func(f *fixture)) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := godotest.New(t, actor.Registry{Namespace: Definition(time.Minute)}, godotest.Options{})
		test(&fixture{Harness: h, t: t})
	})
}

func (f *fixture) want(method, customer, seats, want string) {
	f.t.Helper()
	f.keys++
	got := string(f.MustInvoke(f.t.Context(), &actor.Request{
		Namespace: show.Namespace, ActorId: show.ID, Method: method, IdempotencyKey: fmt.Sprint(f.keys),
		Payload: fmt.Appendf(nil, `{"customer":%q,"seats":[%s]}`, customer, seats),
	}).GetPayload())
	if method != "get" {
		want = `{"outcome":"` + want + `"}`
	}
	if got != want {
		f.t.Fatalf("%s %s = %s, want %s", method, seats, got, want)
	}
}

func (f *fixture) ring() {
	f.t.Helper()
	if err := f.DeliverAlarm(f.t.Context(), show); err != nil {
		f.t.Fatal(err)
	}
}

func TestOneAlarmServesManyHolds(t *testing.T) {
	run(t, func(f *fixture) {
		f.want("hold", ann, `"A1"`, held)
		time.Sleep(20 * time.Second)
		f.want("hold", bob, `"A2"`, held)
		f.want("hold", bob, `"A1"`, taken)
		if !f.Manager.Evict(show) { // the alarm wakes an actor that left memory
			f.t.Fatal("actor is still busy")
		}
		f.ring()
		f.want("get", bob, ``, `[{"seat":"A2","sold":false,"mine":true,"time_left_ms":20000}]`)
		f.ring()
		f.want("get", bob, ``, `[]`)
		if at, ok := f.NextAlarm(show); ok {
			f.t.Fatal("alarm left at", at)
		}
	})
}

func TestNewSeatRestartsTheTime(t *testing.T) {
	run(t, func(f *fixture) {
		f.want("hold", ann, `"A1"`, held)
		time.Sleep(20 * time.Second)
		f.want("hold", bob, `"B1"`, held)
		f.want("hold", bob, `"A1"`, taken) // restarts nothing
		time.Sleep(20 * time.Second)
		f.want("hold", ann, `"A2"`, held)
		f.want("get", ann, ``, `[{"seat":"A1","sold":false,"mine":true,"time_left_ms":60000},`+
			`{"seat":"A2","sold":false,"mine":true,"time_left_ms":60000},`+
			`{"seat":"B1","sold":false,"mine":false,"time_left_ms":40000}]`)
		f.ring()                                 // for Bob, who is first now
		f.want("release", bob, `"A1"`, released) // not Bob's: nothing changes
		f.want("get", ann, ``, `[{"seat":"A1","sold":false,"mine":true,"time_left_ms":20000},`+
			`{"seat":"A2","sold":false,"mine":true,"time_left_ms":20000}]`)
		f.want("buy", bob, `"A1"`, expired)
		f.want("release", ann, `"A1"`, released)
		f.want("buy", ann, `"A2"`, sold)
		if _, ok := f.NextAlarm(show); ok {
			f.t.Fatal("an alarm is left, but no hold")
		}
		f.want("release", ann, `"A2"`, released) // sold seats stay sold
		f.want("hold", bob, `"A2"`, taken)
		f.want("get", bob, ``, `[{"seat":"A2","sold":true,"mine":false}]`)
	})
}

func TestLateAlarmSellsNoSeatTwice(t *testing.T) {
	run(t, func(f *fixture) {
		f.want("hold", ann, `"A1"`, held)
		time.Sleep(time.Minute) // A1 is over, but no alarm rang
		f.want("get", bob, ``, `[]`)
		f.want("hold", ann, `"A2"`, held) // does not bring A1 back
		f.want("buy", ann, `"A1","A2"`, expired)
		f.want("buy", ann, `"A2","B1"`, expired) // sells no A2 either
		f.want("hold", bob, `"A1"`, held)
		f.want("buy", bob, `"A1"`, sold)
		f.want("buy", ann, `"A2"`, sold)
	})
}

func TestBrowsersHearOfEveryChange(t *testing.T) {
	run(t, func(f *fixture) {
		stream := f.Subscribe(f.t.Context(), show, "", 0)
		f.want("hold", ann, `"A1"`, held)
		stream.WantEvent(0, seatsChanged, "")
		f.ring()
		stream.WantEvent(0, seatsChanged, "")
	})
}

func TestInvalidRequests(t *testing.T) {
	run(t, func(f *fixture) {
		for _, payload := range []string{``, `{"customer":"short","seats":["A1"]}`, `{"customer":"` + ann + `"}`,
			`{"customer":"` + ann + `","seats":["A9"]}`, `{"customer":"` + ann + `","seats":["A1","A1"]}`} {
			f.WantError(f.t.Context(), &actor.Request{Namespace: show.Namespace, ActorId: show.ID, Method: "buy",
				IdempotencyKey: "1", Payload: []byte(payload)}, actor.ErrInvalid)
		}
	})
}
