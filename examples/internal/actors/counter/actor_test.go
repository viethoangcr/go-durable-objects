package counter

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func request(method, key, payload string) *actor.Request {
	return &actor.Request{Namespace: Namespace, ActorId: "demo", Method: method, IdempotencyKey: key, Payload: []byte(payload)}
}

func expect(t *testing.T, h *godotest.Harness, req *actor.Request, want string) {
	t.Helper()
	if got := string(h.MustInvoke(t.Context(), req).GetPayload()); got != want {
		t.Fatalf("%s = %s, want %s", req.GetMethod(), got, want)
	}
}

func TestIncrement(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	expect(t, h, request("increment", "one", ""), "1")
	expect(t, h, request("increment", "one", ""), "1") // replayed
	expect(t, h, request("increment", "two", ""), "2")
	expect(t, h, request("get", "", ""), "2")
}

func TestAlarmWaitsForMinimum(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := godotest.New(t, actor.Registry{Namespace: EnableAlarms(Definition())}, godotest.Options{})
		h.MustInvoke(t.Context(), request("set_alarm", "alarm", `{"at_ms":1,"minimum":1}`))
		key := actor.Key{Namespace: Namespace, ID: "demo"}
		if err := h.DeliverAlarm(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		expect(t, h, request("get", "", ""), "0")
		if _, ok := h.NextAlarm(key); !ok {
			t.Fatal("the alarm below the minimum was not retried")
		}
		expect(t, h, request("increment", "one", ""), "1")
		if err := h.DeliverAlarm(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		expect(t, h, request("get", "", ""), "2")
		if _, ok := h.NextAlarm(key); ok {
			t.Fatal("the alarm is still set after it ran")
		}
	})
}
