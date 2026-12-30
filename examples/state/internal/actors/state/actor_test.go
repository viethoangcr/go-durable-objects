package state

import (
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func request(method, key, payload string) *actor.Request {
	return &actor.Request{Namespace: Namespace, ActorId: "cart-1", Method: method, IdempotencyKey: key, Payload: []byte(payload)}
}

func expect(t *testing.T, h *godotest.Harness, req *actor.Request, want string) {
	t.Helper()
	if got := string(h.MustInvoke(t.Context(), req).GetPayload()); got != want {
		t.Fatalf("%s = %s, want %s", req.GetMethod(), got, want)
	}
}

func TestCommit(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	expect(t, h, request("get", "", ""), `{"revision":0,"state":null}`)
	first := request("commit", "one", `{"revision":0,"state":{"n":1},"event":{"added":1}}`)
	expect(t, h, first, `{"revision":1}`)
	expect(t, h, first, `{"revision":1}`) // replayed
	expect(t, h, request("get", "", ""), `{"revision":1,"state":{"n":1}}`)

	s := h.Subscribe(t.Context(), actor.Key{Namespace: Namespace, ID: "cart-1"}, "", 0)
	s.WantEvent(1, changed, `{"added":1}`)
}

func TestStaleCommitLeavesKeyUnused(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	expect(t, h, request("commit", "one", `{"revision":0,"state":1}`), `{"revision":1}`)
	h.WantError(t.Context(), request("commit", "two", `{"revision":0,"state":2}`), actor.ErrInvalid)
	expect(t, h, request("commit", "two", `{"revision":1,"state":2}`), `{"revision":2}`)
	// Once saved, the key refuses any other request.
	h.WantError(t.Context(), request("commit", "two", `{"revision":2,"state":3}`), actor.ErrConflict)
	expect(t, h, request("get", "", ""), `{"revision":2,"state":2}`)
}

func TestInvalidCommitChangesNothing(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	for _, payload := range []string{"", "{", `{"revision":0}`, `{"revision":0,"state":1,"evnt":2}`} {
		h.WantError(t.Context(), request("commit", "one", payload), actor.ErrInvalid)
	}
	expect(t, h, request("get", "", ""), `{"revision":0,"state":null}`)
}
