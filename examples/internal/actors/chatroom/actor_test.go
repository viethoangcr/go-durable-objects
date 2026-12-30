package chatroom

import (
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func TestSendMessage(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	stream := h.Subscribe(t.Context(), actor.Key{Namespace: Namespace, ID: "harbor"}, "", 0)
	send := func(key, body string) *actor.Request {
		return &actor.Request{Namespace: Namespace, ActorId: "harbor", Method: "send_message", IdempotencyKey: key, Payload: []byte(body)}
	}
	h.WantError(t.Context(), send("empty", ""), actor.ErrInvalid)
	for _, message := range []struct{ key, body, seq string }{
		{"one", "hello", "1"},
		{"one", "hello", "1"}, // replayed: no second event
		{"two", "again", "2"},
	} {
		if got := string(h.MustInvoke(t.Context(), send(message.key, message.body)).GetPayload()); got != message.seq {
			t.Fatalf("%s = %s, want %s", message.key, got, message.seq)
		}
	}
	stream.WantEvent(1, "message.created", "hello")
	stream.WantEvent(2, "message.created", "again")
}
