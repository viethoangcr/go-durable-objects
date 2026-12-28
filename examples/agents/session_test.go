package agents

import (
	"bytes"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"testing"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/actor"
)

func TestReplayAndTakeover(t *testing.T) {
	pub := actor.NewVolatile(16 << 20)
	open := func() *actor.Manager {
		m, err := actor.NewManager(actor.Registry{Namespace: Definition(nil, false)}, pub, actor.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	m := open()
	defer func() { m.Close() }()
	id, token := rand.Text(), rand.Text()
	call := func(method, key string, cmd any, want error) []byte {
		t.Helper()
		body, err := json.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		r, err := m.Invoke(t.Context(), &actor.Request{Namespace: Namespace, ActorId: id, Method: method, IdempotencyKey: key, Payload: body})
		if !errors.Is(err, want) {
			t.Fatalf("%s: %v, want %v", method, err, want)
		}
		return r.GetPayload()
	}
	call("new", "create", Command{Token: token, Cwd: "/"}, nil)
	msg := Message{ID: rand.Text(), From: rand.Text(), To: id, Text: "hello"}
	receipt := call("receive", msg.key(), msg, nil)
	body := call("read", "", nil, nil)
	m.Close()
	m = open()
	if !bytes.Equal(receipt, call("receive", msg.key(), msg, nil)) {
		t.Fatal("lost receipt")
	}
	call("receive", "another-key", msg, actor.ErrInvalid)
	msg.Text = "different"
	call("receive", msg.key(), msg, actor.ErrConflict)
	if !bytes.Equal(body, call("read", "", nil, nil)) {
		t.Fatal("duplicate changed history")
	}

	prompt := Command{Token: token, ID: rand.Text(), Prompt: []acp.ContentBlock{acp.TextBlock("once")}}
	call("start", "start", prompt, nil)
	call("start", "start", prompt, nil)
	call("load", "takeover", Command{Token: rand.Text(), Cwd: "/"}, nil)
	call("finish", "late", Command{Token: token, ID: prompt.ID, Status: Done, Text: "too late"}, actor.ErrConflict)
	var state Session
	if err := json.Unmarshal(call("read", "", nil, nil), &state); err != nil || len(state.History) != 5 || state.Status != Interrupted {
		t.Fatalf("after takeover: %+v, %v", state, err)
	}
}
