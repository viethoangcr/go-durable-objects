package godo

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Two real nodes share an ephemeral actor through the ordinary ownership and
// mTLS forwarding path. When its owner drains, the other node starts it fresh.
func TestClusterEphemeralActor(t *testing.T) {
	fake, tlsDir := newFakeAzureServer(t), generateTestPeerTLS(t)
	start := func() *App {
		app, err := New(clusterTestConfig(t, fake, tlsDir, "v1"))
		if err != nil {
			t.Fatal(err)
		}
		if err := app.Register("room", actor.Definition{
			Ephemeral: true,
			NewState:  func(actor.Key) any { return new(int) },
			Methods: map[string]actor.Method{"add": {Handle: func(_ context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				n := turn.State().(*int)
				*n++
				return &actor.Response{Payload: []byte(strconv.Itoa(*n))}, nil
			}}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := app.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = app.Shutdown(context.Background()) })
		return app
	}
	a := start()
	add := func(app *App) (string, error) {
		r, err := app.Invoke(t.Context(), &actor.Request{Namespace: "room", ActorId: "one", Method: "add"})
		return string(r.GetPayload()), err
	}
	if got, err := add(a); err != nil || got != "1" {
		t.Fatalf("owner = %q, %v", got, err)
	}
	b := start()
	for i, app := range []*App{b, a, b} {
		if got, err := add(app); err != nil || got != strconv.Itoa(i+2) {
			t.Fatalf("call %d = %q, %v", i+2, got, err)
		}
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	var got string
	var err error
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if got, err = add(b); err == nil {
			break
		}
	}
	if err != nil || got != "1" {
		t.Fatalf("after drain = %q, %v; want a fresh actor", got, err)
	}
}
