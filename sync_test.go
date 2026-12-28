package godo

import (
	"context"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// A forwarded call must keep the caller's request for a durable reply.
func TestClusterForwardsRequireDurable(t *testing.T) {
	fake, tlsDir := newFakeAzureServer(t), generateTestPeerTLS(t)
	start := func() *App {
		cfg := clusterTestConfig(t, fake, tlsDir, "v1")
		cfg.WriteBehindWindows = map[string]time.Duration{"c": time.Minute}
		app, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		def := customClusterDef("c", 1, false)
		def.Streams = nil
		def.Methods["add"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			_, err := turn.SQL.ExecContext(ctx, "UPDATE c SET n=n+1")
			return nil, err
		}}
		if err := app.Register("c", def); err != nil {
			t.Fatal(err)
		}
		if err := app.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = app.Shutdown(context.Background()) })
		return app
	}
	add := func(ctx context.Context, app *App, key string) bool {
		t.Helper()
		r, err := app.Invoke(ctx, &actor.Request{Namespace: "c", ActorId: "one", Method: "add", IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		return r.GetMetadata()["provisional"] == "true"
	}
	owner := start()
	add(t.Context(), owner, "migrate")
	other := start()
	if !add(t.Context(), other, "buffered") {
		t.Fatal("want a provisional reply without the flag")
	}
	if add(actor.WithRequireDurable(t.Context()), other, "durable") {
		t.Fatal("forwarding dropped the flag")
	}
}
