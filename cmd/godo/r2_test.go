package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestSignedR2(t *testing.T) {
	endpoint := os.Getenv("MINIFLARE_S3")
	if endpoint == "" {
		t.Skip("run ./scripts/test-r2.sh")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" ||
		u.Path != "/cdn-cgi/local/r2/s3/" {
		t.Fatal("expected loopback Miniflare endpoint")
	}
	ctx := t.Context()
	storeCfg := durable.R2Config{
		Endpoint:        endpoint,
		Bucket:          "proof-bucket",
		Prefix:          "test/v1/",
		AccessKeyID:     strings.Repeat("L", 32),
		SecretAccessKey: "wrong",
	}
	cfg := durable.Config{
		Store:    storeCfg,
		LeaseTTL: 20 * time.Second,
	}
	if _, err := durable.Open(ctx, cfg); err == nil || !strings.Contains(err.Error(), "SignatureDoesNotMatch") {
		t.Fatalf("bad signature: %v", err)
	}
	storeCfg.SecretAccessKey = "local-only-proof-secret"
	cfg.Store = storeCfg
	reg := demo.Registry()
	demo.EnableAlarms(reg)
	open := func() (*durable.Publisher, *actor.Manager) {
		t.Helper()
		pub, err := durable.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pub.Close)
		m, err := actor.NewManager(reg, pub, actor.Options{BucketPrefix: storeCfg.Prefix, Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Close)
		return pub, m
	}
	key := actor.Key{Namespace: "counter", ID: "α/one"}
	check := func(m *actor.Manager, method, id, want string) {
		t.Helper()
		r, err := m.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: method, IdempotencyKey: id})
		if err != nil || string(r.GetPayload()) != want {
			t.Fatalf("%s %s: got %q, %v; want %q", method, id, r.GetPayload(), err, want)
		}
	}
	a, first := open()
	check(first, "increment", "one", "1")
	check(first, "increment", "two", "2")
	set := &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "set_alarm", Payload: []byte(`{"at_ms":1}`), IdempotencyKey: "wake"}
	if _, err := first.Invoke(ctx, set); err != nil {
		t.Fatal(err)
	}
	check(first, "get_alarm", "", "1")
	msg := &actor.Request{Namespace: "chatroom", ActorId: "room", Method: "send_message", IdempotencyKey: "post", Payload: []byte("hello")}
	if r, err := first.Invoke(ctx, msg); err != nil || string(r.GetPayload()) != "1" {
		t.Fatalf("post: %v %v", r, err)
	}
	first.Close()
	a.Close()
	b, second := open()
	run, stop := context.WithTimeout(ctx, 10*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.RunAlarms(run, second, reg, nil)
	}()
	t.Cleanup(func() { stop(); <-done })
	for {
		res, err := second.Invoke(run, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get_alarm"})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Payload) == 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	stop()
	<-done
	if _, err := second.Invoke(ctx, set); err != nil {
		t.Fatal(err)
	}
	check(second, "get_alarm", "", "")
	web := httptest.NewServer(actor.Server{Manager: second}.HTTP())
	defer web.Close()
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(web.URL, "http")+"/v1/actors/chatroom/room/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribe","afterSeq":"0"}`)); err != nil {
		t.Fatal(err)
	}
	read := func(kind string, seq uint64, payload string) {
		t.Helper()
		_, data, err := ws.ReadMessage()
		f := new(actor.Frame)
		if err != nil || protojson.Unmarshal(data, f) != nil || f.Type != kind || f.Seq != seq || string(f.Payload) != payload {
			t.Fatalf("frame: %s %v", data, err)
		}
	}
	read("subscribed", 0, "")
	read("message.created", 1, "hello")
	if _, err := second.Invoke(ctx, msg); err != nil {
		t.Fatal(err)
	}
	msg.IdempotencyKey, msg.Payload = "next", []byte("live")
	if _, err := second.Invoke(ctx, msg); err != nil {
		t.Fatal(err)
	}
	read("message.created", 2, "live")
	check(second, "increment", "one", "1")
	check(second, "get", "", "3")
	check(second, "increment", "three", "4")
	generation, err := b.Generation(ctx, key)
	if err != nil || !second.Evict(key) {
		t.Fatal("before deletion", err)
	}
	if err := b.DeleteAll(ctx, key, generation); err != nil {
		t.Fatal(err)
	}
	check(second, "get", "", "0")
	if err := b.DeleteAll(ctx, key, generation); !errors.Is(err, durable.ErrFenced) {
		t.Fatal("stale deletion", err)
	}
}
