package main

import (
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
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
	cfg := durable.Config{
		Endpoint: endpoint, Bucket: "proof-bucket", Prefix: "test/v1/", LeaseTTL: 20 * time.Second,
		AccessKeyID: strings.Repeat("L", 32), SecretAccessKey: "wrong",
	}
	if _, err := durable.Open(ctx, cfg); err == nil || !strings.Contains(err.Error(), "SignatureDoesNotMatch") {
		t.Fatalf("bad signature: %v", err)
	}
	cfg.SecretAccessKey = "local-only-proof-secret"
	open := func() (*durable.Publisher, *actor.Manager) {
		t.Helper()
		pub, err := durable.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pub.Close)
		m, err := actor.NewManager(counter(), pub, actor.Options{BucketPrefix: cfg.Prefix, Dir: t.TempDir()})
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
	first.Close()
	a.Close()
	b, second := open()
	check(second, "increment", "one", "1")
	check(second, "get", "", "2")
	check(second, "increment", "three", "3")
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
