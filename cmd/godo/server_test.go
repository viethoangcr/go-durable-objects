package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
)

func TestApplyWriteBehind(t *testing.T) {
	reg := counter()
	if err := applyWriteBehind(reg, ""); err != nil {
		t.Fatalf("empty policy: %v", err)
	}
	if err := applyWriteBehind(reg, `{"counter":"250ms"}`); err != nil {
		t.Fatalf("valid policy: %v", err)
	}
	if reg["counter"].WriteBehindWindow != 250*time.Millisecond {
		t.Fatalf("WriteBehindWindow = %v, want 250ms", reg["counter"].WriteBehindWindow)
	}
	for _, bad := range []string{
		`not-json`,
		`{"missing":"100ms"}`,
		`{"counter":"-5ms"}`,
		`{"counter":"bad"}`,
	} {
		if err := applyWriteBehind(counter(), bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestActorOptionsAndStoreConfig(t *testing.T) {
	t.Setenv("AWS_ENDPOINT_URL_S3", "https://s3.example")
	t.Setenv("AWS_REGION", "us-west-2")
	t.Setenv("AWS_ACCESS_KEY_ID", "ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "sk")

	cfg := config.Config{
		Bucket:            config.Bucket{Scheme: "s3", Name: "mybucket", Prefix: "p/"},
		GroupCommitWindow: 5 * time.Millisecond,
		IdleDBCloseDelay:  30 * time.Second,
		MaxOpenDBsPerPod:  512,
		LeaseTTL:          15 * time.Second,
		CompactionRatio:   3.5,
	}
	rt := config.Runtime{
		OpenFresh:                true,
		LeaseBoundedReads:        true,
		PITREnabled:              true,
		JournalEnabled:           true,
		JournalInline:            true,
		AlarmShards:              8,
		AlarmRepairInterval:      2 * time.Minute,
		MaxDirtyActorsPerPod:     64,
		MaxActorsPerPod:          2048,
		ActorGrowthReserveBytes:  4 << 20,
		ActorRestoreReserveBytes: 16 << 20,
	}
	opts := actorOptions(cfg, rt)
	if opts.BucketPrefix != "p/" || opts.MaxActors != 2048 || opts.RestoreReserveBytes != 16<<20 || !opts.OpenFresh {
		t.Fatalf("unexpected actorOptions: %+v", opts)
	}
	sc := storeConfig(cfg, rt, durable.Peer{Address: "10.0.0.1:7000", MaxSchema: 1})
	if sc.Scheme != "s3" || sc.Bucket != "mybucket" || sc.Endpoint != "https://s3.example" || !sc.EnableJournal || sc.AlarmShards != 8 {
		t.Fatalf("unexpected storeConfig: %+v", sc)
	}
}

func TestBuildHealthAndPublicMux(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ready := true
	hmux := buildHealthMux(ctx, func() bool { return ready }, true)

	rec := httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready=true status = %d, want 200", rec.Code)
	}

	ready = false
	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready=false status = %d, want 503", rec.Code)
	}

	ready = true
	cancel()
	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled ctx status = %d, want 503", rec.Code)
	}

	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/debug/pprof/ status = %d, want 200", rec.Code)
	}

	pmux := buildPublicMux(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	rec = httptest.NewRecorder()
	pmux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actors/counter/a/get", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("public fallback status = %d, want 202", rec.Code)
	}
}

func TestBundledCounterAndChatroomHandlers(t *testing.T) {
	m, err := actor.NewManager(counter(), actor.NewVolatile(32<<20), actor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	resp, err := m.Invoke(t.Context(), &actor.Request{Namespace: "counter", ActorId: "c1", Method: "increment", IdempotencyKey: "k1"})
	if err != nil || string(resp.Payload) != "1" {
		t.Fatalf("counter increment = (%v, %v)", resp, err)
	}
	resp, err = m.Invoke(t.Context(), &actor.Request{Namespace: "counter", ActorId: "c1", Method: "get"})
	if err != nil || string(resp.Payload) != "1" {
		t.Fatalf("counter get = (%v, %v)", resp, err)
	}

	if _, err := m.Invoke(t.Context(), &actor.Request{Namespace: "chatroom", ActorId: "r1", Method: "send_message", IdempotencyKey: "m0"}); err == nil {
		t.Fatal("empty chatroom message should fail")
	}
	resp, err = m.Invoke(t.Context(), &actor.Request{Namespace: "chatroom", ActorId: "r1", Method: "send_message", IdempotencyKey: "m1", Payload: []byte("hi")})
	if err != nil || string(resp.Payload) != "1" {
		t.Fatalf("chatroom send_message = (%v, %v)", resp, err)
	}
}

func TestServeRejectsLocalWithPod(t *testing.T) {
	if err := serve(t.Context(), true, true); err == nil {
		t.Fatal("expected error for -local -pod")
	}
}
