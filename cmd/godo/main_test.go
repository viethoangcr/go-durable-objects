package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestUnaryTransports(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	registry := demo.Registry()
	increment := registry["counter"].Methods["increment"].Handle
	registry["counter"].Methods["effect"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		turn.AfterCommit(func(context.Context) error { return actor.ErrOverloaded })
		return increment(ctx, turn, req)
	}}
	m, err := actor.NewManager(registry, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir(), Admission: actor.AdmissionOptions{MaxBytes: 64 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	api := actor.Server{Manager: m}
	web := httptest.NewServer(api.HTTP())
	defer web.Close()
	rpc := grpc.NewServer()
	actorv1.RegisterActorServiceServer(rpc, api)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go rpc.Serve(lis)
	defer rpc.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := actorv1.NewActorServiceClient(conn)
	post := func(path, key, payload, timeout string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", web.URL+"/v1/actors/counter/"+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("X-Request-Timeout-Ms", timeout)
		res, err := web.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("HTTP %s: %d %q %v, want %d", path, res.StatusCode, body, err, want)
		}
		if (want == 429) != (res.Header.Get("X-Actor-Overloaded") == "true") {
			t.Fatal("incorrect overload signal")
		}
		return string(body)
	}
	post("one/increment", "", "", "", 400)
	post("one/get", "", "", "invalid", 400)
	post("one/unknown", "", "", "", 404)
	if got := post("one/increment", "once", "", "5000", 200); got != "1" {
		t.Fatal(got)
	}
	req := &actor.Request{Namespace: "counter", ActorId: "one", Method: "increment", IdempotencyKey: "once"}
	res, err := client.Invoke(ctx, req)
	if err != nil || string(res.GetPayload()) != "1" {
		t.Fatalf("cross-transport replay: %v, %v", res, err)
	}
	post("one/increment", "once", "different", "", 409)
	req.IdempotencyKey = "next"
	if res, err := client.Invoke(ctx, req); err != nil || string(res.GetPayload()) != "2" {
		t.Fatalf("gRPC mutation: %v %v", res, err)
	}
	if got := post("one/get", "", "", "", 200); got != "2" {
		t.Fatal(got)
	}
	if got := post("one/effect", "effect-http", "", "", 200); got != "3" {
		t.Fatal(got)
	}
	req.Method, req.IdempotencyKey = "effect", "effect-grpc"
	var effectTrailers metadata.MD
	if res, err := client.Invoke(ctx, req, grpc.Trailer(&effectTrailers)); err != nil || string(res.GetPayload()) != "4" || len(effectTrailers.Get("overloaded")) != 0 {
		t.Fatalf("misclassified committed effect: %v %v %v", res, err, effectTrailers)
	}
	if got := post("one/effect", "effect-grpc", "", "", 200); got != "4" {
		t.Fatal(got)
	}
	large := strings.Repeat("x", 64<<10)
	post("another/get", "", large, "", 429)
	req.ActorId = "another"
	req.Payload = []byte(large)
	var trailers metadata.MD
	if _, err := client.Invoke(ctx, req, grpc.Trailer(&trailers)); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("gRPC overload: %v", err)
	}
	if tag := trailers.Get("overloaded"); len(tag) != 1 || tag[0] != "true" {
		t.Fatalf("missing overload signal: %v", trailers)
	}
}
