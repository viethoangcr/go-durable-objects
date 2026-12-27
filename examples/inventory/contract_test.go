package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type contractFile struct {
	Version    string
	Namespace  string
	Operations map[string]struct {
		Method, Access string
		DurableReply   bool
		MaxInputBytes  int
	}
	Events map[string]struct{ Tag string }
}

type fixtureFile struct {
	Version, ActorID string
	PathSegments     []struct{ ID, Segment string }
	OpaquePayload    []byte `json:"opaquePayloadBase64"`
	Requests         []struct {
		Name, Method, Key, Payload, GRPCCode, Result string
		Status                                       int
	}
	Streams []struct {
		Name, GRPCCode string
		Send, Receive  []json.RawMessage
	}
}

func loadJSON[T any](t *testing.T, path string) T {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return v
}

func call(t *testing.T, m *actor.Manager, id, method, key, payload string) (Stock, error) {
	t.Helper()
	res, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: inventoryNamespace, ActorId: id, Method: method, IdempotencyKey: key, Payload: []byte(payload),
	})
	if err != nil {
		return Stock{}, err
	}
	var s Stock
	if err := json.Unmarshal(res.GetPayload(), &s); err != nil {
		t.Fatal(err)
	}
	return s, nil
}

func expect(t *testing.T, m *actor.Manager, id, method, key, payload string, want Stock) {
	t.Helper()
	if got, err := call(t, m, id, method, key, payload); err != nil || got != want {
		t.Fatalf("%s %s = %+v, %v; want %+v", id, method, got, err, want)
	}
}

func serve(t *testing.T, m *actor.Manager) (string, actorv1.ActorServiceClient) {
	t.Helper()
	api := actor.Server{Manager: m}
	web := httptest.NewServer(api.HTTP())
	t.Cleanup(web.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := api.GRPC()
	go rpc.Serve(ln)
	t.Cleanup(rpc.Stop)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return web.URL, actorv1.NewActorServiceClient(conn)
}

func post(t *testing.T, url, key, payload string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Request-Timeout-Ms", "5000")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, res.Header, string(body)
}

func TestContractMatchesDefinition(t *testing.T) {
	contract := loadJSON[contractFile](t, "contract/contract.json")
	fixtures := loadJSON[fixtureFile](t, "contract/fixtures.json")
	if contract.Namespace != "inventory" || contract.Version != fixtures.Version {
		t.Fatalf("namespace %q, versions %q and %q", contract.Namespace, contract.Version, fixtures.Version)
	}
	def := inventory()
	for name, op := range contract.Operations {
		method, ok := def.Methods[op.Method]
		if !ok || name != contract.Namespace+"."+op.Method || method.ReadOnly != (op.Access == "read") || method.RequireDurable != op.DurableReply {
			t.Errorf("%s does not match its registered method: %+v", name, method)
		}
	}
	if got := contract.Operations["inventory.reserve"].MaxInputBytes; got != maxInputBytes {
		t.Errorf("reserve maxInputBytes = %d, want %d", got, maxInputBytes)
	}
	if got := contract.Operations["inventory.get"].MaxInputBytes; got != 0 {
		t.Errorf("get maxInputBytes = %d, want 0", got)
	}
	if got := contract.Events[stockChanged].Tag; got != stockTag {
		t.Errorf("event tag = %q, want %q", got, stockTag)
	}

	m := open(t, actor.NewVolatile(16<<20), def)
	expect(t, m, "widget", "restock", "seed", `{"quantity":2}`, Stock{Available: 2})
	input := `{"quantity":1}`
	padded := input + strings.Repeat(" ", maxInputBytes-len(input))
	expect(t, m, "widget", "reserve", "at-limit", padded, Stock{Outcome: outcomeReserved, Available: 1, ReservationID: 1})
	if _, err := call(t, m, "widget", "reserve", "over-limit", padded+" "); !errors.Is(err, actor.ErrInvalid) {
		t.Errorf("reserve over maxInputBytes: got %v, want ErrInvalid", err)
	}
	if _, err := call(t, m, "widget", "get", "", "x"); !errors.Is(err, actor.ErrInvalid) {
		t.Errorf("get with non-empty input: got %v, want ErrInvalid", err)
	}
}

func TestContractFixtures(t *testing.T) {
	fixtures := loadJSON[fixtureFile](t, "contract/fixtures.json")
	web, client := serve(t, open(t, actor.NewVolatile(16<<20), inventory()))

	// Both transports run each request in turn on their own actor.
	for _, f := range fixtures.Requests {
		code, header, body := post(t, web+"/v1/actors/inventory/http/"+f.Method, f.Key, f.Payload)
		if code != f.Status || f.Result != "" && body != f.Result || header.Get("X-Actor-Provisional") != "" {
			t.Errorf("HTTP %s: %d %q, want %d %q", f.Name, code, body, f.Status, f.Result)
		}
		if code == http.StatusOK && header.Get("Content-Type") != "application/octet-stream" {
			t.Errorf("HTTP %s Content-Type = %q, want application/octet-stream", f.Name, header.Get("Content-Type"))
		}
		res, err := client.Invoke(t.Context(), &actor.Request{
			Namespace: "inventory", ActorId: fixtures.ActorID, Method: f.Method, IdempotencyKey: f.Key, Payload: []byte(f.Payload),
		})
		if status.Code(err).String() != f.GRPCCode || string(res.GetPayload()) != f.Result || len(res.GetMetadata()) != 0 {
			t.Errorf("gRPC %s: %v %q, want %s %q", f.Name, err, res.GetPayload(), f.GRPCCode, f.Result)
		}
	}

	for _, f := range fixtures.Streams {
		t.Run(f.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			stream, err := client.Stream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for i, raw := range f.Send {
				frame := parseFrame(t, raw)
				if i == 0 {
					frame.Namespace, frame.ActorId = "inventory", fixtures.ActorID
				}
				if err := stream.Send(frame); err != nil {
					t.Fatal(err)
				}
			}
			// Events and results may interleave; events themselves stay in order.
			var want, got [2][]*actor.Frame
			add := func(to *[2][]*actor.Frame, frame *actor.Frame) {
				kind := min(frame.Seq, 1)
				to[kind] = append(to[kind], frame)
			}
			for _, raw := range f.Receive {
				add(&want, parseFrame(t, raw))
				frame, err := stream.Recv()
				if err != nil {
					t.Fatal(err)
				}
				add(&got, frame)
			}
			for kind := range want {
				if len(got[kind]) != len(want[kind]) {
					t.Fatalf("frames = %v, want %v", got, want)
				}
				for i := range want[kind] {
					if !proto.Equal(got[kind][i], want[kind][i]) {
						t.Errorf("frame = %v, want %v", got[kind][i], want[kind][i])
					}
				}
			}
			if f.GRPCCode != "" {
				if _, err := stream.Recv(); status.Code(err).String() != f.GRPCCode {
					t.Errorf("stream ended with %v, want %s", err, f.GRPCCode)
				}
			}
		})
	}
}

func parseFrame(t *testing.T, raw []byte) *actor.Frame {
	t.Helper()
	frame := new(actor.Frame)
	if err := protojson.Unmarshal(raw, frame); err != nil {
		t.Fatal(err)
	}
	return frame
}

func TestActorIDEncoding(t *testing.T) {
	fixtures := loadJSON[fixtureFile](t, "contract/fixtures.json")
	m := open(t, actor.NewVolatile(16<<20), inventory())
	web, _ := serve(t, m)
	for _, f := range fixtures.PathSegments {
		if code, _, body := post(t, web+"/v1/actors/inventory/"+f.Segment+"/restock", "restock-1", `{"quantity":4}`); code != http.StatusOK {
			t.Fatalf("%s: %d %s", f.Segment, code, body)
		}
		expect(t, m, f.ID, "get", "", "", Stock{Available: 4})
	}
}

// Payloads are opaque to the runtime, and only some transports can mark a
// write-behind reply as provisional.
func TestOpaqueAndProvisionalReplies(t *testing.T) {
	fixtures := loadJSON[fixtureFile](t, "contract/fixtures.json")
	echo := func(_ context.Context, _ *actor.Turn, req *actor.Request) (*actor.Response, error) {
		return &actor.Response{Payload: req.GetPayload(), Metadata: map[string]string{"custom": "yes"}}, nil
	}
	web, client := serve(t, open(t, actor.NewVolatile(16<<20), actor.Definition{
		WriteBehindWindow: time.Second,
		Streams:           &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"put":         {Handle: echo},
			"put_durable": {RequireDurable: true, Handle: echo},
		},
	}))
	want := string(fixtures.OpaquePayload)
	for method, provisional := range map[string]string{"put": "true", "put_durable": ""} {
		code, header, body := post(t, web+"/v1/actors/inventory/a/"+method, "http-"+method, want)
		if code != http.StatusOK || body != want || header.Get("X-Actor-Provisional") != provisional || header.Get("custom") != "" {
			t.Errorf("HTTP %s: %d %s %v", method, code, base64.StdEncoding.EncodeToString([]byte(body)), header)
		}
		res, err := client.Invoke(t.Context(), &actor.Request{
			Namespace: "inventory", ActorId: "a", Method: method, IdempotencyKey: "grpc-" + method, Payload: fixtures.OpaquePayload,
		})
		if err != nil || string(res.Payload) != want || res.Metadata["provisional"] != provisional || res.Metadata["custom"] != "yes" {
			t.Errorf("gRPC %s: %v %v", method, res, err)
		}
	}

	stream, err := client.Stream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range []*actor.Frame{
		{Namespace: "inventory", ActorId: "a", Type: "subscribe"},
		{Type: "invoke", Method: "put", IdempotencyKey: "stream", Payload: fixtures.OpaquePayload},
	} {
		if err := stream.Send(frame); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	result, err := stream.Recv()
	if err != nil || !proto.Equal(result, &actor.Frame{Type: "result", IdempotencyKey: "stream", Payload: fixtures.OpaquePayload}) {
		t.Errorf("stream result = %v, %v", result, err)
	}
}
