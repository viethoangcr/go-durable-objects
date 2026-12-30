package inventory

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type contractFile struct {
	Version    string `json:"version"`
	Namespace  string `json:"namespace"`
	Operations map[string]struct {
		Method        string `json:"method"`
		Access        string `json:"access"`
		DurableReply  bool   `json:"durableReply"`
		MaxInputBytes int    `json:"maxInputBytes"`
	} `json:"operations"`
	Events map[string]struct {
		Tag string `json:"tag"`
	} `json:"events"`
}

type fixtureFile struct {
	Version      string `json:"version"`
	ActorID      string `json:"actorId"`
	PathSegments []struct {
		ID      string `json:"id"`
		Segment string `json:"segment"`
	} `json:"pathSegments"`
	OpaquePayload []byte `json:"opaquePayloadBase64"`
	Requests      []struct {
		Name     string `json:"name"`
		Method   string `json:"method"`
		Key      string `json:"key"`
		Payload  string `json:"payload"`
		GRPCCode string `json:"grpcCode"`
		Result   string `json:"result"`
		Status   int    `json:"status"`
	} `json:"requests"`
	Streams []struct {
		Name     string           `json:"name"`
		GRPCCode string           `json:"grpcCode"`
		Send     []jsontext.Value `json:"send"`
		Receive  []jsontext.Value `json:"receive"`
	} `json:"streams"`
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
	contract := loadJSON[contractFile](t, "../../../contract/contract.json")
	fixtures := loadJSON[fixtureFile](t, "../../../contract/fixtures.json")
	if contract.Namespace != "inventory" || contract.Version != fixtures.Version {
		t.Fatalf("namespace %q, versions %q and %q", contract.Namespace, contract.Version, fixtures.Version)
	}
	def := Definition()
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

	h := open(t, def, godotest.Options{})
	expect(t, h, "widget", "restock", "seed", `{"quantity":2}`, stock{Available: 2})
	input := `{"quantity":1}`
	padded := input + strings.Repeat(" ", maxInputBytes-len(input))
	expect(t, h, "widget", "reserve", "at-limit", padded, stock{Outcome: outcomeReserved, Available: 1, ReservationID: 1})
	h.WantError(t.Context(), request("widget", "reserve", "over-limit", padded+" "), actor.ErrInvalid)
	h.WantError(t.Context(), request("widget", "get", "", "x"), actor.ErrInvalid)
}

func TestContractFixtures(t *testing.T) {
	fixtures := loadJSON[fixtureFile](t, "../../../contract/fixtures.json")
	if len(fixtures.Requests) == 0 || len(fixtures.Streams) == 0 || len(fixtures.PathSegments) < 2 ||
		len(fixtures.Streams[0].Send) < 2 || len(fixtures.Streams[0].Receive) < 2 {
		t.Fatalf("fixtures did not decode: %d requests, %d streams, %d segments", len(fixtures.Requests), len(fixtures.Streams), len(fixtures.PathSegments))
	}
	web, client := serve(t, open(t, Definition(), godotest.Options{}).Manager)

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
	fixtures := loadJSON[fixtureFile](t, "../../../contract/fixtures.json")
	h := open(t, Definition(), godotest.Options{})
	web, _ := serve(t, h.Manager)
	for _, f := range fixtures.PathSegments {
		if code, _, body := post(t, web+"/v1/actors/inventory/"+f.Segment+"/restock", "restock-1", `{"quantity":4}`); code != http.StatusOK {
			t.Fatalf("%s: %d %s", f.Segment, code, body)
		}
		expect(t, h, f.ID, "get", "", "", stock{Available: 4})
	}
}

// Payloads are opaque to the runtime, and only some transports can mark a
// write-behind reply as provisional.
func TestOpaqueAndProvisionalReplies(t *testing.T) {
	fixtures := loadJSON[fixtureFile](t, "../../../contract/fixtures.json")
	echo := func(_ context.Context, _ *actor.Turn, req *actor.Request) (*actor.Response, error) {
		return &actor.Response{Payload: req.GetPayload(), Metadata: map[string]string{"custom": "yes"}}, nil
	}
	web, client := serve(t, open(t, actor.Definition{
		WriteBehindWindow: time.Second,
		Streams:           &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"put":         {Handle: echo},
			"put_durable": {RequireDurable: true, Handle: echo},
		},
	}, godotest.Options{}).Manager)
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
