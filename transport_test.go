package godo_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ordersDef counts handler runs so tests can prove a refusal ran no turn.
func ordersDef(turns *atomic.Int64) actor.Definition {
	return actor.Definition{
		Migrations: []string{"CREATE TABLE orders(n INTEGER NOT NULL); INSERT INTO orders VALUES(0)"},
		Streams:    &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"add": {Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				turns.Add(1)
				var n string
				err := turn.SQL.QueryRowContext(ctx, "UPDATE orders SET n=n+1 RETURNING CAST(n AS TEXT)").Scan(&n)
				return &actor.Response{Payload: []byte(n)}, err
			}},
			"purge": {Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
				turns.Add(1)
				return nil, nil
			}},
		},
	}
}

func startApp(t *testing.T, cfg godo.Config, def actor.Definition) *godo.App {
	t.Helper()
	cfg.Volatile = true
	if cfg.Diagnostics.MetricsRegisterer == nil {
		cfg.Diagnostics.MetricsRegisterer = prometheus.NewRegistry()
	}
	app, err := godo.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("orders", def); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := app.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return app
}

// serveCaller mounts app on servers the test owns and returns their addresses.
func serveCaller(t *testing.T, app *godo.App, opts ...grpc.ServerOption) (*httptest.Server, *grpc.ClientConn) {
	t.Helper()
	web := httptest.NewServer(app.HTTPHandler())
	t.Cleanup(web.Close)
	limits, err := app.GRPCOptions()
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer(append(limits, opts...)...)
	if err := app.RegisterGRPC(rpc); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = rpc.Serve(ln) }()
	t.Cleanup(rpc.Stop)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return web, conn
}

// A slow verifier must not outlive the server's or the client's deadline.
func TestDeadlineCoversAuthHooks(t *testing.T) {
	stall := func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	}
	for name, auth := range map[string]actor.AuthOptions{
		"authenticate": {Authenticate: func(ctx context.Context, _ actor.Credentials) (actor.Identity, error) {
			return actor.Identity{Service: "checkout"}, stall(ctx)
		}},
		"authorize": {
			Authenticate: func(context.Context, actor.Credentials) (actor.Identity, error) {
				return actor.Identity{Service: "checkout"}, nil
			},
			Authorize: func(ctx context.Context, _ actor.Identity, _ actor.Operation) error { return stall(ctx) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			var turns atomic.Int64
			capped := startApp(t, godo.Config{Auth: auth, Server: godo.ServerOptions{RequestTimeout: 50 * time.Millisecond}}, ordersDef(&turns))
			web, conn := serveCaller(t, capped)
			if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/1/add", "", "k"); code != http.StatusGatewayTimeout {
				t.Errorf("HTTP: %d", code)
			}
			_, err := actorv1.NewActorServiceClient(conn).Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "add", IdempotencyKey: "rpc"})
			if status.Code(err) != codes.DeadlineExceeded {
				t.Errorf("gRPC: %v", err)
			}
			_, wsRes, wsErr := websocket.DefaultDialer.DialContext(t.Context(),
				"ws"+strings.TrimPrefix(web.URL, "http")+"/v1/actors/orders/1/ws", nil)
			if wsErr == nil || wsRes == nil || wsRes.StatusCode != http.StatusGatewayTimeout {
				t.Errorf("WebSocket: %v %v", wsRes, wsErr)
			}
			stream, err := actorv1.NewActorServiceClient(conn).Stream(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			_ = stream.Send(&actor.Frame{Type: "subscribe", Namespace: "orders", ActorId: "1"})
			if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
				t.Errorf("gRPC stream: %v", err)
			}

			uncapped, _ := serveCaller(t, startApp(t, godo.Config{Auth: auth}, ordersDef(&turns)))
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, uncapped.URL+"/v1/actors/orders/1/add", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Request-Timeout-Ms", "50")
			req.Header.Set("Idempotency-Key", "k")
			res, err := uncapped.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.StatusCode != http.StatusGatewayTimeout {
				t.Errorf("client deadline: %d", res.StatusCode)
			}
			if n := turns.Load(); n != 0 {
				t.Errorf("ran %d turns", n)
			}
		})
	}
}

func post(t *testing.T, client *http.Client, url, token, key string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", token)
	req.Header.Set("Idempotency-Key", key)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(body)
}

// metric sums every series of name whose labels include all of want.
func metric(t *testing.T, g prometheus.Gatherer, name string, want ...string) (total float64) {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.Metric {
			var labels []string
			for _, l := range m.Label {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			if slices.ContainsFunc(want, func(w string) bool { return !slices.Contains(labels, w) }) {
				continue
			}
			total += m.GetCounter().GetValue() + m.GetGauge().GetValue() + float64(m.GetHistogram().GetSampleCount())
		}
	}
	return total
}

// tenantAuth accepts the tokens in keys, which map to a tenant. Rotate keys by
// storing a new map.
func tenantAuth(keys *atomic.Pointer[map[string]string], limited *atomic.Bool) actor.AuthOptions {
	return actor.AuthOptions{
		Authenticate: func(_ context.Context, c actor.Credentials) (actor.Identity, error) {
			tenant, ok := (*keys.Load())[c.Header.Get("Authorization")]
			if !ok {
				return actor.Identity{}, errors.New("unknown token")
			}
			return actor.Identity{Service: "checkout", Tenant: tenant}, nil
		},
		Authorize: func(_ context.Context, id actor.Identity, op actor.Operation) error {
			if limited.Load() {
				return actor.ErrOverloaded
			}
			if op.Namespace != "orders" || !strings.HasPrefix(op.ActorID, id.Tenant+":") {
				return actor.ErrForbidden
			}
			for _, tag := range append(slices.Clone(op.Tags), op.Tag) {
				if tag != "" && tag != "public" {
					return actor.ErrForbidden
				}
			}
			switch op.Action {
			case actor.ActionInvoke:
				if op.Method != "add" {
					return actor.ErrForbidden
				}
			case actor.ActionConnect, actor.ActionSubscribe, actor.ActionPing:
			default:
				return actor.ErrForbidden
			}
			return nil
		},
	}
}

func TestAuthCoversEveryClientTransport(t *testing.T) {
	var turns atomic.Int64
	var limited atomic.Bool
	var keys atomic.Pointer[map[string]string]
	keys.Store(&map[string]string{"old": "acme"})
	reg := prometheus.NewRegistry()
	app := startApp(t, godo.Config{
		Auth:        tenantAuth(&keys, &limited),
		Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: reg},
	}, ordersDef(&turns))
	web, conn := serveCaller(t, app)
	client := actorv1.NewActorServiceClient(conn)

	unary := func(token, ns, id, method, key string) (int, codes.Code) {
		t.Helper()
		code, _ := post(t, web.Client(), fmt.Sprintf("%s/v1/actors/%s/%s/%s", web.URL, ns, id, method), token, key)
		ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", token)
		// Self-asserted metadata must never grant access.
		_, err := client.Invoke(ctx, &actor.Request{Namespace: ns, ActorId: id, Method: method, IdempotencyKey: key + "-rpc",
			Metadata: map[string]string{"tenant": "acme"}})
		return code, status.Code(err)
	}
	for _, tc := range []struct {
		name, token, ns, id, method string
		http                        int
		grpc                        codes.Code
	}{
		{"no identity", "", "orders", "acme:1", "add", 401, codes.Unauthenticated},
		{"cross tenant", "old", "orders", "other:1", "add", 403, codes.PermissionDenied},
		{"namespace", "old", "secrets", "acme:1", "add", 403, codes.PermissionDenied},
		{"method", "old", "orders", "acme:1", "purge", 403, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, g := unary(tc.token, tc.ns, tc.id, tc.method, "k")
			if h != tc.http || g != tc.grpc {
				t.Fatalf("http=%d grpc=%v", h, g)
			}
		})
	}
	limited.Store(true)
	if h, g := unary("old", "orders", "acme:1", "add", "limited"); h != 429 || g != codes.ResourceExhausted {
		t.Fatalf("rate limit: http=%d grpc=%v", h, g)
	}
	limited.Store(false)

	wsURL := "ws" + strings.TrimPrefix(web.URL, "http") + "/v1/actors/orders/"
	dial := func(token, id string) (*websocket.Conn, int) {
		t.Helper()
		c, res, err := websocket.DefaultDialer.DialContext(t.Context(), wsURL+id+"/ws", http.Header{"Authorization": {token}})
		if err != nil {
			if res == nil {
				t.Fatal(err)
			}
			return nil, res.StatusCode
		}
		t.Cleanup(func() { c.Close() })
		return c, res.StatusCode
	}
	if _, code := dial("", "acme:1"); code != 401 {
		t.Fatalf("anonymous upgrade: %d", code)
	}
	if _, code := dial("old", "other:1"); code != 403 {
		t.Fatalf("cross-tenant upgrade: %d", code)
	}

	streamCtx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "old")
	anonymous, err := client.Stream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := anonymous.Recv(); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("anonymous stream: %v", err)
	}
	subscribe := &actor.Frame{Type: "subscribe"}
	for _, tc := range []struct {
		name   string
		frames []*actor.Frame
	}{
		{"subscription tag", []*actor.Frame{{Type: "subscribe", Tag: "admin"}}},
		{"routing tags", []*actor.Frame{{Type: "subscribe", Tags: []string{"public", "admin"}}}},
		{"method", []*actor.Frame{subscribe, {Type: "invoke", Method: "purge", IdempotencyKey: "p"}}},
		{"subscribe attachment", []*actor.Frame{{Type: "subscribe", Attachment: []byte("admin")}}},
		{"attach", []*actor.Frame{subscribe, {Type: "attach", Attachment: []byte("admin")}}},
		{"broadcast", []*actor.Frame{subscribe, {Type: "ephemeral.broadcast", Tag: "public"}}},
	} {
		t.Run("stream "+tc.name, func(t *testing.T) {
			c, _ := dial("old", "acme:1")
			for _, f := range tc.frames {
				raw := map[string]any{"type": f.Type, "tag": f.Tag, "tags": f.Tags, "method": f.Method,
					"idempotencyKey": f.IdempotencyKey, "attachment": f.Attachment}
				if err := c.WriteJSON(raw); err != nil {
					t.Fatal(err)
				}
			}
			var err error
			for err == nil {
				_, _, err = c.ReadMessage()
			}
			if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
				t.Fatalf("websocket close: %v", err)
			}
			s, err := client.Stream(streamCtx)
			for i, f := range tc.frames {
				first := &actor.Frame{Type: f.Type, Tag: f.Tag, Tags: f.Tags, Method: f.Method, IdempotencyKey: f.IdempotencyKey, Attachment: f.Attachment}
				if i == 0 {
					first.Namespace, first.ActorId = "orders", "acme:1"
				}
				if err == nil {
					err = s.Send(first)
				}
			}
			for err == nil {
				_, err = s.Recv()
			}
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("gRPC stream: %v", err)
			}
		})
	}
	crossed, err := client.Stream(streamCtx)
	if err == nil {
		err = crossed.Send(&actor.Frame{Type: "subscribe", Namespace: "orders", ActorId: "other:1"})
	}
	if err == nil {
		_, err = crossed.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-tenant stream: %v", err)
	}
	if n := turns.Load(); n != 0 {
		t.Fatalf("refused operations ran %d turns", n)
	}
	for _, reason := range []string{"unauthenticated", "forbidden", "rate_limited"} {
		if metric(t, reg, "godo_rejections_total", "reason="+reason) == 0 {
			t.Errorf("no %s rejections counted", reason)
		}
	}

	// Both keys work during rotation, then only the new one.
	keys.Store(&map[string]string{"old": "acme", "new": "acme"})
	for _, token := range []string{"old", "new"} {
		if h, g := unary(token, "orders", "acme:1", "add", token); h != 200 || g != codes.OK {
			t.Fatalf("%s: http=%d grpc=%v", token, h, g)
		}
	}
	keys.Store(&map[string]string{"new": "acme"})
	if h, _ := unary("old", "orders", "acme:1", "add", "retired"); h != 401 {
		t.Fatalf("retired key: %d", h)
	}
	c, _ := dial("new", "acme:1")
	for _, f := range []map[string]any{{"type": "subscribe"}, {"type": "invoke", "method": "add", "idempotencyKey": "ws"}} {
		if err := c.WriteJSON(f); err != nil {
			t.Fatal(err)
		}
		var reply map[string]any
		if err := c.ReadJSON(&reply); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPanickingAuthHookDeniesStream(t *testing.T) {
	const secret = "hook-secret"
	for _, tc := range []struct {
		name      string
		panicOn   actor.Action // empty panics in Authenticate
		hook      string
		handshake int
		grpc      codes.Code
	}{
		{"authenticate", "", "Authenticate", 401, codes.Unauthenticated},
		{"first frame", actor.ActionSubscribe, "Authorize", 101, codes.PermissionDenied},
		{"later frame", actor.ActionInvoke, "Authorize", 101, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var turns atomic.Int64
			var healthy atomic.Bool
			logged := make(logLines, 16)
			reg := prometheus.NewRegistry()
			app := startApp(t, godo.Config{
				Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: reg, Logger: slog.New(slog.NewTextHandler(logged, nil))},
				Auth: actor.AuthOptions{
					Authenticate: func(context.Context, actor.Credentials) (actor.Identity, error) {
						if tc.panicOn == "" && !healthy.Load() {
							panic(secret)
						}
						return actor.Identity{Service: "checkout"}, nil
					},
					Authorize: func(_ context.Context, _ actor.Identity, op actor.Operation) error {
						if op.Action == tc.panicOn && !healthy.Load() {
							panic(secret)
						}
						return nil
					},
				},
			}, ordersDef(&turns))
			web, conn := serveCaller(t, app)
			checkLog := func() {
				t.Helper()
				for {
					select {
					case line := <-logged:
						if strings.Contains(line, secret) {
							t.Fatalf("log exposes the panic value: %s", line)
						}
						if strings.Contains(line, "auth hook panicked") && strings.Contains(line, "hook="+tc.hook) {
							return
						}
					default:
						t.Fatal("panic was not logged")
					}
				}
			}

			c, res, err := websocket.DefaultDialer.DialContext(t.Context(),
				"ws"+strings.TrimPrefix(web.URL, "http")+"/v1/actors/orders/1/ws", nil)
			if res == nil || res.StatusCode != tc.handshake {
				t.Fatalf("upgrade: %v %v", res, err)
			}
			if err == nil {
				defer c.Close()
				for _, f := range []map[string]any{{"type": "subscribe"}, {"type": "invoke", "method": "add", "idempotencyKey": "ws"}} {
					if err := c.WriteJSON(f); err != nil {
						t.Fatal(err)
					}
				}
				for err == nil {
					_, _, err = c.ReadMessage()
				}
				if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
					t.Fatalf("websocket close: %v", err)
				}
			}
			checkLog()

			s, err := actorv1.NewActorServiceClient(conn).Stream(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			// Send fails once the server refuses; Recv then reports the status.
			_ = s.Send(&actor.Frame{Type: "subscribe", Namespace: "orders", ActorId: "1"})
			_ = s.Send(&actor.Frame{Type: "invoke", Method: "add", IdempotencyKey: "rpc"})
			for err == nil {
				_, err = s.Recv()
			}
			if status.Code(err) != tc.grpc {
				t.Fatalf("gRPC stream: %v", err)
			}
			checkLog()

			if n := turns.Load(); n != 0 {
				t.Fatalf("refused operations ran %d turns", n)
			}
			reason := "forbidden"
			if tc.panicOn == "" {
				reason = "unauthenticated"
			}
			if n := metric(t, reg, "godo_rejections_total", "reason="+reason); n != 2 {
				t.Fatalf("%s rejections = %v", reason, n)
			}
			healthy.Store(true)
			if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/1/add", "", "k"); code != 200 {
				t.Fatalf("call after panics: %d", code)
			}
		})
	}
}

func TestExpiredIdentityEndsStream(t *testing.T) {
	var turns atomic.Int64
	var expires time.Time
	app := startApp(t, godo.Config{Auth: actor.AuthOptions{
		Authenticate: func(context.Context, actor.Credentials) (actor.Identity, error) {
			return actor.Identity{Service: "checkout", ExpiresAt: expires}, nil
		},
	}}, ordersDef(&turns))
	expires = time.Now().Add(300 * time.Millisecond) // a slow start must not use it up
	web, conn := serveCaller(t, app)
	s, err := actorv1.NewActorServiceClient(conn).Stream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(&actor.Frame{Type: "subscribe", Namespace: "orders", ActorId: "1"}); err != nil {
		t.Fatal(err)
	}
	for err == nil {
		_, err = s.Recv()
	}
	if status.Code(err) != codes.Unavailable || time.Now().Before(expires) {
		t.Fatalf("stream ended with %v", err)
	}
	if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/1/add", "", "k"); code != 401 {
		t.Fatalf("expired call: %d", code)
	}
}

func TestHandlerAuthErrorsAreHandlerFailures(t *testing.T) {
	for name, denial := range map[string]error{
		"unauthenticated": actor.ErrUnauthenticated,
		"forbidden":       actor.ErrForbidden,
	} {
		t.Run(name, func(t *testing.T) {
			var turns atomic.Int64
			def := ordersDef(&turns)
			def.Methods["deny"] = actor.Method{Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
				return nil, denial
			}}
			web, conn := serveCaller(t, startApp(t, godo.Config{}, def))
			url := web.URL + "/v1/actors/orders/1/"
			if code, body := post(t, web.Client(), url+"add", "", "first"); code != 200 || body != "1" {
				t.Fatalf("first add: %d %q", code, body)
			}
			if code, body := post(t, web.Client(), url+"deny", "", "deny"); code != 500 || strings.Contains(body, denial.Error()) {
				t.Errorf("HTTP: %d %q", code, body)
			}
			_, err := actorv1.NewActorServiceClient(conn).Invoke(t.Context(),
				&actor.Request{Namespace: "orders", ActorId: "1", Method: "deny", IdempotencyKey: "rpc"})
			if status.Code(err) != codes.Internal || strings.Contains(err.Error(), denial.Error()) {
				t.Errorf("gRPC: %v", err)
			}
			if code, body := post(t, web.Client(), url+"add", "", "second"); code != 200 || body != "2" {
				t.Errorf("second add: %d %q", code, body)
			}
		})
	}
}

func TestAuthFailsClosedWithoutIdentity(t *testing.T) {
	var turns atomic.Int64
	app := startApp(t, godo.Config{Auth: actor.AuthOptions{
		Authorize: func(context.Context, actor.Identity, actor.Operation) error { return nil },
	}}, ordersDef(&turns))
	web, _ := serveCaller(t, app)
	if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/1/add", "", "k"); code != 401 {
		t.Fatalf("missing identity: %d", code)
	}
	verified := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := actor.WithIdentity(r.Context(), actor.Identity{Service: "gateway"})
		app.HTTPHandler().ServeHTTP(w, r.WithContext(ctx))
	}))
	defer verified.Close()
	if code, _ := post(t, verified.Client(), verified.URL+"/v1/actors/orders/1/add", "", "k"); code != 200 {
		t.Fatalf("middleware identity: %d", code)
	}
}

type logLines chan string

func (l logLines) Write(p []byte) (int, error) {
	select {
	case l <- string(p):
	default:
	}
	return len(p), nil
}

func TestClientTLSExposesVerifiedCertificate(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "example.com"},
		DNSNames:              []string{"example.com"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	var turns atomic.Int64
	logged := make(logLines, 16)
	app := startApp(t, godo.Config{
		Diagnostics: godo.DiagnosticsOptions{Logger: slog.New(slog.NewTextHandler(logged, nil))},
		Server: godo.ServerOptions{
			HTTPAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0", HealthAddr: "127.0.0.1:0",
			ClientTLS: &tls.Config{
				Certificates: []tls.Certificate{cert},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    roots,
			},
		},
		Auth: actor.AuthOptions{Authenticate: func(_ context.Context, c actor.Credentials) (actor.Identity, error) {
			if c.TLS == nil || len(c.TLS.VerifiedChains) == 0 || len(c.TLS.VerifiedChains[0]) == 0 {
				return actor.Identity{}, actor.ErrUnauthenticated
			}
			return actor.Identity{Service: c.TLS.VerifiedChains[0][0].Subject.CommonName}, nil
		}},
	}, ordersDef(&turns))
	clientTLS := &tls.Config{RootCAs: roots, ServerName: "example.com", Certificates: []tls.Certificate{cert}}
	web := &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS}}
	defer web.CloseIdleConnections()
	if code, body := post(t, web, "https://"+app.HTTPAddr()+"/v1/actors/orders/1/add", "", "k"); code != 200 {
		t.Fatalf("HTTPS: %d %s", code, body)
	}
	conn, err := grpc.NewClient(app.GRPCAddr(), grpc.WithTransportCredentials(credentials.NewTLS(clientTLS.Clone())))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := actorv1.NewActorServiceClient(conn).Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "add", IdempotencyKey: "rpc"}); err != nil {
		t.Fatal(err)
	}
	untrusting := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: x509.NewCertPool()}}}
	if res, err := untrusting.Get("https://" + app.HTTPAddr()); err == nil {
		res.Body.Close()
		t.Fatal("untrusted server accepted")
	}
	select {
	case line := <-logged:
		if !strings.Contains(line, "TLS handshake error") {
			t.Errorf("logged %q", line)
		}
	case <-time.After(5 * time.Second):
		t.Error("HTTP server error missed the configured logger")
	}
	// Diagnostics stay on their own plaintext listener without client auth.
	res, err := http.Get("http://" + app.HealthAddr() + "/ready")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("ready: %d", res.StatusCode)
	}
}

func TestTwoRuntimesKeepObservabilityApart(t *testing.T) {
	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	type runtime struct {
		app   *godo.App
		reg   *prometheus.Registry
		spans *tracetest.SpanRecorder
		turns atomic.Int64
	}
	runtimes := make([]*runtime, 2)
	for i := range runtimes {
		r := &runtime{reg: prometheus.NewRegistry(), spans: tracetest.NewSpanRecorder()}
		r.app = startApp(t, godo.Config{
			Server: godo.ServerOptions{HealthAddr: "127.0.0.1:0"},
			Diagnostics: godo.DiagnosticsOptions{
				Logger:            slog.New(slog.DiscardHandler),
				MetricsRegisterer: r.reg,
				TracerProvider:    sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(r.spans)),
				Propagator:        propagation.TraceContext{},
			},
		}, ordersDef(&r.turns))
		runtimes[i] = r
	}
	const parent = "4bf92f3577b34da6a3ce929d0e0e4736"
	web, _ := serveCaller(t, runtimes[0].app)
	for i := range 3 {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, web.URL+"/v1/actors/orders/tenant-secret/add", nil)
		if err != nil {
			t.Fatal(err)
		}
		// A new trace on each retry must not change the request fingerprint.
		req.Header.Set("traceparent", fmt.Sprintf("00-%s-00f067aa0ba902b%d-01", parent, i))
		req.Header.Set("Idempotency-Key", "same")
		res, err := web.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatalf("retry %d: %d", i, res.StatusCode)
		}
	}
	if _, err := runtimes[1].app.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "add", IdempotencyKey: "k"}); err != nil {
		t.Fatal(err)
	}
	for i, want := range []struct{ invokes, replays float64 }{{3, 2}, {1, 0}} {
		r := runtimes[i]
		if n := metric(t, r.reg, "godo_operation_seconds", "operation=invoke"); n != want.invokes {
			t.Errorf("runtime %d invokes: %v", i, n)
		}
		if n := metric(t, r.reg, "godo_idempotent_replays_total"); n != want.replays {
			t.Errorf("runtime %d replays: %v", i, n)
		}
		if n := r.turns.Load(); n != 1 {
			t.Errorf("runtime %d turns: %d", i, n)
		}
		res, err := http.Get("http://" + r.app.HealthAddr() + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if !strings.Contains(string(body), fmt.Sprintf(`godo_operation_seconds_count{operation="invoke",outcome="ok"} %v`, want.invokes)) ||
			strings.Contains(string(body), "tenant-secret") {
			t.Errorf("runtime %d: wrong metrics page", i)
		}
	}
	const wsParent = "7a2f2f3577b34da6a3ce929d0e0e4736"
	wsConn, _, err := websocket.DefaultDialer.DialContext(t.Context(),
		"ws"+strings.TrimPrefix(web.URL, "http")+"/v1/actors/orders/ws-trace/ws",
		http.Header{"traceparent": {"00-" + wsParent + "-00f067aa0ba902b9-01"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := wsConn.WriteJSON(map[string]any{"type": "subscribe"}); err != nil {
		t.Fatal(err)
	}
	var subscribed map[string]any
	if err := wsConn.ReadJSON(&subscribed); err != nil {
		t.Fatal(err)
	}
	wsConn.Close()

	joined := func(r *runtime, id string) bool {
		return slices.ContainsFunc(r.spans.Ended(), func(s sdktrace.ReadOnlySpan) bool { return s.SpanContext().TraceID().String() == id })
	}
	if !joined(runtimes[0], parent) || joined(runtimes[1], parent) || len(runtimes[1].spans.Ended()) == 0 {
		t.Error("spans reached the wrong provider")
	}
	deadline := time.Now().Add(2 * time.Second)
	for !joined(runtimes[0], wsParent) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !joined(runtimes[0], wsParent) || joined(runtimes[1], wsParent) {
		t.Error("WebSocket stream span missed caller traceparent")
	}
	if otel.GetTracerProvider() != provider || otel.GetTextMapPropagator() != propagator {
		t.Error("OpenTelemetry globals changed")
	}

	// Stopping one runtime leaves the other serving.
	if err := runtimes[0].app.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/1/add", "", "late"); code != 503 {
		t.Errorf("caller-owned server after shutdown: %d", code)
	}
	if _, err := runtimes[1].app.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "add", IdempotencyKey: "k2"}); err != nil {
		t.Error(err)
	}
}

func TestRuntimesShareRegisterer(t *testing.T) {
	shared := prometheus.NewRegistry()
	for name, register := range map[string]func(string) prometheus.Registerer{
		"same":    func(string) prometheus.Registerer { return shared },
		"labeled": func(id string) prometheus.Registerer { return prometheus.WrapRegistererWithPrefix(id+"_", shared) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, id := range []string{"a", "b"} {
				var turns atomic.Int64
				app := startApp(t, godo.Config{Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: register(id)}}, ordersDef(&turns))
				if _, err := app.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "add", IdempotencyKey: "k"}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
	if n := metric(t, shared, "godo_local_turns_total"); n != 2 {
		t.Errorf("shared counter: %v", n)
	}
	if a, b := metric(t, shared, "a_godo_local_turns_total"), metric(t, shared, "b_godo_local_turns_total"); a != 1 || b != 1 {
		t.Errorf("wrapped counters: %v %v", a, b)
	}
}

// An upstream records its own latency, retries and saturation next to the
// backend's, on separate registries.
func TestUpstreamAndBackendSignals(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	def := actor.Definition{Methods: map[string]actor.Method{
		"slow": {ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
			entered <- struct{}{}
			<-release
			return nil, nil
		}},
	}}
	backend, upstream := prometheus.NewRegistry(), prometheus.NewRegistry()
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "upstream_backend_seconds", Help: "Backend call latency."}, []string{"outcome"})
	retries := prometheus.NewCounter(prometheus.CounterOpts{Name: "upstream_retries_total", Help: "Backend call retries."})
	inflight := prometheus.NewGauge(prometheus.GaugeOpts{Name: "upstream_inflight", Help: "Backend calls in flight."})
	upstream.MustRegister(latency, retries, inflight)
	app := startApp(t, godo.Config{
		Actor:       actor.Options{Admission: actor.AdmissionOptions{MaxRequests: 1}},
		Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: backend},
	}, def)
	call := func(attempts int) error {
		inflight.Inc()
		defer inflight.Dec()
		var err error
		for i := range attempts {
			if i > 0 {
				retries.Inc()
			}
			start := time.Now()
			_, err = app.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "slow"})
			outcome := "ok"
			if errors.Is(err, actor.ErrOverloaded) {
				outcome = "overloaded"
			}
			latency.WithLabelValues(outcome).Observe(time.Since(start).Seconds())
			if !errors.Is(err, actor.ErrOverloaded) {
				break
			}
		}
		return err
	}
	first := make(chan error, 1)
	go func() { first <- call(1) }()
	<-entered
	if err := call(3); !errors.Is(err, actor.ErrOverloaded) {
		t.Fatalf("saturated call: %v", err)
	}
	if n := metric(t, upstream, "upstream_inflight"); n != 1 {
		t.Errorf("upstream saturation: %v", n)
	}

	// Shutdown waits for the admitted turn and refuses new work meanwhile.
	stopped := make(chan error, 1)
	go func() { stopped <- app.Shutdown(context.Background()) }()
	for app.Ready() {
		time.Sleep(time.Millisecond)
	}
	if err := call(1); !errors.Is(err, actor.ErrUnavailable) {
		t.Errorf("call during shutdown: %v", err)
	}
	select {
	case err := <-stopped:
		t.Fatalf("shutdown abandoned an admitted turn: %v", err)
	default:
	}
	close(release)
	if err := errors.Join(<-first, <-stopped); err != nil {
		t.Fatal(err)
	}
	if a, b := metric(t, upstream, "upstream_retries_total"), metric(t, upstream, "upstream_backend_seconds", "outcome=overloaded"); a != 2 || b != 3 {
		t.Errorf("upstream retries=%v overloaded=%v", a, b)
	}
	if a, b := metric(t, backend, "godo_rejections_total", "reason=overloaded"), metric(t, backend, "godo_operation_seconds", "operation=invoke"); a != 3 || b != 4 {
		t.Errorf("backend overloaded=%v invokes=%v", a, b)
	}
	if metric(t, backend, "upstream_retries_total") != 0 || metric(t, upstream, "godo_rejections_total") != 0 {
		t.Error("signals crossed registries")
	}
}

func TestManagedLimitsAndDeadline(t *testing.T) {
	var intercepted atomic.Int64
	def := actor.Definition{Methods: map[string]actor.Method{
		"wait": {ReadOnly: true, Handle: func(ctx context.Context, _ *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}},
	}}
	app := startApp(t, godo.Config{
		Actor: actor.Options{Admission: actor.AdmissionOptions{MaxBytes: 1024}},
		Server: godo.ServerOptions{
			GRPCAddr: "127.0.0.1:0", RequestTimeout: 50 * time.Millisecond,
			GRPCOptions: []grpc.ServerOption{grpc.MaxRecvMsgSize(1 << 20), grpc.UnaryInterceptor(
				func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
					intercepted.Add(1)
					return next(ctx, req)
				})},
		},
	}, def)
	if app.HTTPAddr() != "" || app.HealthAddr() != "" {
		t.Fatal("disabled listener bound")
	}
	conn, err := grpc.NewClient(app.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := actorv1.NewActorServiceClient(conn)
	req := &actor.Request{Namespace: "orders", ActorId: "1", Method: "wait"}
	if _, err := client.Invoke(t.Context(), req); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("server deadline: %v", err)
	}
	req.Payload = make([]byte, 4096)
	if _, err := client.Invoke(t.Context(), req); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("size limit: %v", err)
	}
	if intercepted.Load() != 1 {
		t.Errorf("interceptor ran %d times", intercepted.Load())
	}
}

func TestObservabilityConfigValidation(t *testing.T) {
	for name, cfg := range map[string]godo.Config{
		"actor observability": {Actor: actor.Options{Observability: actor.ObservabilityOptions{Logger: slog.Default()}}},
		"missing gatherer": {
			Server:      godo.ServerOptions{HealthAddr: "127.0.0.1:0"},
			Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: prometheus.WrapRegistererWithPrefix("x_", prometheus.NewRegistry())},
		},
		"TLS without certificate": {Server: godo.ServerOptions{ClientTLS: &tls.Config{}}},
	} {
		cfg.Volatile = true
		if _, err := godo.New(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Only work refused before its handler ran counts as an overload rejection.
func TestOverloadRejectionsExcludeHandlerErrors(t *testing.T) {
	var turns atomic.Int64
	reg := prometheus.NewRegistry()
	def := ordersDef(&turns)
	def.Methods["busy"] = actor.Method{Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
		turns.Add(1)
		return nil, actor.ErrOverloaded
	}}
	web, _ := serveCaller(t, startApp(t, godo.Config{
		Actor:       actor.Options{Cache: actor.CacheOptions{MaxActors: 1}},
		Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: reg},
	}, def))
	if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/1/busy", "", "k"); code != http.StatusTooManyRequests || turns.Load() != 1 {
		t.Fatalf("handler overload: %d after %d turns", code, turns.Load())
	}
	if n := metric(t, reg, "godo_rejections_total", "reason=overloaded"); n != 0 {
		t.Errorf("handler error counted as %v rejections", n)
	}
	if code, _ := post(t, web.Client(), web.URL+"/v1/actors/orders/2/add", "", "k"); code != http.StatusTooManyRequests || turns.Load() != 1 {
		t.Fatalf("admission overload: %d after %d turns", code, turns.Load())
	}
	if n := metric(t, reg, "godo_rejections_total", "reason=overloaded"); n != 1 {
		t.Errorf("admission overload counted as %v rejections", n)
	}
}
