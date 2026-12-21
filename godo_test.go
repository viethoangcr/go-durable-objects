package godo

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
)

func testCounterDef() actor.Definition {
	return actor.Definition{
		Migrations: []string{"CREATE TABLE items(n INTEGER NOT NULL); INSERT INTO items VALUES(0)"},
		Methods: map[string]actor.Method{
			"inc": {
				Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var n string
					err := turn.SQL.QueryRowContext(ctx, "UPDATE items SET n=n+1 RETURNING CAST(n AS TEXT)").Scan(&n)
					return &actor.Response{Payload: []byte(n)}, err
				},
			},
			"get": {
				ReadOnly: true,
				Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var n string
					err := turn.SQL.QueryRowContext(ctx, "SELECT CAST(n AS TEXT) FROM items").Scan(&n)
					return &actor.Response{Payload: []byte(n)}, err
				},
			},
		},
	}
}

func TestAppRegistrationValidation(t *testing.T) {
	app, err := New(LocalConfig())
	if err != nil {
		t.Fatal(err)
	}
	if len(app.registry) != 0 {
		t.Fatalf("empty app should have no demo namespaces, got %v", app.registry)
	}
	if err := app.Register("", testCounterDef()); err == nil {
		t.Fatal("expected error for empty namespace")
	}
	if err := app.Register("empty", actor.Definition{}); err == nil {
		t.Fatal("expected error for empty methods")
	}
	if err := app.Register("nilfn", actor.Definition{Methods: map[string]actor.Method{"get": {}}}); err == nil {
		t.Fatal("expected error for nil method handle")
	}
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatalf("register orders: %v", err)
	}
	if err := app.Register("orders", testCounterDef()); !errors.Is(err, ErrDuplicateNamespace) {
		t.Fatalf("duplicate register err = %v, want ErrDuplicateNamespace", err)
	}
	if err := app.RegisterAll(actor.Registry{"fresh": testCounterDef(), "orders": testCounterDef()}); !errors.Is(err, ErrDuplicateNamespace) {
		t.Fatalf("atomic RegisterAll err = %v, want ErrDuplicateNamespace", err)
	}
	if _, ok := app.registry["fresh"]; ok {
		t.Fatal("failed RegisterAll mutated registry")
	}
	if _, err := app.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "1", Method: "get"}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("invoke before start err = %v, want ErrNotStarted", err)
	}
	if app.HTTPHandler() != nil || app.Ready() {
		t.Fatal("app must not be ready or expose handler before Start")
	}
	// Shutdown before Start is safe.
	if err := app.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown before start: %v", err)
	}

	app.cfg.Server.HTTPAddr = ""
	app.cfg.Server.GRPCAddr = ""
	if err := app.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer app.Shutdown(t.Context())

	if err := app.Register("late", testCounterDef()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("late register err = %v, want ErrAlreadyStarted", err)
	}
	if err := app.Start(t.Context()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("double start err = %v, want ErrAlreadyStarted", err)
	}
}

func TestConfigValidationAndRedaction(t *testing.T) {
	// Volatile mode rejects durable-only settings.
	badVol := LocalConfig()
	badVol.Storage.Store.Bucket = "prod-bucket"
	if err := badVol.Validate(); err == nil {
		t.Fatal("expected volatile mode to reject Storage.Store.Bucket")
	}
	badVol = LocalConfig()
	badVol.Alarms.Enabled = true
	if err := badVol.Validate(); err == nil {
		t.Fatal("expected volatile mode to reject Alarms.Enabled")
	}
	badVol = LocalConfig()
	badVol.WriteBehindWindows = map[string]time.Duration{"orders": time.Second}
	if err := badVol.Validate(); err == nil {
		t.Fatal("expected volatile mode to reject WriteBehindWindows")
	}
	// Durable mode requires bucket.
	if err := (Config{}).Validate(); err == nil {
		t.Fatal("expected durable mode without bucket to fail")
	}

	// Redaction check.
	secretCfg := Config{
		Storage: durable.Config{
			Store: durable.StoreConfig{
				Scheme:          "s3",
				Bucket:          "my-bucket",
				Prefix:          "v1/",
				AccessKeyID:     "AKIASECRET123",
				SecretAccessKey: "TOPSECRET456",
				SessionToken:    "SESSION789",
				BearerToken:     "BEARER000",
			},
		},
	}
	s := secretCfg.String()
	for _, leaked := range []string{"AKIASECRET123", "TOPSECRET456", "SESSION789", "BEARER000"} {
		if strings.Contains(s, leaked) {
			t.Errorf("Config.String() leaked secret %q: %s", leaked, s)
		}
	}
	if !strings.Contains(s, "[REDACTED]") {
		t.Errorf("Config.String() missing [REDACTED] marker: %s", s)
	}

	// LocalConfigFromEnv rejects durable-only env vars.
	t.Setenv("JOURNAL_ENABLED", "1")
	if _, err := LocalConfigFromEnv(); err == nil {
		t.Fatal("expected LocalConfigFromEnv to reject JOURNAL_ENABLED")
	}
	t.Setenv("JOURNAL_ENABLED", "")

	// ConfigFromEnv loads valid durable env vars cleanly.
	t.Setenv("BUCKET_URL", "s3://orders-bucket/prod")
	t.Setenv("MAX_STREAMS_PER_POD", "2048")
	t.Setenv("WRITE_BEHIND_WINDOWS", `{"orders":"500ms"}`)
	loaded, err := ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if loaded.Storage.Store.Bucket != "orders-bucket" || loaded.Actor.Admission.MaxStreams != 2048 ||
		loaded.WriteBehindWindows["orders"] != 500*time.Millisecond {
		t.Fatalf("unexpected loaded config: %+v", loaded)
	}
}

func TestAppCallerOwnedDirPreserved(t *testing.T) {
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "keep-me.txt")
	if err := os.WriteFile(sentinel, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := LocalConfig()
	cfg.Actor.Dir = dir
	cfg.Server.HTTPAddr = ""
	cfg.Server.GRPCAddr = ""
	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := app.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sentinel); err != nil {
		t.Fatalf("caller-owned cache dir sentinel was deleted: %v", err)
	}

	// Explicitly opting into CleanOwnedCacheDir clears it.
	cfg.Server.CleanOwnedCacheDir = true
	app2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app2.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := app2.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer app2.Shutdown(t.Context())
	if _, err := os.Stat(sentinel); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected sentinel deleted with CleanOwnedCacheDir=true, got err=%v", err)
	}
}

func TestAppLifecycleDirectAndManagedHTTP(t *testing.T) {
	cfg := LocalConfig()
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	cfg.Server.GRPCAddr = "127.0.0.1:0"
	cfg.Server.HealthAddr = "127.0.0.1:0"
	cfg.Server.StreamDrainWindow = 10 * time.Millisecond
	cfg.Diagnostics.PprofEnabled = true

	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if !app.Ready() {
		t.Fatal("expected app.Ready() == true")
	}

	// Direct invocation.
	res, err := app.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "a1", Method: "inc", IdempotencyKey: "k1"})
	if err != nil || string(res.GetPayload()) != "1" {
		t.Fatalf("direct invoke: res=%v err=%v", res, err)
	}

	// Managed HTTP server (verifies provisional acks remain off by default).
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+app.HTTPAddr()+"/v1/actors/orders/a1/inc", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", "k2")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "2" {
		t.Fatalf("HTTP invoke: %d %q", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Actor-Provisional") != "" {
		t.Fatalf("unexpected provisional header by default: %q", resp.Header.Get("X-Actor-Provisional"))
	}

	// Health /ready and /metrics endpoints.
	readyResp, err := http.Get("http://" + app.HealthAddr() + "/ready")
	if err != nil {
		t.Fatal(err)
	}
	readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK {
		t.Fatalf("/ready status = %d, want 200", readyResp.StatusCode)
	}
	if app.GRPCAddr() == "" || app.HTTPHandler() == nil {
		t.Fatal("expected non-empty GRPCAddr and HTTPHandler")
	}

	// Repeated Shutdown must be idempotent.
	if err := app.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown 1: %v", err)
	}
	if app.Ready() {
		t.Fatal("expected app.Ready() == false after Shutdown")
	}
	if err := app.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown 2: %v", err)
	}
}

func TestAppPartialStartupCleanup(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := LocalConfig()
	cfg.Server.GRPCAddr = "127.0.0.1:0"
	cfg.Server.HTTPAddr = occupied.Addr().String() // force bind failure after gRPC started
	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err == nil {
		t.Fatal("expected Start to fail on occupied HTTP port")
	}
	if app.Ready() || app.GRPCAddr() != "" || app.HTTPHandler() != nil {
		t.Fatal("expected partial startup failure to clean up state")
	}
}

type fencedPublisher struct {
	actor.Publisher
	done chan struct{}
}

func (f *fencedPublisher) Done() <-chan struct{} { return f.done }

func TestAppLeaseLossAndUnknownWriteBehind(t *testing.T) {
	// Unknown namespace in WriteBehindWindows fails Start cleanly.
	badWB := Config{
		Storage:            durable.Config{Store: durable.StoreConfig{Bucket: "test"}},
		WriteBehindWindows: map[string]time.Duration{"missing": time.Second},
	}
	appWB, err := New(badWB)
	if err != nil {
		t.Fatal(err)
	}
	if err := appWB.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := appWB.Start(t.Context()); err == nil {
		t.Fatal("expected unknown write-behind namespace to fail Start")
	}

	// Lease loss flips Ready() false and makes Run() return durable.ErrFenced.
	fp := &fencedPublisher{
		Publisher: actor.NewVolatile(32 << 20),
		done:      make(chan struct{}),
	}
	cfg := LocalConfig()
	cfg.Server.HTTPAddr = ""
	cfg.Server.GRPCAddr = ""
	cfg.Server.StreamDrainWindow = 10 * time.Millisecond
	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	app.pubFactory = func(context.Context) (actor.Publisher, error) { return fp, nil }
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- app.Run(t.Context()) }()

	deadline := time.Now().Add(3 * time.Second)
	for !app.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !app.Ready() {
		t.Fatal("app did not become ready")
	}
	close(fp.done)
	select {
	case runErr := <-errCh:
		if !errors.Is(runErr, durable.ErrFenced) {
			t.Fatalf("Run err = %v, want durable.ErrFenced", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not exit on lease loss")
	}
	if app.Ready() {
		t.Fatal("expected app.Ready() == false after lease loss")
	}
}

func TestExternalModuleConsumer(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping external module build test in -short mode")
	}
	repoRoot, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	sumBytes, err := os.ReadFile(filepath.Join(repoRoot, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	mod := "module example.com/customapp\n\ngo 1.27.5\n\n" +
		"require github.com/viethoangcr/go-durable-objects v0.0.0\n\n" +
		"replace github.com/viethoangcr/go-durable-objects => " + repoRoot + "\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(mod), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "go.sum"), sumBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	src := `package main

import (
	"context"
	"fmt"
	"io"
	"net/http"

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
)

func main() {
	cfg := godo.LocalConfig()
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	cfg.Server.GRPCAddr = ""
	cfg.Server.StreamDrainWindow = 0
	app, err := godo.New(cfg)
	if err != nil {
		panic(err)
	}
	def := actor.Definition{
		Migrations: []string{"CREATE TABLE kv(v TEXT NOT NULL); INSERT INTO kv VALUES('hello')"},
		Methods: map[string]actor.Method{
			"get": {ReadOnly: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var v string
				err := turn.SQL.QueryRowContext(ctx, "SELECT v FROM kv").Scan(&v)
				return &actor.Response{Payload: []byte(v)}, err
			}},
		},
	}
	if err := app.Register("custom", def); err != nil {
		panic(err)
	}
	ctx := context.Background()
	if err := app.Start(ctx); err != nil {
		panic(err)
	}
	defer app.Shutdown(ctx)

	res, err := app.Invoke(ctx, &actor.Request{Namespace: "custom", ActorId: "one", Method: "get"})
	if err != nil || string(res.GetPayload()) != "hello" {
		panic(fmt.Sprintf("direct invoke: %v %v", res, err))
	}
	resp, err := http.Post("http://"+app.HTTPAddr()+"/v1/actors/custom/one/get", "", nil)
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || string(body) != "hello" {
		panic(fmt.Sprintf("http invoke: %d %q", resp.StatusCode, body))
	}
}
`
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "run", "-mod=mod", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CGO_ENABLED=1", "GOWORK=off")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("external module consumer failed: %v\n%s", err, out)
	}
}
