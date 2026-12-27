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
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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
	provisional := testCounterDef()
	provisional.WriteBehindWindow = time.Second
	if err := app.Register("provisional", provisional); err == nil {
		t.Fatal("definition-level write-behind bypassed App configuration")
	}
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatalf("register orders: %v", err)
	}
	streaming := testCounterDef()
	streaming.Streams = &actor.StreamConfig{Ping: "ping", Pong: "pong"}
	if err := app.Register("streaming", streaming); err != nil {
		t.Fatal(err)
	}
	streaming.Streams.Pong = "changed"
	if got := app.registry["streaming"].Streams.Pong; got != "pong" {
		t.Fatalf("registered stream config changed to %q", got)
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
	badVol.Storage.Store = durable.R2Config{Bucket: "prod-bucket"}
	if err := badVol.Validate(); err == nil {
		t.Fatal("expected volatile mode to reject Storage.Store")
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
	for name, set := range map[string]func(*Config){
		"credentials":      func(c *Config) { c.Storage.Store = durable.S3Config{SessionToken: "test-token"} },
		"lease":            func(c *Config) { c.Storage.LeaseTTL = time.Second },
		"compaction":       func(c *Config) { c.Storage.Compaction.ShareCAS = true },
		"alarm shards":     func(c *Config) { c.Alarms.Shards = 2 },
		"actor durability": func(c *Config) { c.Actor.Durability.MaxDirtyActors = -1 },
		"bucket prefix":    func(c *Config) { c.Actor.BucketPrefix = "prefix/" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := LocalConfig()
			set(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatal("volatile application accepted durable configuration")
			}
		})
	}
	// Durable mode requires bucket.
	if err := (Config{}).Validate(); err == nil {
		t.Fatal("expected durable mode without bucket to fail")
	}

	// Redaction check.
	secretCfg := Config{
		Storage: durable.Config{
			Store: durable.S3Config{
				Bucket:          "my-bucket",
				Prefix:          "v1/",
				AccessKeyID:     "AKIASECRET123",
				SecretAccessKey: "TOPSECRET456",
				SessionToken:    "SESSION789",
			},
		},
	}
	s := secretCfg.String()
	for _, leaked := range []string{"AKIASECRET123", "TOPSECRET456", "SESSION789"} {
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
	t.Setenv("EVICTION_ABUNDANT_EVICT_AGE_S", "300")
	t.Setenv("WRITE_BEHIND_WINDOWS", `{"orders":"500ms"}`)
	loaded, err := ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	s3Store, ok := loaded.Storage.Store.(durable.S3Config)
	if !ok || s3Store.Bucket != "orders-bucket" || loaded.Actor.Admission.MaxStreams != 2048 ||
		loaded.Actor.Eviction.AbundantEvictAge != 5*time.Minute ||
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
	if app.HTTPHandler() == nil {
		t.Fatal("expected non-nil HTTPHandler")
	}

	conn, err := grpc.NewClient(app.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcRes, err := actorv1.NewActorServiceClient(conn).Invoke(t.Context(), &actorv1.InvokeRequest{
		Namespace: "orders", ActorId: "a1", Method: "inc", IdempotencyKey: "k3",
	})
	if err != nil || string(grpcRes.GetPayload()) != "3" {
		t.Fatalf("gRPC invoke: res=%v err=%v", grpcRes, err)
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
	if err := app.Wait(t.Context()); err != nil {
		t.Fatalf("Wait after clean shutdown: %v", err)
	}
}

func TestAppPartialStartupCleanup(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := LocalConfig()
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer grpcLn.Close()
	cfg.Server.GRPCListener = grpcLn
	cfg.Server.HTTPAddr = occupied.Addr().String()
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
	if err := occupied.Close(); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatalf("retry after the bind failure: %v", err)
	}
	t.Cleanup(func() { _ = app.Shutdown(context.Background()) })
	if err := grpcLn.(*net.TCPListener).SetDeadline(time.Time{}); err != nil {
		t.Fatalf("failed startup closed the supplied listener: %v", err)
	}
}

func TestAppShutdownCancelsStartup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	app, err := New(Config{Volatile: true})
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	app.pubFactory = func(ctx context.Context) (actor.Publisher, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	startErr := make(chan error, 1)
	go func() { startErr <- app.Start(ctx) }()
	<-entered
	if err := app.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-startErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("Start = %v, want canceled", err)
	}
	if app.Ready() || !errors.Is(app.Start(ctx), ErrClosed) {
		t.Fatal("app could start serving after shutdown")
	}
}

func TestAppWaitReportsListenerFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	app, err := New(Config{Volatile: true, Server: ServerOptions{HTTPListener: ln}})
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Wait(ctx); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Wait before Start = %v, want ErrNotStarted", err)
	}
	if err := app.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer app.Shutdown(ctx)
	if !app.Ready() {
		t.Fatal("app did not become ready")
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := app.Wait(stopped); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Wait = %v, want context.Canceled", err)
	}

	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := app.Wait(ctx); !errors.Is(err, net.ErrClosed) || !strings.Contains(err.Error(), "serve HTTP") {
			t.Fatalf("Wait after listener failure = %v, want serve HTTP error", err)
		}
	}
	if app.Ready() {
		t.Fatal("listener failure left the app ready")
	}
	if err := app.Run(ctx); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Run after Wait = %v, want listener failure", err)
	}
}

func TestAppShutdownUnblocksRunAndClosesHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	app, err := New(Config{
		Volatile: true,
		Server: ServerOptions{
			HTTPAddr: "127.0.0.1:0",
			HTTPWrap: func(http.Handler) http.Handler {
				return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
					close(entered)
					<-release
				})
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(ctx); err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- app.Run(ctx) }()
	requestErr := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+app.HTTPAddr()+"/", nil)
		res, err := http.DefaultClient.Do(req)
		if res != nil {
			res.Body.Close()
		}
		requestErr <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("HTTP request never entered handler")
	}
	deadline, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := app.Shutdown(deadline); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want deadline exceeded", err)
	}
	if err := app.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("final Shutdown = %v, want deadline exceeded", err)
	}
	select {
	case err := <-requestErr:
		if err == nil || ctx.Err() != nil {
			t.Fatalf("HTTP connection was not closed promptly: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("HTTP connection remained open")
	}
	select {
	case err := <-runErr:
		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			t.Fatalf("Run did not exit with the shutdown result: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Run did not stop after Shutdown")
	}
}

type drainPublisher struct {
	actor.Publisher
	flushErr error
	dirty    chan struct{}
	flushing chan struct{}
	release  chan struct{}
	closed   chan struct{}
}

func (p *drainPublisher) Acquire(ctx context.Context, key actor.Key, path string, schema uint32) (actor.Session, actor.Head, error) {
	session, head, err := p.Publisher.Acquire(ctx, key, path, schema)
	if err != nil {
		return nil, head, err
	}
	return &drainSession{Session: session, pub: p}, head, nil
}

type drainSession struct {
	actor.Session
	pub *drainPublisher
}

func (s *drainSession) Publish(ctx context.Context, base, next actor.Head, data []byte) error {
	select {
	case <-s.pub.dirty:
		close(s.pub.flushing)
		select {
		case <-s.pub.release:
			return s.pub.flushErr
		case <-ctx.Done():
			return ctx.Err()
		}
	default:
		return s.Session.Publish(ctx, base, next, data)
	}
}

func (s *drainSession) Close(ctx context.Context) error {
	defer close(s.pub.closed)
	return s.Session.Close(ctx)
}

func TestAppShutdownWaitCanExpireBeforeWriteBehindDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pub := &drainPublisher{
		Publisher: actor.NewVolatile(32 << 20),
		flushErr:  errors.New("test flush failed"),
		dirty:     make(chan struct{}),
		flushing:  make(chan struct{}),
		release:   make(chan struct{}),
		closed:    make(chan struct{}),
	}
	defer func() {
		select {
		case <-pub.release:
		default:
			close(pub.release)
		}
	}()
	app, err := New(Config{
		Storage:            durable.Config{Store: durable.R2Config{Bucket: "test"}},
		WriteBehindWindows: map[string]time.Duration{"orders": time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	app.pubFactory = func(context.Context) (actor.Publisher, error) { return pub, nil }
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(ctx); err != nil {
		t.Fatal(err)
	}
	invoke := func(id string) (*actor.Response, error) {
		return app.Invoke(ctx, &actor.Request{Namespace: "orders", ActorId: "one", Method: "inc", IdempotencyKey: id})
	}
	if _, err := invoke("first"); err != nil {
		t.Fatal(err)
	}
	close(pub.dirty)
	if res, err := invoke("second"); err != nil || res.GetMetadata()["provisional"] != "true" {
		t.Fatalf("expected explicitly enabled provisional reply: %v, %v", res, err)
	}
	wait, stop := context.WithCancel(ctx)
	defer stop()
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- app.Shutdown(wait) }()
	select {
	case <-pub.flushing:
	case <-ctx.Done():
		t.Fatal("shutdown did not flush pending writes")
	}
	stop()
	if err := <-shutdownErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Shutdown = %v", err)
	}
	select {
	case <-pub.closed:
		t.Fatal("session was closed before its publication finished")
	default:
	}
	close(pub.release)
	if err := app.Shutdown(ctx); !errors.Is(err, pub.flushErr) {
		t.Fatalf("final Shutdown did not surface drain failure: %v", err)
	}
	select {
	case <-pub.closed:
	default:
		t.Fatal("shutdown completed without closing the session")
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
		Storage:            durable.Config{Store: durable.R2Config{Bucket: "test"}},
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
	if err := app.Wait(t.Context()); !errors.Is(err, durable.ErrFenced) {
		t.Fatalf("Wait after Run = %v, want durable.ErrFenced", err)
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

func TestAppEphemeralBroadcastAndSync(t *testing.T) {
	cfg := LocalConfig()
	cfg.Server.HTTPAddr = ""
	cfg.Server.GRPCAddr = ""
	cfg.Actor.Dir = t.TempDir()
	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("ephem", actor.Definition{
		Ephemeral: true,
		Streams:   &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"ping": {ReadOnly: true, Handle: func(_ context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				return &actor.Response{Payload: []byte("pong")}, tr.EmitEphemeral("t", "hi", []byte("ok"))
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Register("dur", actor.Definition{
		Migrations: []string{"CREATE TABLE t(n INT)"},
		Streams:    &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"put": {Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				_, err := tr.SQL.ExecContext(ctx, "INSERT INTO t VALUES(1)")
				return &actor.Response{Payload: []byte("ok")}, err
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer app.Shutdown(context.Background())

	if resp, err := app.Invoke(t.Context(), &actor.Request{Namespace: "ephem", ActorId: "e1", Method: "ping"}); err != nil || string(resp.Payload) != "pong" {
		t.Fatalf("ephem invoke = %v, %v", resp, err)
	}
	if err := app.BroadcastEphemeral(actor.Key{Namespace: "ephem", ID: "e1"}, "t", "hi", []byte("direct")); err != nil {
		t.Fatalf("BroadcastEphemeral: %v", err)
	}
	if err := app.Sync(t.Context(), actor.Key{Namespace: "ephem", ID: "e1"}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("Sync on ephemeral = %v, want ErrInvalid", err)
	}
	if err := app.Sync(t.Context(), actor.Key{Namespace: "dur", ID: "d1"}); err != nil {
		t.Fatalf("Sync on clean durable = %v, want nil", err)
	}
}
