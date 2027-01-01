package godo

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"google.golang.org/protobuf/encoding/protojson"
)

type fakeBlobObj struct {
	body []byte
	etag string
	mod  time.Time
}

type fakeAzureServer struct {
	srv  *httptest.Server
	mu   sync.Mutex
	objs map[string]fakeBlobObj
	seq  uint64
}

func newFakeAzureServer(t *testing.T) *fakeAzureServer {
	t.Helper()
	f := &fakeAzureServer{objs: make(map[string]fakeBlobObj)}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeAzureServer) endpoint() string { return f.srv.URL + "/devstoreaccount1" }

func (f *fakeAzureServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC().Format(http.TimeFormat)
	w.Header().Set("Date", now)
	path := strings.TrimPrefix(r.URL.Path, "/devstoreaccount1/")
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		cur, exists := f.objs[path]
		if r.Header.Get("If-None-Match") == "*" && exists {
			f.mu.Unlock()
			w.Header().Set("x-ms-error-code", "BlobAlreadyExists")
			w.WriteHeader(http.StatusConflict)
			return
		}
		if match := r.Header.Get("If-Match"); match != "" && (!exists || cur.etag != match) {
			f.mu.Unlock()
			w.Header().Set("x-ms-error-code", "ConditionNotMet")
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		f.seq++
		etag := fmt.Sprintf(`"0x%08x"`, f.seq)
		f.objs[path] = fakeBlobObj{body: body, etag: etag, mod: time.Now().UTC()}
		f.mu.Unlock()
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusCreated)
	case http.MethodGet:
		if r.URL.Query().Get("comp") == "list" {
			prefix := r.URL.Query().Get("prefix")
			container := strings.TrimSuffix(path, "/") + "/"
			f.mu.Lock()
			var keys []string
			for k := range f.objs {
				if strings.HasPrefix(k, container) {
					name := strings.TrimPrefix(k, container)
					if strings.HasPrefix(name, prefix) {
						keys = append(keys, k)
					}
				}
			}
			sort.Strings(keys)
			type blobProp struct {
				ContentLength int64  `xml:"Content-Length"`
				LastModified  string `xml:"Last-Modified"`
			}
			type blobEntry struct {
				Name       string   `xml:"Name"`
				Properties blobProp `xml:"Properties"`
			}
			var entries []blobEntry
			for _, k := range keys {
				o := f.objs[k]
				entries = append(entries, blobEntry{
					Name:       strings.TrimPrefix(k, container),
					Properties: blobProp{ContentLength: int64(len(o.body)), LastModified: o.mod.Format(http.TimeFormat)},
				})
			}
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(struct {
				XMLName xml.Name    `xml:"EnumerationResults"`
				Blobs   []blobEntry `xml:"Blobs>Blob"`
			}{Blobs: entries})
			return
		}
		f.mu.Lock()
		o, exists := f.objs[path]
		f.mu.Unlock()
		if !exists {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", o.etag)
		_, _ = w.Write(o.body)
	case http.MethodDelete:
		f.mu.Lock()
		delete(f.objs, path)
		f.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func generateTestPeerTLS(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "godo-test-ca"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "godo-peers"},
		DNSNames:     []string{"godo-peers"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}

	writePEM := func(name, typ string, der []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writePEM("ca.crt", "CERTIFICATE", caDER)
	writePEM("tls.crt", "CERTIFICATE", leafDER)
	writePEM("tls.key", "EC PRIVATE KEY", leafKeyDER)
	return dir
}

func customClusterDef(table string, version int, withAlarm bool) actor.Definition {
	migs := []string{fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, n INTEGER NOT NULL); INSERT INTO %s VALUES(1, 0)", table, table)}
	if version >= 2 {
		migs = append(migs, fmt.Sprintf("ALTER TABLE %s ADD COLUMN note TEXT NOT NULL DEFAULT ''", table))
	}
	def := actor.Definition{
		Migrations: migs,
		Streams:    &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"get": {ReadOnly: true, Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var n int64
				if err := t.SQL.QueryRowContext(ctx, "SELECT n FROM "+table+" WHERE id=1").Scan(&n); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(strconv.FormatInt(n, 10))}, nil
			}},
			"add": {Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
				var n int64
				if err := t.SQL.QueryRowContext(ctx, "UPDATE "+table+" SET n=n+1 WHERE id=1 RETURNING n").Scan(&n); err != nil {
					return nil, err
				}
				if _, err := t.EmitBroadcast(ctx, "", table+".updated", []byte(strconv.FormatInt(n, 10))); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(strconv.FormatInt(n, 10))}, nil
			}},
		},
	}
	if withAlarm {
		def.Methods["schedule"] = actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			if err := t.SetAlarm(ctx, time.UnixMilli(1)); err != nil {
				return nil, err
			}
			return &actor.Response{Payload: []byte("scheduled")}, nil
		}}
		def.Alarm = func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			return func(ctx context.Context, t *actor.Turn) error {
				_, err := t.SQL.ExecContext(ctx, "UPDATE "+table+" SET n=n+10 WHERE id=1")
				return err
			}, nil
		}
	}
	return def
}

func TestClusterConfigValidation(t *testing.T) {
	vol := LocalConfig()
	vol.Cluster.Enabled = true
	if err := vol.Validate(); err == nil {
		t.Fatal("expected volatile mode to reject Cluster.Enabled")
	}

	base := Config{
		Storage: durable.Config{Store: durable.R2Config{Bucket: "b"}},
		Cluster: ClusterOptions{Enabled: true, AdvertiseAddr: "127.0.0.1:7000", PeerTLSDir: "/peer"},
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("valid cluster config rejected: %v", err)
	}
	for name, mutate := range map[string]func(*Config){
		"missing advertise": func(c *Config) { c.Cluster.AdvertiseAddr = "" },
		"bad advertise":     func(c *Config) { c.Cluster.AdvertiseAddr = "not-host-port" },
		"missing tls dir":   func(c *Config) { c.Cluster.PeerTLSDir = "" },
		"neg cordon delay":  func(c *Config) { c.Cluster.DrainCordonDelay = -time.Second },
		"neg handoff":       func(c *Config) { c.Cluster.HandoffTimeout = -time.Second },
		"neg discovery":     func(c *Config) { c.Cluster.DiscoveryTimeout = -time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			mutate(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatalf("expected %s to be rejected", name)
			}
		})
	}

	// Cluster mode rejects empty registry on Start.
	app, err := New(base)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err == nil {
		t.Fatal("expected empty clustered registry to fail Start")
	}
}

func clusterTestConfig(t *testing.T, fake *fakeAzureServer, tlsDir, binary string) Config {
	t.Helper()
	peerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return Config{
		Storage: durable.Config{
			Store: durable.AzureBlobConfig{
				Endpoint:   fake.endpoint(),
				Account:    "devstoreaccount1",
				Container:  "cluster",
				Prefix:     "v1/",
				AccountKey: base64.StdEncoding.EncodeToString([]byte("secret-key-bytes")),
			},
			LeaseTTL: 15 * time.Second,
		},
		Actor: actor.Options{Dir: t.TempDir()},
		Cluster: ClusterOptions{
			Enabled:       true,
			AdvertiseAddr: peerLn.Addr().String(),
			PeerListener:  peerLn,
			PeerTLSDir:    tlsDir,
			BinaryVersion: binary,
		},
		Server: ServerOptions{
			HTTPAddr:        "127.0.0.1:0",
			GRPCAddr:        "127.0.0.1:0",
			ShutdownTimeout: 10 * time.Second,
		},
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestClusterCustomNamespacesEndToEnd(t *testing.T) {
	fake := newFakeAzureServer(t)
	tlsDir := generateTestPeerTLS(t)
	// Forwarded calls, proxied streams and alarms carry no client credentials,
	// so they work only if peer traffic stays separate from client auth.
	auth := actor.AuthOptions{Authenticate: func(_ context.Context, c actor.Credentials) (actor.Identity, error) {
		if c.Header.Get("Authorization") != "client" {
			return actor.Identity{}, actor.ErrUnauthenticated
		}
		return actor.Identity{Service: "client"}, nil
	}}

	startNode := func(name, binary string, ordersVer, billingVer int, withAlarm bool, onLeaseLoss func()) *App {
		t.Helper()
		cfg := clusterTestConfig(t, fake, tlsDir, binary)
		cfg.Alarms = AlarmOptions{Enabled: withAlarm}
		cfg.Server.OnLeaseLoss = onLeaseLoss
		cfg.Auth = auth
		cfg.Diagnostics.MetricsRegisterer = prometheus.NewRegistry()
		app, err := New(cfg)
		if err != nil {
			t.Fatalf("%s New: %v", name, err)
		}
		reg := actor.Registry{
			"orders":  customClusterDef("orders", ordersVer, true),
			"billing": customClusterDef("billing", billingVer, false),
		}
		if err := app.RegisterAll(reg); err != nil {
			t.Fatalf("%s RegisterAll: %v", name, err)
		}
		if err := app.Start(t.Context()); err != nil {
			t.Fatalf("%s Start: %v", name, err)
		}
		if app.Peer().Namespaces["orders"].MaxSchema != uint32(ordersVer) ||
			app.Peer().Namespaces["billing"].MaxSchema != uint32(billingVer) {
			t.Fatalf("%s unexpected advertised namespaces: %+v", name, app.Peer().Namespaces)
		}
		return app
	}

	var r2LeaseLoss atomic.Bool
	r1 := startNode("r1", "v1", 1, 1, true, nil)
	r2 := startNode("r2", "v2", 2, 1, true, func() { r2LeaseLoss.Store(true) })
	r3 := startNode("r3", "v2", 2, 2, true, nil)
	stopApp := func(app *App) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = app.Shutdown(ctx)
	}
	defer stopApp(r1)
	defer stopApp(r2)
	defer stopApp(r3)

	ctx := t.Context()

	// Cross-replica routing and idempotent replay for both custom namespaces (no counter).
	for _, call := range []struct {
		app  *App
		ns   string
		id   string
		key  string
		want string
	}{
		{r1, "orders", "ord-1", "k1", "1"},
		{r2, "orders", "ord-1", "k1", "1"}, // replay across replicas
		{r3, "orders", "ord-1", "k2", "2"},
		{r1, "billing", "bill-1", "b1", "1"},
		{r3, "billing", "bill-1", "b1", "1"}, // replay across replicas
		{r2, "billing", "bill-1", "b2", "2"},
	} {
		resp, err := call.app.Invoke(ctx, &actor.Request{
			Namespace: call.ns, ActorId: call.id, Method: "add", IdempotencyKey: call.key,
		})
		if err != nil || string(resp.GetPayload()) != call.want {
			t.Fatalf("invoke %s/%s (%s): got %q, %v; want %q", call.ns, call.id, call.key, resp.GetPayload(), err, call.want)
		}
	}

	// WebSocket stream replay through replica r1 for orders/ord-1.
	ws, _, err := websocket.DefaultDialer.Dial("ws://"+r1.HTTPAddr()+"/v1/actors/orders/ord-1/ws", http.Header{"Authorization": {"client"}})
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer ws.Close()
	ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribe","afterSeq":"0"}`)); err != nil {
		t.Fatal(err)
	}
	readFrame := func(wantType string, wantSeq uint64, wantPayload string) {
		t.Helper()
		_, data, err := ws.ReadMessage()
		frame := new(actor.Frame)
		if err != nil || protojson.Unmarshal(data, frame) != nil || frame.Type != wantType || frame.Seq != wantSeq || string(frame.Payload) != wantPayload {
			t.Fatalf("ws frame: %s err=%v; want (%s,%d,%s)", data, err, wantType, wantSeq, wantPayload)
		}
	}
	readFrame("subscribed", 0, "")
	readFrame("orders.updated", 1, "1")
	readFrame("orders.updated", 2, "2")
	_ = ws.Close()

	// Schedule alarm via r1 and confirm cross-replica delivery fires (+10).
	if _, err := r2.Invoke(ctx, &actor.Request{Namespace: "orders", ActorId: "ord-2", Method: "schedule", IdempotencyKey: "sch-1"}); err != nil {
		t.Fatalf("schedule alarm: %v", err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := r3.Invoke(ctx, &actor.Request{Namespace: "orders", ActorId: "ord-2", Method: "get"})
		if err == nil && string(resp.GetPayload()) == "10" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for cross-replica alarm: resp=%q err=%v", resp.GetPayload(), err)
		}
		time.Sleep(150 * time.Millisecond)
	}

	// Graceful shutdown of r2 must hand off ownership and leave state readable on r3.
	shutCtx, shutCancel := context.WithTimeout(ctx, 15*time.Second)
	defer shutCancel()
	if err := r2.Shutdown(shutCtx); err != nil {
		t.Fatalf("r2 shutdown: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
	if err := r2.Wait(waitCtx); err != nil {
		t.Fatalf("r2 Wait after clean shutdown: %v", err)
	}
	waitCancel()
	if r2LeaseLoss.Load() {
		t.Fatal("clean shutdown invoked OnLeaseLoss")
	}
	for _, check := range []struct{ ns, id, want string }{
		{"orders", "ord-1", "2"},
		{"orders", "ord-2", "10"},
		{"billing", "bill-1", "2"},
	} {
		resp, err := r3.Invoke(ctx, &actor.Request{Namespace: check.ns, ActorId: check.id, Method: "get"})
		if err != nil || string(resp.GetPayload()) != check.want {
			t.Fatalf("post-drain read %s/%s: got %q, %v; want %q", check.ns, check.id, resp.GetPayload(), err, check.want)
		}
	}
}

// Without a router, the app must deliver alarms to its own manager, also while open requests
// hold up its shutdown.
func TestAppDeliversAlarmsWithoutCluster(t *testing.T) {
	cfg := clusterTestConfig(t, newFakeAzureServer(t), "", "")
	cfg.Cluster = ClusterOptions{}
	cfg.Alarms = AlarmOptions{Enabled: true}
	cfg.Diagnostics.MetricsRegisterer = prometheus.NewRegistry()
	entered, release := make(chan struct{}), make(chan struct{})
	cfg.Server.HTTPWrap = func(http.Handler) http.Handler {
		return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			close(entered)
			<-release
		})
	}
	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("orders", customClusterDef("orders", 1, true)); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer app.Shutdown(context.Background())
	call := func(method, key string) string {
		resp, err := app.manager.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: "one", Method: method, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		return string(resp.GetPayload())
	}
	delivered := func(want string) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); call("get", "") != want; time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("alarm not delivered")
			}
		}
	}
	call("schedule", "k")
	delivered("10")

	go func() {
		if res, err := http.Get("http://" + app.HTTPAddr() + "/"); err == nil {
			res.Body.Close()
		}
	}()
	<-entered
	defer close(release)
	go app.Shutdown(context.Background())
	time.Sleep(200 * time.Millisecond) // the shutdown waits for the request now
	call("schedule", "k2")
	delivered("20")
}

func TestClusterLeaseLossCallbackWithoutExit(t *testing.T) {
	done := make(chan struct{})
	var called atomic.Bool
	callbackDone := make(chan struct{})
	app, err := New(Config{
		Storage: durable.Config{Store: durable.R2Config{Bucket: "test"}},
		Server: ServerOptions{
			OnLeaseLoss: func() {
				if called.CompareAndSwap(false, true) {
					close(callbackDone)
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	app.pubFactory = func(context.Context) (actor.Publisher, error) {
		return &fencedPublisher{Publisher: actor.NewVolatile(4 << 20), done: done}, nil
	}
	if err := app.Register("orders", testCounterDef()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = app.Shutdown(ctx)
	}()

	close(done)
	waitCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := app.Wait(waitCtx); !errors.Is(err, durable.ErrFenced) {
		t.Fatalf("Wait() = %v, want durable.ErrFenced", err)
	}
	select {
	case <-callbackDone:
	case <-waitCtx.Done():
		t.Fatal("OnLeaseLoss callback was not invoked")
	}
}

func TestClusterGracefulShutdownAndRestart(t *testing.T) {
	fake := newFakeAzureServer(t)
	tlsDir := generateTestPeerTLS(t)
	var leaseLoss atomic.Bool
	var logs lockedBuffer
	var apps []*App
	t.Cleanup(func() {
		for _, app := range apps {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = app.Shutdown(ctx)
			cancel()
		}
	})

	startApp := func(name string) *App {
		t.Helper()
		cfg := clusterTestConfig(t, fake, tlsDir, "v1")
		cfg.Server.OnLeaseLoss = func() { leaseLoss.Store(true) }
		cfg.Diagnostics.Logger = slog.New(slog.NewTextHandler(&logs, nil)).With("runtime", name)
		app, err := New(cfg)
		if err != nil {
			t.Fatalf("%s New: %v", name, err)
		}
		if err := app.Register("orders", customClusterDef("orders", 1, false)); err != nil {
			t.Fatalf("%s Register: %v", name, err)
		}
		if err := app.Start(t.Context()); err != nil {
			t.Fatalf("%s Start: %v", name, err)
		}
		apps = append(apps, app)
		return app
	}

	r1 := startApp("r1")
	r2 := startApp("r2")
	r3 := startApp("r3")
	time.Sleep(3 * time.Second) // one discovery interval at the 15s minimum TTL

	const actorID = "graceful-restart"
	resp, err := r1.Invoke(t.Context(), &actor.Request{
		Namespace: "orders", ActorId: actorID, Method: "add", IdempotencyKey: "seed",
	})
	if err != nil || string(resp.GetPayload()) != "1" {
		t.Fatalf("seed actor: resp=%q err=%v", resp.GetPayload(), err)
	}
	ownerID, epoch, _, err := r1.durablePub.Cluster(seal.Token{}).Owner(t.Context(), actor.Key{Namespace: "orders", ID: actorID})
	if err != nil || ownerID == (durable.NodeID{}) {
		t.Fatalf("resolve initial owner: id=%v epoch=%d err=%v", ownerID, epoch, err)
	}
	byID := map[durable.NodeID]*App{r1.Peer().Node: r1, r2.Peer().Node: r2, r3.Peer().Node: r3}
	owner := byID[ownerID]
	if owner == nil {
		t.Fatalf("initial owner %s is not a known boot", ownerID)
	}

	// Simulate Kubernetes SIGTERM: Run returns after draining cleanly.
	runCtx, cancelRun := context.WithCancel(context.Background())
	cancelRun()
	if err := owner.Run(runCtx); err != nil {
		t.Fatalf("Run after graceful shutdown = %v, want nil", err)
	}
	if leaseLoss.Load() {
		t.Fatal("graceful shutdown invoked OnLeaseLoss")
	}
	if err := owner.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after graceful shutdown = %v, want nil", err)
	}

	if out := logs.String(); !strings.Contains(out, "from="+ownerID.String()) {
		t.Errorf("handoff missed the configured logger: %q", out)
	}

	// The committed actor must hand off to a survivor and remain writable.
	survivor := r1
	if owner == r1 {
		survivor = r2
	}
	deadline := time.Now().Add(8 * time.Second)
	var ownerAfter durable.NodeID
	for time.Now().Before(deadline) {
		ownerAfter, _, _, _ = survivor.durablePub.Cluster(seal.Token{}).Owner(t.Context(), actor.Key{Namespace: "orders", ID: actorID})
		if ownerAfter != (durable.NodeID{}) && ownerAfter != ownerID {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if ownerAfter == (durable.NodeID{}) || ownerAfter == ownerID {
		t.Fatalf("actor did not hand off after graceful shutdown: owner=%v old=%v", ownerAfter, ownerID)
	}
	got, err := survivor.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: actorID, Method: "get"})
	if err != nil || string(got.GetPayload()) != "1" {
		t.Fatalf("post-shutdown read: resp=%q err=%v", got.GetPayload(), err)
	}
	inc, err := survivor.Invoke(t.Context(), &actor.Request{
		Namespace: "orders", ActorId: actorID, Method: "add", IdempotencyKey: "after-1",
	})
	if err != nil || string(inc.GetPayload()) != "2" {
		t.Fatalf("post-shutdown write: resp=%q err=%v", inc.GetPayload(), err)
	}

	// A replacement boot after the graceful termination joins and serves.
	replacement := startApp("r4")
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		got, err = replacement.Invoke(t.Context(), &actor.Request{Namespace: "orders", ActorId: actorID, Method: "get"})
		if err == nil && string(got.GetPayload()) == "2" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil || string(got.GetPayload()) != "2" {
		t.Fatalf("replacement boot read after restart: resp=%q err=%v", got.GetPayload(), err)
	}
	inc, err = replacement.Invoke(t.Context(), &actor.Request{
		Namespace: "orders", ActorId: actorID, Method: "add", IdempotencyKey: "after-2",
	})
	if err != nil || string(inc.GetPayload()) != "3" {
		t.Fatalf("replacement boot write after restart: resp=%q err=%v", inc.GetPayload(), err)
	}

	// Remaining replicas must also shut down cleanly without lease-loss reports.
	for _, app := range []*App{r1, r2, r3, replacement} {
		if app == owner {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		shutErr := app.Shutdown(ctx)
		cancel()
		if shutErr != nil {
			t.Fatalf("clean shutdown returned %v", shutErr)
		}
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
		waitErr := app.Wait(waitCtx)
		waitCancel()
		if waitErr != nil {
			t.Fatalf("Wait after clean shutdown = %v, want nil", waitErr)
		}
	}
	if leaseLoss.Load() {
		t.Fatal("OnLeaseLoss fired during clean cluster shutdown")
	}
}

func TestAppRefusesConflictingMigrations(t *testing.T) {
	for _, clustered := range []bool{false, true} {
		t.Run(fmt.Sprintf("clustered=%v", clustered), func(t *testing.T) {
			fake, tls := newFakeAzureServer(t), generateTestPeerTLS(t)
			start := func(version int, edit string) (*App, error) {
				cfg := clusterTestConfig(t, fake, tls, "v1")
				if !clustered {
					cfg.Cluster = ClusterOptions{}
				}
				app, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				def := customClusterDef("orders", version, false)
				def.Migrations[0] += edit
				if err := app.Register("orders", def); err != nil {
					t.Fatal(err)
				}
				return app, app.Start(t.Context())
			}
			first, err := start(1, "")
			if err != nil {
				t.Fatal(err)
			}
			add := &actor.Request{Namespace: "orders", ActorId: "a", Method: "add", IdempotencyKey: "once"}
			if _, err := first.Invoke(t.Context(), add); err != nil {
				t.Fatal(err)
			}
			if err := first.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			refused, err := start(1, "; CREATE TABLE extra(n)")
			if !errors.Is(err, durable.ErrSchemaConflict) || refused.HTTPAddr() != "" {
				t.Fatalf("Start = %v, listening on %q", err, refused.HTTPAddr())
			}
			for _, version := range []int{2, 1} {
				app, err := start(version, "")
				if err != nil {
					t.Fatalf("version %d: %v", version, err)
				}
				if err := app.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
