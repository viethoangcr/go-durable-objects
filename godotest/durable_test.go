package godotest_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

// serve returns the URL of an in-memory bucket.
func serve(t *testing.T, handler http.Handler) string {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server.URL
}

// Object names are the caller's own, so the bucket must not apply godo's key rules.
func TestBucketDeletes(t *testing.T) {
	url := serve(t, godotest.NewBucket()) + "/test/any/key"
	for _, step := range []struct {
		method string
		status int
	}{{http.MethodPut, 200}, {http.MethodGet, 200}, {http.MethodDelete, 204}, {http.MethodGet, 404}} {
		req, err := http.NewRequestWithContext(t.Context(), step.method, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("If-None-Match", "*")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != step.status {
			t.Fatalf("%s = %d, want %d", step.method, res.StatusCode, step.status)
		}
	}
}

// openDurable starts a new boot of the production publisher on a test bucket.
// Its cleanup runs after that of a harness created later.
func openDurable(t *testing.T, url string) *durable.Publisher {
	t.Helper()
	pub, err := durable.Open(t.Context(), durable.Config{
		Store: durable.S3Config{
			Endpoint: url, Region: "us-east-1", Bucket: "test", Prefix: "notes/v1/",
			AccessKeyID: "test", SecretAccessKey: "test",
		},
		LeaseTTL:      15 * time.Second, // the minimum
		Observability: actor.ObservabilityOptions{MetricsRegisterer: prometheus.NewRegistry()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pub.Close)
	return pub
}

// takeOver retries a request until the previous owner's lease has run out.
func takeOver(t *testing.T, h *godotest.Harness, req *actor.Request) *actor.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for {
		res, err := h.Invoke(ctx, req)
		if err == nil {
			return res
		}
		if !errors.Is(err, actor.ErrMoved) {
			t.Fatalf("take over: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("take over: %v", err)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// A graceful stop publishes admitted turns and releases its actors, so the next
// boot can upgrade them without waiting for a lease.
func TestDurableDrainThenUpgrade(t *testing.T) {
	t.Parallel()
	url := serve(t, godotest.NewBucket())
	started, finish := make(chan struct{}), make(chan struct{})
	registry := notes(nil)
	add := registry["notes"].Methods["add"].Handle
	registry["notes"].Methods["add"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		close(started)
		<-finish
		return add(ctx, turn, req)
	}}
	first := godotest.New(t, registry, godotest.Options{Publisher: openDurable(t, url)})
	result := make(chan error, 1)
	go func() {
		_, err := first.Invoke(t.Context(), request("add", "1", "one"))
		result <- err
	}()
	<-started
	closed := make(chan struct{})
	go func() { first.Close(); close(closed) }()
	close(finish)
	<-closed
	if err := <-result; err != nil {
		t.Fatalf("admitted turn = %v", err)
	}

	upgraded := notes(nil)
	def := upgraded["notes"]
	def.Migrations = append(slices.Clone(def.Migrations), "INSERT INTO notes VALUES('from migration')")
	upgraded["notes"] = def
	second := godotest.New(t, upgraded, godotest.Options{Publisher: openDurable(t, url)})
	want(t, second, request("add", "1", "one"), "1") // replayed from storage
	want(t, second, request("add", "2", "two"), "3")
	second.Close()

	rolledBack := godotest.New(t, notes(nil), godotest.Options{Publisher: openDurable(t, url)})
	if res, err := rolledBack.Invoke(t.Context(), request("count", "", "")); err == nil {
		t.Fatalf("old build opened a newer schema: %q", res.GetPayload())
	}
}

const crashURL = "GODOTEST_CRASH_URL"

// The first owner is a separate process, killed after its commit.
func TestDurableRecoveryAfterKill(t *testing.T) {
	if url := os.Getenv(crashURL); url != "" { // the child process
		h := godotest.New(t, notes(nil), godotest.Options{Publisher: openDurable(t, url)})
		want(t, h, request("add", "1", "one"), "1")
		os.Stdout.WriteString("committed\n")
		_, _ = io.Copy(io.Discard, os.Stdin) // until killed
		return
	}
	if testing.Short() {
		t.Skip("waits for a lease to expire")
	}
	t.Parallel()
	url := serve(t, godotest.NewBucket())
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDurableRecoveryAfterKill$")
	child.Env = append(os.Environ(), crashURL+"="+url)
	child.Stderr = os.Stderr
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line, readErr := bufio.NewReader(stdout).ReadString('\n')
	_ = child.Process.Kill()
	_ = child.Wait()
	if line != "committed\n" {
		t.Fatalf("child printed %q, %v", line, readErr)
	}

	h := godotest.New(t, notes(nil), godotest.Options{Publisher: openDurable(t, url)})
	if got := string(takeOver(t, h, request("count", "", "")).GetPayload()); got != "1" {
		t.Fatalf("recovered %s notes, want 1", got)
	}
	want(t, h, request("add", "1", "one"), "1")
}

// A partitioned owner loses its actors and cannot write after it reconnects.
func TestDurableFencing(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for a lease to expire")
	}
	t.Parallel()
	bucket := godotest.NewBucket()
	var partitioned atomic.Bool
	oldPub := openDurable(t, serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if partitioned.Load() {
			panic(http.ErrAbortHandler) // drop the connection
		}
		bucket.ServeHTTP(w, r)
	})))
	old := godotest.New(t, notes(nil), godotest.Options{Publisher: oldPub})
	want(t, old, request("add", "1", "one"), "1")

	next := godotest.New(t, notes(nil), godotest.Options{Publisher: openDurable(t, serve(t, bucket))})
	next.WantError(t.Context(), request("count", "", ""), actor.ErrMoved) // still owned

	partitioned.Store(true)
	if got := string(takeOver(t, next, request("add", "2", "two")).GetPayload()); got != "2" {
		t.Fatalf("new owner has %s notes, want 2", got)
	}
	<-oldPub.Done()
	partitioned.Store(false)
	if res, err := old.Invoke(t.Context(), request("add", "3", "stale")); err == nil {
		t.Fatalf("fenced owner replied %q", res.GetPayload())
	}
	want(t, next, request("count", "", ""), "2")
}

// The production scanner finds alarms in the bucket by itself.
func TestDurableAlarm(t *testing.T) {
	t.Parallel()
	pub := openDurable(t, serve(t, godotest.NewBucket()))
	registry := notes(func(context.Context) error { return nil })
	registry["notes"].Methods["add_later"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		return nil, turn.SetAlarm(ctx, time.Now())
	}}
	h := godotest.New(t, registry, godotest.Options{Publisher: pub})
	h.MustInvoke(t.Context(), request("add_later", "1", ""))

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	scanned := make(chan struct{})
	go func() { defer close(scanned); pub.RunAlarms(ctx, h.Manager, registry) }()
	defer func() { cancel(); <-scanned }() // before the harness closes
	for string(h.MustInvoke(ctx, request("count", "", "")).GetPayload()) != "1" {
		time.Sleep(50 * time.Millisecond)
	}
}
