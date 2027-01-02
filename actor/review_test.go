package actor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type localCheckSession struct {
	pubCalls   atomic.Int32
	valCalls   atomic.Int32
	localCalls atomic.Int32
	localErr   error
	onPublish  func()
}

func (s *localCheckSession) Publish(context.Context, Head, Head, []byte) error {
	s.pubCalls.Add(1)
	if s.onPublish != nil {
		s.onPublish()
	}
	return nil
}

func (s *localCheckSession) Validate(context.Context, Head) error {
	s.valCalls.Add(1)
	return nil
}

func (s *localCheckSession) ValidateLocal(Head) error {
	s.localCalls.Add(1)
	return s.localErr
}

func (s *localCheckSession) Close(context.Context) error { return nil }

type localCheckPub struct{ sess *localCheckSession }

func (p localCheckPub) Acquire(context.Context, Key, string, uint32) (Session, Head, error) {
	return p.sess, Head{}, nil
}

func TestLeaseBoundedReadsRespectsRequireDurableAndValidateLocal(t *testing.T) {
	synctest.Test(t, testLeaseBoundedReads)
}

func testLeaseBoundedReads(t *testing.T) {
	sess := &localCheckSession{}
	reg := Registry{
		"kv": {
			Migrations: []string{"CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)"},
			Methods: map[string]Method{
				"get": {ReadOnly: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) {
					return &Response{Payload: []byte("ok")}, nil
				}},
				"strong": {ReadOnly: true, RequireDurable: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) {
					return &Response{Payload: []byte("strong")}, nil
				}},
				"put": {Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
					_, err := tx.SQL.ExecContext(ctx, "INSERT INTO kv VALUES('k', 'v')")
					return &Response{}, err
				}},
			},
		},
	}
	m, err := NewManager(reg, localCheckPub{sess: sess}, Options{
		Dir: t.TempDir(), GroupWindow: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Warm activation + first read.
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "kv", ActorId: "a", Method: "get"}); err != nil {
		t.Fatalf("lease-bounded get: %v", err)
	}
	// Second warm clean read must bypass GroupWindow (20ms) synchronously.
	start := time.Now()
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "kv", ActorId: "a", Method: "get"}); err != nil {
		t.Fatalf("warm lease-bounded get: %v", err)
	}
	if elapsed := time.Since(start); elapsed != 0 {
		t.Fatalf("warm lease-bounded read waited for GroupWindow: %v", elapsed)
	}
	if sess.localCalls.Load() != 2 || sess.valCalls.Load() != 0 {
		t.Fatalf("expected ValidateLocal=2 Validate=0, got local=%d val=%d", sess.localCalls.Load(), sess.valCalls.Load())
	}
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "kv", ActorId: "a", Method: "strong"}); err != nil {
		t.Fatalf("require-durable get: %v", err)
	}
	if sess.valCalls.Load() != 1 {
		t.Fatalf("RequireDurable must call Validate, got %d", sess.valCalls.Load())
	}
	// A RequireDurable read must also make a group that a lease-bounded read
	// started behind a write in flight call Validate.
	release := make(chan struct{})
	sess.onPublish = func() { <-release }
	write := invokeAsync(t.Context(), m, &Request{Namespace: "kv", ActorId: "a", Method: "put", IdempotencyKey: "k"})
	time.Sleep(21 * time.Millisecond) // past GroupWindow: the write is publishing
	weak := invokeAsync(t.Context(), m, &Request{Namespace: "kv", ActorId: "a", Method: "get"})
	synctest.Wait() // the lease-bounded read started the next group
	strong := invokeAsync(t.Context(), m, &Request{Namespace: "kv", ActorId: "a", Method: "strong"})
	synctest.Wait()
	close(release)
	for _, call := range []<-chan result{write, weak, strong} {
		if r := <-call; r.err != nil {
			t.Fatalf("grouped call: %v", r.err)
		}
	}
	if local, val := sess.localCalls.Load(), sess.valCalls.Load(); local != 2 || val != 2 {
		t.Fatalf("mixed read group: got local=%d val=%d, want ValidateLocal=2 Validate=2", local, val)
	}
	// If ValidateLocal fails (e.g. session superseded), the read must fail closed.
	sess.localErr = ErrUnavailable
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "kv", ActorId: "a", Method: "get"}); err == nil {
		t.Fatal("expected failed ValidateLocal to reject read")
	}
}

func TestDisableLeaseBoundedReads(t *testing.T) {
	sess := &localCheckSession{}
	m := manager(t, fixture(), localCheckPub{sess: sess}, Options{Durability: DurabilityOptions{DisableLeaseBoundedReads: true}})
	expect(t, m, "get", "", "0")
	if local, val := sess.localCalls.Load(), sess.valCalls.Load(); local != 0 || val != 1 {
		t.Fatalf("got ValidateLocal=%d Validate=%d, want 0 and 1", local, val)
	}
}

// ValidateLocal is optional. Without it, a lease-bounded read must still be
// fenced by Validate, on an idle actor and behind a write in flight.
func TestLeaseBoundedReadsWithoutValidateLocal(t *testing.T) {
	for _, writing := range []bool{false, true} {
		t.Run(fmt.Sprintf("writing=%t", writing), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var validations atomic.Int32
				var fenced atomic.Bool
				p := &instrumented{Publisher: NewVolatile(16 << 20)}
				p.validate = func(context.Context, Head) error {
					validations.Add(1)
					if fenced.Load() {
						return ErrUnavailable
					}
					return nil
				}
				m := manager(t, fixture(), p, Options{})
				expect(t, m, "add", "a", "1")
				expect(t, m, "get", "", "1")
				if n := validations.Load(); n != 1 {
					t.Errorf("read made %d Validate calls, want 1", n)
				}

				fenced.Store(true)
				release := make(chan struct{})
				var write <-chan result
				if writing {
					p.publish = func(context.Context, Head, Head) error { <-release; return nil }
					write = invokeAsync(t.Context(), m, request("add", "b"))
					synctest.Wait() // the write is publishing
				}
				read := invokeAsync(t.Context(), m, request("get", ""))
				synctest.Wait() // the read ran and waits for the write, if any
				close(release)
				if r := <-read; !errors.Is(r.err, ErrUnavailable) {
					t.Errorf("fenced read = %q, %v; want ErrUnavailable", r.response.GetPayload(), r.err)
				}
				if writing {
					if r := <-write; r.err != nil {
						t.Errorf("published write: %v", r.err)
					}
				}
			})
		})
	}
}

func TestWriteBehindCleanReadFastAndCloseDBNotWedged(t *testing.T) {
	synctest.Test(t, testWriteBehindCleanRead)
}

func testWriteBehindCleanRead(t *testing.T) {
	sess := &localCheckSession{}
	reg := Registry{
		"wb": {
			WriteBehindWindow: 2 * time.Second,
			Migrations:        []string{"CREATE TABLE IF NOT EXISTS c(v INTEGER NOT NULL)"},
			Methods: map[string]Method{
				"inc": {Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
					_, err := tx.SQL.ExecContext(ctx, "INSERT INTO c VALUES(1)")
					return &Response{Payload: []byte("1")}, err
				}},
				"get": {ReadOnly: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) {
					return &Response{Payload: []byte("0")}, nil
				}},
			},
		},
	}
	m, err := NewManager(reg, localCheckPub{sess: sess}, Options{
		Dir: t.TempDir(), Cache: CacheOptions{MaxOpenDBs: 1}, Admission: AdmissionOptions{MaxPendingAge: 500 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// H2: clean read on write-behind actor must not wait for any timer. The fake
	// clock ignores how long the cold activation takes on a busy machine.
	start := time.Now()
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "wb", ActorId: "clean", Method: "get"}); err != nil {
		t.Fatalf("clean read: %v", err)
	}
	if elapsed := time.Since(start); elapsed != 0 {
		t.Fatalf("clean read waited for a timer: %v", elapsed)
	}
	// Warm schema migration (0->1) before testing provisional write-behind dirtiness.
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "wb", ActorId: "clean", Method: "inc", IdempotencyKey: "k0"}); err != nil {
		t.Fatalf("wb schema init: %v", err)
	}
	// C3: dirty actor must never be wedged by closeDB reclamation.
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "wb", ActorId: "clean", Method: "inc", IdempotencyKey: "k1"}); err != nil {
		t.Fatalf("wb inc: %v", err)
	}
	m.mu.Lock()
	a := m.actors[Key{Namespace: "wb", ID: "clean"}]
	if a.idle() {
		m.mu.Unlock()
		t.Fatal("dirty write-behind actor must not report idle()")
	}
	a.requestClose() // simulate race where closeDB arrives while dirty
	m.mu.Unlock()
	time.Sleep(30 * time.Millisecond)
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "wb", ActorId: "clean", Method: "inc", IdempotencyKey: "k2"}); err != nil {
		t.Fatalf("actor was wedged after declined closeDB: %v", err)
	}
}

func TestIdempotencyWindowIndex(t *testing.T) {
	sess := &localCheckSession{}
	reg := Registry{
		"iw": {
			IdempotencyWindow: time.Hour,
			Migrations:        []string{"CREATE TABLE IF NOT EXISTS c(v INTEGER NOT NULL)"},
			Methods: map[string]Method{
				"inc": {Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
					_, err := tx.SQL.ExecContext(ctx, "INSERT INTO c VALUES(1)")
					return &Response{Payload: []byte("1")}, err
				}},
				"check": {ReadOnly: true, Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
					var idxName string
					err := tx.SQL.QueryRowContext(ctx, "SELECT name FROM sqlite_master WHERE type='index' AND name='_do_request_meta_created'").Scan(&idxName)
					if errors.Is(err, sql.ErrNoRows) {
						return nil, errors.New("missing _do_request_meta_created index")
					}
					if err != nil {
						return nil, err
					}
					return &Response{Payload: []byte(idxName)}, nil
				}},
			},
		},
	}
	m, err := NewManager(reg, localCheckPub{sess: sess}, Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	if _, err := m.Invoke(t.Context(), &Request{Namespace: "iw", ActorId: "a", Method: "inc", IdempotencyKey: "k1"}); err != nil {
		t.Fatal(err)
	}
	resp, err := m.Invoke(t.Context(), &Request{Namespace: "iw", ActorId: "a", Method: "check"})
	if err != nil || string(resp.Payload) != "_do_request_meta_created" {
		t.Fatalf("check failed: resp=%v err=%v", resp, err)
	}
}

// A retry after the window runs again; a younger or undated key still replays.
func TestIdempotencyWindowDefaults(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window time.Duration
		age    time.Duration
		runs   int
	}{
		{"default keeps a day", 0, DefaultIdempotencyWindow - time.Hour, 1},
		{"default prunes after a day", 0, DefaultIdempotencyWindow + time.Hour, 2},
		{"longer window", 48 * time.Hour, DefaultIdempotencyWindow + time.Hour, 1},
		{"negative stores no dates", -1, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runs := 0
			reg := Registry{"iw": {
				IdempotencyWindow: tc.window,
				Methods: map[string]Method{
					"run": {Handle: func(context.Context, *Turn, *Request) (*Response, error) {
						runs++
						return &Response{}, nil
					}},
					"other": {Handle: func(context.Context, *Turn, *Request) (*Response, error) { return &Response{}, nil }},
					"age": {Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
						_, err := tx.SQL.ExecContext(ctx, "UPDATE _do_request_meta SET created_ns = created_ns - ?", int64(tc.age))
						return &Response{}, err
					}},
					"dated": {ReadOnly: true, Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
						var n int
						err := tx.SQL.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE name='_do_request_meta'").Scan(&n)
						return &Response{Payload: []byte(strconv.Itoa(n))}, err
					}},
				},
			}}
			m := manager(t, reg, localCheckPub{sess: &localCheckSession{}}, Options{})
			invoke := func(method, key string) string {
				t.Helper()
				resp, err := m.Invoke(t.Context(), &Request{Namespace: "iw", ActorId: "a", Method: method, IdempotencyKey: key})
				if err != nil {
					t.Fatal(err)
				}
				return string(resp.Payload)
			}
			invoke("run", "k")
			if tc.window >= 0 {
				invoke("age", "age")
			} else if invoke("dated", "") != "0" {
				t.Fatal("a negative window stored dates")
			}
			invoke("other", "other") // a new keyed write prunes
			invoke("run", "k")
			if runs != tc.runs {
				t.Fatalf("handler ran %d times, want %d", runs, tc.runs)
			}
		})
	}
}

// A node with a fast clock must not make later nodes prune fresh keys.
func TestIdempotencyWindowRecoversFromFastClock(t *testing.T) {
	runs := 0
	m := manager(t, Registry{"iw": {Methods: map[string]Method{
		"fast": {Handle: func(ctx context.Context, tx *Turn, _ *Request) (*Response, error) {
			// Prune as a node two days ahead would.
			cutoff := time.Now().Add(48*time.Hour - DefaultIdempotencyWindow)
			return &Response{}, pruneRequests(ctx, tx.SQL.tx, cutoff.UnixNano())
		}},
		"run": {Handle: func(context.Context, *Turn, *Request) (*Response, error) {
			runs++
			return &Response{}, nil
		}},
	}}}, localCheckPub{sess: &localCheckSession{}}, Options{})
	for _, call := range [][2]string{{"fast", "fast"}, {"run", "k"}, {"run", "other"}, {"run", "k"}} {
		if _, err := m.Invoke(t.Context(), &Request{Namespace: "iw", ActorId: "a", Method: call[0], IdempotencyKey: call[1]}); err != nil {
			t.Fatal(err)
		}
	}
	if runs != 2 {
		t.Fatalf("handler ran %d times, want 2: a fresh key was pruned", runs)
	}
}
