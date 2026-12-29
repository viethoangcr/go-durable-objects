package actor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/diskbudget"
)

// A turn that runs out of space changes nothing and says so. The actor stays
// open, so the caller can delete data.
func TestStorageFull(t *testing.T) {
	exec := func(query string) Method {
		return Method{Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			_, err := turn.SQL.ExecContext(ctx, query)
			return nil, err
		}}
	}
	errHidden := errors.New("insert failed")
	methods := map[string]Method{
		"small": exec("INSERT INTO t VALUES(1)"),
		"large": exec("INSERT INTO t VALUES(zeroblob(6<<20))"),
		"hidden": {Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			if _, err := turn.SQL.ExecContext(ctx, "INSERT INTO t VALUES(zeroblob(6<<20))"); err != nil {
				return nil, errHidden
			}
			return nil, nil
		}},
	}
	defs := Registry{
		"test":   {Migrations: []string{"CREATE TABLE t(x)"}, Methods: methods},
		"broken": {Migrations: []string{"CREATE TABLE t(x); INSERT INTO t VALUES(zeroblob(6<<20))"}, Methods: methods},
	}
	p := &instrumented{Publisher: NewVolatile(32 << 20)}
	m := manager(t, defs, p, Options{Cache: CacheOptions{GrowthReserveBytes: 2 << 20}})
	call := func(namespace, method, key string) error {
		req := request(method, key)
		req.Namespace = namespace
		_, err := m.Invoke(t.Context(), req)
		return err
	}
	if err := call("test", "small", "1"); err != nil {
		t.Fatal(err)
	}
	if err := call("test", "large", "2"); !errors.Is(err, ErrStorageFull) {
		t.Fatalf("large write: %v", err)
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/actors/test/one/large", nil)
	r.Header.Set("Idempotency-Key", "3")
	w := httptest.NewRecorder()
	(Server{Manager: m}).HTTP().ServeHTTP(w, r)
	if w.Code != http.StatusInsufficientStorage {
		t.Fatalf("HTTP status %d", w.Code)
	}
	if err := call("test", "hidden", "5"); !errors.Is(err, errHidden) {
		t.Fatalf("handler that hides the cause: %v", err)
	}
	if err := call("test", "small", "4"); err != nil || p.acquisitions.Load() != 1 {
		t.Fatalf("after a full turn: %v, %d activations", err, p.acquisitions.Load())
	}
	if err := call("broken", "small", "1"); !errors.Is(err, ErrMigration) {
		t.Fatalf("migration out of space: %v", err)
	}
}

// restoring stands for a publisher that learns the database size from its
// snapshot, as ltxlog.Restore does.
type restoring struct {
	Publisher
	size     int64
	reserved chan struct{} // closed once a restore has its space
	release  chan struct{}
}

func (p *restoring) CachesImage() bool { return true }

func (p *restoring) Acquire(ctx context.Context, k Key, path string, maxSchema uint32) (Session, Head, error) {
	if err := diskbudget.Reserve(ctx, p.size); err != nil {
		return nil, Head{}, err
	}
	if k.ID == "one" {
		close(p.reserved)
		<-p.release
	}
	return p.Publisher.Acquire(ctx, k, path, maxSchema)
}

// A restore takes the space it needs before writing it, and waits its turn like
// any overload.
func TestRestoreReservesDatabaseSize(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
		want error // for a second actor of the same size
	}{
		{"both fit", 200 << 20, nil},
		{"one fits", 900 << 20, ErrOverloaded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &restoring{Publisher: NewVolatile(1 << 20), size: tc.size, reserved: make(chan struct{}), release: make(chan struct{})}
			m := manager(t, fixture(), p, Options{Cache: CacheOptions{DiskHigh: maxWorkingSet}, Admission: AdmissionOptions{MaxWait: 200 * time.Millisecond}})
			first := invokeAsync(t.Context(), m, request("add", "key"))
			await(t, p.reserved)
			second := request("add", "key")
			second.ActorId = "two"
			_, err := m.Invoke(t.Context(), second)
			close(p.release)
			if !errors.Is(err, tc.want) {
				t.Errorf("second restore: %v", err)
			}
			if r := await(t, first); r.err != nil {
				t.Error(r.err)
			}
		})
	}
}

// Waiting cannot help an actor that needs more than the whole disk budget to
// open, so it must not look like an overload.
func TestActorLargerThanDiskBudget(t *testing.T) {
	m := manager(t, fixture(), NewVolatile(1<<20), Options{})
	m.mu.Lock()
	m.opts.Cache.DiskHigh = 40 << 20 // room to restore, but not to grow by 32 MiB
	m.mu.Unlock()
	if _, err := m.Invoke(t.Context(), request("add", "key")); !errors.Is(err, ErrStorageFull) {
		t.Fatal(err)
	}
}
