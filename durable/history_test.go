package durable

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func manager(t *testing.T, p *Publisher, schema int) *actor.Manager {
	t.Helper()
	return managerWithOptions(t, p, schema, actor.Options{})
}

const baselineKey = "baseline"

// seeded returns a manager whose actor has committed batch 1 without counting,
// so that the write that returns n is batch n+1.
func seeded(t *testing.T, p *Publisher, schema int) *actor.Manager {
	t.Helper()
	m := manager(t, p, schema)
	seed(t, m, testKey.ID)
	return m
}

func seed(t *testing.T, m *actor.Manager, id string) {
	t.Helper()
	if _, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: testKey.Namespace, ActorId: id, Method: "touch", IdempotencyKey: baselineKey,
	}); err != nil {
		t.Fatal(err)
	}
}

func counterRegistry(schema int) actor.Registry {
	method := func(query string, read bool) actor.Method {
		return actor.Method{ReadOnly: read, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			var n int
			err := turn.SQL.QueryRowContext(ctx, query).Scan(&n)
			return &actor.Response{Payload: []byte(strconv.Itoa(n))}, err
		}}
	}
	migrations := []string{"CREATE TABLE t(n); INSERT INTO t VALUES(0)", "ALTER TABLE t ADD COLUMN x"}
	return actor.Registry{testKey.Namespace: {
		Migrations:        migrations[:schema],
		IdempotencyWindow: -1, // checkExport counts every key, even after days
		Methods: map[string]actor.Method{
			"get":   method("SELECT n FROM t", true),
			"add":   method("UPDATE t SET n=n+1 RETURNING n", false),
			"touch": method("UPDATE t SET n=n RETURNING n", false),
		},
	}}
}

func managerWithOptions(t *testing.T, p *Publisher, schema int, opts actor.Options) *actor.Manager {
	t.Helper()
	opts.Dir = t.TempDir()
	if opts.GroupWindow == 0 {
		opts.GroupWindow = -1
	}
	m, err := actor.NewManager(counterRegistry(schema), p, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func invoke(t *testing.T, m *actor.Manager, key string) (string, error) {
	method := "add"
	if key == "" {
		method = "get"
	}
	res, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: testKey.Namespace, ActorId: testKey.ID, Method: method, IdempotencyKey: key,
	})
	return string(res.GetPayload()), err
}

func expect(t *testing.T, m *actor.Manager, key, want string) {
	t.Helper()
	if got, err := invoke(t, m, key); got != want || err != nil {
		t.Fatalf("%q: got %q, %v; want %s", key, got, err, want)
	}
}

func current(t *testing.T, p *Publisher) (manifest, store.ActorKey) {
	t.Helper()
	k, _ := store.NewActorKey(p.prefix, testKey.Namespace, testKey.ID)
	m, _, err := p.read(t.Context(), k)
	if err != nil {
		t.Fatal(err)
	}
	return m, k
}

// leaderManifest decodes body when key is an actor's leader.json.
func leaderManifest(key string, body []byte) (manifest, bool) {
	if !strings.HasSuffix(key, "/leader.json") {
		return manifest{}, false
	}
	m, err := decodeManifest(body)
	return m, err == nil
}

func TestSchemaAndRecreation(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	v1, v2 := manager(t, p, 1), manager(t, p, 2)
	expect(t, v1, "first", "1")
	v1.Close()
	expect(t, v2, "", "1")
	expect(t, v2, "first", "1")
	before, _ := current(t, p)
	if before.Latest.Head.Schema != 1 {
		t.Fatal("read or replay migrated the schema")
	}
	expect(t, v2, "new", "2")
	v2.Close()
	after, _ := current(t, p)
	if after.Latest.Head.Schema != 2 {
		t.Fatal("migration not published")
	}
	if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); err == nil {
		t.Fatal("older binary claimed newer schema")
	}
	if m, _ := current(t, p); !manifestsEqual(m, after) {
		t.Fatal("incompatible claim changed the manifest")
	}
	s, h, err := p.Acquire(ctx, testKey, dbPath(t), 2)
	if err != nil {
		t.Fatal(err)
	}
	gen := after.Generation.String()
	for range 2 {
		if err := p.DeleteAll(ctx, testKey, gen); err != nil {
			t.Fatal(err)
		}
	}
	if !errors.Is(s.Validate(ctx, h), ErrFenced) {
		t.Fatal("read through tombstone")
	}
	q := node(t, mem, 20*time.Second)
	next := manager(t, q, 1)
	expect(t, next, "", "0")
	expect(t, next, "new", "1")
	fresh, _ := current(t, q)
	if fresh.Epoch <= after.Epoch || fresh.Generation == after.Generation ||
		!errors.Is(p.DeleteAll(ctx, testKey, gen), ErrFenced) || !errors.Is(s.Close(ctx), ErrFenced) {
		t.Fatal("stale generation reached recreated actor")
	}
	expect(t, next, "", "1")
}

type damaged struct {
	store.Store
	key    string
	damage func(body []byte) []byte // nil if the object is missing
}

func (d damaged) Get(ctx context.Context, key string) ([]byte, string, error) {
	if key != d.key {
		return d.Store.Get(ctx, key)
	}
	if d.damage == nil {
		return nil, "", store.ErrNotFound
	}
	body, version, err := d.Store.Get(ctx, key)
	return d.damage(body), version, err
}

func TestOnlyCompleteHistoryIsExposed(t *testing.T) {
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	m := manager(t, p, 1)
	// Two sealed segments, then inline batches, then one external batch.
	for i := 1; i <= 66; i++ {
		p.enableInline = i < 66
		n := strconv.Itoa(i)
		expect(t, m, n, n)
	}
	m.Close()
	before, k := current(t, p)
	if before.PrevSeg == nil || before.Journal[len(before.Journal)-1].Inline {
		t.Fatal("expected a segment and an external batch", before)
	}
	newest, err := p.readSegment(t.Context(), k, before.Generation, *before.PrevSeg)
	if err != nil || len(newest.Index.Earlier) != 1 {
		t.Fatal("expected one earlier segment", newest.Index.Earlier, err)
	}
	for _, key := range []string{
		before.Snapshot.key(k, before.Generation),
		before.PrevSeg.key(k, before.Generation),
		newest.Index.Earlier[0].key(k, before.Generation),
		before.Latest.key(k, before.Generation),
	} {
		for name, damage := range map[string]func([]byte) []byte{
			"missing": nil,
			"corrupt": func(b []byte) []byte { b[len(b)-1] ^= 1; return b },
			"short":   func(b []byte) []byte { return b[:len(b)-1] },
			"long":    func(b []byte) []byte { return append(b, 0) },
		} {
			q := node(t, damaged{mem, key, damage}, 20*time.Second)
			path := dbPath(t)
			if _, _, err := q.Acquire(t.Context(), testKey, path, 1); err == nil {
				t.Fatal("restored damaged history", name, key)
			}
			if files, err := os.ReadDir(filepath.Dir(path)); err != nil || len(files) != 0 {
				t.Fatalf("partial restore left files: %v, %v", files, err)
			}
			after, _ := current(t, p)
			if after.Owner != (store.ID{}) || after.Latest != before.Latest || after.Snapshot != before.Snapshot || *after.PrevSeg != *before.PrevSeg {
				t.Fatalf("damaged committed pointers on restore error: %+v", after)
			}
		}
	}
	expect(t, manager(t, p, 1), "", "66")
}

// Hold the response to the manifest CAS, applied or dropped, giving a successor
// time to publish another batch before settlement can read the operation.
type lost struct {
	store.Store
	sent    chan struct{}
	resume  chan struct{}
	dropped bool
	broken  bool
}

func (s *lost) Get(ctx context.Context, key string) ([]byte, string, error) {
	if s.broken && strings.HasPrefix(key, "data/") && strings.HasSuffix(key, ".seg") {
		return nil, "", store.ErrNotFound
	}
	return s.Store.Get(ctx, key)
}

func (s *lost) PutIfMatch(ctx context.Context, key string, data []byte, v string) (string, bool, error) {
	m, leader := leaderManifest(key, data)
	held := leader && m.Latest.Batch == 2
	if !held || !s.dropped {
		next, ok, err := s.Store.PutIfMatch(ctx, key, data, v)
		if !held || !ok {
			return next, ok, err
		}
	}
	close(s.sent)
	<-s.resume
	return "", false, store.ErrOutcomeUnknown
}

func TestCommittedThenSuperseded(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		sealed, broken, dropped bool
	}{
		{name: "journal"},
		{name: "segment", sealed: true},
		{name: "missing-segment", sealed: true, broken: true},
		// The successor's own second batch must not stand in for the lost one.
		{name: "dropped-journal", dropped: true},
		{name: "dropped-segment", sealed: true, dropped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := storetest.New(time.Now)
			st := &lost{Store: mem, sent: make(chan struct{}), resume: make(chan struct{}), broken: tc.broken, dropped: tc.dropped}
			resume := sync.OnceFunc(func() { close(st.resume) })
			defer resume()
			p := node(t, st, 20*time.Second)
			first := seeded(t, p, 1)
			result := make(chan error, 1)
			go func() {
				_, err := invoke(t, first, "original")
				result <- err
			}()
			select {
			case <-st.sent:
			case err := <-result:
				t.Fatal("commit not reached", err)
			}
			committed := 1
			if tc.dropped {
				committed = 0
			}
			// Simulate an intervening release; the actor has not yet seen
			// the lost response and must never adopt the successor's guard.
			ctx := t.Context()
			m, k := current(t, p)
			_, v, _ := mem.Get(ctx, k.Leader())
			m.Owner, m.Transition = store.ID{}, store.NewID()
			if _, err := putManifest(ctx, mem, k.Leader(), m, v); err != nil {
				t.Fatal(err)
			}
			q := node(t, mem, 20*time.Second)
			q.ratio = 1
			second := manager(t, q, 1)
			total := committed + 1
			expect(t, second, "next", strconv.Itoa(total))
			if tc.sealed {
				// Seal the second batch out of the manifest.
				for total < 33 {
					total++
					n := strconv.Itoa(total)
					expect(t, second, n, n)
				}
			}
			after, _ := current(t, q)
			if sealed := after.PrevSeg != nil && after.Journal[0].Ref.Batch > 2; sealed != tc.sealed {
				t.Fatal("unexpected location of the second batch", after)
			}
			if err := compact(ctx, resident(t, q)); err != nil {
				t.Fatal(err)
			}
			resume()
			err := <-result
			if unknown := tc.broken || tc.dropped; (unknown && !errors.Is(err, actor.ErrUnavailable)) || (!unknown && err != nil) {
				t.Fatalf("unexpected settlement: %v", err)
			}
			if _, err := invoke(t, first, ""); !errors.Is(err, actor.ErrUnavailable) {
				t.Fatal("former owner served a stale read", err)
			}
			if tc.dropped {
				total++
				expect(t, second, "original", strconv.Itoa(total))
			} else {
				expect(t, second, "original", "1")
			}
			expect(t, second, "", strconv.Itoa(total))
		})
	}
}

func TestUploadPressure(t *testing.T) {
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	s, base, err := p.Acquire(t.Context(), testKey, dbPath(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	data, next := snapshot(t, 1)
	damaged := append([]byte(nil), data...)
	damaged[len(damaged)/2] ^= 1
	if err := s.Publish(t.Context(), base, next, damaged); err == nil {
		t.Fatal("corrupt upload accepted")
	}
	if err := s.Publish(t.Context(), base, next, make([]byte, store.MaxBatchBytes+1)); !errors.Is(err, actor.ErrOverloaded) {
		t.Fatal("oversized upload", err)
	}
	for range cap(p.uploads) {
		p.uploads <- struct{}{}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Publish(ctx, base, next, data); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if items, err := mem.List(t.Context(), "data/"); err != nil || len(items) != 0 {
		t.Fatal("staged despite pressure")
	}
}

type rejected struct {
	store.Store
	mode    string
	applied atomic.Bool
}

func (r *rejected) Get(ctx context.Context, key string) ([]byte, string, error) {
	if _, leader := store.ParseLeader(key); leader && r.applied.Load() {
		return nil, "", store.ErrThrottled
	}
	return r.Store.Get(ctx, key)
}

func (r *rejected) PutIfMatch(ctx context.Context, key string, data []byte, v string) (string, bool, error) {
	if m, leader := leaderManifest(key, data); leader && m.Latest.Batch == 2 {
		switch r.mode {
		case "unknown":
			r.mode = ""
			return "", false, store.ErrOutcomeUnknown
		case "applied":
			if _, ok, err := r.Store.PutIfMatch(ctx, key, data, v); !ok || err != nil {
				return "", ok, err
			}
			r.mode = "done"
			r.applied.Store(true)
			return "", false, errors.Join(store.ErrOutcomeUnknown, store.ErrThrottled)
		case "done":
			return r.Store.PutIfMatch(ctx, key, data, v)
		}
		return "", false, store.ErrThrottled
	}
	return r.Store.PutIfMatch(ctx, key, data, v)
}

func TestManifestThrottleAfterUpload(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		want   error
		stored string
	}{
		{"rejected", actor.ErrOverloaded, "0"},
		{"unknown", actor.ErrUnavailable, "0"},
		{"applied", actor.ErrUnavailable, "1"},
	} {
		mem := storetest.New(time.Now)
		fault := &rejected{Store: mem, mode: tc.mode}
		p := node(t, fault, 20*time.Second)
		m := seeded(t, p, 1)
		if _, err := invoke(t, m, "a"); !errors.Is(err, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.mode, err, tc.want)
		}
		next := m // still owns the actor if its commit landed
		if !fault.applied.Swap(false) {
			next = manager(t, node(t, mem, 20*time.Second), 1)
		}
		expect(t, next, "", tc.stored)
		expect(t, next, "a", "1")
	}
}
