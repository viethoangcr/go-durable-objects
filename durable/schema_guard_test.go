package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

const (
	createCounter = "CREATE TABLE t(n); INSERT INTO t VALUES(0)"
	addColumn     = "ALTER TABLE t ADD COLUMN x"
	otherCreate   = "CREATE TABLE t(n INTEGER); INSERT INTO t VALUES(0)"
)

var schemaKey = store.SchemaKey(store.NamespaceHash(testKey.Namespace))

// guarded starts an app with these counter migrations, as godo.App does.
func guarded(t *testing.T, st store.Store, migrations ...string) (*Publisher, *actor.Manager, error) {
	t.Helper()
	p := node(t, st, 20*time.Second)
	reg := counterRegistry(1)
	def := reg[testKey.Namespace]
	def.Migrations = migrations
	reg[testKey.Namespace] = def
	checked := p.CheckSchemas(t.Context(), RegistrySchemas(reg))
	m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return p, m, checked
}

func started(t *testing.T, st store.Store, migrations ...string) (*Publisher, *actor.Manager) {
	t.Helper()
	p, m, err := guarded(t, st, migrations...)
	if err != nil {
		t.Fatal(err)
	}
	return p, m
}

func TestCheckSchemas(t *testing.T) {
	history := func(namespace string, migrations ...string) []string {
		return RegistrySchemas(actor.Registry{namespace: {Migrations: migrations}})[namespace].Digests
	}
	encode := func(r schemaRecord) string {
		body, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	ns := testKey.Namespace
	two := encode(schemaRecord{1, ns, history(ns, createCounter, addColumn)})
	for _, tc := range []struct {
		name, record string
		migrations   []string
		conflict, ok bool
	}{
		{"no record", "", []string{createCounter}, false, true},
		{"same", two, []string{createCounter, addColumn}, false, true},
		{"reformatted", two, []string{"-- counter\r\nCREATE  TABLE t( n );\r\nINSERT INTO t VALUES(0);\r\n", addColumn}, false, true},
		{"appended", two, []string{createCounter, addColumn, "CREATE TABLE more(n)"}, false, true},
		{"older build", two, []string{createCounter}, false, true},
		{"no migrations", two, nil, false, true},
		{"edited", two, []string{otherCreate, addColumn}, true, false},
		{"last one edited", two, []string{createCounter, addColumn + " INTEGER"}, true, false},
		{"reordered", two, []string{addColumn, createCounter}, true, false},
		{"not JSON", "{", []string{createCounter}, false, false},
		{"unknown format", encode(schemaRecord{2, ns, history(ns, createCounter)}), []string{createCounter}, false, false},
		{"other namespace", encode(schemaRecord{1, "other", history(ns, createCounter)}), []string{createCounter}, false, false},
		{"empty history", encode(schemaRecord{1, ns, nil}), []string{createCounter}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := storetest.New(time.Now)
			if tc.record != "" {
				if _, _, err := mem.PutIfAbsent(t.Context(), schemaKey, []byte(tc.record)); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err := guarded(t, mem, tc.migrations...)
			if (err == nil) != tc.ok || errors.Is(err, ErrSchemaConflict) != tc.conflict {
				t.Fatalf("CheckSchemas = %v", err)
			}
		})
	}
	t.Run("unreadable", func(t *testing.T) {
		st := schemaFaults(func(string, int) storetest.Verdict { return storetest.FailBefore })
		_, m, err := guarded(t, st, createCounter)
		if err == nil || errors.Is(err, ErrSchemaConflict) {
			t.Fatalf("CheckSchemas = %v", err)
		}
		// A caller that ignores the error still cannot write.
		if _, err := invoke(t, m, "a"); err == nil {
			t.Fatal("wrote without a readable record")
		}
	})
}

// schemaFaults decides the fate of the nth request with each operation on a
// schema record. Other keys are not affected.
func schemaFaults(decide func(op string, n int) storetest.Verdict) *storetest.FaultStore {
	calls := map[string]int{}
	return &storetest.FaultStore{Memory: storetest.New(time.Now), Decide: func(op, key string) storetest.Verdict {
		if !strings.HasPrefix(key, "meta/schemas/") {
			return storetest.Apply
		}
		calls[op]++
		return decide(op, calls[op])
	}}
}

// Two conflicting apps can both start while there is no record. Only the first
// to write may use the namespace.
func TestSchemaGuardRace(t *testing.T) {
	mem := storetest.New(time.Now)
	_, a := started(t, mem, createCounter)
	pb, b := started(t, mem, otherCreate)
	expect(t, a, "a", "1")
	a.Close()
	before, _ := current(t, pb)
	if _, err := invoke(t, b, "b"); !errors.Is(err, actor.ErrUnavailable) {
		t.Fatalf("write to an actor of a conflicting app: %v", err)
	}
	if after, _ := current(t, pb); !manifestsEqual(before, after) {
		t.Fatal("claimed an actor of a conflicting app")
	}
	// A new actor in the same namespace is refused too.
	other := &actor.Request{Namespace: testKey.Namespace, ActorId: "new", Method: "add", IdempotencyKey: "n"}
	if _, err := b.Invoke(t.Context(), other); err == nil {
		t.Fatal("created an actor in a conflicting namespace")
	}
	_, again := started(t, mem, createCounter)
	expect(t, again, "a", "1")
	expect(t, again, "c", "2")
}

// The other app records its history between this app's GET and conditional PUT.
func TestSchemaGuardCommitRace(t *testing.T) {
	for name, verdict := range map[string]storetest.Verdict{"lost": storetest.Apply, "lost, unknown": storetest.Unknown} {
		t.Run(name, func(t *testing.T) {
			rival, err := json.Marshal(schemaRecord{1, testKey.Namespace, RegistrySchemas(actor.Registry{
				testKey.Namespace: {Migrations: []string{otherCreate}},
			})[testKey.Namespace].Digests})
			if err != nil {
				t.Fatal(err)
			}
			var st *storetest.FaultStore
			st = schemaFaults(func(op string, n int) storetest.Verdict {
				if op == "get" || n != 1 {
					return storetest.Apply
				}
				if _, ok, err := st.Memory.PutIfAbsent(t.Context(), schemaKey, rival); !ok || err != nil {
					t.Errorf("rival record: %v, %v", ok, err)
				}
				return verdict
			})
			_, loser := started(t, st, createCounter)
			if _, err := invoke(t, loser, "a"); !errors.Is(err, actor.ErrUnavailable) {
				t.Fatalf("committed a second history: %v", err)
			}
			loser.Close()
			_, winner := started(t, st, otherCreate)
			expect(t, winner, "b", "1")
		})
	}
}

func TestSchemaGuardKeepsFailedMigrationOut(t *testing.T) {
	mem := storetest.New(time.Now)
	_, a := started(t, mem, createCounter)
	expect(t, a, "a", "1")
	a.Close()
	_, broken := started(t, mem, createCounter, "SELECT missing")
	if _, err := invoke(t, broken, "b"); !errors.Is(err, actor.ErrMigration) {
		t.Fatal(err)
	}
	broken.Close()
	_, fixed := started(t, mem, createCounter, addColumn)
	expect(t, fixed, "b", "2")
}

// A rollout can start both builds before there is a record.
func TestSchemaGuardOlderBuildKeepsHistory(t *testing.T) {
	mem := storetest.New(time.Now)
	_, older := started(t, mem, createCounter)
	_, newer := started(t, mem, createCounter, addColumn)
	expect(t, newer, "a", "1")
	req := &actor.Request{Namespace: testKey.Namespace, ActorId: "other", Method: "add", IdempotencyKey: "k"}
	if _, err := older.Invoke(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if _, _, err := guarded(t, mem, createCounter, addColumn+" INTEGER"); !errors.Is(err, ErrSchemaConflict) {
		t.Fatalf("the older build dropped the newer migration from the history: %v", err)
	}
}

func TestSchemaGuardFaults(t *testing.T) {
	for name, verdict := range map[string]storetest.Verdict{
		"fail before": storetest.FailBefore, "fail after": storetest.FailAfter, "unknown": storetest.Unknown,
	} {
		t.Run(name, func(t *testing.T) {
			st := schemaFaults(func(op string, n int) storetest.Verdict {
				if op != "get" && n == 1 {
					return verdict
				}
				return storetest.Apply
			})
			_, m := started(t, st, createCounter)
			got, err := invoke(t, m, "once")
			for range 5 {
				if err == nil {
					break
				}
				got, err = invoke(t, m, "once")
			}
			if got != "1" || err != nil {
				t.Fatalf("got %q, %v", got, err)
			}
			started(t, st, createCounter)
			if _, _, err := guarded(t, st, otherCreate); !errors.Is(err, ErrSchemaConflict) {
				t.Fatalf("the history was not recorded: %v", err)
			}
		})
	}
}

func TestSchemaGuardCost(t *testing.T) {
	gets, puts := 0, 0
	var latency time.Duration
	st := schemaFaults(func(op string, _ int) storetest.Verdict {
		time.Sleep(latency)
		if op == "get" {
			gets++
		} else {
			puts++
		}
		return storetest.Apply
	})
	want := func(when string, g, p int) {
		t.Helper()
		if gets != g || puts != p {
			t.Fatalf("%s: %d GET and %d PUT, want %d and %d", when, gets, puts, g, p)
		}
		gets, puts = 0, 0
	}
	if err := node(t, st, 20*time.Second).CheckSchemas(t.Context(), RegistrySchemas(counterRegistry(0))); err != nil {
		t.Fatal(err)
	}
	want("start without migrations", 0, 0)
	_, m := started(t, st, createCounter)
	want("start", 1, 0)
	expect(t, m, "a", "1")
	want("first write", 1, 1)
	expect(t, m, "b", "2")
	expect(t, m, "", "2")
	want("later calls", 0, 0)
	m.Close()
	_, m = started(t, st, createCounter)
	want("restart", 1, 0)
	expect(t, m, "c", "3")
	want("claim after a restart", 0, 0)
	m.Close()

	// Many actors need a new version at once: one records it for all.
	_, m = started(t, st, createCounter, addColumn)
	want("start with a new version", 1, 0)
	latency = 100 * time.Millisecond // long enough for the others to queue
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			req := &actor.Request{Namespace: testKey.Namespace, ActorId: strconv.Itoa(i), Method: "add", IdempotencyKey: "k"}
			if _, err := m.Invoke(t.Context(), req); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	want("concurrent first writes", 1, 1)
}

func TestCheckSchemasRejectsLongHistory(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	long := RegistrySchemas(actor.Registry{"long": {Migrations: make([]string, 1000)}})
	if err := p.CheckSchemas(context.Background(), long); err == nil {
		t.Fatal("accepted a history that does not fit the record")
	}
}
