package durable

import (
	"context"
	"encoding/json/v2"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// objects returns every object except heartbeats and startup probes.
func objects(t *testing.T, mem *storetest.Memory) map[string]string {
	t.Helper()
	items, err := mem.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string)
	for _, item := range items {
		if strings.HasPrefix(item.Key, "meta/nodes/") || strings.HasPrefix(item.Key, "meta/probes/") {
			continue
		}
		body, _, err := mem.Get(t.Context(), item.Key)
		if err != nil {
			t.Fatal(err)
		}
		out[item.Key] = string(body)
	}
	return out
}

// asV1 replaces the manifest of testKey with the canonical v1 document that
// v0.1.0-rc.1 wrote for the same state.
func asV1(t *testing.T, mem *storetest.Memory, p *Publisher, change func(*manifest)) {
	t.Helper()
	m, k := current(t, p)
	m.Format, m.Journal, m.PrevSeg = 0, nil, nil
	if change != nil {
		change(&m)
	}
	body, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	_, version, err := mem.Get(t.Context(), k.Leader())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := mem.PutIfMatch(t.Context(), k.Leader(), body, version); err != nil || !ok {
		t.Fatal(ok, err)
	}
}

func rejectV1(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "unsupported manifest format 0") {
		t.Errorf("got error %v, want unsupported manifest format 0", err)
	}
}

// Treating a v1 manifest as absent would let a new actor overwrite its history,
// or the collector delete it.
func TestV1ActorIsRejectedAndUnchanged(t *testing.T) {
	type env struct {
		p    *Publisher
		k    store.ActorKey
		gen  store.ID
		hint string
	}
	acquired := func(s actor.Session, _ actor.Head, err error) error {
		if s != nil {
			s.Close(context.Background())
		}
		return err
	}
	exported := func(at Point) func(*testing.T, env) error {
		return func(t *testing.T, e env) error {
			path := dbPath(t)
			_, err := e.p.export(t.Context(), testKey, at, path, time.Now())
			if files, dirErr := os.ReadDir(filepath.Dir(path)); dirErr != nil || len(files) != 0 {
				t.Error("rejected export left files", files, dirErr)
			}
			return err
		}
	}
	paths := map[string]func(*testing.T, env) error{
		"acquire": func(t *testing.T, e env) error {
			return acquired(e.p.Acquire(t.Context(), testKey, dbPath(t), 1))
		},
		"acquire alarm": func(t *testing.T, e env) error {
			return acquired(e.p.AcquireAlarm(t.Context(), testKey, dbPath(t), 1, e.hint))
		},
		"owner and schema": func(t *testing.T, e env) error {
			_, _, _, err := e.p.Owner(t.Context(), testKey)
			return err
		},
		"generation": func(t *testing.T, e env) error {
			_, err := e.p.Generation(t.Context(), testKey)
			return err
		},
		"delete": func(t *testing.T, e env) error {
			return e.p.DeleteAll(t.Context(), testKey, e.gen.String())
		},
		"export latest":  exported(Point{}),
		"export by TXID": exported(Point{TXID: 1}),
		"export by time": exported(Point{Time: time.Now()}),
		"collect": func(t *testing.T, e env) error {
			return e.p.collect(t.Context(), time.Now().Add(30*24*time.Hour))
		},
		"alarm scan": func(t *testing.T, e env) error {
			var failure error
			for shard := range 16 {
				if err := e.p.scanAlarms(t.Context(), shard, time.Now(), func(store.AlarmHint, string) error {
					t.Error("dispatched an alarm")
					return nil
				}); err != nil {
					failure = err
				}
			}
			return failure
		},
		"alarm repair": func(t *testing.T, e env) error {
			return e.p.RepairAlarms(t.Context())
		},
	}
	for state, change := range map[string]func(*manifest){
		"released":       nil,
		"owner is gone":  func(m *manifest) { m.Owner = store.NewID() },
		"tombstone":      func(m *manifest) { m.Deleted = true },
		"no batches yet": func(m *manifest) { m.Snapshot, m.Latest = reference{}, reference{} },
	} {
		for name, call := range paths {
			t.Run(state+"/"+name, func(t *testing.T) {
				ctx := t.Context()
				mem := storetest.New(time.Now)
				p := node(t, mem, 20*time.Second)
				p.ratio = 1
				s, base, err := p.Acquire(ctx, testKey, dbPath(t), 1)
				if err != nil {
					t.Fatal(err)
				}
				m, k := current(t, p)
				data, next := snapshot(t, 1)
				next.Alarm = k.Hint(1, m.Generation, store.NewID())
				if err := s.Publish(ctx, base, next, data); err != nil {
					t.Fatal(err)
				}
				if err := s.Close(ctx); err != nil {
					t.Fatal(err)
				}
				// A hint that no manifest names, which only a readable one can retire,
				// and an object of an older epoch, which looks like an orphan.
				for _, key := range []string{k.Hint(1, m.Generation, store.NewID()), k.Log(m.Generation, 1, 9, store.NewID())} {
					if _, _, err := mem.PutIfAbsent(ctx, key, []byte("other")); err != nil {
						t.Fatal(err)
					}
				}
				asV1(t, mem, p, func(m *manifest) {
					m.Epoch++
					if change != nil {
						change(m)
					}
				})
				if name == "alarm repair" {
					if err := mem.DeleteImmutable(ctx, next.Alarm); err != nil {
						t.Fatal(err)
					}
				}
				before := objects(t, mem)
				rejectV1(t, call(t, env{p, k, m.Generation, next.Alarm}))
				if !maps.Equal(objects(t, mem), before) {
					t.Error("changed a v1 bucket")
				}
				if _, held := p.active.Load(k); held {
					t.Error("kept a rejected activation")
				}
			})
		}
	}
}

// A build that read v1 could delete a v1 actor and recreate it in format 2. The
// manifest is then readable, and retires every object of the old generation.
func TestCollectRetiredV1Generation(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	p.ratio = 1
	m := manager(t, p, 1)
	expect(t, m, "one", "1")
	m.Close()
	old, k := current(t, p)
	log := k.Log(old.Generation, old.Epoch, 5, store.NewID())
	link := strings.TrimSuffix(log, ".ltx") + ".json"
	for _, key := range []string{log, link} {
		if _, _, err := mem.PutIfAbsent(ctx, key, []byte("v1")); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.DeleteAll(ctx, testKey, old.Generation.String()); err != nil {
		t.Fatal(err)
	}
	expect(t, manager(t, p, 1), "one", "1")
	if err := p.collect(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	for key := range objects(t, mem) {
		if strings.HasPrefix(key, k.DataPrefix(old.Generation)) {
			t.Error("kept a retired object", key)
		}
	}
}

// A resident actor must fail, not repair or replace, a v1 manifest that appears
// in place of its own.
func TestV1ManifestUnderResidentActor(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	m := manager(t, p, 1)
	expect(t, m, "one", "1")
	s := resident(t, p)
	latest := s.m.Latest
	asV1(t, mem, p, nil)
	before := objects(t, mem)

	rejectV1(t, s.Validate(ctx, latest.Head))
	if s.committed(ctx, latest) {
		t.Error("a v1 manifest proved a commit")
	}
	if _, err := invoke(t, m, ""); err == nil {
		t.Error("served a read")
	}
	if _, err := invoke(t, m, "two"); err == nil {
		t.Error("acknowledged a write")
	}
	// Release after a commit with an unknown outcome looks for its own bytes.
	s.mu.Lock()
	attempted := cloneManifest(s.m)
	s.attempted = &attempted
	rejectV1(t, s.release(ctx))
	s.attempted = nil
	s.mu.Unlock()
	m.Close()
	after := objects(t, mem)
	if key := s.key.Leader(); after[key] != before[key] {
		t.Error("changed a v1 manifest")
	}
}
