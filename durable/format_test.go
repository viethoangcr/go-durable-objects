package durable

import (
	"context"
	"encoding/json/v2"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// Reading an unsupported manifest as absent would let a new actor overwrite its
// history, or the collector delete it.
func TestUnsupportedFormatIsRejectedAndUnchanged(t *testing.T) {
	objects := func(t *testing.T, mem *storetest.Memory) map[string]string {
		t.Helper()
		out := make(map[string]string)
		for _, prefix := range []string{"meta/do/", "data/do/"} {
			items, err := mem.List(t.Context(), prefix)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range items {
				body, _, err := mem.Get(t.Context(), item.Key)
				if err != nil {
					t.Fatal(err)
				}
				out[item.Key] = string(body)
			}
		}
		return out
	}
	for state, change := range map[string]func(*manifest){
		"live":           func(*manifest) {},
		"tombstone":      func(m *manifest) { m.Deleted = true },
		"no batches yet": func(m *manifest) { m.Snapshot, m.Latest = reference{}, reference{} },
	} {
		for name, call := range map[string]func(*testing.T, *Publisher, manifest) error{
			"acquire": func(t *testing.T, p *Publisher, _ manifest) error {
				s, _, err := p.Acquire(t.Context(), testKey, dbPath(t), 1)
				if s != nil {
					s.Close(context.Background())
				}
				return err
			},
			"delete": func(t *testing.T, p *Publisher, m manifest) error {
				return p.DeleteAll(t.Context(), testKey, m.Generation.String())
			},
			"collect": func(t *testing.T, p *Publisher, _ manifest) error {
				return collectAll(t.Context(), p, time.Now().Add(30*24*time.Hour))
			},
		} {
			t.Run(state+"/"+name, func(t *testing.T) {
				mem := storetest.New(time.Now)
				p := node(t, mem, 20*time.Second)
				actors := manager(t, p, 1)
				expect(t, actors, "one", "1")
				actors.Close()
				m, k := current(t, p)
				m.Format, m.Journal, m.PrevSeg = 0, nil, nil
				change(&m)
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
				before := objects(t, mem)
				if len(before) < 2 {
					t.Fatal("no actor data to protect", before)
				}
				if err := call(t, p, m); err == nil || !strings.Contains(err.Error(), "unsupported manifest format 0") {
					t.Errorf("got error %v", err)
				}
				if !maps.Equal(objects(t, mem), before) {
					t.Error("changed the actor's objects")
				}
			})
		}
	}
}
