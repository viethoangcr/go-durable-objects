package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// Delay every copy of a claim until the test delivers it explicitly.
type delayedClaim struct {
	store.Store
	key     string
	deliver func() (bool, error)
	outage  atomic.Bool
}

func (d *delayedClaim) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return d.put(ctx, key, body, "")
}

func (d *delayedClaim) PutIfMatch(ctx context.Context, key string, body []byte, v string) (string, bool, error) {
	return d.put(ctx, key, body, v)
}

func (d *delayedClaim) put(ctx context.Context, key string, body []byte, v string) (string, bool, error) {
	send := func(ctx context.Context) (string, bool, error) {
		if v == "" {
			return d.Store.PutIfAbsent(ctx, key, body)
		}
		return d.Store.PutIfMatch(ctx, key, body, v)
	}
	if key == d.key {
		var m manifest
		if err := json.Unmarshal(body, &m); err != nil {
			return "", false, err
		}
		if m.Owner != (store.ID{}) {
			d.deliver = func() (bool, error) {
				_, applied, err := send(context.Background())
				return applied, err
			}
			return "", false, store.ErrOutcomeUnknown
		}
		if d.outage.Load() {
			return "", false, store.ErrThrottled
		}
	}
	return send(ctx)
}

func TestDelayedCreationAndCleanupRace(t *testing.T) {
	for _, claimWins := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			key, _ := store.NewActorKey("v1/", testKey.Namespace, testKey.ID)
			d := &delayedClaim{Store: storetest.New(time.Now), key: key.Leader()}
			p := node(t, d, 20*time.Second)
			d.outage.Store(true)
			if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); !errors.Is(err, store.ErrOutcomeUnknown) {
				t.Fatal(err)
			}
			if len(p.releases) != 1 {
				t.Fatal("missing cleanup during outage")
			}
			if claimWins {
				if ok, err := d.deliver(); err != nil || !ok {
					t.Fatal("late creation did not land", err)
				}
			}
			d.outage.Store(false)
			time.Sleep(time.Minute)
			if len(p.releases) != 0 {
				t.Fatal("cleanup slot leaked after recovery")
			}
			if ok, err := d.deliver(); err != nil || ok {
				t.Fatal("delayed create landed after cleanup", err)
			}
			if m, _ := current(t, p); m.Owner != (store.ID{}) || m.Latest != (reference{}) {
				t.Fatalf("unexpected creation fence: %+v", m)
			}
		})
	}
}

func TestUnappliedClaimsDoNotExhaustCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		mem := storetest.New(time.Now)
		peer := node(t, mem, 20*time.Second)
		path := dbPath(t)
		s, base, err := peer.Acquire(ctx, testKey, path, 1)
		if err != nil {
			t.Fatal(err)
		}
		data, head := snapshot(t, 1)
		if err := s.Publish(ctx, base, head, data); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
		before, k := current(t, peer)
		d := &delayedClaim{Store: mem, key: k.Leader()}
		p := node(t, d, 20*time.Second)
		for i := range cap(p.releases) + 1 {
			if _, _, err := p.Acquire(ctx, testKey, path, 1); !errors.Is(err, store.ErrOutcomeUnknown) {
				t.Fatalf("claim %d: %v", i, err)
			}
			time.Sleep(time.Minute)
			if len(p.releases) != 0 || !p.lease.live() {
				t.Fatalf("claim %d: pending=%d, live=%t", i, len(p.releases), p.lease.live())
			}
			if ok, err := d.deliver(); err != nil || ok {
				t.Fatal("delayed CAS landed after cleanup", err)
			}
		}
		after, _ := current(t, peer)
		if after.Owner != (store.ID{}) || after.Generation != before.Generation ||
			after.Snapshot != before.Snapshot || after.Latest != before.Latest {
			t.Fatalf("committed history changed: %+v", after)
		}
		restored, got, err := peer.Acquire(ctx, testKey, path, 1)
		if err != nil || got != head {
			t.Fatalf("restore after cleanup: %+v, %v", got, err)
		}
		if err := restored.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if err := peer.DeleteAll(ctx, testKey, before.Generation.String()); err != nil {
			t.Fatal(err)
		}
		if _, _, err := p.Acquire(ctx, testKey, path, 1); !errors.Is(err, store.ErrOutcomeUnknown) {
			t.Fatal(err)
		}
		if m, _ := current(t, peer); !m.Deleted || m.Generation != before.Generation || m.Latest != before.Latest {
			t.Fatalf("failed recreation discarded the tombstone: %+v", m)
		}
		if ok, err := d.deliver(); err != nil || ok {
			t.Fatal("delayed recreation landed after cleanup", err)
		}
	})
}
