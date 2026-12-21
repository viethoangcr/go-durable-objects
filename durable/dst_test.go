package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type dstVerdict int

const (
	dstApply dstVerdict = iota
	dstFailBefore
	dstFailAfter
	dstUnknown
)

type dstStore struct {
	base *storetest.Memory
	mu   sync.Mutex
	rng  *rand.Rand
	prob float64
}

func newDSTStore(base *storetest.Memory, seed uint64, faultProb float64) *dstStore {
	return &dstStore{
		base: base,
		rng:  rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		prob: faultProb,
	}
}

func (s *dstStore) verdict(key string) dstVerdict {
	if !strings.HasPrefix(key, "meta/do/") && !strings.HasPrefix(key, "data/do/") {
		return dstApply
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rng.Float64() >= s.prob {
		return dstApply
	}
	switch s.rng.IntN(3) {
	case 0:
		return dstFailBefore
	case 1:
		return dstFailAfter
	default:
		return dstUnknown
	}
}

func (s *dstStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	return s.base.Get(ctx, key)
}

func (s *dstStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	body, v, err := s.base.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(body)), v, nil
}

func (s *dstStore) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	return s.base.List(ctx, prefix)
}

func (s *dstStore) Walk(ctx context.Context, prefix string, fn func(store.ObjectMeta) error) error {
	return s.base.Walk(ctx, prefix, fn)
}

func (s *dstStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	switch s.verdict(key) {
	case dstFailBefore:
		return "", false, errors.New("dst: injected fail before put-if-absent")
	case dstFailAfter:
		_, _, err := s.base.PutIfAbsent(ctx, key, body)
		if err != nil {
			return "", false, err
		}
		return "", false, errors.New("dst: injected fail after put-if-absent")
	case dstUnknown:
		_, _, err := s.base.PutIfAbsent(ctx, key, body)
		if err != nil {
			return "", false, err
		}
		return "", false, store.ErrOutcomeUnknown
	default:
		return s.base.PutIfAbsent(ctx, key, body)
	}
}

func (s *dstStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	switch s.verdict(key) {
	case dstFailBefore:
		return "", false, errors.New("dst: injected fail before put-if-match")
	case dstFailAfter:
		_, _, err := s.base.PutIfMatch(ctx, key, body, version)
		if err != nil {
			return "", false, err
		}
		return "", false, errors.New("dst: injected fail after put-if-match")
	case dstUnknown:
		_, _, err := s.base.PutIfMatch(ctx, key, body, version)
		if err != nil {
			return "", false, err
		}
		return "", false, store.ErrOutcomeUnknown
	default:
		return s.base.PutIfMatch(ctx, key, body, version)
	}
}

func (s *dstStore) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	switch s.verdict(key) {
	case dstFailBefore:
		return false, errors.New("dst: injected fail before put-snapshot")
	case dstUnknown:
		_, err := s.base.PutSnapshot(ctx, key, body, size)
		if err != nil {
			return false, err
		}
		return false, store.ErrOutcomeUnknown
	default:
		return s.base.PutSnapshot(ctx, key, body, size)
	}
}

func (s *dstStore) DeleteImmutable(ctx context.Context, key string) error {
	return s.base.DeleteImmutable(ctx, key)
}

func (s *dstStore) setFaultProb(p float64) {
	s.mu.Lock()
	s.prob = p
	s.mu.Unlock()
}

func dstRegistry() actor.Registry {
	return actor.Registry{"counter": {
		Migrations: []string{"CREATE TABLE counter(n INTEGER NOT NULL); INSERT INTO counter VALUES(0)"},
		Methods: map[string]actor.Method{
			"inc": {ReadOnly: false, Retryable: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "UPDATE counter SET n=n+1 RETURNING n").Scan(&v); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
			}},
			"get": {ReadOnly: true, LeaseBoundedRead: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM counter").Scan(&v); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
			}},
		},
	}}
}

func TestJournalV2DeterministicSimulation(t *testing.T) {
	for _, seed := range []uint64{1, 7, 42, 99} {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			ctx := t.Context()
			base := storetest.New(time.Now)
			ds := newDSTStore(base, seed, 0.25)
			rng := rand.New(rand.NewPCG(seed+1000, seed+2000))

			newNode := func(st store.Store) (*Publisher, *actor.Manager) {
				p, err := start(ctx, st, st, "v1/", 15*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				p.legacyWrites = false
				p.enableJournal = true
				p.enableInline = true
				p.shareCompactionCAS = true
				p.minCompactBytes = 1 << 20
				p.minCompactObjects = 16
				p.clockError = 0
				m, err := actor.NewManager(dstRegistry(), p, actor.Options{
					Dir: t.TempDir(),
					Durability: actor.DurabilityOptions{
						OpenFresh:         true,
						LeaseBoundedReads: true,
					},
				})
				if err != nil {
					p.Close()
					t.Fatal(err)
				}
				return p, m
			}

			key := actor.Key{Namespace: "counter", ID: fmt.Sprintf("dst-%d", seed)}
			p, m := newNode(ds)
			acked := int64(0)
			// Independent ledger tracking every acknowledged idempotency key and its returned value.
			ledger := make(map[string]int64)
			seenKey := 0

			for step := 0; step < 60; step++ {
				action := rng.IntN(10)
				switch {
				case action < 7:
					// Mutation with a fresh idempotency key.
					seenKey++
					idem := fmt.Sprintf("s%d-op%d", seed, seenKey)
					resp, err := m.Invoke(ctx, &actor.Request{
						Namespace:      key.Namespace,
						ActorId:        key.ID,
						Method:         "inc",
						IdempotencyKey: idem,
					})
					if err == nil {
						val, convErr := strconv.ParseInt(string(resp.Payload), 10, 64)
						if convErr != nil {
							t.Fatalf("step %d: invalid payload %q", step, resp.Payload)
						}
						if val <= acked {
							t.Fatalf("step %d: counter regressed from %d to %d", step, acked, val)
						}
						acked = val
						ledger[idem] = val
					}
				case action == 7:
					// Clean read must never return less than the last acknowledged write.
					resp, err := m.Invoke(ctx, &actor.Request{
						Namespace: key.Namespace,
						ActorId:   key.ID,
						Method:    "get",
					})
					if err == nil {
						val, convErr := strconv.ParseInt(string(resp.Payload), 10, 64)
						if convErr != nil {
							t.Fatalf("step %d: invalid read payload %q", step, resp.Payload)
						}
						if val < acked {
							t.Fatalf("step %d: read regressed below acked %d: got %d", step, acked, val)
						}
					}
				case action == 8:
					// Graceful release and fresh takeover node.
					ds.setFaultProb(0)
					_ = m.DrainErr(nil)
					p.Close()
					ds.setFaultProb(0.25)
					p, m = newNode(ds)
				case action == 9:
					// Abrupt eviction and reopen on same node.
					m.Evict(key)
				}
			}

			// Heal network completely and verify durable state against the independent ledger.
			ds.setFaultProb(0)
			_ = m.DrainErr(nil)
			p.Close()

			pFinal, mFinal := newNode(base)
			defer pFinal.Close()
			defer mFinal.DrainErr(nil)

			// If an injected fault prevented graceful release of the prior boot,
			// expire its lease record directly in the healed test store so pFinal
			// can immediately run real Acquire + restoreV2 + replay verification.
			ak, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
			if cur, ver, err := pFinal.read(ctx, ak); err == nil && cur.Owner != (store.ID{}) {
				cur.Owner = store.ID{}
				if _, err := pFinal.transition(ctx, ak, &cur, ver); err != nil {
					t.Fatalf("expire prior owner: %v", err)
				}
			}

			resp, err := mFinal.Invoke(ctx, &actor.Request{
				Namespace: key.Namespace,
				ActorId:   key.ID,
				Method:    "get",
			})
			if err != nil {
				t.Fatalf("final read failed: %v", err)
			}
			finalVal, err := strconv.ParseInt(string(resp.Payload), 10, 64)
			if err != nil {
				t.Fatalf("final invalid payload %q: %v", resp.Payload, err)
			}
			if finalVal < acked {
				t.Fatalf("lost acknowledged writes: final=%d < acked=%d (acked count=%d)", finalVal, acked, len(ledger))
			}

			// Replay acknowledged idempotency keys to verify exact recorded outcome survival.
			for idem, want := range ledger {
				r, err := mFinal.Invoke(ctx, &actor.Request{
					Namespace:      key.Namespace,
					ActorId:        key.ID,
					Method:         "inc",
					IdempotencyKey: idem,
				})
				if err != nil {
					t.Fatalf("replay %s failed: %v", idem, err)
				}
				got, err := strconv.ParseInt(string(r.Payload), 10, 64)
				if err != nil {
					t.Fatalf("replay %s invalid payload %q: %v", idem, r.Payload, err)
				}
				if got != want {
					t.Fatalf("replay %s mismatch: got %d, want %d", idem, got, want)
				}
			}
		})
	}
}
