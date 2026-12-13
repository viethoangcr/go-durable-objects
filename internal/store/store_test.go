package store_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func TestMemoryConditionalWrites(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(100, 0)
	s := storetest.New(func() time.Time { return now })
	body := []byte("1")
	version, ok, err := s.PutIfAbsent(ctx, "actor", body)
	if err != nil || !ok {
		t.Fatalf("create: %v, %v", ok, err)
	}
	body[0] = '2'
	got, _, err := s.Get(ctx, "actor")
	if err != nil || string(got) != "1" {
		t.Fatalf("mutable write: %q, %v", got, err)
	}
	got[0] = '3'
	if got, _, err := s.Get(ctx, "actor"); err != nil || string(got) != "1" {
		t.Fatalf("mutable read: %q, %v", got, err)
	}
	now = now.Add(time.Second)
	var wg sync.WaitGroup
	var wins atomic.Int32
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok, err := s.PutIfMatch(ctx, "actor", body, version); err != nil {
				t.Error(err)
			} else if ok {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	items, err := s.List(ctx, "act")
	if wins.Load() != 1 || err != nil || len(items) != 1 || items[0].LastModified != now || items[0].Size != 1 {
		t.Fatalf("wins=%d, list=%+v, err=%v", wins.Load(), items, err)
	}
}

// Reverse just one backend result, even when the call itself succeeded.
type badProbe struct {
	store.Store
	step, fail int
}

func (s *badProbe) bad() bool {
	s.step++
	return s.step == s.fail
}

func (s *badProbe) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	v, ok, err := s.Store.PutIfAbsent(ctx, key, body)
	return v, ok != s.bad(), err
}

func (s *badProbe) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	if s.bad() {
		return []store.ObjectMeta{{Key: prefix + ".other"}}, nil
	}
	return s.Store.List(ctx, prefix)
}

func (s *badProbe) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	v, ok, err := s.Store.PutIfMatch(ctx, key, body, version)
	return v, ok != s.bad(), err
}

func (s *badProbe) DeleteIfMatch(ctx context.Context, key, version string) (bool, error) {
	ok, err := s.Store.DeleteIfMatch(ctx, key, version)
	return ok != s.bad(), err
}

func TestProbe(t *testing.T) {
	ctx := t.Context()
	node := store.ID{1}
	s := storetest.New(time.Now)
	if err := store.Probe(ctx, s, node); err != nil {
		t.Fatal(err)
	}
	if items, err := s.List(ctx, ""); err != nil || len(items) != 0 {
		t.Fatalf("leftover objects: %v, %v", items, err)
	}
	for i := 1; i <= 7; i++ {
		broken := &badProbe{Store: storetest.New(time.Now), fail: i}
		if err := store.Probe(ctx, broken, node); err == nil || broken.step != i {
			t.Errorf("failure at step %d: stopped at %d with %v", i, broken.step, err)
		}
	}
}

type lostResponse struct {
	store.Store
	attempts int
	write    func(attempt int)
}

func (s *lostResponse) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	s.attempts++
	s.write(s.attempts)
	if s.attempts > 1 {
		return s.Store.PutIfAbsent(ctx, key, body)
	}
	return "", false, store.ErrOutcomeUnknown
}

func (s *lostResponse) PutIfMatch(context.Context, string, []byte, string) (string, bool, error) {
	s.attempts++
	s.write(s.attempts)
	return "", false, store.ErrOutcomeUnknown
}

func TestSettleLostCreate(t *testing.T) {
	ctx := t.Context()
	for _, appliedAt := range []int{1, 2} {
		base := storetest.New(time.Now)
		body := []byte("unique")
		s := &lostResponse{Store: base, write: func(attempt int) {
			if attempt == appliedAt {
				base.PutIfAbsent(ctx, "key", body)
			}
		}}
		v, ok, err := store.PutIfSettled(ctx, s, "key", body, "")
		if err != nil || !ok || v == "" || s.attempts != appliedAt {
			t.Fatalf("applied at %d: %q, %v, %v after %d attempts", appliedAt, v, ok, err, s.attempts)
		}
		if _, ok, err := store.PutIfSettled(ctx, base, "key", body, ""); ok || err != nil {
			t.Fatalf("unambiguous conflict: %v, %v", ok, err)
		}
	}
}

func TestSettleUpdate(t *testing.T) {
	for _, mode := range []string{"applied", "superseded", "unchanged", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			base := storetest.New(time.Now)
			old, _, _ := base.PutIfAbsent(ctx, "key", []byte("old"))
			body := []byte("ours")
			s := &lostResponse{Store: base, write: func(int) {
				switch mode {
				case "applied", "superseded":
					v, _, _ := base.PutIfMatch(ctx, "key", body, old)
					if mode == "superseded" {
						base.PutIfMatch(ctx, "key", []byte("next"), v)
					}
				case "canceled":
					cancel()
				}
			}}
			v, ok, err := store.PutIfSettled(ctx, s, "key", body, old)
			if mode == "applied" {
				if !ok || err != nil || v == "" || v == old || s.attempts != 1 {
					t.Fatalf("applied: %q, %v, %v after %d attempts", v, ok, err, s.attempts)
				}
				return
			}
			if ok || !errors.Is(err, store.ErrOutcomeUnknown) || (mode == "canceled" && !errors.Is(err, context.Canceled)) {
				t.Fatalf("ambiguous: %v, %v", ok, err)
			}
			if mode == "unchanged" && s.attempts != 4 || mode != "unchanged" && s.attempts != 1 {
				t.Errorf("unexpected attempts: %d", s.attempts)
			}
		})
	}
}
