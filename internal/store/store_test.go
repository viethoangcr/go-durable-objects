package store_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

var errProbe = errors.New("backend failed")

// Corrupt one backend result even when the call itself succeeded.
type badProbe struct {
	store.Store
	step, fail int
	initial    string
	fault      string
}

func (s *badProbe) bad() bool {
	s.step++
	return s.step == s.fail
}

func (s *badProbe) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	v, ok, err := s.Store.PutIfAbsent(ctx, key, body)
	if ok {
		s.initial = v
	}
	if s.bad() {
		switch s.fault {
		case "error":
			return "", false, errProbe
		case "empty":
			return "", ok, err
		}
		ok = !ok
	}
	return v, ok, err
}

func (s *badProbe) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	items, err := s.Store.List(ctx, prefix)
	if s.bad() {
		switch s.fault {
		case "error":
			return nil, errProbe
		case "reversed":
			slices.Reverse(items)
		case "no first":
			items = items[1:]
		case "no last":
			items = items[:len(items)-1]
		default:
			items = []store.ObjectMeta{{Key: prefix + ".other"}}
		}
	}
	return items, err
}

func (s *badProbe) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	v, ok, err := s.Store.PutIfMatch(ctx, key, body, version)
	if s.bad() {
		switch s.fault {
		case "error":
			return "", false, errProbe
		case "aba":
			v = s.initial
		case "unchanged":
			v = version
		default:
			ok = !ok
		}
	}
	return v, ok, err
}

func (s *badProbe) Get(ctx context.Context, key string) ([]byte, string, error) {
	body, v, err := s.Store.Get(ctx, key)
	if s.bad() {
		switch s.fault {
		case "error":
			return nil, "", errProbe
		case "version":
			return body, "wrong", err
		}
		return []byte("wrong"), v, err
	}
	return body, v, err
}

func TestProbe(t *testing.T) {
	ctx := t.Context()
	node := store.ID{1}
	s := storetest.New(time.Now)
	for range 2 {
		if err := store.Probe(ctx, s, node); err != nil {
			t.Fatal(err)
		}
	}
	items, err := s.List(ctx, "meta/probes/")
	if err != nil || len(items) != 6 {
		t.Fatalf("expected six disposable keys: %v, %v", items, err)
	}
	for _, item := range items {
		var tombstone struct {
			Deleted bool   `json:"deleted"`
			ID      string `json:"transition_id"`
		}
		body, _, err := s.Get(ctx, item.Key)
		if err != nil || json.Unmarshal(body, &tombstone) != nil || !tombstone.Deleted || tombstone.ID == "" {
			t.Fatalf("invalid probe tombstone: %q, %v", body, err)
		}
	}
}

func TestProbeRejectsBrokenBackend(t *testing.T) {
	ctx := t.Context()
	node := store.ID{1}
	healthy := &badProbe{Store: storetest.New(time.Now)}
	if err := store.Probe(ctx, healthy, node); err != nil {
		t.Fatal(err)
	}
	// Break every call the probe makes, so a new step cannot go untested.
	for i := 1; i <= healthy.step; i++ {
		for _, fault := range []string{"", "error"} {
			broken := &badProbe{Store: storetest.New(time.Now), fail: i, fault: fault}
			err := store.Probe(ctx, broken, node)
			if err == nil || broken.step != i || errors.Is(err, errProbe) != (fault == "error") {
				t.Errorf("fault %q at step %d: stopped at %d with %v", fault, i, broken.step, err)
			}
		}
	}
	// Steps 11 to 13 create sibling keys b and a, then list them.
	for _, tc := range []struct {
		fault string
		step  int
		want  string
	}{
		{"empty", 1, "expected a new version"},
		{"unchanged", 5, "expected a fresh version"},
		{"aba", 8, "expected a fresh version"},
		{"version", 10, "version mismatch"},
		{"empty", 11, "probe order create"},
		{"empty", 12, "probe order create"},
		{"reversed", 13, "probe order violation"},
		{"no first", 13, "probe order keys missing"},
		{"no last", 13, "probe order keys missing"},
	} {
		broken := &badProbe{Store: storetest.New(time.Now), fail: tc.step, fault: tc.fault}
		if err := store.Probe(ctx, broken, node); err == nil || broken.step != tc.step || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s at step %d: stopped at %d with %v", tc.fault, tc.step, broken.step, err)
		}
	}
}

func TestContentVersionsRequireFreshTransitions(t *testing.T) {
	ctx := t.Context()
	s := storetest.New(time.Now)
	initial := []byte(`{"owner":"a","transition_id":"1"}`)
	v1, _, _ := s.PutIfAbsent(ctx, "key", initial)
	if _, ok, err := store.PutIfSettled(ctx, s, "key", initial, v1); ok || !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatalf("identical bytes cannot prove a new transition: %v, %v", ok, err)
	}
	v2, _, _ := s.PutIfMatch(ctx, "key", []byte(`{"owner":"b","transition_id":"2"}`), v1)
	v3, ok, err := s.PutIfMatch(ctx, "key", []byte(`{"owner":"a","transition_id":"3"}`), v2)
	if err != nil || !ok || v3 == v1 {
		t.Fatalf("returning to owner a must not revive v1: %v, %v", ok, err)
	}
	if _, ok, err := s.PutIfMatch(ctx, "key", []byte("stale"), v1); err != nil || ok {
		t.Fatalf("stale writer: %v, %v", ok, err)
	}
}

type lostResponse struct {
	store.Store
	attempts int
	write    func(attempt int, key string, body []byte, version string)
	retry    bool
}

func (s *lostResponse) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	s.attempts++
	s.write(s.attempts, key, body, "")
	if s.attempts > 1 {
		return s.Store.PutIfAbsent(ctx, key, body)
	}
	return "", false, store.ErrOutcomeUnknown
}

func (s *lostResponse) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	s.attempts++
	s.write(s.attempts, key, body, version)
	if s.retry && s.attempts > 1 {
		return s.Store.PutIfMatch(ctx, key, body, version)
	}
	return "", false, store.ErrOutcomeUnknown
}

func TestSettleLostCreate(t *testing.T) {
	ctx := t.Context()
	for _, appliedAt := range []int{1, 2} {
		base := storetest.New(time.Now)
		body := []byte("unique")
		s := &lostResponse{Store: base, write: func(attempt int, key string, got []byte, version string) {
			if key != "key" || string(got) != "unique" || version != "" {
				t.Fatalf("wrong create: %s %q %s", key, got, version)
			}
			if attempt == appliedAt {
				base.PutIfAbsent(ctx, key, got)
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

// unclearWrites fails the first three creates with err and records when calls start.
type unclearWrites struct {
	store.Store
	err        error
	puts, gets []time.Time
}

func (*unclearWrites) ContentionPause() time.Duration { return 50 * time.Millisecond }

func (s *unclearWrites) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	s.puts = append(s.puts, time.Now())
	if len(s.puts) <= 3 {
		return "", false, s.err
	}
	return s.Store.PutIfAbsent(ctx, key, body)
}

func (s *unclearWrites) Get(ctx context.Context, key string) ([]byte, string, error) {
	s.gets = append(s.gets, time.Now())
	return s.Store.Get(ctx, key)
}

func TestSettleWaits(t *testing.T) {
	throttled := errors.Join(store.ErrOutcomeUnknown, store.ErrThrottled)
	for _, tc := range []struct {
		name    string
		err     error
		timeout time.Duration
		waits   []time.Duration // milliseconds; throttling adds up to half
	}{
		{"unclear", store.ErrOutcomeUnknown, time.Minute, []time.Duration{50, 50, 50}},
		{"throttled", throttled, time.Minute, []time.Duration{100, 200, 400}},
		{"canceled", throttled, 80 * time.Millisecond, nil}, // ends in the first wait
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
				defer cancel()
				s := &unclearWrites{Store: storetest.New(time.Now), err: tc.err}
				_, ok, err := store.PutIfSettled(ctx, s, "key", []byte("unique"), "")
				if len(s.puts) != len(tc.waits)+1 {
					t.Fatalf("%d attempts: %v, %v", len(s.puts), ok, err)
				}
				if s.gets[0] != s.puts[0] {
					t.Error("waited before the readback")
				}
				if tc.waits == nil {
					if ok || !errors.Is(err, store.ErrOutcomeUnknown) || !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("canceled: %v, %v", ok, err)
					}
				} else if !ok || err != nil {
					t.Fatalf("settled: %v, %v", ok, err)
				}
				for i, wait := range tc.waits {
					least, most := wait*time.Millisecond, wait*time.Millisecond
					if errors.Is(tc.err, store.ErrThrottled) {
						most += most / 2
					}
					if gap := s.puts[i+1].Sub(s.puts[i]); gap < least || gap > most {
						t.Errorf("wait %d = %v, want %v to %v", i, gap, least, most)
					}
				}
			})
		})
	}
}

func TestSettleUpdate(t *testing.T) {
	const key = "data/do/key"
	for _, mode := range []string{"applied", "retry", "superseded", "missing", "unchanged", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			base := storetest.New(time.Now)
			old, _, _ := base.PutIfAbsent(ctx, key, []byte("old"))
			body := []byte("ours")
			s := &lostResponse{Store: base, retry: mode == "retry", write: func(_ int, k string, got []byte, version string) {
				if k != key || string(got) != "ours" || version != old {
					t.Fatalf("wrong guarded write: %s %q %s", k, got, version)
				}
				switch mode {
				case "applied", "superseded":
					v, _, _ := base.PutIfMatch(ctx, key, got, version)
					if mode == "superseded" {
						base.PutIfMatch(ctx, key, []byte("next"), v)
					}
				case "missing":
					if err := base.DeleteImmutable(ctx, key); err != nil {
						t.Fatal(err)
					}
				case "canceled":
					cancel()
				}
			}}
			v, ok, err := store.PutIfSettled(ctx, s, key, body, old)
			if mode == "applied" || mode == "retry" {
				wantAttempts := 1
				if mode == "retry" {
					wantAttempts = 2
				}
				stored, version, getErr := base.Get(ctx, key)
				if !ok || err != nil || getErr != nil || v != version || string(stored) != "ours" || s.attempts != wantAttempts {
					t.Fatalf("applied: %q, %v, %v after %d attempts", v, ok, err, s.attempts)
				}
				return
			}
			if ok || !errors.Is(err, store.ErrOutcomeUnknown) || (mode == "canceled" && !errors.Is(err, context.Canceled)) {
				t.Fatalf("ambiguous: %v, %v", ok, err)
			}
			if errors.Is(err, store.ErrGuardLost) != (mode == "missing" || mode == "superseded") {
				t.Fatalf("wrong guard status: %v", err)
			}
			if mode == "unchanged" && s.attempts != 4 || mode != "unchanged" && s.attempts != 1 {
				t.Errorf("unexpected attempts: %d", s.attempts)
			}
		})
	}
}
