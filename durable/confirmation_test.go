package durable

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type delayedCommit struct {
	*storetest.Memory
	entered, resume chan struct{}
	once            *sync.Once // a later claim carries the same batches
}

type rejectedConfirmation struct {
	*storetest.Memory
	reject atomic.Bool
	acks   chan string // receives each .ack key after its PUT returns
}

func (s *rejectedConfirmation) PutIfAbsent(ctx context.Context, key string, data []byte) (string, bool, error) {
	if !strings.HasSuffix(key, ".ack") {
		return s.Memory.PutIfAbsent(ctx, key, data)
	}
	defer func() { s.acks <- key }()
	if s.reject.Load() {
		return "", false, store.ErrThrottled
	}
	return s.Memory.PutIfAbsent(ctx, key, data)
}

// Wait for the idle receipt of the current head, stored or not.
func (s *rejectedConfirmation) wait(t *testing.T, p *Publisher) {
	t.Helper()
	m, k := current(t, p)
	want := confirmationKey(m.Latest.key(k, m.Generation))
	timeout := time.After(10 * time.Second)
	for {
		select {
		case key := <-s.acks:
			if key == want {
				return
			}
		case <-timeout:
			t.Fatal("idle actor wrote no receipt")
		}
	}
}

func TestReceiptFailureDoesNotUndoPublication(t *testing.T) {
	st := &rejectedConfirmation{Memory: storetest.New(time.Now), acks: make(chan string, 16)}
	st.reject.Store(true)
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	p.idleConfirmDelay = time.Millisecond
	m := seeded(t, p, 1)
	expect(t, m, "one", "1")
	expect(t, m, "two", "2")
	st.wait(t, p)
	expect(t, m, "", "2")
	expect(t, m, "two", "2")
	at := Point{Time: time.Now()}
	rejectExport(t, p, at, time.Now())
	checkExport(t, p, Point{TXID: 3}, time.Now(), 2)
	checkExport(t, p, Point{}, time.Now(), 2)
	// The next write stores the lost time. The new head needs none for a
	// time before it started.
	expect(t, m, "three", "3")
	checkExport(t, p, at, time.Now(), 2)
	checkExport(t, p, Point{TXID: 3}, time.Now(), 2)
	checkExport(t, p, Point{}, time.Now(), 3)
	// A release stores the time of the head itself.
	m.Close()
	checkExport(t, p, Point{Time: time.Now()}, time.Now(), 3)
	m = manager(t, p, 1)
	expect(t, m, "", "3")
	expect(t, m, "two", "2")
	// So does the receipt of an idle head, once it can be written.
	st.reject.Store(false)
	expect(t, m, "four", "4")
	st.wait(t, p)
	checkExport(t, p, Point{Time: time.Now()}, time.Now(), 4)
}

func (d delayedCommit) PutIfMatch(ctx context.Context, key string, data []byte, v string) (string, bool, error) {
	if m, leader := leaderManifest(key, data); leader && m.Latest.Batch == 3 && m.Snapshot.Batch == 1 && m.Owner != (store.ID{}) {
		d.once.Do(func() {
			close(d.entered)
			<-d.resume
		})
	}
	return d.Memory.PutIfMatch(ctx, key, data, v)
}

func TestTimeProofAcrossDelayedCAS(t *testing.T) {
	ctx := t.Context()
	st := delayedCommit{storetest.New(time.Now), make(chan struct{}), make(chan struct{}), new(sync.Once)}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	m := seeded(t, p, 1)
	expect(t, m, "first", "1")
	// Both exports below ask for a time after the newest batch started, so
	// they need its stored time. Reopening the actor stores it.
	m.Close()
	m = manager(t, p, 1)
	expect(t, m, "", "1")
	first, k := current(t, p)
	resume := sync.OnceFunc(func() { close(st.resume) })
	defer resume()
	done := make(chan error, 1)
	go func() { _, err := invoke(t, m, "second"); done <- err }()
	select {
	case <-st.entered:
	case err := <-done:
		t.Fatal(err)
	}
	at := Point{Time: time.Now().UTC()}
	checkExport(t, p, at, time.Now(), 1)
	resume()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	m.Close()
	m = manager(t, p, 1)
	expect(t, m, "", "2")
	checkExport(t, p, at, time.Now(), 1)
	if err := compact(ctx, resident(t, p)); err != nil {
		t.Fatal(err)
	}
	cutoff := at.Time.Add(retention)
	if err := collectAll(ctx, p, cutoff); err != nil {
		t.Fatal(err)
	}
	checkExport(t, p, at, cutoff, 1)
	second, _ := current(t, p)
	confirmed := confirmedAt(t, p, second.Latest)
	// Model distinct clocks: allow for error at the writer AND collector.
	p.clockError = time.Second
	if err := collectAll(ctx, p, confirmed.Add(retention+time.Second)); err != nil {
		t.Fatal(err)
	}
	key := first.Snapshot.key(k, first.Generation)
	if _, _, err := st.Get(ctx, key); err != nil {
		t.Fatal("early deletion under skew", err)
	}
	m.Close() // the cleanup keeps one snapshot more for an owner
	if err := collectAll(ctx, p, confirmed.Add(retention+2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("superseded LTX remained", err)
	}
	checkExport(t, p, Point{Time: confirmed.Add(time.Second)}, confirmed.Add(2*time.Second), 2)
}

func TestFastReaderRetentionBoundary(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	p.ratio, p.clockError = 1, r2ClockError
	m := seeded(t, p, 1)
	expect(t, m, "one", "1")
	first, _ := current(t, p)
	expect(t, m, "two", "2")
	target := confirmedAt(t, p, first.Latest)
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	// The target includes the clock error, so it is after "two" started and
	// needs the stored time of "two".
	m.Close()
	fast := target.Add(retention + r2ClockError - 500*time.Millisecond)
	if err := collectAll(t.Context(), p, fast); err != nil {
		t.Fatal(err)
	}
	for name, at := range map[string]Point{"time": {Time: target}, "txid": {TXID: first.Latest.Head.Pos.TXID}} {
		t.Run(name, func(t *testing.T) {
			checkExport(t, p, at, fast, 1)
			checkExport(t, p, at, target.Add(retention+r2ClockError), 1)
			rejectExport(t, p, at, target.Add(retention+r2ClockError+time.Nanosecond))
		})
	}
}

func TestMissingTimeProofFailsClosed(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	p.ratio = 1
	m := seeded(t, p, 1)
	expect(t, m, "one", "1")
	first, k := current(t, p)
	expect(t, m, "two", "2")
	at := Point{Time: time.Now()}
	rejectExport(t, p, at, time.Now())
	// Forget the time observed in memory, as in a crash right after the CAS.
	s := resident(t, p)
	s.mu.Lock()
	s.confirmed = 0
	s.mu.Unlock()
	if err := compact(ctx, s); err != nil {
		t.Fatal(err)
	}
	m.Close()
	currentHead, _ := current(t, p)
	if currentHead.Snapshot.Batch != 3 || currentHead.Journal[len(currentHead.Journal)-1].Observed != 0 {
		t.Fatal("expected a compacted head without a time", currentHead)
	}
	key := confirmationKey(currentHead.Latest.key(k, first.Generation))
	for range 2 {
		rejectExport(t, p, at, time.Now())
		checkExport(t, p, Point{}, time.Now(), 2)
		if err := collectAll(ctx, p, time.Now().Add(retention+time.Hour)); err == nil {
			t.Fatal("collected with no evidence")
		}
		if _, _, err := mem.Get(ctx, first.Snapshot.key(k, first.Generation)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mem.PutIfAbsent(ctx, key, []byte(`{"observed_ns":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.DeleteImmutable(ctx, key); err != nil {
		t.Fatal(err)
	}
	// Restoration alone must not need time metadata. The new owner may
	// attest the head now, but must not backdate it.
	cold := manager(t, p, 1)
	expect(t, cold, "", "2")
	checkExport(t, p, at, time.Now(), 1)
	attested := Point{Time: time.Now()}
	checkExport(t, p, attested, time.Now(), 2)
	expect(t, cold, "three", "3")
	checkExport(t, p, at, time.Now(), 1)
	checkExport(t, p, attested, time.Now(), 2)
}

func TestAdaptiveIdleAckDelay(t *testing.T) {
	t.Run("steady_30s_skips_acks_until_idle", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			st := &rejectedConfirmation{Memory: storetest.New(time.Now), acks: make(chan string, 64)}
			p := node(t, st, 20*time.Second)
			p.idleConfirmDelay = 2 * time.Second
			m := seeded(t, p, 1)
			expect(t, m, "seed", "1")
			// Commit every 30s: after the initial warmup commit, adaptive delay
			// rises to 60s so no intermediate .ack PUTs fire between commits.
			for i := 1; i <= 10; i++ {
				time.Sleep(30 * time.Second)
				synctest.Wait()
				expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i+1))
			}
			// Wait just past the old fixed 2s delay: no .ack for the latest head yet.
			time.Sleep(5 * time.Second)
			synctest.Wait()
			latest, k := current(t, p)
			wantKey := confirmationKey(latest.Latest.key(k, latest.Generation))
			if _, _, err := st.Get(t.Context(), wantKey); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("expected no .ack after 5s on steady 30s cadence, got err=%v", err)
			}
			// Count acks emitted during steady state: at most 1 (from the first commit before ewmaGap was known).
			steadyAcks := len(st.acks)
			if steadyAcks > 1 {
				t.Fatalf("expected <=1 warmup .ack during steady 30s cadence, got %d", steadyAcks)
			}
			// Once idle past the 60s max cap, the final .ack is written.
			time.Sleep(56 * time.Second)
			synctest.Wait()
			if _, _, err := st.Get(t.Context(), wantKey); err != nil {
				t.Fatalf("expected .ack once idle past 60s cap: %v", err)
			}
			m.Close()
		})
	})

	t.Run("long_gaps_confirm_at_once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			st := &rejectedConfirmation{Memory: storetest.New(time.Now), acks: make(chan string, 64)}
			p := node(t, st, 20*time.Second)
			p.idleConfirmDelay = 2 * time.Second
			m := seeded(t, p, 1)
			defer m.Close()
			for i := 1; i <= 5; i++ {
				expect(t, m, strconv.Itoa(i), strconv.Itoa(i))
				acks := len(st.acks)
				time.Sleep(3 * time.Second)
				synctest.Wait()
				if len(st.acks) != acks+1 {
					t.Fatalf("save %d is not confirmed after 3s", i)
				}
				time.Sleep(2 * time.Minute)
			}
		})
	})

	t.Run("bursty_100ms_confirms_at_base_2s", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			st := &rejectedConfirmation{Memory: storetest.New(time.Now), acks: make(chan string, 64)}
			p := node(t, st, 20*time.Second)
			p.idleConfirmDelay = 2 * time.Second
			m := seeded(t, p, 1)
			for i := 1; i <= 6; i++ {
				expect(t, m, "b"+strconv.Itoa(i), strconv.Itoa(i))
				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
			}
			time.Sleep(2100 * time.Millisecond)
			synctest.Wait()
			latest, k := current(t, p)
			wantKey := confirmationKey(latest.Latest.key(k, latest.Generation))
			if _, _, err := st.Get(t.Context(), wantKey); err != nil {
				t.Fatalf("expected .ack ~2s after burst ended: %v", err)
			}
			m.Close()
		})
	})
}
