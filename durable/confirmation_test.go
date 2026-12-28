package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type delayedCommit struct {
	*storetest.Memory
	entered, resume chan struct{}
}

type rejectedConfirmation struct {
	*storetest.Memory
	reject bool
}

func (s *rejectedConfirmation) PutIfAbsent(ctx context.Context, key string, data []byte) (string, bool, error) {
	if strings.HasSuffix(key, ".ack") && s.reject {
		return "", false, store.ErrThrottled
	}
	return s.Memory.PutIfAbsent(ctx, key, data)
}

func TestReceiptFailureDoesNotUndoPublication(t *testing.T) {
	st := &rejectedConfirmation{Memory: storetest.New(time.Now)}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	m := manager(t, p, 1)
	expect(t, m, "one", "1")
	st.reject = true
	expect(t, m, "two", "2")
	expect(t, m, "", "2")
	at := Point{Time: time.Now()}
	rejectExport(t, p, at, time.Now())
	m.Close()
	m = manager(t, p, 1)
	expect(t, m, "", "2")
	expect(t, m, "two", "2")
	rejectExport(t, p, at, time.Now())
	st.reject = false
	expect(t, m, "three", "3")
	checkExport(t, p, at, time.Now(), 1)
	checkExport(t, p, Point{TXID: 3}, time.Now(), 2)
	checkExport(t, p, Point{}, time.Now(), 3)
}

func (d delayedCommit) PutIfMatch(ctx context.Context, key string, data []byte, v string) (string, bool, error) {
	var m manifest
	if strings.HasSuffix(key, "/leader.json") && json.Unmarshal(data, &m) == nil && m.Latest.Batch == 3 && m.Snapshot.Batch == 1 && m.Owner != (store.ID{}) {
		close(d.entered)
		<-d.resume
	}
	return d.Memory.PutIfMatch(ctx, key, data, v)
}

func TestTimeProofAcrossDelayedCAS(t *testing.T) {
	ctx := t.Context()
	st := delayedCommit{storetest.New(time.Now), make(chan struct{}), make(chan struct{})}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	m := manager(t, p, 1)
	expect(t, m, "first", "1")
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
	checkExport(t, p, at, time.Now(), 1)
	if err := compact(ctx, resident(t, p)); err != nil {
		t.Fatal(err)
	}
	cutoff := at.Time.Add(retention)
	if err := p.collect(ctx, cutoff); err != nil {
		t.Fatal(err)
	}
	checkExport(t, p, at, cutoff, 1)
	second, _ := current(t, p)
	confirmed := confirmedAt(t, p, second.Latest)
	// Model distinct clocks: allow for error at the writer AND collector.
	p.clockError = time.Second
	if err := p.collect(ctx, confirmed.Add(retention+time.Second)); err != nil {
		t.Fatal(err)
	}
	key := first.Latest.key(k, first.Generation)
	if _, _, err := st.Get(ctx, key); err != nil {
		t.Fatal("early deletion under skew", err)
	}
	if err := p.collect(ctx, confirmed.Add(retention+2*time.Second)); err != nil {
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
	m := manager(t, p, 1)
	expect(t, m, "one", "1")
	first, _ := current(t, p)
	target := confirmedAt(t, p, first.Latest)
	expect(t, m, "two", "2")
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	fast := target.Add(retention + r2ClockError - 500*time.Millisecond)
	if err := p.collect(t.Context(), fast); err != nil {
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
	m := manager(t, p, 1)
	expect(t, m, "one", "1")
	first, k := current(t, p)
	expect(t, m, "two", "2")
	if err := compact(ctx, resident(t, p)); err != nil {
		t.Fatal(err)
	}
	m.Close()
	currentHead, _ := current(t, p)
	key := confirmationKey(currentHead.Latest.key(k, first.Generation))
	if err := mem.DeleteImmutable(ctx, key); err != nil {
		t.Fatal(err)
	}
	at := Point{Time: time.Now()}
	for range 2 {
		rejectExport(t, p, at, time.Now())
		checkExport(t, p, Point{}, time.Now(), 2)
		if err := p.collect(ctx, time.Now().Add(retention+time.Hour)); err == nil {
			t.Fatal("collected with no evidence")
		}
		if _, _, err := mem.Get(ctx, first.Latest.key(k, first.Generation)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mem.PutIfAbsent(ctx, key, []byte(`{"observed_ns":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.DeleteImmutable(ctx, key); err != nil {
		t.Fatal(err)
	}
	// Restoration alone must not need time metadata. The next mutation
	// may attest the head now, but must not backdate it.
	cold := manager(t, p, 1)
	expect(t, cold, "", "2")
	rejectExport(t, p, at, time.Now())
	expect(t, cold, "three", "3")
	checkExport(t, p, at, time.Now(), 1)
}
