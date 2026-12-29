package actor

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestBudgetPressurePreservesEarlierWrites(t *testing.T) {
	for _, kind := range []string{"read", "mutation response", "mutation LTX"} {
		t.Run(kind, func(t *testing.T) {
			const limit = 64 << 10
			defs := fixture()
			started, release, executed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			p := &instrumented{Publisher: NewVolatile(4 << 20)}
			var writes atomic.Int32
			p.publish = func(ctx context.Context, base, _ Head) error {
				if !base.Pos.IsZero() && writes.Add(1) == 1 {
					close(started)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
					}
				}
				return nil
			}
			defs["test"].Methods["large"] = Method{ReadOnly: kind == "read", Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
				close(executed)
				if kind == "mutation LTX" {
					_, err := turn.SQL.ExecContext(ctx, "UPDATE counter SET n=randomblob(81920)")
					return &Response{}, err
				}
				if kind == "mutation response" {
					if _, err := turn.SQL.ExecContext(ctx, "UPDATE counter SET n=99"); err != nil {
						return nil, err
					}
				}
				// Fits by itself, but not alongside the blocked publication.
				return &Response{Payload: make([]byte, limit-128)}, nil
			}}
			added, add := make(chan struct{}, 4), defs["test"].Methods["add"]
			defs["test"].Methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
				defer func() { added <- struct{}{} }()
				return add.Handle(ctx, turn, req)
			}}
			m := manager(t, defs, p, Options{Admission: AdmissionOptions{MaxBytes: limit}})
			first := invokeAsync(t.Context(), m, request("add", "first"))
			await(t, started)
			await(t, added)
			// Waits behind the blocked publication, in a group of its own.
			queued := invokeAsync(t.Context(), m, request("add", "queued"))
			await(t, added)
			excess := invokeAsync(t.Context(), m, request("large", "second"))
			await(t, executed)
			close(release)
			if r := await(t, first); r.err != nil || string(r.response.GetPayload()) != "1" {
				t.Fatalf("budget pressure broke earlier publication: %+v", r)
			}
			if r := await(t, queued); r.err != nil || string(r.response.GetPayload()) != "2" {
				t.Fatalf("budget pressure lost a queued write: %+v", r)
			}
			if r := await(t, excess); !errors.Is(r.err, ErrOverloaded) || writes.Load() != 2 {
				t.Fatalf("expected only unpublished work rejected: %+v (%d writes)", r, writes.Load())
			}
			m.Close()
			restore := manager(t, defs, p, Options{})
			expect(t, restore, "get", "", "2")
			expect(t, restore, "add", "second", "3")
		})
	}
}

func TestActivationRespectsGlobalBudget(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(4 << 20)}
	var published atomic.Bool
	p.publish = func(context.Context, Head, Head) error {
		published.Store(true)
		return nil
	}
	m := manager(t, fixture(), p, Options{Admission: AdmissionOptions{MaxTotalBytes: 128}})
	if _, err := m.Invoke(t.Context(), request("get", "")); !errors.Is(err, ErrOverloaded) || published.Load() {
		t.Fatalf("oversized initial publication: err=%v published=%t", err, published.Load())
	}
	m.Close()
	if m.bytes != 0 {
		t.Fatalf("activation leaked %d bytes", m.bytes)
	}
}

func TestSustainedSpeculationDrainsForCheckpoint(t *testing.T) {
	const count = 36 // 72 MiB total, beyond the 64 MiB WAL safety ceiling
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var path string
	var turns, resets int
	entered := make([]chan struct{}, count)
	for i := range entered {
		entered[i] = make(chan struct{})
	}
	p := &instrumented{Publisher: NewVolatile(32 << 20), onAcquire: func(db string) { path = db }}
	p.publish = func(ctx context.Context, base, next Head) error {
		n := int(next.Pos.TXID - 1)
		// Keep at least one turn ahead of publication, except where four
		// 2 MiB inserts cross the 8 MiB high-water mark and force a drain.
		if !base.Pos.IsZero() && n < count && n%4 != 0 {
			select {
			case <-entered[n]:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	defs := fixture()
	defs["test"].Methods["insert"] = Method{Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
		stat, err := os.Stat(path + "-wal")
		if err != nil {
			return nil, err
		}
		if stat.Size() == 0 {
			resets++
		}
		close(entered[turns])
		turns++
		_, err = turn.SQL.ExecContext(ctx, "INSERT INTO counter VALUES(zeroblob(2097152))")
		return &Response{}, err
	}}
	defs["test"].Methods["count"] = Method{ReadOnly: true, Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
		var n int
		err := turn.SQL.QueryRowContext(ctx, "SELECT count(*) FROM counter WHERE length(n)=2097152").Scan(&n)
		return &Response{Payload: []byte(strconv.Itoa(n))}, err
	}}
	m := manager(t, defs, p, Options{Admission: AdmissionOptions{MaxWait: time.Minute}})
	calls := make([]<-chan result, count)
	for i := range calls {
		calls[i] = invokeAsync(ctx, m, request("insert", strconv.Itoa(i)))
	}
	for i, ch := range calls {
		if r := <-ch; r.err != nil {
			t.Fatalf("insert %d: %v", i, r.err)
		}
	}
	m.Close()
	if resets < 2 {
		t.Fatalf("expected multiple checkpoints, observed %d", resets)
	}
	expect(t, manager(t, defs, p, Options{Admission: AdmissionOptions{MaxWait: time.Minute}}), "count", "", strconv.Itoa(count))
}
