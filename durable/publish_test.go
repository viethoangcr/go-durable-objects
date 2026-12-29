package durable

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// write holds the arguments of one Publish call.
type write struct {
	base, next actor.Head
	data       []byte
}

// nextWrite encodes the write after base of a one-page database.
func nextWrite(tb testing.TB, tr *ltxlog.Tracker, base actor.Head) write {
	tb.Helper()
	page := bytes.Repeat([]byte{byte(tr.Pos().TXID)}, ltxlog.PageSize)
	var b bytes.Buffer
	if err := tr.Encode(&b, 1, map[uint32][]byte{1: page}); err != nil {
		tb.Fatal(err)
	}
	next := base
	next.Pos = tr.Pos()
	return write{base, next, b.Bytes()}
}

// Each case is refused by one check only, so it fails if that check is lost.
func TestPublishRefusesUnsafeWrite(t *testing.T) {
	type fixture struct {
		*testing.T
		actor.Session
		p      *Publisher
		faults *storetest.FaultStore
	}
	publish := func(f fixture, w write) error { return f.Publish(f.Context(), w.base, w.next, w.data) }
	for _, tc := range []struct {
		name     string
		released bool // the write before this one was the final one
		try      func(f fixture, w write) error
	}{
		{"base is not the published head", false, func(f fixture, w write) error {
			w.base.Alarm, w.next.Alarm = "unpublished", "unpublished" // would commit an alarm without a hint
			return publish(f, w)
		}},
		{"schema goes back", false, func(f fixture, w write) error {
			w.next.Schema--
			return publish(f, w)
		}},
		{"schema is newer than this node", false, func(f fixture, w write) error {
			w.next.Schema += 2
			return publish(f, w)
		}},
		{"alarm hint is for another actor", false, func(f fixture, w write) error {
			other, err := store.NewActorKey("v1/", testKey.Namespace, "other")
			if err != nil {
				f.Fatal(err)
			}
			m, _ := current(f.T, f.p)
			w.next.Alarm = other.Hint(1, m.Generation, store.NewID())
			return publish(f, w)
		}},
		{"ownership is released", true, publish},
		{"lease ends during the upload", false, func(f fixture, w write) error {
			f.p.enableInline = false
			f.faults.Decide = func(op, key string) storetest.Verdict {
				if op == "put_absent" && strings.HasSuffix(key, ".ltx") {
					ended := time.Now()
					f.p.lease.until.Store(&ended)
				}
				return storetest.Apply
			}
			return publish(f, w)
		}},
		{"commit failed before", false, func(f fixture, w write) error {
			f.faults.Decide = func(op, key string) storetest.Verdict {
				if op == "put_match" && strings.HasSuffix(key, "/leader.json") {
					return storetest.FailBefore
				}
				return storetest.Apply
			}
			if err := publish(f, w); err == nil || errors.Is(err, ErrFenced) {
				f.Fatal("commit did not fail:", err)
			}
			// The compaction image holds the lost write, so the session must end.
			return f.Session.(actor.LocalValidator).ValidateLocal(w.base)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			faults := &storetest.FaultStore{Memory: storetest.New(time.Now)}
			p := node(t, faults, 20*time.Second)
			s, base, err := p.Acquire(ctx, testKey, dbPath(t), 2)
			if err != nil {
				t.Fatal(err)
			}
			var tr ltxlog.Tracker
			first := nextWrite(t, &tr, actor.Head{Schema: 1})
			commit := s.Publish
			if tc.released {
				commit = s.(actor.FinalPublisher).PublishAndRelease
			}
			if err := commit(ctx, base, first.next, first.data); err != nil {
				t.Fatal(err)
			}
			before, k := current(t, p)
			if err := tc.try(fixture{t, s, p, faults}, nextWrite(t, &tr, first.next)); !errors.Is(err, ErrFenced) {
				t.Errorf("got error %v, want %v", err, ErrFenced)
			}
			faults.Decide = nil
			if after, _, err := p.read(ctx, k); err != nil || !manifestsEqual(before, after) {
				t.Errorf("a refused write changed the manifest: %+v, %v", after.Latest, err)
			}
		})
	}
}

// A delta up to the inline limit costs one PUT; a larger one costs two.
func TestInlineLimit(t *testing.T) {
	ctx := t.Context()
	p := node(t, storetest.New(time.Now), 20*time.Second)
	s, base, err := p.Acquire(ctx, testKey, dbPath(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	var tr ltxlog.Tracker
	random := rand.NewChaCha8([32]byte{}) // does not compress
	for i, tc := range []struct {
		pages  uint32
		inline bool
	}{{1, false}, {5, true}, {6, false}} { // the first batch is always an object
		pages := map[uint32][]byte{}
		for n := range tc.pages {
			page := make([]byte, ltxlog.PageSize)
			random.Read(page)
			pages[n+1] = page
		}
		var b bytes.Buffer
		if err := tr.Encode(&b, tc.pages, pages); err != nil {
			t.Fatal(err)
		}
		next := actor.Head{Pos: tr.Pos()}
		if err := s.Publish(ctx, base, next, b.Bytes()); err != nil {
			t.Fatal(i, err)
		}
		base = next
		m, _ := current(t, p)
		if got := m.Journal[len(m.Journal)-1].Inline; got != tc.inline {
			t.Errorf("batch of %d bytes: inline = %v, want %v", b.Len(), got, tc.inline)
		}
	}
}

// BenchmarkPublish commits small inline deltas to one actor, including the
// segment seals and snapshots that a growing history needs.
func BenchmarkPublish(b *testing.B) {
	ctx := b.Context()
	mem := storetest.New(time.Now)
	p, err := start(ctx, mem, mem, "v1/", 20*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	p.ratio = 1 // keep the image that snapshots need
	s, base, err := p.Acquire(ctx, testKey, b.TempDir()+"/db", 1)
	if err != nil {
		b.Fatal(err)
	}
	var tr ltxlog.Tracker
	writes := make([]write, b.N)
	for i := range writes {
		writes[i] = nextWrite(b, &tr, base)
		base = writes[i].next
	}
	b.ReportAllocs()
	b.ResetTimer()
	for _, w := range writes {
		if err := s.Publish(ctx, w.base, w.next, w.data); err != nil {
			b.Fatal(err)
		}
	}
}
