package durable

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func TestFirstReadAllowsRollback(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	for _, state := range []string{"fresh", "recreated"} {
		canary := manager(t, p, 2)
		expect(t, canary, "", "0")
		canary.Close()
		m, _ := current(t, p)
		if m.Latest.Head.Schema != 0 {
			t.Fatalf("%s read persisted schema %d", state, m.Latest.Head.Schema)
		}
		old := manager(t, p, 1)
		expect(t, old, "", "0")
		expect(t, old, "first", "1")
		old.Close()
		if err := p.DeleteAll(t.Context(), testKey, m.Generation.String()); err != nil {
			t.Fatal(err)
		}
	}
}

type cancelRestore struct {
	store.Store
	cancel context.CancelFunc
}

func (s cancelRestore) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, ".ltx") {
		s.cancel()
	}
	return s.Store.Get(ctx, key)
}

func TestCanceledRestoreReleasesOwnership(t *testing.T) {
	mem := storetest.New(time.Now)
	peer := node(t, mem, 20*time.Second)
	m := manager(t, peer, 1)
	expect(t, m, "one", "1")
	m.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := node(t, cancelRestore{mem, cancel}, 20*time.Second)
	if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	expect(t, manager(t, peer, 1), "", "1")
}

type uncertain struct {
	store.Store
	lose      atomic.Bool
	failReads atomic.Int32
	offline   atomic.Bool
}

func (s *uncertain) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, "leader.json") && (s.offline.Load() || s.failReads.Add(-1) >= 0) {
		return nil, "", errors.New("read outage")
	}
	return s.Store.Get(ctx, key)
}

func (s *uncertain) PutIfMatch(ctx context.Context, key string, data []byte, v string) (string, bool, error) {
	if strings.HasSuffix(key, "leader.json") && s.offline.Load() {
		return "", false, store.ErrThrottled
	}
	next, ok, err := s.Store.PutIfMatch(ctx, key, data, v)
	if m, leader := leaderManifest(key, data); ok && leader && m.Latest.Batch == 2 && s.lose.Swap(false) {
		s.failReads.Store(2)
		return "", false, store.ErrOutcomeUnknown
	}
	return next, ok, err
}

func TestUnknownCommitReleasedWithoutDroppingHead(t *testing.T) {
	mem := storetest.New(time.Now)
	fault := &uncertain{Store: mem}
	fault.lose.Store(true)
	p := node(t, fault, 20*time.Second)
	if _, err := invoke(t, seeded(t, p, 1), "one"); !errors.Is(err, actor.ErrUnavailable) {
		t.Fatal("expected an unknown outcome", err)
	}
	peer := manager(t, node(t, mem, 20*time.Second), 1)
	expect(t, peer, "", "1")
	expect(t, peer, "one", "1")
	expect(t, peer, "two", "2")
}

func TestCloseAfterLostFinalReply(t *testing.T) {
	for _, test := range []struct {
		name          string
		failReads     int
		closeRequests int
	}{
		{"proven committed", 1, 0},
		{"unknown", 2, 3}, // stale CAS, read, ownerless CAS
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			mem := storetest.New(time.Now)
			lose, failReads, requests := false, 0, 0
			p := node(t, &storetest.FaultStore{Memory: mem, Decide: func(op, key string) storetest.Verdict {
				if !strings.HasSuffix(key, "/leader.json") {
					return storetest.Apply
				}
				requests++
				if op == "put_match" && lose {
					lose, failReads = false, test.failReads
					return storetest.Unknown
				}
				if op == "get" && failReads > 0 {
					failReads--
					return storetest.FailBefore
				}
				return storetest.Apply
			}}, 20*time.Second)
			s, base, err := p.Acquire(ctx, testKey, dbPath(t), 1)
			if err != nil {
				t.Fatal(err)
			}
			data, head := snapshot(t, 1)
			lose = true
			err = s.(actor.FinalPublisher).PublishAndRelease(ctx, base, head, data)
			if proven := test.closeRequests == 0; proven != (err == nil) {
				t.Fatal(err)
			}
			requests = 0
			if err := s.Close(ctx); err != nil || requests != test.closeRequests {
				t.Fatalf("close: %d manifest requests, want %d: %v", requests, test.closeRequests, err)
			}
			// Both the same boot and a peer can claim at once and see the batch.
			for _, next := range []*Publisher{p, node(t, mem, 20*time.Second)} {
				s, got, err := next.Acquire(ctx, testKey, dbPath(t), 1)
				if err != nil || got != head {
					t.Fatal(got, err)
				}
				if err := s.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestReleaseRecoversAfterDataOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		fault := &uncertain{Store: mem}
		p, peer := node(t, fault, 20*time.Second), node(t, mem, 20*time.Second)
		ctx := t.Context()
		s, _, err := p.Acquire(ctx, testKey, dbPath(t), 1)
		if err != nil {
			t.Fatal(err)
		}
		fault.offline.Store(true)
		if err := s.Close(ctx); err == nil {
			t.Fatal("expected failed release")
		}
		time.Sleep(time.Minute)
		fault.offline.Store(false)
		time.Sleep(30 * time.Second)
		if _, _, err := peer.Acquire(ctx, testKey, dbPath(t), 1); err != nil {
			t.Fatal("renewing owner stranded actor", err)
		}
	})
}

func TestDelayedCleanupCannotReleaseSameBootSuccessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fault := &uncertain{Store: storetest.New(time.Now)}
		p := node(t, fault, 20*time.Second)
		ctx := t.Context()
		old, _, err := p.Acquire(ctx, testKey, dbPath(t), 1)
		if err != nil {
			t.Fatal(err)
		}
		fault.offline.Store(true)
		if err := old.Close(ctx); err == nil {
			t.Fatal("expected failed release")
		}
		fault.offline.Store(false)
		next, head, err := p.Acquire(ctx, testKey, dbPath(t), 1)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		if err := next.Validate(ctx, head); err != nil || len(p.releases) != 0 {
			t.Fatalf("stale cleanup: %v, pending=%d", err, len(p.releases))
		}
	})
}

func TestRejectUnrestorableDelta(t *testing.T) {
	ctx := t.Context()
	p := node(t, storetest.New(time.Now), 20*time.Second)
	s, base, err := p.Acquire(ctx, testKey, dbPath(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	first, head := snapshot(t, 1)
	if err := s.Publish(ctx, base, head, first); err != nil {
		t.Fatal(err)
	}
	for _, commit := range []uint32{2, 1} {
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
		s, base, err = p.Acquire(ctx, testKey, dbPath(t), 1)
		if err != nil || base != head {
			t.Fatalf("unexpected restore: %+v %v", base, err)
		}
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, PageSize: ltxlog.PageSize,
			Commit: commit, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: base.Pos.PostApplyChecksum}); err != nil {
			t.Fatal(err)
		}
		page := bytes.Repeat([]byte{2}, ltxlog.PageSize)
		if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, page); err != nil {
			t.Fatal(err)
		}
		sum := ltx.ChecksumPage(1, page)
		if commit == 1 {
			sum ^= 1 // Valid file checksum, wrong resulting database checksum.
		}
		enc.SetPostApplyChecksum(sum)
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		next := actor.Head{Pos: enc.PostApplyPos()}
		if err := s.Publish(ctx, base, next, buf.Bytes()); err == nil {
			t.Fatalf("accepted unrestorable delta with commit=%d", commit)
		}
		if m, _ := current(t, p); m.Latest.Head != head {
			t.Fatal("changed durable head")
		}
	}
}

// A manifest whose journal and segments do not reach back to the snapshot must
// fail to restore: skipping the missing batches would lose committed writes.
func TestRestoreRejectsJournalGap(t *testing.T) {
	for name, drop := range map[string]func(*manifest){
		"first entries": func(m *manifest) { m.Journal = m.Journal[len(m.Journal)-2:] },
		"whole journal": func(m *manifest) { m.Journal = nil },
	} {
		t.Run(name, func(t *testing.T) {
			mem := storetest.New(time.Now)
			p := node(t, mem, 20*time.Second)
			m := manager(t, p, 1)
			for i := range 5 {
				expect(t, m, strconv.Itoa(i), strconv.Itoa(i+1))
			}
			m.Close()
			leader, k := current(t, p)
			if leader.PrevSeg != nil || len(leader.Journal) < 4 || leader.Snapshot.Batch != 1 {
				t.Fatalf("unexpected history: %+v", leader)
			}
			_, version, err := mem.Get(t.Context(), k.Leader())
			if err != nil {
				t.Fatal(err)
			}
			drop(&leader)
			body, err := encodeManifest(leader)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok, err := mem.PutIfMatch(t.Context(), k.Leader(), body, version); err != nil || !ok {
				t.Fatal(ok, err)
			}
			_, _, err = p.Acquire(t.Context(), testKey, dbPath(t), 1)
			if err == nil || !strings.Contains(err.Error(), "gap in journal recovery chain") {
				t.Fatalf("got error %v, want a gap", err)
			}
		})
	}
}

// Decoding checks the hash chain inside the journal and inside a segment. Only
// restore can check it where they meet each other and the snapshot.
func TestRestoreRejectsBrokenChain(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		before, after                 int // writes around a compaction
		want                          string
		dropSnapshotBatch, compaction bool
	}{
		{name: "journal to first batch", before: 5, dropSnapshotBatch: true, want: "snapshot parent hash mismatch"},
		{name: "journal to snapshot", before: 5, compaction: true, after: 3, want: "snapshot source hash mismatch"},
		{name: "journal to segment", before: maxJournalEntries + 5, want: "broken journal parent hash chain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mem := storetest.New(time.Now)
			p := node(t, mem, 20*time.Second)
			p.ratio = 1 // keep the image that compaction needs
			m := manager(t, p, 1)
			n := 0
			write := func(count int) {
				for range count {
					n++
					expect(t, m, strconv.Itoa(n), strconv.Itoa(n))
				}
			}
			write(tc.before)
			if tc.compaction {
				if err := compact(ctx, resident(t, p)); err != nil {
					t.Fatal(err)
				}
			}
			write(tc.after)
			m.Close()
			leader, k := current(t, p)
			if tc.dropSnapshotBatch || tc.compaction {
				for leader.Journal[0].Ref.Batch <= leader.Snapshot.Batch {
					leader.Journal = leader.Journal[1:]
				}
			}
			if len(leader.Journal) == 0 || (leader.PrevSeg != nil) != (tc.before > maxJournalEntries) {
				t.Fatalf("unexpected history: %+v", leader)
			}
			// Break the first link, and hash the later ones again to match.
			parent := strings.Repeat("0", 64)
			for i := range leader.Journal {
				leader.Journal[i].Ref.ParentHash = parent
				body, err := json.Marshal(leader.Journal[i].Ref)
				if err != nil {
					t.Fatal(err)
				}
				parent = digest(body)
			}
			leader.Latest = leader.Journal[len(leader.Journal)-1].Ref
			_, version, err := mem.Get(ctx, k.Leader())
			if err != nil {
				t.Fatal(err)
			}
			body, err := encodeManifest(leader)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decodeManifest(body); err != nil {
				t.Fatal("decoding must not see the broken link:", err)
			}
			if _, ok, err := mem.PutIfMatch(ctx, k.Leader(), body, version); err != nil || !ok {
				t.Fatal(ok, err)
			}
			_, _, err = p.Acquire(ctx, testKey, dbPath(t), 1)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got error %v, want %q", err, tc.want)
			}
		})
	}
}

// A cold start must read every batch after the snapshot back from the journal
// and its segments, up to the longest tail the runtime allows.
func TestRestoreThroughSegments(t *testing.T) {
	for _, tc := range []struct {
		name        string
		writes      int
		inline      bool
		minSegments int
		maxSegments int
	}{
		{"journal only", 5, true, 0, 0},
		{"one segment", maxJournalEntries + 5, true, 1, 1},
		{"one segment, external", maxJournalEntries + 5, false, 1, 1},
		{"several segments", 4 * maxJournalEntries, true, 3, maxTailBatches},
		{"several segments, external", 4 * maxJournalEntries, false, 3, maxTailBatches},
		{"full tail", maxTailBatches, true, 60, maxTailBatches},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			p := node(t, storetest.New(time.Now), 20*time.Second)
			p.enableInline = tc.inline
			p.ratio = 1 // a full tail must be compacted before a replay
			m := seeded(t, p, 1)
			for i := 1; i <= tc.writes; i++ {
				expect(t, m, strconv.Itoa(i), strconv.Itoa(i))
			}
			m.Close()
			leader, k := current(t, p)
			segments := 0
			for ptr := leader.PrevSeg; ptr != nil; segments++ {
				seg, err := p.readSegment(ctx, k, leader.Generation, *ptr)
				if err != nil {
					t.Fatal(err)
				}
				ptr = seg.Index.PrevSeg
			}
			if leader.Snapshot.Batch != 1 || leader.Latest.Batch != uint64(tc.writes)+1 || segments < tc.minSegments || segments > tc.maxSegments {
				t.Fatalf("snapshot %d, latest %d, %d segments", leader.Snapshot.Batch, leader.Latest.Batch, segments)
			}
			cold := manager(t, p, 1)
			expect(t, cold, "", strconv.Itoa(tc.writes))
			// Every batch left its idempotency record.
			for i := 1; i <= tc.writes; i++ {
				expect(t, cold, strconv.Itoa(i), strconv.Itoa(i))
			}
			if after, _ := current(t, p); after.Latest != leader.Latest {
				t.Fatal("a replay wrote a batch")
			}
		})
	}
}
