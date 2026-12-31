package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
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

func resident(t *testing.T, p *Publisher) *session {
	t.Helper()
	_, k := current(t, p)
	v, ok := p.active.Load(k)
	if !ok {
		t.Fatal("missing session")
	}
	return v.(*session)
}

func compact(ctx context.Context, s *session) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compact(ctx, true)
}

func confirmedAt(t *testing.T, p *Publisher, r reference) time.Time {
	t.Helper()
	ctx := t.Context()
	m, k := current(t, p)
	for {
		entries, err := p.collectEntries(ctx, k, m)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.Ref == r && e.Observed != 0 {
				return time.Unix(0, e.Observed).Add(p.clockError)
			}
		}
		if m.Snapshot.Batch == 1 {
			t.Fatal("no recorded time for batch", r.Batch)
		}
		link, err := p.previous(ctx, k, m.Generation, m.Snapshot)
		if err != nil {
			t.Fatal(err)
		}
		if link.Source == r {
			at, err := p.confirmedByLink(ctx, k, m.Generation, m, link)
			if err != nil {
				t.Fatal(err)
			}
			return at
		}
		m.Latest, m.Snapshot = link.Source, link.Previous
	}
}

func checkExport(t *testing.T, p *Publisher, at Point, now time.Time, want int) {
	t.Helper()
	path := dbPath(t)
	head, err := p.export(t.Context(), testKey, at, path, now)
	if err != nil || int(head.Pos.TXID) != want+1 {
		t.Fatalf("export %v: %v %v, want %d", at, head, err, want)
	}
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count, requests int
	if err := db.QueryRow("SELECT n, (SELECT count(*) FROM _do_requests WHERE key<>?) FROM t", baselineKey).Scan(&count, &requests); err != nil || count != want || requests != want {
		t.Fatalf("ledger %d/%d, want %d: %v", count, requests, want, err)
	}
	if _, err := p.export(t.Context(), testKey, at, path, now); !errors.Is(err, os.ErrExist) {
		t.Fatal("overwrote existing file", err)
	}
}

func rejectExport(t *testing.T, p *Publisher, at Point, now time.Time) {
	t.Helper()
	path := dbPath(t)
	if _, err := p.export(t.Context(), testKey, at, path, now); err == nil {
		t.Fatal("unexpected export", at)
	}
	if files, err := os.ReadDir(filepath.Dir(path)); err != nil || len(files) != 0 {
		t.Fatal("partial output", files, err)
	}
}

func TestRetentionLedger(t *testing.T) {
	for _, inline := range []bool{true, false} {
		t.Run("inline="+strconv.FormatBool(inline), func(t *testing.T) {
			checkRetentionLedger(t, inline)
		})
	}
}

func checkRetentionLedger(t *testing.T, inline bool) {
	ctx := t.Context()
	mem := storetest.New(func() time.Time { return time.Unix(1, 0) })
	p := node(t, mem, 20*time.Second)
	p.ratio = 1
	p.enableInline = inline
	m := seeded(t, p, 1)
	early := time.Now().Add(-time.Second)
	var first reference
	var points []reference
	// The window will begin between answers 3 and 4, with snapshot 2
	// and delta 3 both older than the cutoff.
	for i := 1; i <= 7; i++ {
		if i == 5 {
			m.Close()
			m = manager(t, p, 2)
		}
		n := strconv.Itoa(i)
		expect(t, m, n, n)
		r, _ := current(t, p)
		points = append(points, r.Latest)
		if i == 1 {
			first = r.Snapshot
		}
		if i == 2 || i == 5 || i == 6 {
			if err := compact(ctx, resident(t, p)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Selecting the newest batch by time needs its stored time. A release
	// stores it.
	m.Close()
	m = manager(t, p, 2)
	expect(t, m, "", "7")
	before, k := current(t, p)
	for i, r := range points {
		checkExport(t, p, Point{TXID: r.Head.Pos.TXID}, time.Now(), i+1)
		checkExport(t, p, Point{Time: confirmedAt(t, p, r)}, time.Now(), i+1)
	}
	rejectExport(t, p, Point{Time: early}, time.Now())
	rejectExport(t, p, Point{Time: time.Now().Add(time.Hour)}, time.Now())
	rejectExport(t, p, Point{TXID: 99}, time.Now())
	if after, _ := current(t, p); !manifestsEqual(after, before) {
		t.Fatal("export mutated actor")
	}
	cutoff := confirmedAt(t, p, points[2]).Add(time.Nanosecond)
	now := cutoff.Add(retention)
	superseded := []string{first.key(k, before.Generation)}
	if !inline {
		superseded = append(superseded, points[1].key(k, before.Generation))
	}
	for _, key := range superseded {
		if _, _, err := mem.Get(ctx, key); err != nil {
			t.Fatal("missing before collection", key, err)
		}
	}
	if err := p.collect(ctx, now); err != nil {
		t.Fatal(err)
	}
	for _, key := range superseded {
		if _, _, err := mem.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("superseded object not collected", key, err)
		}
	}
	rejectExport(t, p, Point{Time: cutoff.Add(-1)}, now)
	rejectExport(t, p, Point{TXID: points[0].Head.Pos.TXID}, now)
	checkExport(t, p, Point{Time: cutoff}, now, 3)
	for i := 3; i < len(points); i++ {
		checkExport(t, p, Point{TXID: points[i].Head.Pos.TXID}, now, i+1)
	}
	now = now.Add(24 * time.Hour)
	if err := p.collect(ctx, now); err != nil {
		t.Fatal(err)
	}
	checkExport(t, p, Point{Time: now.Add(-time.Hour)}, now, 7)
	if !resident(t, p).committed(ctx, points[0]) {
		t.Fatal("lost original commit proof")
	}
	m.Close()
	cold := manager(t, p, 2)
	expect(t, cold, "", "7")
	for i := 1; i <= 7; i++ {
		expect(t, cold, strconv.Itoa(i), strconv.Itoa(i))
	}
	if after, _ := current(t, p); after.Latest.Head.Schema != 2 {
		t.Fatal("lost effective schema")
	}
}

func TestIdleSmallTailAndLateUpload(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(func() time.Time { return time.Unix(1, 0) })
	p := node(t, mem, 20*time.Second)
	p.ratio = 1
	m := seeded(t, p, 1)
	expect(t, m, "only", "1")
	before, k := current(t, p)
	if before.Latest.Size >= 128<<10 {
		t.Fatal("expected small tail")
	}
	pending := k.Log(before.Generation, before.Epoch, 3, store.NewID())
	if _, ok, err := mem.PutIfAbsent(ctx, pending, []byte("unconfirmed")); err != nil || !ok {
		t.Fatal(err)
	}
	now := time.Now().Add(30 * 24 * time.Hour)
	if err := p.collect(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mem.Get(ctx, pending); err != nil {
		t.Fatal("collected a potentially publishable operation", err)
	}
	m.Close()
	checkExport(t, p, Point{Time: now.Add(-retention)}, now, 1)
	cold := manager(t, p, 1)
	expect(t, cold, "", "1")
	if err := p.collect(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mem.Get(ctx, pending); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("unreachable prior epoch suffix survived", err)
	}
	expect(t, cold, "only", "1")
}

func TestTailBoundForcesSnapshot(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	p.ratio = 4
	ss, base, err := p.Acquire(ctx, testKey, dbPath(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	var tr ltxlog.Tracker
	page := make([]byte, ltxlog.PageSize)
	for i := range 514 {
		page[0] = byte(i)
		var b bytes.Buffer
		if err := tr.Encode(&b, 1, map[uint32][]byte{1: page}); err != nil {
			t.Fatal(err)
		}
		next := actor.Head{Pos: tr.Pos()}
		if err := ss.Publish(ctx, base, next, b.Bytes()); err != nil {
			t.Fatal(i, err)
		}
		base = next
	}
	if err := ss.Close(ctx); err != nil {
		t.Fatal(err)
	}
	m, k := current(t, p)
	if m.Snapshot.Batch != 513 || m.Latest.Batch != 514 {
		t.Fatal(m)
	}
	if _, err := p.previous(ctx, k, m.Generation, m.Snapshot); err != nil {
		t.Fatal(err)
	}
	// Activation must not walk the pre-snapshot chain.
	items, err := mem.List(ctx, k.DataPrefix(m.Generation))
	if err != nil {
		t.Fatal(err)
	}
	segments := 0
	for _, item := range items {
		if d, ok := store.ParseDataKey(item.Key); ok && d.Segment {
			segments++
			if err := mem.DeleteImmutable(ctx, item.Key); err != nil {
				t.Fatal(err)
			}
		}
	}
	if segments == 0 || m.PrevSeg == nil || m.PrevSeg.MaxBatch >= m.Snapshot.Batch {
		t.Fatal("expected only pre-snapshot segments", segments, m.PrevSeg)
	}
	cold, head, err := p.Acquire(ctx, testKey, dbPath(t), 0)
	if err != nil || head != base {
		t.Fatal(head, err)
	}
	cold.Close(ctx)
}

func TestCompactionDue(t *testing.T) {
	const mib = 1 << 20
	for _, tc := range []struct {
		name     string
		ratio    float64
		tail     uint64 // batches after the snapshot
		objects  int
		snapshot int64
		logs     int64
		want     bool
	}{
		{"below every limit", 1, 1, 31, 0, mib - 1, false},
		{"objects", 1, 1, 32, 0, 0, true},
		{"below one object per MiB", 1, 1, 99, 100 * mib, 0, false},
		{"one object per MiB", 1, 1, 100, 100 * mib, 0, true},
		{"minimum bytes", 1, 1, 1, 0, mib, true},
		{"below the snapshot size", 1, 1, 1, 4 * mib, 4*mib - 1, false},
		{"snapshot size", 1, 1, 1, 4 * mib, 4 * mib, true},
		{"below the ratio", 2, 1, 1, 4 * mib, 8*mib - 1, false},
		{"ratio", 2, 1, 1, 4 * mib, 8 * mib, true},
		{"room before the hard limits", 1, 351, 1, 1024 * mib, 176*mib - 1, false},
		{"batches", 1, 352, 1, 1024 * mib, 0, true},
		{"log bytes", 1, 1, 1, 1024 * mib, 176 * mib, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := node(t, storetest.New(time.Now), 20*time.Second)
			p.ratio = tc.ratio
			expect(t, manager(t, p, 1), "one", "1")
			s := resident(t, p)
			s.mu.Lock()
			defer s.mu.Unlock()
			latest := s.m.Latest
			s.m.Latest.Batch = s.m.Snapshot.Batch + tc.tail
			s.objectCount, s.snapshotBytes, s.logBytes = tc.objects, tc.snapshot, tc.logs
			if got := s.due(); got != tc.want {
				t.Errorf("due = %t, want %t", got, tc.want)
			}
			s.prepared = &latest
			if s.due() {
				t.Error("due again while a snapshot waits for the next write")
			}
			s.prepared, s.m.Latest = nil, latest
		})
	}
}

// Whatever the thresholds, an actor without a batch has nothing to compact.
func TestCompactionNotDueBeforeFirstWrite(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	p.ratio, p.minCompactBytes = 1, -1
	ss, _, err := p.Acquire(t.Context(), testKey, dbPath(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close(t.Context())
	if ss.(*session).due() {
		t.Fatal("empty actor is due")
	}
}

// Maintenance costs no manifest PUT: the next write installs its snapshot.
func TestMaintenanceHoldsSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := node(t, storetest.New(time.Now), 20*time.Second)
		p.minCompactObjects, p.enableInline = 3, false
		p.runMaintenance(1)
		m := seeded(t, p, 1)
		expect(t, m, "one", "1")
		time.Sleep(3 * time.Second)
		s := resident(t, p)
		held := func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.prepared != nil
		}
		if held() {
			t.Fatal("compacted below the object limit")
		}
		expect(t, m, "two", "2")
		before, _ := current(t, p)
		time.Sleep(3 * time.Second)
		if !held() {
			t.Fatal("no snapshot at the object limit")
		}
		if after, _ := current(t, p); !manifestsEqual(after, before) {
			t.Fatal("maintenance moved the manifest", after)
		}
		expect(t, m, "three", "3")
		if after, _ := current(t, p); !after.Snapshot.covers(before.Latest) || held() {
			t.Fatal("next write did not install the snapshot", after)
		}
	})
}

// A release installs the held snapshot. A snapshot that finishes uploading after
// the release can no longer be installed, so GC deletes it.
func TestReleaseLeavesNoSnapshotBehind(t *testing.T) {
	for _, mode := range []string{"held", "late", "late, released by a write"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := storetest.New(time.Now)
				pause := &pauseSnapshot{mem, make(chan string, 1), make(chan struct{})}
				p := node(t, pause, 20*time.Second)
				p.minCompactObjects, p.enableInline = 3, false
				p.runMaintenance(1)
				m := managerWithOptions(t, p, 1, actor.Options{GroupWindow: 20 * time.Millisecond})
				seed(t, m, testKey.ID)
				expect(t, m, "one", "1")
				expect(t, m, "two", "2")
				key := <-pause.held
				resume := func() { close(pause.resume); synctest.Wait() }
				want := "2"
				switch mode {
				case "held":
					resume()
					m.Close()
					if after, k := current(t, p); after.Snapshot.key(k, after.Generation) != key {
						t.Fatal("release did not install the held snapshot", after)
					}
				case "late":
					m.Close()
					resume()
				case "late, released by a write":
					written := make(chan error, 1)
					go func() { _, err := invoke(t, m, "three"); written <- err }()
					synctest.Wait() // the write waits for its group
					m.Close()
					if err := <-written; err != nil {
						t.Fatal(err)
					}
					want = "3"
					resume()
				}
				if err := p.collect(t.Context(), time.Now().Add(retention+24*time.Hour)); err != nil {
					t.Fatal(err)
				}
				_, _, err := mem.Get(t.Context(), key)
				if kept := mode == "held"; kept != (err == nil) {
					t.Fatal("after collection:", err)
				}
				expect(t, manager(t, node(t, mem, 20*time.Second), 1), "", want)
			})
		})
	}
}

// A large actor starts its snapshot with room to spare. At the batch limit, a
// write would wait for the whole upload.
func TestLargeActorSnapshotsBeforeBatchLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := slowSnapshot{Memory: storetest.New(time.Now), started: make(chan struct{}, 1), delay: 20 * time.Second}
		p := node(t, st, 20*time.Second)
		p.runMaintenance(1)
		m := manager(t, p, 1)
		expect(t, m, "1", "1")
		s := resident(t, p)
		s.mu.Lock()
		s.snapshotBytes = 900 << 20
		s.mu.Unlock()
		for i := 2; i <= 520; i++ {
			start := time.Now()
			expect(t, m, strconv.Itoa(i), strconv.Itoa(i))
			if took := time.Since(start); took > time.Second {
				t.Fatalf("write %d waited %v", i, took)
			}
			time.Sleep(time.Second)
		}
		if len(st.started) == 0 {
			t.Fatal("no snapshot in 520 batches")
		}
	})
}

type slowSnapshot struct {
	*storetest.Memory
	started chan struct{}
	delay   time.Duration
	release <-chan struct{}
}

func (s slowSnapshot) PutSnapshot(ctx context.Context, key string, r io.ReadSeeker, size int64) (bool, error) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	wait := s.delay
	if wait == 0 {
		wait = 500 * time.Millisecond
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
	}
	if s.release != nil {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-s.release:
		}
	}
	return s.Memory.PutSnapshot(ctx, key, r, size)
}

func TestReadLeadingFullTail(t *testing.T) {
	const pendingAge = time.Second
	st := slowSnapshot{
		Memory:  storetest.New(time.Now),
		started: make(chan struct{}, 2),
		delay:   pendingAge + 200*time.Millisecond,
	}
	p := node(t, st, 20*time.Second)
	first := seeded(t, p, 1)
	for i := 1; i <= 512; i++ {
		n := strconv.Itoa(i)
		expect(t, first, n, n)
	}
	first.Close()
	before, _ := current(t, p)
	if before.Latest.Batch != 513 || before.Snapshot.Batch != 1 {
		t.Fatal("expected full tail", before)
	}
	q := node(t, st, 20*time.Second)
	q.runMaintenance(1)
	reg := counterRegistry(1)
	get := reg[testKey.Namespace].Methods["get"]
	started := make(chan struct{})
	read := get.Handle
	get.Handle = func(ctx context.Context, tx *actor.Turn, req *actor.Request) (*actor.Response, error) {
		close(started)
		return read(ctx, tx, req)
	}
	reg[testKey.Namespace].Methods["get"] = get
	m, err := actor.NewManager(reg, q, actor.Options{Dir: t.TempDir(), GroupWindow: 20 * time.Millisecond, Admission: actor.AdmissionOptions{MaxPendingAge: pendingAge}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	result := make(chan string, 1)
	go func() {
		got, err := invoke(t, m, "")
		if err != nil {
			t.Error(err)
		}
		result <- got
	}()
	select {
	case <-started:
	case <-result:
		t.Fatal("read not executed")
	}
	expect(t, m, "next", "513")
	if got := <-result; got != "512" {
		t.Fatal("leading read", got)
	}
	expect(t, m, "next", "513")
	after, _ := current(t, q)
	if after.Epoch != before.Epoch+1 || !after.Snapshot.covers(before.Latest) || after.Latest.Batch != 514 || len(st.started) != 1 {
		t.Fatal("expected one snapshot of the full tail", after)
	}
}

func TestFullTailSurvivesPendingDeadlines(t *testing.T) {
	const pendingAge = time.Second
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	st := slowSnapshot{
		Memory:  storetest.New(time.Now),
		started: make(chan struct{}, 1),
		delay:   pendingAge + 200*time.Millisecond,
		release: release,
	}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	opts := actor.Options{Admission: actor.AdmissionOptions{MaxPendingAge: pendingAge}}
	first := seeded(t, p, 1)
	for i := 1; i <= 512; i++ {
		n := strconv.Itoa(i)
		expect(t, first, n, n)
	}
	first.Close()
	before, _ := current(t, p)
	if before.Latest.Batch != 513 || before.Snapshot.Batch != 1 {
		t.Fatal("unexpected hot tail", before)
	}
	q := node(t, st, 20*time.Second)
	q.runMaintenance(1)
	m := managerWithOptions(t, q, 1, opts)
	done := make(chan error, 1)
	go func() {
		_, err := invoke(t, m, "next")
		done <- err
	}()
	select {
	case <-st.started:
	case err := <-done:
		t.Fatal("snapshot never started", err)
	}
	// Sustained retries must not cancel the shared activation. No turn
	// advances the tail beyond 512 while required maintenance is pending.
	for range 6 {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		_, err := m.Invoke(ctx, &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "add", IdempotencyKey: "next"})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if during, _ := current(t, q); during.Latest != before.Latest || during.Epoch != before.Epoch+1 {
			t.Fatal("head advanced or session churned", during)
		}
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	expect(t, m, "next", "513")
	expect(t, m, "", "513")
	after, _ := current(t, q)
	if !after.Snapshot.covers(before.Latest) || after.Latest.Batch != 514 || after.Epoch != before.Epoch+1 {
		t.Fatal("required compaction did not progress", after)
	}
	// Exercise the same limit on the hot path with a snapshot already
	// uploading when the next request arrives.
	hot := resident(t, q)
	hot.mu.Lock()
	hot.logBytes = 240 << 20
	hot.mu.Unlock()
	go func() { done <- compact(t.Context(), hot) }()
	select {
	case <-st.started:
	case err := <-done:
		t.Fatal(err)
	}
	expect(t, m, "hot", "514")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	expect(t, m, "hot", "514")
}

type pauseSnapshot struct {
	*storetest.Memory
	held   chan string
	resume chan struct{}
}

func (p *pauseSnapshot) PutSnapshot(ctx context.Context, key string, r io.ReadSeeker, size int64) (bool, error) {
	p.held <- key
	<-p.resume
	return p.Memory.PutSnapshot(ctx, key, r, size)
}

func TestPausedSnapshot(t *testing.T) {
	for _, action := range []string{"append", "recreate", "successor"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			mem := storetest.New(time.Now)
			pause := &pauseSnapshot{mem, make(chan string), make(chan struct{})}
			resume := sync.OnceFunc(func() { close(pause.resume) })
			defer resume()
			p := node(t, pause, 20*time.Second)
			p.ratio = 1
			m := seeded(t, p, 1)
			expect(t, m, "original", "1")
			before, _ := current(t, p)
			s := resident(t, p)
			done := make(chan error, 1)
			go func() { done <- compact(ctx, s) }()
			var delayed string
			select {
			case delayed = <-pause.held:
			case err := <-done:
				t.Fatal(err)
			}
			if err := compact(ctx, s); !errors.Is(err, actor.ErrOverloaded) {
				t.Fatal("overlapping compaction", err)
			}
			if action == "append" {
				expect(t, m, "later", "2")
				resume()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				after, _ := current(t, p)
				if !after.Snapshot.covers(before.Latest) || after.Latest.Batch != 3 {
					t.Fatal("rollback", after)
				}
				m.Close()
				checkExport(t, p, Point{}, time.Now(), 2)
				return
			}
			// Simulate a competing owner without waiting for lease expiry.
			if action == "recreate" {
				if err := p.DeleteAll(ctx, testKey, before.Generation.String()); err != nil {
					t.Fatal(err)
				}
				rejectExport(t, p, Point{}, time.Now())
				if err := p.collect(ctx, time.Now()); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := s.release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			q := node(t, mem, 20*time.Second)
			q.ratio = 1
			next := seeded(t, q, 1)
			want := 2
			if action == "recreate" {
				want = 1
			}
			expect(t, next, "fresh", strconv.Itoa(want))
			if err := compact(ctx, resident(t, q)); err != nil {
				t.Fatal(err)
			}
			currentHead, _ := current(t, q)
			resume()
			if err := <-done; !errors.Is(err, ErrFenced) {
				t.Fatal("stale snapshot installed", err)
			}
			if err := q.collect(ctx, time.Now()); err != nil {
				t.Fatal(err)
			}
			if after, _ := current(t, q); !manifestsEqual(after, currentHead) {
				t.Fatal("overwrote successor")
			}
			if action == "recreate" {
				if _, _, err := mem.Get(ctx, delayed); !errors.Is(err, store.ErrNotFound) {
					t.Fatal("late deleted-generation upload survived sweep", err)
				}
				rejectExport(t, q, Point{Time: time.Unix(0, before.Latest.Started)}, time.Now())
			}
			checkExport(t, q, Point{}, time.Now(), want)
		})
	}
}

type damageSnapshot struct {
	*storetest.Memory
	corrupt bool
}

// Apply a replacement but lose both the CAS reply and settlement read.
type lostReplacement struct {
	*storetest.Memory
	lost bool
}

func (d *lostReplacement) PutIfMatch(ctx context.Context, key string, body []byte, guard string) (string, bool, error) {
	v, ok, err := d.Memory.PutIfMatch(ctx, key, body, guard)
	if m, leader := leaderManifest(key, body); ok && leader && m.Snapshot.Batch > 1 && m.Owner != (store.ID{}) {
		d.lost = true
		return "", false, store.ErrOutcomeUnknown
	}
	return v, ok, err
}

func (d *lostReplacement) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, "leader.json") && d.lost {
		d.lost = false
		return nil, "", errors.New("settlement read failed")
	}
	return d.Memory.Get(ctx, key)
}

func TestAmbiguousSnapshotRelease(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := node(t, &lostReplacement{Memory: mem}, 20*time.Second)
	p.ratio = 1
	m := seeded(t, p, 1)
	expect(t, m, "one", "1")
	if err := compact(ctx, resident(t, p)); !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatal("expected uncertain installation", err)
	}
	m.Close()
	after, _ := current(t, p)
	if after.Owner != (store.ID{}) || !after.Snapshot.covers(after.Latest) || after.Snapshot.Batch != 2 {
		t.Fatal("lost replacement during cleanup", after)
	}
	cold := manager(t, node(t, mem, 20*time.Second), 1)
	expect(t, cold, "one", "1")
	expect(t, cold, "two", "2")
}

func (d *damageSnapshot) Get(ctx context.Context, key string) ([]byte, string, error) {
	b, v, err := d.Memory.Get(ctx, key)
	if d.corrupt && strings.Contains(key, "/snapshot/") && strings.HasSuffix(key, ".ltx") && len(b) > 0 {
		b[len(b)-1] ^= 1
	}
	return b, v, err
}

func TestVerifyBeforePublishAndCollect(t *testing.T) {
	ctx := t.Context()
	st := &damageSnapshot{Memory: storetest.New(time.Now)}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	m := seeded(t, p, 1)
	expect(t, m, "one", "1")
	s := resident(t, p)
	before, k := current(t, p)
	st.corrupt = true
	if err := compact(ctx, s); err == nil {
		t.Fatal("installed corrupt snapshot")
	}
	if after, _ := current(t, p); !manifestsEqual(after, before) {
		t.Fatal("moved manifest")
	}
	st.corrupt = false
	if err := compact(ctx, s); err != nil {
		t.Fatal(err)
	}
	snapshot, _ := current(t, p)
	st.corrupt = true
	rejectExport(t, p, Point{}, time.Now())
	if err := p.collect(ctx, time.Now().Add(retention)); err == nil {
		t.Fatal("trusted damaged floor")
	}
	st.corrupt = false
	checkExport(t, p, Point{TXID: before.Snapshot.Head.Pos.TXID + 1}, time.Now(), 1)
	if _, _, err := st.Get(ctx, before.Snapshot.key(k, before.Generation)); err != nil {
		t.Fatal("lost original", err)
	}
	if err := st.DeleteImmutable(ctx, indexKey(snapshot.Snapshot.key(k, before.Generation))); err != nil {
		t.Fatal(err)
	}
	rejectExport(t, p, Point{TXID: 1}, time.Now())
}

// collectStore counts the requests of a pass. It damages reads and refuses
// deletes of the keys that the hooks select.
type collectStore struct {
	*storetest.Memory
	links, downloads, deletes int
	damage, refuse            func(key string) bool
}

func (c *collectStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	b, v, err := c.Memory.Get(ctx, key)
	if strings.HasSuffix(key, ".idx") {
		c.links++
	}
	if store.IsSnapshot(key) {
		c.downloads++
	}
	if err == nil && c.damage != nil && c.damage(key) {
		b[len(b)-1] ^= 1
	}
	return b, v, err
}

func (c *collectStore) DeleteImmutable(ctx context.Context, key string) error {
	c.deletes++
	if c.refuse != nil && c.refuse(key) {
		return store.ErrThrottled
	}
	return c.Memory.DeleteImmutable(ctx, key)
}

func TestCollectRequestsAndFailures(t *testing.T) {
	ctx := t.Context()
	st := &collectStore{Memory: storetest.New(time.Now)}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	add := func(m *actor.Manager, id string) {
		if _, err := m.Invoke(ctx, &actor.Request{Namespace: testKey.Namespace, ActorId: id, Method: "add", IdempotencyKey: store.NewID().String()}); err != nil {
			t.Fatal(err)
		}
	}
	ids := []string{"a", "b", "c", "d", "e", "f", "g"} // in LIST order
	var actors []store.ActorKey
	m := manager(t, p, 1)
	for _, id := range ids {
		k, err := store.NewActorKey(p.prefix, testKey.Namespace, id)
		if err != nil {
			t.Fatal(err)
		}
		actors = append(actors, k)
		seed(t, m, id)
		add(m, id)
		s, _ := p.active.Load(k)
		if err := compact(ctx, s.(*session)); err != nil {
			t.Fatal(err)
		}
	}
	m.Close()
	m = manager(t, p, 1) // a later epoch, so that epoch 1 can be retired
	for _, id := range ids {
		add(m, id)
	}
	m.Close()

	// run checks the counts and that the error names an object.
	run := func(name string, now time.Time, links, downloads int, failed string) {
		t.Helper()
		st.links, st.downloads, st.deletes = 0, 0, 0
		err := p.collect(ctx, now)
		if st.links != links || st.downloads != downloads || (err == nil) != (failed == "") ||
			err != nil && !strings.Contains(err.Error(), failed) {
			t.Fatalf("%s: %d links, %d downloads, %d deletes, %v", name, st.links, st.downloads, st.deletes, err)
		}
	}
	past := time.Now().Add(retention + time.Hour)
	n := len(actors)

	run("inside the window", time.Now(), n, 0, "")
	for _, k := range actors {
		for i := range uint64(2 * maxDeleteFailures) {
			if _, _, err := st.PutIfAbsent(ctx, k.Log(store.NewID(), 1, i+1, store.NewID()), []byte("retired")); err != nil {
				t.Fatal(err)
			}
		}
	}
	// A damaged floor is found once per actor, not once per key.
	last := strings.TrimSuffix(strings.TrimPrefix(actors[n-1].Leader(), "meta/do/"), "leader.json")
	st.damage = func(key string) bool { return strings.HasSuffix(key, ".idx") }
	run("damaged link", past, n, 0, last)
	if st.deletes != 0 {
		t.Fatal("deleted without a floor")
	}
	st.damage = store.IsSnapshot
	run("damaged snapshot", past, n, n, last)
	if st.deletes != 0 {
		t.Fatal("deleted below a damaged floor")
	}
	st.damage = nil

	// A store that refuses every delete is not asked once per object.
	st.refuse = func(string) bool { return true }
	run("all deletes refused", past, maxDeleteFailures, maxDeleteFailures, "delete data/do/")
	if st.deletes != maxDeleteFailures {
		t.Fatalf("%d attempts at a store that refuses all deletes", st.deletes)
	}
	// Five actors with nothing but undeletable objects, not all in a row, do not
	// keep the others from being collected.
	held := func(key string) bool {
		d, _ := store.ParseDataKey(key)
		return d.Actor != actors[3] && d.Actor != actors[6]
	}
	st.refuse = held
	run("some deletes refused", past, n, n, "delete data/do/")
	if err := st.Walk(ctx, "data/do/", func(item store.ObjectMeta) error {
		if strings.Contains(item.Key, "/log/") && !held(item.Key) {
			return errors.New("not collected: " + item.Key)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st.refuse = nil
	run("retry", past, n-2, n-2, "")
	// Only current objects are left. No snapshot is downloaded every day.
	run("nothing to delete", past, 0, 0, "")
	if st.deletes != 0 {
		t.Fatal("deleted a current object")
	}
	// An older snapshot is collected even when no other object is.
	cur, _, err := p.read(ctx, actors[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.PutIfAbsent(ctx, actors[0].Snapshot(cur.Generation, 1, 1, store.NewID()), []byte("late")); err != nil {
		t.Fatal(err)
	}
	run("older snapshot", past, 1, 1, "")
	if st.deletes != 1 {
		t.Fatal("older snapshot not collected")
	}
	m = manager(t, p, 1)
	for _, id := range ids {
		r, err := m.Invoke(ctx, &actor.Request{Namespace: testKey.Namespace, ActorId: id, Method: "get"})
		if err != nil || string(r.Payload) != "2" {
			t.Fatal(id, r, err)
		}
	}
}

func TestSweepProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &collectStore{Memory: storetest.New(time.Now)}
		for range 3 {
			node(t, st, 20*time.Second)
		}
		time.Sleep(probeAge)
		old, err := st.List(t.Context(), store.ProbePrefix)
		if err != nil || len(old) != 9 {
			t.Fatal("want three probes per node", old, err)
		}
		p := node(t, st, 20*time.Second)
		sweep := func(refused bool, deletes, left int) {
			t.Helper()
			st.deletes = 0
			if err := p.sweepProbes(t.Context(), time.Now()); errors.Is(err, store.ErrThrottled) != refused || !refused && err != nil {
				t.Fatal(err)
			}
			items, err := st.List(t.Context(), store.ProbePrefix)
			if err != nil || st.deletes != deletes || len(items) != left+3 {
				t.Fatalf("%d deletes tried, left %v, %v", st.deletes, items, err)
			}
		}
		st.refuse = func(string) bool { return true }
		sweep(true, maxDeleteFailures, 9)
		// Many that cannot be deleted, not all in a row, do not hold up the others.
		st.refuse = func(key string) bool { return key != old[4].Key }
		sweep(true, 9, 8)
		st.refuse = nil
		sweep(false, 8, 0) // the three probes of the new node stay
	})
}

type collectTimes struct {
	*storetest.Memory
	begin time.Time
	hours []int
}

func (s *collectTimes) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if prefix == "data/do/" {
		s.hours = append(s.hours, int(time.Since(s.begin).Hours()))
		time.Sleep(5 * time.Hour) // a large bucket
	}
	return s.Memory.Walk(ctx, prefix, visit)
}

// A node that gains GC after its first check does not wait a day for a pass, and a
// long pass does not delay the next one.
func TestCollectSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &collectTimes{Memory: storetest.New(time.Now), begin: time.Now()}
		p := node(t, st, 20*time.Second)
		gone := store.NewID()
		if _, _, err := st.PutIfAbsent(t.Context(), store.NodeKey(gone), []byte("heartbeat")); err != nil {
			t.Fatal(err)
		}
		var owner atomic.Bool
		p.setGCOwner(owner.Load)
		p.runMaintenance(1)
		time.Sleep(90 * time.Minute)
		owner.Store(true)
		time.Sleep(50 * time.Hour)
		p.Close()
		if want := []int{2, 26, 50}; !slices.Equal(st.hours, want) {
			t.Fatalf("passes after %v hours, want %v", st.hours, want)
		}
		if left, err := st.List(t.Context(), store.ProbePrefix); err != nil || len(left) != 0 {
			t.Fatal("a pass left startup probes", left, err)
		}
		if _, _, err := st.Get(t.Context(), store.DeadNodeKey(gone)); err != nil {
			t.Fatal("a pass did not archive the heartbeat of a dead node", err)
		}
	})
}

func TestGroupedBoundaryAndLongLivedHead(t *testing.T) {
	// Model the end of a long generation without allocating 65K log files.
	p := node(t, storetest.New(time.Now), 20*time.Second)
	p.ratio = 1
	ctx := t.Context()
	ss, base, err := p.Acquire(ctx, testKey, dbPath(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close(ctx)
	s := ss.(*session)
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, MinTXID: 1, MaxTXID: 65536, PageSize: ltxlog.PageSize, Commit: 1}); err != nil {
		t.Fatal(err)
	}
	page := make([]byte, ltxlog.PageSize)
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, page); err != nil {
		t.Fatal(err)
	}
	enc.SetPostApplyChecksum(ltx.ChecksumPage(1, page))
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	head := actor.Head{Pos: enc.PostApplyPos()}
	if err := s.Publish(ctx, base, head, buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := p.boundary(ctx, s.key, Point{TXID: 65535}, time.Now()); err == nil {
		t.Fatal("mid-batch PITR")
	}
	r := s.m.Latest
	r.Batch, r.ParentHash = 65536, digest(nil)
	s.m.Latest = r
	encoded, _ := json.Marshal(r)
	s.m.Journal = []journalEntry{{Ref: r}}
	s.m.Snapshot.Batch, s.m.Snapshot.SourceHash, s.m.Snapshot.ParentHash = r.Batch, digest(encoded), digest(nil)
	s.version, err = p.transition(ctx, s.key, &s.m, s.version)
	if err != nil {
		t.Fatal(err)
	}
	var next ltxlog.Tracker
	if err := next.Verify(ctx, bytes.NewReader(buf.Bytes()), head.Pos); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	page[1] = 42
	if err := next.Encode(&buf, 1, map[uint32][]byte{1: page}); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(ctx, head, actor.Head{Pos: next.Pos()}, buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cold, got, err := p.Acquire(ctx, testKey, dbPath(t), 0)
	if err != nil || got.Pos != next.Pos() {
		t.Fatal(got, err)
	}
	cold.Close(ctx)
}

func TestSignedR2(t *testing.T) {
	endpoint := os.Getenv("MINIFLARE_S3")
	if endpoint == "" {
		t.Skip("run ./scripts/test-r2.sh")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.Path != "/cdn-cgi/local/r2/s3/" {
		t.Fatal("expected local Miniflare")
	}
	ctx := t.Context()
	storeCfg := R2Config{
		Endpoint:        endpoint,
		Bucket:          "proof-bucket",
		Prefix:          "pitr/v1/",
		AccessKeyID:     strings.Repeat("L", 32),
		SecretAccessKey: "local-only-proof-secret",
	}
	cfg := Config{
		Store:    storeCfg,
		LeaseTTL: 20 * time.Second,
	}
	p, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	m := seeded(t, p, 1)
	expect(t, m, "first", "1")
	before, k := current(t, p)
	expect(t, m, "second", "2")
	if err := compact(ctx, resident(t, p)); err != nil {
		t.Fatal(err)
	}
	expect(t, m, "third", "3")
	m.Close()
	checkExport(t, p, Point{TXID: before.Latest.Head.Pos.TXID}, time.Now(), 1)
	at := confirmedAt(t, p, before.Latest)
	checkExport(t, p, Point{Time: at}, at.Add(time.Second), 1)
	superseded := before.Snapshot.key(k, before.Generation)
	if _, _, err := p.data.Get(ctx, superseded); err != nil {
		t.Fatal(err)
	}
	if err := p.collect(ctx, time.Now().Add(retention+time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.data.Get(ctx, superseded); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("not collected", err)
	}
	cold := manager(t, p, 1)
	expect(t, cold, "", "3")
	expect(t, cold, "second", "2")
	cold.Close()
	p.Close()
	if head, err := Export(ctx, cfg, testKey, Point{}, dbPath(t)); err != nil || head.Pos.TXID != 4 {
		t.Fatal(head, err)
	}
	t.Log("signed snapshot + tail: TXID 4, 3 increments, historical export and physical collection")
}
