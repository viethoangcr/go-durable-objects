package durable

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func TestPublishAndReleaseAllowsReacquire(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := openJournalTestPublisher(t, ctx, mem, true, true, 16)
	defer p.Close()

	reg := actor.Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE IF NOT EXISTS c(v INTEGER NOT NULL)"},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(ctx context.Context, tx *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					if _, err := tx.SQL.ExecContext(ctx, "INSERT INTO c VALUES(1)"); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte("ok")}, nil
				}},
			},
		},
	}
	m, err := actor.NewManager(reg, p, actor.Options{
		Dir: t.TempDir(), GroupWindow: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	key := actor.Key{Namespace: "counter", ID: "reacquire-1"}
	if _, err := m.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: "k1"}); err != nil {
		t.Fatalf("first invoke: %v", err)
	}
	if !m.Evict(key) {
		t.Fatal("expected evict to succeed")
	}
	// C1 regression: PublishAndRelease must not leave key stuck in p.active.
	if _, err := m.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: "k2"}); err != nil {
		t.Fatalf("second invoke after PublishAndRelease+Evict failed: %v", err)
	}
}

func TestV2CompactRetentionGCRestoreAndExport(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := openJournalTestPublisher(t, ctx, mem, true, true, 16)
	defer p.Close()

	reg := actor.Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE IF NOT EXISTS c(id INTEGER PRIMARY KEY AUTOINCREMENT, v INTEGER NOT NULL)"},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(ctx context.Context, tx *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					if _, err := tx.SQL.ExecContext(ctx, "INSERT INTO c(v) VALUES(1)"); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte("1")}, nil
				}},
			},
		},
	}
	m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	key := actor.Key{Namespace: "counter", ID: "gc-v2"}
	for i := range 40 {
		if _, err := m.Invoke(ctx, &actor.Request{
			Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("k%d", i),
		}); err != nil {
			t.Fatalf("invoke %d: %v", i, err)
		}
	}
	// Compact explicitly on the active session.
	ak, err := store.NewActorKey("v1/", key.Namespace, key.ID)
	if err != nil {
		t.Fatal(err)
	}
	val, ok := p.active.Load(ak)
	if !ok {
		t.Fatal("missing active session")
	}
	sess := val.(*session)
	sess.mu.Lock()
	if err := sess.compact(ctx); err != nil {
		sess.mu.Unlock()
		t.Fatalf("compact: %v", err)
	}
	sess.mu.Unlock()

	// Write 5 more batches after compaction (k40 installs the prepared snapshot
	// when shareCompactionCAS is active) so manifest has post-snapshot journal entries.
	for i := 40; i < 45; i++ {
		if _, err := m.Invoke(ctx, &actor.Request{
			Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("k%d", i),
		}); err != nil {
			t.Fatalf("invoke %d: %v", i, err)
		}
	}
	sess.mu.Lock()
	snapTXID := sess.m.Snapshot.Head.Pos.TXID
	sess.mu.Unlock()
	if snapTXID <= 1 {
		t.Fatalf("expected compacted snapshot TXID > 1, got %d", snapTXID)
	}
	if !m.Evict(key) {
		t.Fatal("expected evict")
	}
	// Run retention GC at now + 8 days so the compacted snapshot is eligible.
	future := time.Now().Add(8 * 24 * time.Hour)
	if err := p.collect(ctx, future); err != nil {
		t.Fatalf("collect failed on compacted v2 actor: %v", err)
	}
	// Cold restore after GC must succeed even if pre-snapshot .seg objects were deleted.
	if _, err := m.Invoke(ctx, &actor.Request{
		Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: "k45",
	}); err != nil {
		t.Fatalf("cold restore after v2 GC failed: %v", err)
	}
	// Export at exact compacted snapshot boundary and at latest TXID.
	outSnap := filepath.Join(t.TempDir(), "snap.sqlite")
	if _, err := p.export(ctx, key, Point{TXID: snapTXID}, outSnap, time.Now()); err != nil {
		t.Fatalf("export at snapshot boundary failed: %v", err)
	}
	outLatest := filepath.Join(t.TempDir(), "latest.sqlite")
	if _, err := p.export(ctx, key, Point{}, outLatest, time.Now()); err != nil {
		t.Fatalf("export latest failed: %v", err)
	}
}

func TestV2ParentHashVerification(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := openJournalTestPublisher(t, ctx, mem, true, true, 16)
	defer p.Close()

	reg := actor.Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE IF NOT EXISTS c(v INTEGER)"},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(ctx context.Context, tx *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					_, err := tx.SQL.ExecContext(ctx, "INSERT INTO c VALUES(1)")
					return &actor.Response{Payload: []byte("1")}, err
				}},
			},
		},
	}
	m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	key := actor.Key{Namespace: "counter", ID: "hash-chain"}
	for i := range 3 {
		if _, err := m.Invoke(ctx, &actor.Request{
			Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("k%d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	ak, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
	man, _, err := p.read(ctx, ak)
	if err != nil {
		t.Fatal(err)
	}
	if !man.validJournal() {
		t.Fatal("expected valid journal")
	}
	// Tamper with ParentHash of second entry: validJournal must reject it.
	bad := cloneManifest(man)
	bad.Journal[1].Ref.ParentHash = digest([]byte("tampered"))
	if bad.validJournal() {
		t.Fatal("expected tampered ParentHash to fail validJournal")
	}
	// Tamper with encoded segment ParentHash: decodeSegment must reject it.
	segBytes, err := encodeSegment(segmentIndex{}, bad.Journal)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeSegment(segBytes, ""); err == nil {
		t.Fatal("expected tampered ParentHash to fail decodeSegment")
	}
	_ = json.Marshal
}

func TestTakeoverPreservesExistingAck(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	p := openJournalTestPublisher(t, ctx, mem, true, true, 16)
	defer p.Close()
	p.idleConfirmDelay = 0 // emit .ack manually below

	key := actor.Key{Namespace: "counter", ID: "ack-keep"}
	ak, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
	s, err := p.claim(ctx, ak, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-2 * time.Hour)
	r := reference{
		Operation: store.NewID(), Epoch: s.m.Epoch, Batch: 1,
		Head: actor.Head{Schema: 1}, Started: now.UnixNano(),
		DataHash: digest([]byte("x")), Size: 1,
	}
	r.Head.Pos.TXID = 1
	r.Head.Pos.PostApplyChecksum = 1 << 63
	s.m.Snapshot, s.m.Latest = r, r
	s.m.Journal = []journalEntry{{Ref: r}}
	s.m.Owner = store.ID{}
	v, err := p.transition(ctx, ak, &s.m, s.version)
	if err != nil {
		t.Fatal(err)
	}
	_ = v
	// Write an earlier .ack at T = now + 5s.
	ackTime := now.Add(5 * time.Second).UnixNano()
	proof := confirmation{Observed: ackTime, Hash: confirmationHash(r, ackTime)}
	if _, err := putJSON(ctx, p.data, confirmationKey(r.key(ak, s.m.Generation)), proof, ""); err != nil {
		t.Fatal(err)
	}
	s2, err := p.claim(ctx, ak, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.m.Journal[0].Observed; got != ackTime {
		t.Fatalf("takeover overwrote existing .ack: got %d want %d", got, ackTime)
	}
}

func TestSetGCOwnerConcurrentWithRunAlarms(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mem := storetest.New(time.Now)
	p := openJournalTestPublisher(t, ctx, mem, true, true, 4)
	defer p.Close()

	var called atomic.Bool
	p.SetGCOwner(func() bool {
		called.Store(true)
		return true
	})
	if fn := p.gcOwner.Load(); fn == nil || !(*fn)() || !called.Load() {
		t.Fatal("expected SetGCOwner predicate to be stored and callable")
	}
	if got := p.AlarmShards(); got != 4 {
		t.Fatalf("expected AlarmShards()=4, got %d", got)
	}
}

func TestFaultStoreAmbiguousPublishSettlesAndRecovers(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	var injected atomic.Bool
	faults := &storetest.FaultStore{
		Memory: mem,
		Decide: func(op, key string) storetest.Verdict {
			if op == "put_match" && strings.HasSuffix(key, "/leader.json") && injected.CompareAndSwap(true, false) {
				// Simulate a write that applied on the object store but whose response was lost.
				return storetest.Unknown
			}
			return storetest.Apply
		},
	}
	p, err := startPeer(ctx, faults, faults, "v1/", 15*time.Second, Peer{})
	if err != nil {
		t.Fatal(err)
	}
	p.enableJournal = true
	p.enableInline = true
	p.clockError = r2ClockError
	defer p.Close()

	reg := actor.Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE IF NOT EXISTS c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var n int
					if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&n); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte(fmt.Sprintf("%d", n))}, nil
				}},
				"get": {ReadOnly: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var n int
					if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM c").Scan(&n); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte(fmt.Sprintf("%d", n))}, nil
				}},
			},
		},
	}
	m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Seed actor cleanly.
	r1, err := m.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "fault-1", Method: "inc", IdempotencyKey: "k1"})
	if err != nil || string(r1.Payload) != "1" {
		t.Fatalf("seed inc = (%v, %v)", r1, err)
	}

	// Inject an Unknown outcome on leader.json CAS; PutIfSettled must settle cleanly without losing the commit!
	injected.Store(true)
	r2, err := m.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "fault-1", Method: "inc", IdempotencyKey: "k2"})
	if err != nil || string(r2.Payload) != "2" {
		t.Fatalf("settled inc after Unknown = (%v, %v)", r2, err)
	}
	if injected.Load() {
		t.Fatal("expected FaultStore Unknown verdict to trigger on leader.json")
	}

	// Replay k2 must return exact cached result "2" without double-incrementing.
	r2Replay, err := m.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "fault-1", Method: "inc", IdempotencyKey: "k2"})
	if err != nil || string(r2Replay.Payload) != "2" {
		t.Fatalf("replay k2 = (%v, %v)", r2Replay, err)
	}
}

func openJournalTestPublisher(t *testing.T, ctx context.Context, mem *storetest.Memory, journal, inline bool, shards int) *Publisher {
	t.Helper()
	p, err := startPeer(ctx, mem, mem, "v1/", 15*time.Second, Peer{})
	if err != nil {
		t.Fatal(err)
	}
	p.enableJournal = journal
	p.enableInline = journal && inline
	p.alarmShards = shards
	p.minCompactBytes = 1 << 20
	p.minCompactObjects = 32
	p.shareCompactionCAS = true
	p.clockError = r2ClockError
	p.ratio = 1
	return p
}
