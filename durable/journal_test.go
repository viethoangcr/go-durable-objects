package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func TestJournalInlineSealPiggybackAndExport(t *testing.T) {
	ctx := t.Context()
	mem := storetest.Streaming{Memory: storetest.New(time.Now)}
	inst := store.Instrumented("mem", mem)

	p, err := start(ctx, inst, mem, "v1/", 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p.legacyWrites = false
	p.enableJournal = true
	p.enableInline = true
	p.shareCompactionCAS = true
	p.minCompactBytes = 1 << 20
	p.minCompactObjects = 32
	p.clockError = 0
	defer p.Close()

	reg := actor.Registry{"counter": {
		Migrations: []string{"CREATE TABLE counter(n INTEGER NOT NULL); INSERT INTO counter VALUES(0)"},
		Methods: map[string]actor.Method{
			"inc": {ReadOnly: false, Retryable: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "UPDATE counter SET n=n+1 RETURNING n").Scan(&v); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
			"get": {ReadOnly: true, LeaseBoundedRead: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM counter").Scan(&v); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
		},
	}}
	m, err := actor.NewManager(reg, p, actor.Options{
		Dir:       t.TempDir(),
		OpenFresh: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	key := actor.Key{Namespace: "counter", ID: "j1"}
	// Cold read on absent actor with OpenFresh skips baseline _do_requests upload
	// (at most 1 claim PUT on leader.json, 0 data PUTs).
	beforeRead := inst.Counts()
	resp, err := m.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"})
	if err != nil || string(resp.Payload) != "0" {
		t.Fatalf("cold open_fresh read: %q %v", resp.GetPayload(), err)
	}
	afterRead := inst.Counts()
	if got := afterRead.Puts - beforeRead.Puts; got > 1 {
		t.Fatalf("expected <=1 PUT (claim only, no baseline) on cold read with OpenFresh, got %d", got)
	}

	// Write enough inline mutations to trigger sealing into .seg objects.
	const writes = 45
	for i := 1; i <= writes; i++ {
		before := inst.Counts()
		r, err := m.Invoke(ctx, &actor.Request{
			Namespace:      key.Namespace,
			ActorId:        key.ID,
			Method:         "inc",
			IdempotencyKey: fmt.Sprintf("k-%d", i),
		})
		if err != nil || string(r.Payload) != fmt.Sprintf("%d", i) {
			t.Fatalf("inc %d: %q %v", i, r.GetPayload(), err)
		}
		if i > 3 && i <= 15 {
			delta := inst.Counts().Puts - before.Puts
			if delta != 1 {
				t.Logf("note: write %d used %d PUTs (seal or spill)", i, delta)
			}
		}
	}

	// Verify at least one .seg object was sealed.
	items, err := mem.List(ctx, "data/do/")
	if err != nil {
		t.Fatal(err)
	}
	var segs int
	for _, it := range items {
		if d, ok := store.ParseDataKey(it.Key); ok && d.Segment {
			segs++
		}
	}
	if segs == 0 {
		t.Fatalf("expected at least one .seg object after %d inline writes, got 0", writes)
	}

	// Verify warm piggybacked confirmation was persisted on prior journal entry.
	k, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
	man, _, err := p.read(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if man.Format != manifestFormatV2 {
		t.Fatalf("expected format v2, got %d", man.Format)
	}
	if len(man.Journal) >= 2 && man.Journal[len(man.Journal)-2].Observed == 0 {
		t.Fatalf("expected piggybacked observed_ns on prior journal entry")
	}

	// Evict and reacquire to verify full restore across .seg + open journal.
	if !m.Evict(key) {
		t.Fatal("failed to evict actor")
	}
	m.Close()

	// Offline export at latest and historical TXID boundary.
	outLatest := filepath.Join(t.TempDir(), "latest.sqlite")
	head, err := p.export(ctx, key, Point{}, outLatest, time.Now())
	if err != nil || head.Pos.TXID != writes {
		t.Fatalf("export latest: %v %v", head, err)
	}
	outMid := filepath.Join(t.TempDir(), "mid.sqlite")
	midHead, err := p.export(ctx, key, Point{TXID: 20}, outMid, time.Now())
	if err != nil || midHead.Pos.TXID != 20 {
		t.Fatalf("export mid TXID 20: %v %v", midHead, err)
	}

	// Reacquire through a fresh manager and verify state + idempotency replay.
	m2, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir(), OpenFresh: true})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	got, err := m2.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"})
	if err != nil || string(got.Payload) != fmt.Sprintf("%d", writes) {
		t.Fatalf("post-restore get: %q %v", got.GetPayload(), err)
	}
	replay, err := m2.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: "k-10"})
	if err != nil || string(replay.Payload) != "10" {
		t.Fatalf("idempotency replay after .seg restore: %q %v", replay.GetPayload(), err)
	}
}

func TestManifestEncodedSizeMatchesEncodeManifest(t *testing.T) {
	makeRef := func(epoch, batch uint64, prev reference, raw []byte) reference {
		r := reference{
			Operation: store.NewID(),
			Epoch:     epoch,
			Batch:     batch,
			Head:      actor.Head{Pos: ltx.Pos{TXID: ltx.TXID(batch), PostApplyChecksum: ltx.ChecksumFlag | ltx.Checksum(batch)}, Schema: 1},
			DataHash:  digest(raw),
			Started:   int64(1700000000000000000 + batch),
			Size:      int64(len(raw)),
		}
		if batch > 1 {
			prevJSON, err := json.Marshal(prev)
			if err != nil {
				t.Fatal(err)
			}
			r.ParentHash = digest(prevJSON)
		}
		return r
	}

	raw1 := bytes.Repeat([]byte("snapshot-payload-"), 20)
	raw2 := bytes.Repeat([]byte("inline-delta-two-"), 30)
	raw3 := bytes.Repeat([]byte("inline-delta-three-"), 40)
	r1 := makeRef(1, 1, reference{}, raw1)
	r2 := makeRef(1, 2, r1, raw2)
	r3 := makeRef(1, 3, r2, raw3)
	enc2, comp2 := compressIfSmaller(raw2)
	enc3, comp3 := compressIfSmaller(raw3)

	base := manifest{
		Format:     manifestFormatV2,
		Transition: store.NewID(),
		Generation: store.NewID(),
		Owner:      store.NewID(),
		Epoch:      1,
		Snapshot:   r1,
		Latest:     r1,
	}
	extOnly := base
	extOnly.Latest = r2
	extOnly.Journal = []journalEntry{{Ref: r2, Inline: false}}

	singleInline := base
	singleInline.Latest = r2
	singleInline.Journal = []journalEntry{{Ref: r2, Inline: true, Compressed: comp2, rawData: enc2}}

	multiInline := base
	multiInline.Latest = r3
	multiInline.Journal = []journalEntry{
		{Ref: r2, Inline: true, Compressed: comp2, rawData: enc2},
		{Ref: r3, Inline: true, Compressed: comp3, rawData: enc3},
	}

	deleted := multiInline
	deleted.Deleted = true
	deleted.Owner = store.ID{}

	cases := []struct {
		name string
		m    manifest
	}{
		{"empty_journal", base},
		{"external_only", extOnly},
		{"single_inline", singleInline},
		{"multi_inline", multiInline},
		{"deleted", deleted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := encodeManifest(tc.m)
			if err != nil {
				t.Fatalf("encodeManifest: %v", err)
			}
			sz, err := manifestEncodedSize(tc.m)
			if err != nil {
				t.Fatalf("manifestEncodedSize: %v", err)
			}
			if sz != len(encoded) {
				t.Fatalf("size mismatch: got %d, want %d", sz, len(encoded))
			}
			decoded, err := decodeManifest(encoded)
			if err != nil {
				t.Fatalf("decodeManifest: %v", err)
			}
			reencoded, err := encodeManifest(decoded)
			if err != nil {
				t.Fatalf("re-encodeManifest: %v", err)
			}
			if !bytes.Equal(encoded, reencoded) {
				t.Fatalf("round-trip byte mismatch")
			}
		})
	}
}
