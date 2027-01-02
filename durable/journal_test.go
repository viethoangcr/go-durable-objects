package durable

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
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

func TestJournalInlineSealPiggybackAndExport(t *testing.T) {
	ctx := t.Context()
	mem := storetest.Streaming{Memory: storetest.New(time.Now)}
	inst := store.Instrumented("mem", mem)

	p, err := start(ctx, inst, mem, "v1/", 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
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
			"get": {ReadOnly: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM counter").Scan(&v); err != nil {
					return nil, err
				}
				return &actor.Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
		},
	}}
	m, err := actor.NewManager(reg, p, actor.Options{
		Dir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	key := actor.Key{Namespace: "counter", ID: "j1"}
	// A cold read of an absent actor uploads no data: at most 1 claim PUT on
	// leader.json.
	beforeRead := inst.Counts()
	resp, err := m.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"})
	if err != nil || string(resp.Payload) != "0" {
		t.Fatalf("cold read: %q %v", resp.GetPayload(), err)
	}
	afterRead := inst.Counts()
	if got := afterRead.Puts - beforeRead.Puts; got > 1 {
		t.Fatalf("expected <=1 PUT (claim only) on cold read, got %d", got)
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

	// A warm lease-bounded read validates locally, without a store request.
	beforeRead = inst.Counts()
	resp, err = m.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"})
	if err != nil || string(resp.Payload) != strconv.Itoa(writes) {
		t.Fatalf("warm read: %q %v", resp.GetPayload(), err)
	}
	if got := inst.Counts().Gets - beforeRead.Gets; got != 0 {
		t.Fatalf("warm lease-bounded read made %d GETs, want 0", got)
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
	if man.Format != manifestFormat {
		t.Fatalf("unexpected format %d", man.Format)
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
	m2, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir()})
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
		Format:     manifestFormat,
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

func makeBenchManifestV2(n int) manifest {
	makeRef := func(batch uint64, prev reference, raw []byte) reference {
		r := reference{
			Operation: store.NewID(),
			Epoch:     1,
			Batch:     batch,
			Head:      actor.Head{Pos: ltx.Pos{TXID: ltx.TXID(batch), PostApplyChecksum: ltx.ChecksumFlag | ltx.Checksum(batch)}, Schema: 1},
			DataHash:  digest(raw),
			Started:   int64(1700000000000000000 + batch),
			Size:      int64(len(raw)),
		}
		if batch > 1 {
			prevJSON, _ := json.Marshal(prev)
			r.ParentHash = digest(prevJSON)
		}
		return r
	}
	snapRaw := bytes.Repeat([]byte("snapshot-bench-payload-"), 16)
	snap := makeRef(1, reference{}, snapRaw)
	m := manifest{
		Format:     manifestFormat,
		Transition: store.NewID(),
		Generation: store.NewID(),
		Owner:      store.NewID(),
		Epoch:      1,
		Snapshot:   snap,
		Latest:     snap,
	}
	prev := snap
	for i := 2; i <= n+1; i++ {
		raw := bytes.Repeat([]byte{byte(i), 0x42, 0x7a, 0x11}, 128)
		r := makeRef(uint64(i), prev, raw)
		enc, comp := compressIfSmaller(raw)
		m.Journal = append(m.Journal, journalEntry{
			Ref:        r,
			Inline:     true,
			Compressed: comp,
			rawData:    enc,
		})
		m.Latest = r
		prev = r
	}
	return m
}

func BenchmarkEncodeManifestV2(b *testing.B) {
	m := makeBenchManifestV2(16)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, err := encodeManifest(m)
		if err != nil {
			b.Fatal(err)
		}
		_ = out
	}
}

func BenchmarkValidJournalV2(b *testing.B) {
	m := makeBenchManifestV2(16)
	if err := m.warmRefHashes(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !m.validJournal() {
			b.Fatal("expected valid journal")
		}
	}
}

func BenchmarkEncodeManifestIntoPooledV2(b *testing.B) {
	m := makeBenchManifestV2(16)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		bp := acquireManifestBuf()
		out, err := encodeManifestInto(m, *bp)
		if err != nil {
			releaseManifestBuf(bp, *bp)
			b.Fatal(err)
		}
		releaseManifestBuf(bp, out)
	}
}

func TestManifestRefHashCacheInvalidationAndTampering(t *testing.T) {
	m := makeBenchManifestV2(4)
	if err := m.warmRefHashes(); err != nil {
		t.Fatalf("warmRefHashes: %v", err)
	}
	if !m.validJournal() {
		t.Fatal("warmed manifest must validate")
	}
	// Mutating Ref in place without clearing refHash must invalidate the cache
	// and fail ParentHash verification on the next entry.
	tampered := cloneManifest(m)
	tampered.Journal[1].Ref.Size += 1
	if tampered.validJournal() {
		t.Fatal("expected mutated Ref to fail validJournal despite stale refHash")
	}
	// Mutating ParentHash must fail validJournal.
	badParent := cloneManifest(m)
	badParent.Journal[2].Ref.ParentHash = digest([]byte("wrong"))
	if badParent.validJournal() {
		t.Fatal("expected tampered ParentHash to fail validJournal")
	}
	// Wire decodeManifest must always verify from scratch (no cached hashes).
	wire, err := encodeManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := decodeManifest(wire)
	if err != nil {
		t.Fatalf("decodeManifest: %v", err)
	}
	for i, e := range dec.Journal {
		if e.refHash != "" {
			t.Fatalf("decoded entry %d unexpectedly retained refHash", i)
		}
	}
	// Mutating a single byte of an inline header field or payload must fail decodeManifest.
	header, trailer, ok := bytes.Cut(wire, []byte{'\n'})
	if !ok || len(trailer) < 10 {
		t.Fatal("expected v2 binary trailer")
	}
	corruptPayload := bytes.Clone(wire)
	corruptPayload[len(header)+1+len(trailer)-1] ^= 0xff
	if _, err := decodeManifest(corruptPayload); err == nil {
		t.Fatal("expected corrupted payload to fail decodeManifest")
	}
	truncated := wire[:len(wire)-1]
	if _, err := decodeManifest(truncated); err == nil {
		t.Fatal("expected truncated trailer to fail decodeManifest")
	}
	trailing := append(bytes.Clone(wire), 0x00)
	if _, err := decodeManifest(trailing); err == nil {
		t.Fatal("expected trailing byte to fail decodeManifest")
	}
	// Corrupt inline length prefix.
	badLen := bytes.Clone(wire)
	binary.BigEndian.PutUint32(badLen[len(header)+1:len(header)+5], 0xffffffff)
	if _, err := decodeManifest(badLen); err == nil {
		t.Fatal("expected corrupt trailer length prefix to fail decodeManifest")
	}
}

func TestManifestV2BoundariesAndAntiThrash(t *testing.T) {
	// 1. maxJournalEntries boundary: 31 -> valid, 32 -> valid, 33 -> invalid.
	m31 := makeBenchManifestV2(maxJournalEntries - 1)
	if !m31.validJournal() {
		t.Fatalf("expected %d entries valid", len(m31.Journal))
	}
	m32 := makeBenchManifestV2(maxJournalEntries)
	if !m32.validJournal() {
		t.Fatalf("expected %d entries valid", len(m32.Journal))
	}
	m33 := makeBenchManifestV2(maxJournalEntries + 1)
	if m33.validJournal() {
		t.Fatalf("expected %d entries invalid", len(m33.Journal))
	}

	// 2. Exact maxManifestBytes boundary (-1, exact, +1) via manifestEncodedSize vs encodeManifest.
	base := makeBenchManifestV2(1)
	enc, err := encodeManifest(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []int{maxManifestBytes - 1, maxManifestBytes, maxManifestBytes + 1} {
		delta := target - len(enc)
		if delta <= 0 {
			t.Fatalf("unexpected base size %d >= %d", len(enc), target)
		}
		m := cloneManifest(base)
		e := m.Journal[0]
		e.Compressed = false
		e.rawData = bytes.Repeat([]byte{'x'}, len(e.rawData)+delta)
		e.Ref.Size = int64(len(e.rawData))
		e.Ref.DataHash = digest(e.rawData)
		m.Journal[0] = e
		m.Latest = e.Ref
		// Adjust if json digit count of Size changed by a byte.
		wire, err := encodeManifest(m)
		if err != nil {
			t.Fatalf("target=%d encodeManifest: %v", target, err)
		}
		if diff := target - len(wire); diff != 0 {
			e.rawData = bytes.Repeat([]byte{'x'}, len(e.rawData)+diff)
			e.Ref.Size = int64(len(e.rawData))
			e.Ref.DataHash = digest(e.rawData)
			m.Journal[0] = e
			m.Latest = e.Ref
			wire, err = encodeManifest(m)
			if err != nil {
				t.Fatalf("target=%d re-encode: %v", target, err)
			}
		}
		sz, err := manifestEncodedSize(m)
		if err != nil {
			t.Fatalf("target=%d manifestEncodedSize: %v", target, err)
		}
		if len(wire) != target || sz != target {
			t.Fatalf("target=%d: len(wire)=%d manifestEncodedSize=%d", target, len(wire), sz)
		}
		if _, err := decodeManifest(wire); err != nil {
			t.Fatalf("target=%d decodeManifest: %v", target, err)
		}
	}

	// 3. Oversized manifest (> maxManifestWireBytes) must be rejected by decodeManifest.
	over := makeBenchManifestV2(1)
	over.Journal[0].Compressed = false
	over.Journal[0].rawData = bytes.Repeat([]byte{'z'}, maxManifestWireBytes+1)
	overWire, err := encodeManifest(over)
	if err != nil {
		t.Fatalf("encode oversized: %v", err)
	}
	if _, err := decodeManifest(overWire); err == nil {
		t.Fatal("expected oversized v2 manifest to fail decodeManifest")
	}

	// 4. Empty rawData on inline entry must fail encodeManifest and manifestEncodedSize.
	missingRaw := makeBenchManifestV2(1)
	missingRaw.Journal[0].rawData = nil
	if _, err := encodeManifest(missingRaw); err == nil {
		t.Fatal("expected inline entry with nil rawData to fail encodeManifest")
	}
	if _, err := manifestEncodedSize(missingRaw); err == nil {
		t.Fatal("expected inline entry with nil rawData to fail manifestEncodedSize")
	}

	// 5. Anti-thrash spill: fewer than minSealEntries open with an inline entry
	// that would push manifestEncodedSize > maxManifestBytes spills externally
	// instead of sealing a tiny segment.
	ctx := t.Context()
	mem := storetest.Streaming{Memory: storetest.New(time.Now)}
	p, err := start(ctx, mem, mem, "v1/", 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	ak, _ := store.NewActorKey("v1/", "counter", "antithrash")
	seeded := makeBenchManifestV2(minSealEntries - 1) // 3 open entries (< minSealEntries=4)
	for i := range seeded.Journal {
		big := bytes.Repeat([]byte{byte(i + 1), 0x5a}, 11<<10) // 22 KiB each -> ~66 KiB total if uncompressed
		seeded.Journal[i].Compressed = false
		seeded.Journal[i].rawData = big
		seeded.Journal[i].Ref.Size = int64(len(big))
		seeded.Journal[i].Ref.DataHash = digest(big)
		if i > 0 {
			prevJSON, _ := json.Marshal(seeded.Journal[i-1].Ref)
			seeded.Journal[i].Ref.ParentHash = digest(prevJSON)
		}
	}
	seeded.Latest = seeded.Journal[len(seeded.Journal)-1].Ref
	seeded.Owner = p.lease.node
	seedWire, err := encodeManifest(seeded)
	if err != nil {
		t.Fatal(err)
	}
	ver, ok, err := mem.PutIfAbsent(ctx, ak.Leader(), seedWire)
	if err != nil || !ok {
		t.Fatalf("seed antithrash manifest: %v %v", ok, err)
	}
	sess := &session{
		mu:        newMutex(),
		p:         p,
		key:       ak,
		m:         seeded,
		version:   ver,
		confirmed: seeded.Latest.Started,
		maxSchema: 1,
	}
	// Trigger anti-thrash spill with a compressible payload that would otherwise
	// be inlined (encoded <= inlineCandidateCap) yet pushes total manifest > 64 KiB.
	nextHead := seeded.Latest.Head
	nextHead.Pos.TXID++
	spillData := bytes.Repeat([]byte("compressible-spill-payload-"), 64)
	if err := sess.publishLocked(ctx, cloneManifest(seeded), nil, seeded.Latest.Head, nextHead, spillData, false); err != nil {
		t.Fatalf("publishLocked antithrash: %v", err)
	}
	if sess.m.PrevSeg != nil {
		t.Fatalf("expected anti-thrash spill instead of sealing, got PrevSeg=%+v", sess.m.PrevSeg)
	}
	if got := sess.m.Journal[len(sess.m.Journal)-1].Inline; got {
		t.Fatal("expected spilled entry to have Inline=false")
	}

	// Confirm custom v2 header serializer matches json.Marshal byte-for-byte
	// across PrevSeg, Observed, Alarm with HTML chars, Inline/Packed/Compressed,
	// Offset/Length, SourceHash, and zero/non-zero fields.
	v2 := makeBenchManifestV2(4)
	v2.PrevSeg = &segRef{
		Operation: store.NewID(), Epoch: 3, EndTXID: 99, MaxBatch: 42,
		SHA256: digest([]byte("seg")), Size: 4096,
	}
	v2.Snapshot.SourceHash = digest([]byte("src"))
	v2.Journal[0].Observed = v2.Journal[0].Ref.Started + 100
	v2.Journal[1].Inline = false
	v2.Journal[1].Compressed = true // must be zeroed on non-inline entry
	v2.Journal[1].Packed = true
	v2.Journal[2].Ref.Head.Alarm = "alarm/<id>&x=\"1\""
	v2.Latest = v2.Journal[len(v2.Journal)-1].Ref
	wireV2, err := encodeManifest(v2)
	if err != nil {
		t.Fatalf("encodeManifest v2 parity: %v", err)
	}
	hdrV2, _, _ := bytes.Cut(wireV2, []byte{'\n'})
	cpV2 := cloneManifest(v2)
	off := uint32(0)
	for i := range cpV2.Journal {
		if !cpV2.Journal[i].Inline {
			cpV2.Journal[i].Offset, cpV2.Journal[i].Length, cpV2.Journal[i].Compressed = 0, 0, false
			continue
		}
		cpV2.Journal[i].Offset = off
		cpV2.Journal[i].Length = uint32(len(cpV2.Journal[i].rawData))
		off += 4 + cpV2.Journal[i].Length
	}
	wantV2Hdr, err := json.Marshal(cpV2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(hdrV2, wantV2Hdr) {
		t.Fatalf("v2 header mismatch vs json.Marshal:\n got: %s\nwant: %s", hdrV2, wantV2Hdr)
	}
}

func TestManifestJSONGolden(t *testing.T) {
	head := actor.Head{Pos: ltx.Pos{TXID: 7, PostApplyChecksum: ltx.ChecksumFlag | 9}, Schema: 1}
	populated := reference{
		Operation: store.ID{4},
		Epoch:     1,
		Batch:     1,
		Head:      head,
		DataHash:  strings.Repeat("a", 64),
		Started:   1700000000000000000,
		Size:      42,
	}
	prevSeg := &segRef{
		Operation: store.ID{5},
		Epoch:     3,
		EndTXID:   99,
		MaxBatch:  42,
		SHA256:    strings.Repeat("b", 64),
		Size:      4096,
	}
	v2Populated := manifest{
		Format:     manifestFormat,
		Transition: store.ID{1},
		Generation: store.ID{2},
		Owner:      store.ID{3},
		Epoch:      1,
		Snapshot:   populated,
		Latest:     populated,
		PrevSeg:    prevSeg,
	}
	const v1PopulatedJSON = `{"transition_id":"01000000000000000000000000000000","generation":"02000000000000000000000000000000","owner":"03000000000000000000000000000000","epoch":1,"deleted":false,"snapshot":{"operation":"04000000000000000000000000000000","epoch":1,"batch":1,"head":{"Pos":{"TXID":"0000000000000007","PostApplyChecksum":"8000000000000009"},"Schema":1},"ltx_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parent_sha256":"","started_ns":1700000000000000000,"bytes":42},"latest":{"operation":"04000000000000000000000000000000","epoch":1,"batch":1,"head":{"Pos":{"TXID":"0000000000000007","PostApplyChecksum":"8000000000000009"},"Schema":1},"ltx_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parent_sha256":"","started_ns":1700000000000000000,"bytes":42},"prev_seg":{"operation":"05000000000000000000000000000000","epoch":3,"end_txid":99,"max_batch":42,"sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","bytes":4096}}`
	const populatedJSON = `{"format":3,"transition_id":"01000000000000000000000000000000","generation":"02000000000000000000000000000000","owner":"03000000000000000000000000000000","epoch":1,"deleted":false,"snapshot":{"operation":"04000000000000000000000000000000","epoch":1,"batch":1,"head":{"Pos":{"TXID":"0000000000000007","PostApplyChecksum":"8000000000000009"},"Schema":1},"ltx_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parent_sha256":"","started_ns":1700000000000000000,"bytes":42},"latest":{"operation":"04000000000000000000000000000000","epoch":1,"batch":1,"head":{"Pos":{"TXID":"0000000000000007","PostApplyChecksum":"8000000000000009"},"Schema":1},"ltx_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parent_sha256":"","started_ns":1700000000000000000,"bytes":42},"prev_seg":{"operation":"05000000000000000000000000000000","epoch":3,"end_txid":99,"max_batch":42,"sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","bytes":4096}}`
	cases := []struct {
		name string
		m    manifest
		want string
	}{
		{"v2_populated", v2Populated, populatedJSON},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := encodeManifest(tc.m)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Fatalf("encodeManifest:\n got: %s\nwant: %s", got, tc.want)
			}
			decoded, err := decodeManifest(got)
			if err != nil {
				t.Fatalf("decodeManifest: %v", err)
			}
			if !manifestsEqual(decoded, tc.m) || decoded.Latest.Started != tc.m.Latest.Started ||
				decoded.Latest.Size != tc.m.Latest.Size || (decoded.PrevSeg == nil) != (tc.m.PrevSeg == nil) {
				t.Fatalf("decodeManifest round trip mismatch: %+v", decoded)
			}
		})
	}
	// The v1 document of the populated state, which no code can write any more.
	if _, err := decodeManifest([]byte(v1PopulatedJSON)); err == nil || !strings.Contains(err.Error(), "unsupported manifest format 0") {
		t.Errorf("got error %v for a v1 manifest", err)
	}
	v1 := v2Populated
	v1.Format = 0
	if _, err := encodeManifest(v1); err == nil {
		t.Fatal("encoded a v1 manifest")
	}
	if _, err := manifestEncodedSize(v1); err == nil {
		t.Fatal("measured a v1 manifest")
	}
	if v1.valid() {
		t.Fatal("a v1 manifest is valid")
	}
}

// A batch without a start time has no lower bound for export by time, so no
// manifest, segment or snapshot link may carry one.
func TestReferenceNeedsStartTime(t *testing.T) {
	m := makeBenchManifestV2(4)
	r := m.Latest
	if !r.valid() {
		t.Fatal("expected a valid reference")
	}
	r.Started = 0
	if r.valid() {
		t.Fatal("accepted a batch without a start time")
	}
	m.Latest = r
	m.Journal[len(m.Journal)-1].Ref = r
	body, err := encodeManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeManifest(body); err == nil {
		t.Fatal("decoded a manifest with an undated batch")
	}
	segment, err := encodeSegment(segmentIndex{}, m.Journal)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeSegment(segment, ""); err == nil {
		t.Fatal("decoded a segment with an undated batch")
	}
}

type lostManifestResponse struct {
	*storetest.Memory
	held []byte
}

func (s *lostManifestResponse) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	v, ok, err := s.Memory.PutIfAbsent(ctx, key, body)
	if ok {
		s.held = body
		return "", false, store.ErrOutcomeUnknown
	}
	return v, ok, err
}

func TestSettledManifestRetainsOriginalBytes(t *testing.T) {
	st := &lostManifestResponse{Memory: storetest.New(time.Now)}
	m := makeBenchManifestV2(3)
	v, err := putManifest(t.Context(), st, "leader.json", m, "")
	if err != nil {
		t.Fatal(err)
	}
	first := bytes.Clone(st.held)
	m.Transition = store.NewID()
	if _, err := putManifest(t.Context(), st, "leader.json", m, v); err != nil {
		t.Fatal(err)
	}
	if len(first) == 0 || !bytes.Equal(first, st.held) {
		t.Fatal("a subsequent PUT changed the body retained by a settled write")
	}
}

type asyncRetainStore struct {
	*storetest.Memory
	failEvery int64
	calls     atomic.Int64
	wg        sync.WaitGroup
	bad       atomic.Bool
}

func (s *asyncRetainStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	n := s.calls.Add(1)
	if s.failEvery > 0 && n%s.failEvery == 0 {
		// Snapshot body bytes and simulate net/http's writeLoop still reading
		// the request buffer briefly after returning an error / cancellation.
		snap := bytes.Clone(body)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			for range 20 {
				if !bytes.Equal(body, snap) {
					s.bad.Store(true)
					return
				}
				time.Sleep(100 * time.Microsecond)
			}
		}()
		return "", false, errors.New("simulated canceled put")
	}
	return s.Memory.PutIfMatch(ctx, key, body, version)
}

func TestPutManifestConcurrentPoolSafetyOnErrors(t *testing.T) {
	base := storetest.New(time.Now)
	st := &asyncRetainStore{Memory: base, failEvery: 2}
	m := makeBenchManifestV2(8)
	initBody, err := encodeManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	key := "data/do/test/leader.json"
	ver, ok, err := base.PutIfAbsent(t.Context(), key, initBody)
	if err != nil || !ok {
		t.Fatalf("seed put: %v %v", ok, err)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			local := cloneManifest(m)
			for i := range 25 {
				local.Epoch = uint64(id*100 + i + 1)
				local.Transition = store.NewID()
				_, _ = putManifest(t.Context(), st, key, local, ver)
			}
		}(g)
	}
	wg.Wait()
	st.wg.Wait()
	if st.bad.Load() {
		t.Fatal("pooled manifest buffer was mutated while async reader still held it after error")
	}
}

func TestAsyncPreSealPiggybacksOnCommit(t *testing.T) {
	st := storetest.New(time.Now)
	p := node(t, st, 20*time.Second)
	p.maintCtx, p.maintenance = context.WithCancel(context.Background())
	defer p.Close()
	m := seeded(t, p, 1)
	// Commit 25 inline batches (crossing maxJournalEntries-8 = 24), wait for
	// background pre-seal to finish, then commit past 32 without a sync seal.
	for i := 1; i <= 26; i++ {
		expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
	}
	s := resident(t, p)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		ready := s.preparedSeg != nil
		s.mu.Unlock()
		if ready {
			break
		}
		time.Sleep(time.Millisecond)
	}
	s.mu.Lock()
	if s.preparedSeg == nil {
		s.mu.Unlock()
		t.Fatal("expected background pre-seal to prepare a segment")
	}
	prepared := s.preparedSeg.sr
	s.mu.Unlock()
	for i := 27; i <= 40; i++ {
		expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
	}
	if cur, _ := current(t, p); !sameSegRef(cur.PrevSeg, &prepared) {
		t.Fatalf("want the prepared segment %+v, got %+v", prepared, cur.PrevSeg)
	}
	m.Close()
	// Cold restore + Export must recover all 40 commits intact.
	checkExport(t, p, Point{}, time.Now(), 40)
	reopened := manager(t, p, 1)
	expect(t, reopened, "", "40")
	reopened.Close()
}

// A segment takes in the files of its batches, compressed together. Every save stays.
func TestSegmentTakesInFiles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writes = maxJournalEntries + 8
		st := storetest.New(time.Now)
		p := node(t, st, 20*time.Second)
		p.enableInline, p.window = false, 24*time.Hour
		p.runMaintenance(1)
		p.minCompactObjects = 1 << 20 // no snapshot
		m := seeded(t, p, 1)
		for i := 1; i <= writes; i++ {
			expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
			time.Sleep(time.Second)
		}
		leader, k := current(t, p)
		if leader.PrevSeg == nil {
			t.Fatal("no segment")
		}
		seg, err := p.readSegment(t.Context(), k, leader.Generation, *leader.PrevSeg)
		if err != nil {
			t.Fatal(err)
		}
		var alone int64
		for _, e := range seg.Index.Entries[1:] { // batch 1 is the snapshot
			alone += e.Ref.Size
			if _, _, err := st.Get(t.Context(), e.Ref.key(k, leader.Generation)); !e.Packed || !errors.Is(err, store.ErrNotFound) {
				t.Errorf("batch %d: packed %t, its own file: %v", e.Ref.Batch, e.Packed, err)
			}
		}
		if int64(len(seg.frame)) > alone/3 {
			t.Errorf("%d bytes for %d bytes of batches", len(seg.frame), alone)
		}
		if p.held.Load() == 0 {
			t.Error("the files of the open journal are not counted")
		}
		m.Close()
		if n := p.held.Load(); n != 0 {
			t.Errorf("%d bytes held after close", n)
		}
		for _, n := range []int{2, 20, writes} {
			checkExport(t, p, Point{TXID: ltx.TXID(n + 1)}, time.Now(), n)
		}
	})
}

// A snapshot leaves its saves in the open journal. The next segment must not upload their
// files again, nor take them off the counters again, or the following snapshot comes late.
func TestSegmentAfterSnapshotCountsOnce(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	p.enableInline, p.ratio = false, 1
	m := seeded(t, p, 1)
	write := func(from, to int) {
		for i := from; i <= to; i++ {
			expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
		}
	}
	write(1, 20)
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	s := resident(t, p)
	s.mu.Lock()
	if s.storedBytes != 0 {
		t.Errorf("%d bytes count after a snapshot of everything", s.storedBytes)
	}
	s.mu.Unlock()
	write(21, maxJournalEntries+2)
	for _, e := range newestSegment(t, p).Entries {
		if e.Packed != (e.Ref.Batch > s.m.Snapshot.Batch) {
			t.Errorf("batch %d, snapshot %d: packed %t", e.Ref.Batch, s.m.Snapshot.Batch, e.Packed)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m.PrevSeg == nil {
		t.Fatal("no segment")
	}
	// The next segment takes in the open files, so only the snapshot and this segment count.
	if s.objectCount != 2 || s.storedBytes < s.m.PrevSeg.Size {
		t.Fatalf("%d objects, want 2; %d bytes with a segment of %d", s.objectCount, s.storedBytes, s.m.PrevSeg.Size)
	}
}

// Files of almost 1 MiB fill a segment long before the journal has 32 entries. Sealing must
// start in time, or a save waits for it, or no later save works.
func TestSegmentSizeIsBounded(t *testing.T) {
	for _, ahead := range []bool{false, true} {
		t.Run("ahead="+strconv.FormatBool(ahead), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := node(t, storetest.New(time.Now), 20*time.Second)
				if ahead {
					p.runMaintenance(1)
				}
				p.minCompactBytes, p.minCompactObjects = 1<<30, 1<<20 // no snapshot
				registry := counterRegistry(1)
				registry[testKey.Namespace].Methods["large"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					_, err := turn.SQL.ExecContext(ctx, "DROP TABLE IF EXISTS large; CREATE TABLE large AS SELECT randomblob(900000)")
					return &actor.Response{}, err
				}}
				m, err := actor.NewManager(registry, p, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
				if err != nil {
					t.Fatal(err)
				}
				defer m.Close()
				seed(t, m, testKey.ID)
				s := resident(t, p)
				used := 0
				for i := range 2*maxPackedBytes/900000 + 4 {
					s.mu.Lock()
					prepared, before := s.preparedSeg, s.m.PrevSeg
					s.mu.Unlock()
					if _, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "large", IdempotencyKey: strconv.Itoa(i)}); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if now, _ := current(t, p); !sameSegRef(now.PrevSeg, before) {
						if ahead && (prepared == nil || !sameSegRef(now.PrevSeg, &prepared.sr)) {
							t.Errorf("save %d had to wait for a segment", i)
						}
						used++
					}
				}
				if used < 2 {
					t.Fatalf("%d segments", used)
				}
				if len(newestSegment(t, p).Earlier) == 0 {
					t.Error("the newest segment does not list the earlier one, so a restore reads them one by one")
				}
			})
		})
	}
}

// duringSnapshot runs f while a snapshot uploads.
type duringSnapshot struct {
	*storetest.Memory
	f func()
}

func (d *duringSnapshot) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	d.f()
	return d.Memory.PutSnapshot(ctx, key, body, size)
}

// The owner and a cold start must agree on how much a restore reads, also if segments replace
// files while a snapshot uploads. Otherwise the next snapshot comes too late.
func TestStoredBytesMatchColdStart(t *testing.T) {
	// The journal is full after 30 or 31 writes, so the next save seals only what came before.
	for _, tc := range [][2]int{{25, 5}, {25, 20}, {25, 100}, {30, 1}, {31, 1}} {
		before, during := tc[0], tc[1]
		for _, install := range []bool{true, false} {
			t.Run(fmt.Sprintf("before=%d,during=%d,install=%t", before, during, install), func(t *testing.T) {
				st := &duringSnapshot{Memory: storetest.New(time.Now)}
				p := node(t, st, 20*time.Second)
				p.enableInline, p.ratio = false, 1
				m := seeded(t, p, 1)
				defer m.Close()
				n := 0
				write := func(count int) {
					for range count {
						n++
						expect(t, m, "k"+strconv.Itoa(n), strconv.Itoa(n))
					}
				}
				st.f = func() { write(during) }
				write(before)
				s := resident(t, p)
				s.mu.Lock()
				err := s.compact(t.Context(), install)
				s.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
				write(3)
				leader, k := current(t, p)
				if leader.Snapshot.Batch <= 1 {
					t.Fatal("no snapshot")
				}
				cold := &session{p: p, key: k, m: leader, tracker: new(ltxlog.Tracker)}
				if err := cold.restore(t.Context(), dbPath(t)); err != nil {
					t.Fatal(err)
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				if s.storedBytes != cold.storedBytes || cold.storedBytes == 0 {
					t.Fatalf("the owner counts %d bytes, a cold start %d", s.storedBytes, cold.storedBytes)
				}
			})
		}
	}
}

// A segment that was written ahead but is not needed must not stay in the bucket.
func TestUnusedPreparedSegmentIsDeleted(t *testing.T) {
	for name, end := range map[string]func(*testing.T, *actor.Manager, *session){
		"close": func(_ *testing.T, m *actor.Manager, _ *session) { m.Close() },
		"snapshot": func(t *testing.T, _ *actor.Manager, s *session) {
			if err := compact(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := storetest.New(time.Now)
				p := node(t, st, 20*time.Second)
				p.runMaintenance(1)
				m := seeded(t, p, 1)
				defer m.Close()
				segments := func() int {
					synctest.Wait()
					_, k := current(t, p)
					return len(slices.DeleteFunc(keys(t, st, k.AllData()), func(key string) bool { return !strings.HasSuffix(key, ".seg") }))
				}
				for i := 1; i < maxJournalEntries-2; i++ {
					expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
				}
				if n := segments(); n != 1 {
					t.Fatalf("%d segments written ahead", n)
				}
				end(t, m, resident(t, p))
				if n := segments(); n != 0 {
					t.Fatalf("%d unused segments left", n)
				}
			})
		})
	}
}

// lostInstall saves the manifest that installs a segment, but loses the reply and then
// leader.json for a while. Deletes still work.
type lostInstall struct {
	*storetest.Memory
	armed, down atomic.Bool
}

func (l *lostInstall) Get(ctx context.Context, key string) ([]byte, string, error) {
	if l.down.Load() && isLeader(key) {
		return nil, "", errors.New("down")
	}
	return l.Memory.Get(ctx, key)
}

func (l *lostInstall) PutIfMatch(ctx context.Context, key string, body []byte, v string) (string, bool, error) {
	if l.down.Load() && isLeader(key) {
		return "", false, errors.New("down")
	}
	next, ok, err := l.Memory.PutIfMatch(ctx, key, body, v)
	if m, leader := leaderManifest(key, body); leader && m.PrevSeg != nil && l.armed.CompareAndSwap(true, false) {
		l.down.Store(true)
		return "", false, store.ErrOutcomeUnknown
	}
	return next, ok, err
}

// A segment that may be in use must stay when the session closes.
func TestPreparedSegmentSurvivesLostReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &lostInstall{Memory: storetest.New(time.Now)}
		p := node(t, st, 20*time.Second)
		p.runMaintenance(1)
		p.journalEntries, p.minCompactObjects, p.minCompactBytes = 6, 1<<20, 1<<40
		m := seeded(t, p, 1)
		st.armed.Store(true)
		i := 1
		for ; !st.down.Load(); i++ {
			_, err := invoke(t, m, "k"+strconv.Itoa(i))
			if err != nil != st.down.Load() {
				t.Fatal(i, err)
			}
			time.Sleep(time.Second)
			synctest.Wait()
		}
		m.Evict(testKey)
		time.Sleep(3 * time.Second)
		st.down.Store(false)
		time.Sleep(30 * time.Second)
		expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
		m.Close()
	})
}

func TestAsyncPreSealDiscardsStale(t *testing.T) {
	st := storetest.New(time.Now)
	p := node(t, st, 20*time.Second)
	p.maintCtx, p.maintenance = context.WithCancel(context.Background())
	defer p.Close()
	m := seeded(t, p, 1)
	for i := 1; i <= 10; i++ {
		expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
	}
	s := resident(t, p)
	s.mu.Lock()
	// Plant a stale preparedSeg referencing an unrelated PrevSeg.
	s.preparedSeg = &preparedSeal{
		sr:       segRef{Operation: store.NewID(), Epoch: 1, EndTXID: 5, MaxBatch: 5, SHA256: digest([]byte("x")), Size: 10},
		maxBatch: 5,
		lastRef:  s.m.Journal[4].Ref,
		prevSeg:  &segRef{Operation: store.NewID(), Epoch: 1, EndTXID: 1, MaxBatch: 1, SHA256: digest([]byte("y")), Size: 10},
	}
	s.mu.Unlock()
	for i := 11; i <= 36; i++ {
		expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
	}
	m.Close()
	checkExport(t, p, Point{}, time.Now(), 36)
}

func TestAsyncPreSealAntiThrashNoDoubleCount(t *testing.T) {
	st := storetest.New(time.Now)
	p := node(t, st, 20*time.Second)
	p.enableInline = true
	p.maintCtx, p.maintenance = context.WithCancel(context.Background())
	defer p.Close()

	// Build a deterministic incompressible payload whose raw bytes (23 KiB) fit
	// inlineCandidateCap (24 KiB) yet overflow maxManifestBytes (64 KiB) when
	// three entries are present in the manifest.
	payload := make([]byte, 23<<10)
	var x uint64 = 0x9e3779b97f4a7c15
	for i := range payload {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		payload[i] = byte((x * 0x2545f4914f6cdd1d) >> 56)
	}
	gen := store.NewID()
	mkEntry := func(batch uint64, raw []byte) journalEntry {
		return journalEntry{
			Ref: reference{
				Operation: store.NewID(), Epoch: 1, Batch: batch,
				DataHash: digest(raw), Size: int64(len(raw)),
			},
			Inline:  true,
			rawData: raw,
		}
	}
	e1 := mkEntry(2, []byte("prefix"))
	e2 := mkEntry(3, payload)
	e3 := mkEntry(4, payload)
	prepSR := segRef{Operation: store.NewID(), Epoch: 1, EndTXID: 2, MaxBatch: 2, SHA256: digest([]byte("seg")), Size: 100}
	ak, err := store.NewActorKey("v1/", testKey.Namespace, testKey.ID)
	if err != nil {
		t.Fatal(err)
	}
	s := &session{
		p:           p,
		key:         ak,
		m:           manifest{Format: manifestFormat, Generation: gen, Epoch: 1, Snapshot: reference{Batch: 1}, Latest: e3.Ref, Journal: []journalEntry{e1, e2, e3}},
		preparedSeg: &preparedSeal{sr: prepSR, maxBatch: 2, lastRef: e1.Ref},
	}

	// Installing preparedSeg leaves 2 entries (< minSealEntries=4) totaling ~44 KiB;
	// adding another 22 KiB inline batch must spill externally without another seal.
	m := cloneManifest(s.m)
	r4 := mkEntry(5, payload).Ref
	pl, err := s.place(t.Context(), &m, r4, payload, false)
	if err != nil {
		t.Fatalf("place: %v", err)
	}
	if len(pl.seals) != 1 || pl.entry.Inline {
		t.Fatalf("unexpected placement: seals=%v inline=%v", pl.seals, pl.entry.Inline)
	}
	s.m = m
	s.countBatch(&pl)
	if len(s.segments) != 1 || s.segments[0] != prepSR {
		t.Fatalf("expected prepared seg recorded exactly once, got %v", s.segments)
	}

	// Also verify startPreSeal skips cleanly when >= half of p.uploads are occupied.
	for range cap(p.uploads) / 2 {
		p.uploads <- struct{}{}
	}
	defer func() {
		for range cap(p.uploads) / 2 {
			<-p.uploads
		}
	}()
	s.m.Journal = make([]journalEntry, maxJournalEntries-1)
	for i := range s.m.Journal {
		s.m.Journal[i] = mkEntry(uint64(2+i), []byte("x"))
	}
	s.startPreSeal(s.m, time.Now().UnixNano())
	if s.sealing {
		t.Fatalf("expected startPreSeal to skip when foreground upload slots >= half full")
	}
}
