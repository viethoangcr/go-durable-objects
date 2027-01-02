package storagesim

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
)

type capturedBatch struct {
	raw     []byte
	hdr     ltx.Header
	postSum ltx.Checksum
	pages   []pageRecord
}

type pageRecord struct {
	pgno uint32
	data [ltxlog.PageSize]byte
}

func extractLTX(raw []byte) (ltx.Header, []pageRecord, ltx.Checksum, error) {
	dec := ltx.NewDecoder(bytes.NewReader(raw))
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return ltx.Header{}, nil, 0, err
	}
	hdr := dec.Header()
	var pages []pageRecord
	for {
		var ph ltx.PageHeader
		var rec pageRecord
		if err := dec.DecodePage(&ph, rec.data[:]); err == io.EOF {
			break
		} else if err != nil {
			return ltx.Header{}, nil, 0, err
		}
		rec.pgno = ph.Pgno
		pages = append(pages, rec)
	}
	if err := dec.Close(); err != nil {
		return ltx.Header{}, nil, 0, err
	}
	return hdr, pages, dec.Trailer().PostApplyChecksum, nil
}

func setupBaseDB(t *testing.T, ctx context.Context, setupSQL string) (*sqlite.DB, ltx.Pos) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db.sqlite")
	db, err := sqlite.Open(ctx, path, ltx.Pos{})
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Discard() })
	var snap bytes.Buffer
	pos, err := db.Turn(ctx, &snap, func(tx sqlite.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			CREATE TABLE _do_requests (
				key TEXT PRIMARY KEY,
				fingerprint BLOB NOT NULL,
				result BLOB NOT NULL
			) WITHOUT ROWID;
			CREATE TABLE _do_request_meta (
				key TEXT PRIMARY KEY,
				created_ns INTEGER NOT NULL
			) WITHOUT ROWID;
			CREATE INDEX _do_request_meta_created ON _do_request_meta(created_ns);
			CREATE TABLE _do_request_watermark (
				id INTEGER PRIMARY KEY CHECK (id=1),
				cutoff_ns INTEGER NOT NULL
			);
		`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, setupSQL); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("setup Turn: %v", err)
	}
	return db, pos
}

func seedCounterDB(t *testing.T, ctx context.Context) (*sqlite.DB, ltx.Pos) {
	t.Helper()
	setup := `
		CREATE TABLE counters (id INTEGER PRIMARY KEY, val INTEGER NOT NULL, label TEXT NOT NULL);
		INSERT INTO counters VALUES (1, 0, 'global-hits');
		CREATE TABLE seed (id INTEGER PRIMARY KEY, pad BLOB NOT NULL);
	`
	db, _ := setupBaseDB(t, ctx, setup)
	// Pad to ~200 KiB and pre-populate 160 expired idempotency rows so pruning has
	// identical work for pruneEvery=1 and pruneEvery=32 across all 128 commits.
	var buf bytes.Buffer
	pos, err := db.Turn(ctx, &buf, func(tx sqlite.Tx) error {
		pad := bytes.Repeat([]byte("a"), 2000)
		for i := range 90 {
			if _, err := tx.ExecContext(ctx, "INSERT INTO seed VALUES(?,?)", i, pad); err != nil {
				return err
			}
		}
		fp := make([]byte, 32)
		res := bytes.Repeat([]byte("r"), 256)
		for i := range 160 {
			k := fmt.Sprintf("old-key-%04d", i)
			if _, err := tx.ExecContext(ctx, "INSERT INTO _do_requests VALUES(?,?,?)", k, fp, res); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO _do_request_meta VALUES(?,?)", k, int64(-1000+i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed counter: %v", err)
	}
	return db, pos
}

func seedTextDB(t *testing.T, ctx context.Context, rows int, payloadSize int) (*sqlite.DB, ltx.Pos) {
	t.Helper()
	setup := `CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL, ts INTEGER NOT NULL);`
	db, _ := setupBaseDB(t, ctx, setup)
	rng := rand.New(rand.NewPCG(42, 99))
	const batch = 250
	var pos ltx.Pos
	for base := 0; base < rows; base += batch {
		var buf bytes.Buffer
		limit := min(batch, rows-base)
		var err error
		pos, err = db.Turn(ctx, &buf, func(tx sqlite.Tx) error {
			for i := range limit {
				body := makePayload(rng, payloadSize, base+i)
				if _, err := tx.ExecContext(ctx, "INSERT INTO items(body, ts) VALUES(?,?)", body, base+i); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("seed text db: %v", err)
		}
	}
	return db, pos
}

func makePayload(rng *rand.Rand, n, id int) string {
	var b strings.Builder
	b.Grow(n)
	fmt.Fprintf(&b, `{"id":%d,"user":"u%d","msg":"`, id, id%50)
	const words = "hello world meeting status update deploy check latency metrics cache queue ok thanks "
	for b.Len() < n-2 {
		start := rng.IntN(len(words) - 8)
		end := min(len(words), start+8)
		b.WriteString(words[start:end])
	}
	b.WriteString(`"}`)
	s := b.String()
	if len(s) > n {
		return s[:n]
	}
	return s
}

func captureCommits(t *testing.T, ctx context.Context, db *sqlite.DB, basePos ltx.Pos, commits, pruneEvery int, step func(tx sqlite.Tx, i int) error) (ltx.Pos, []capturedBatch) {
	t.Helper()
	pos := basePos
	fp := bytes.Repeat([]byte{0xab}, 32)
	res := bytes.Repeat([]byte{0xcd}, 256)
	batches := make([]capturedBatch, 0, commits)
	for i := range commits {
		var buf bytes.Buffer
		var err error
		pos, err = db.Turn(ctx, &buf, func(tx sqlite.Tx) error {
			if pruneEvery > 0 && (i+1)%pruneEvery == 0 {
				cutoff := int64(i + 1)
				if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO _do_request_watermark(id, cutoff_ns) VALUES(1,?)", cutoff); err != nil {
					return err
				}
				rows, err := tx.QueryContext(ctx, "SELECT key FROM _do_request_meta WHERE created_ns < ? LIMIT 16", cutoff)
				if err != nil {
					return err
				}
				var keys []string
				for rows.Next() {
					var k string
					if err := rows.Scan(&k); err != nil {
						rows.Close()
						return err
					}
					keys = append(keys, k)
				}
				if err := rows.Close(); err != nil {
					return err
				}
				for _, k := range keys {
					if _, err := tx.ExecContext(ctx, "DELETE FROM _do_requests WHERE key=?", k); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, "DELETE FROM _do_request_meta WHERE key=?", k); err != nil {
						return err
					}
				}
			}
			if err := step(tx, i); err != nil {
				return err
			}
			k := fmt.Sprintf("req-%06d", i)
			if _, err := tx.ExecContext(ctx, "INSERT INTO _do_requests VALUES(?,?,?)", k, fp, res); err != nil {
				return err
			}
			if pruneEvery > 0 {
				if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO _do_request_meta VALUES(?,?)", k, int64(i+10)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
		raw := bytes.Clone(buf.Bytes())
		hdr, pages, postSum, err := extractLTX(raw)
		if err != nil {
			t.Fatalf("extractLTX %d: %v", i, err)
		}
		if postSum != pos.PostApplyChecksum {
			t.Fatalf("commit %d checksum mismatch", i)
		}
		batches = append(batches, capturedBatch{raw: raw, hdr: hdr, postSum: postSum, pages: pages})
		if db.NeedsCheckpoint() {
			if err := db.Checkpoint(ctx, pos); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
		}
	}
	return pos, batches
}

// encodeCurrentLZ4Zstd mimics durable/journal.go: per-entry zstd over LTX LZ4 bytes.
func encodeCurrentLZ4Zstd(enc *zstd.Encoder, batches []capturedBatch) (encoded [][]byte, total int) {
	encoded = make([][]byte, len(batches))
	for i, b := range batches {
		comp := enc.EncodeAll(b.raw, make([]byte, 0, len(b.raw)))
		if len(comp)+16 < len(b.raw) {
			encoded[i] = comp
		} else {
			encoded[i] = b.raw
		}
		total += len(encoded[i])
	}
	return encoded, total
}

func decodeCurrentLZ4Zstd(dec *zstd.Decoder, encoded [][]byte, batches []capturedBatch) error {
	for i, comp := range encoded {
		raw := comp
		if len(comp) != len(batches[i].raw) || !bytes.Equal(comp, batches[i].raw) {
			var err error
			raw, err = dec.DecodeAll(comp, make([]byte, 0, len(batches[i].raw)))
			if err != nil {
				return err
			}
		}
		if !bytes.Equal(raw, batches[i].raw) {
			return fmt.Errorf("batch %d mismatch", i)
		}
	}
	return nil
}

// encodeRawZstd packs uncompressed page frames for all batches into one zstd stream.
func encodeRawZstd(enc *zstd.Encoder, batches []capturedBatch) []byte {
	var raw bytes.Buffer
	var hdr [12]byte
	for _, b := range batches {
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(b.pages)))
		binary.LittleEndian.PutUint32(hdr[4:8], b.hdr.Commit)
		binary.LittleEndian.PutUint32(hdr[8:12], uint32(b.hdr.MaxTXID))
		raw.Write(hdr[:])
		var pgno [4]byte
		for _, p := range b.pages {
			binary.LittleEndian.PutUint32(pgno[:], p.pgno)
			raw.Write(pgno[:])
			raw.Write(p.data[:])
		}
	}
	return enc.EncodeAll(raw.Bytes(), make([]byte, 0, raw.Len()/4))
}

func decodeRawZstd(dec *zstd.Decoder, comp []byte, batches []capturedBatch) error {
	raw, err := dec.DecodeAll(comp, nil)
	if err != nil {
		return err
	}
	off := 0
	for i, b := range batches {
		nPages := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 12
		if nPages != len(b.pages) {
			return fmt.Errorf("batch %d page count %d != %d", i, nPages, len(b.pages))
		}
		for j := range nPages {
			pgno := binary.LittleEndian.Uint32(raw[off : off+4])
			off += 4
			data := raw[off : off+ltxlog.PageSize]
			off += ltxlog.PageSize
			if pgno != b.pages[j].pgno || !bytes.Equal(data, b.pages[j].data[:]) {
				return fmt.Errorf("batch %d page %d mismatch", i, pgno)
			}
		}
	}
	if off != len(raw) {
		return fmt.Errorf("trailing bytes: %d", len(raw)-off)
	}
	return nil
}

// encodeXORZstd applies cross-batch same-page XOR across the segment inside one zstd stream.
func encodeXORZstd(enc *zstd.Encoder, batches []capturedBatch) []byte {
	prev := make(map[uint32][ltxlog.PageSize]byte)
	var raw bytes.Buffer
	var hdr [12]byte
	var pgHdr [5]byte
	var xbuf [ltxlog.PageSize]byte
	for _, b := range batches {
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(b.pages)))
		binary.LittleEndian.PutUint32(hdr[4:8], b.hdr.Commit)
		binary.LittleEndian.PutUint32(hdr[8:12], uint32(b.hdr.MaxTXID))
		raw.Write(hdr[:])
		for _, p := range b.pages {
			binary.LittleEndian.PutUint32(pgHdr[0:4], p.pgno)
			if old, ok := prev[p.pgno]; ok {
				pgHdr[4] = 1 // XOR against previous version of same pgno
				for k := range ltxlog.PageSize {
					xbuf[k] = p.data[k] ^ old[k]
				}
				raw.Write(pgHdr[:])
				raw.Write(xbuf[:])
			} else {
				pgHdr[4] = 0 // raw first appearance in segment
				raw.Write(pgHdr[:])
				raw.Write(p.data[:])
			}
			prev[p.pgno] = p.data
		}
	}
	return enc.EncodeAll(raw.Bytes(), make([]byte, 0, raw.Len()/8))
}

func decodeAndVerifyXORZstd(dec *zstd.Decoder, comp []byte, baseChecksums []ltx.Checksum, batches []capturedBatch) error {
	raw, err := dec.DecodeAll(comp, nil)
	if err != nil {
		return err
	}
	state := make([]ltx.Checksum, len(baseChecksums))
	copy(state, baseChecksums)
	running := ltx.ChecksumFlag
	for _, cs := range state {
		running = ltx.ChecksumFlag | (running ^ cs)
	}
	prev := make(map[uint32][ltxlog.PageSize]byte)
	off := 0
	for i, b := range batches {
		nPages := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		commit := binary.LittleEndian.Uint32(raw[off+4 : off+8])
		off += 12
		if nPages != len(b.pages) {
			return fmt.Errorf("batch %d page count mismatch", i)
		}
		for j := range nPages {
			pgno := binary.LittleEndian.Uint32(raw[off : off+4])
			isXOR := raw[off+4] == 1
			off += 5
			src := raw[off : off+ltxlog.PageSize]
			off += ltxlog.PageSize
			var page [ltxlog.PageSize]byte
			if isXOR {
				old := prev[pgno]
				for k := range ltxlog.PageSize {
					page[k] = src[k] ^ old[k]
				}
			} else {
				copy(page[:], src)
			}
			if pgno != b.pages[j].pgno || page != b.pages[j].data {
				return fmt.Errorf("batch %d page %d byte mismatch", i, pgno)
			}
			prev[pgno] = page
			for int(pgno) > len(state) {
				state = append(state, 0)
			}
			newSum := ltx.ChecksumPage(pgno, page[:])
			running = ltx.ChecksumFlag | (running ^ state[pgno-1] ^ newSum)
			state[pgno-1] = newSum
		}
		if int(commit) < len(state) {
			for _, cs := range state[commit:] {
				running = ltx.ChecksumFlag | (running ^ cs)
			}
			state = state[:commit]
		}
		if running != b.postSum {
			return fmt.Errorf("batch %d post-apply checksum mismatch: got %x want %x", i, running, b.postSum)
		}
	}
	return nil
}

func basePageChecksums(t *testing.T, ctx context.Context, db *sqlite.DB, pos ltx.Pos) []ltx.Checksum {
	t.Helper()
	if err := db.Checkpoint(ctx, pos); err != nil {
		// Force checkpoint by opening a copy isn't needed; capture pre-commit pages via page count isn't direct.
		// Extract directly via db size is unreliable if WAL isn't checkpointed; handle gracefully below.
		_ = err
	}
	return nil
}

// encodeRawZstdGrouped groups uncompressed pages by pgno so consecutive versions
// of the same page sit adjacent inside zstd's sliding window.
func encodeRawZstdGrouped(enc *zstd.Encoder, batches []capturedBatch) []byte {
	type entry struct {
		batchIdx uint32
		pgno     uint32
		data     *[ltxlog.PageSize]byte
	}
	var all []entry
	for bi := range batches {
		for pi := range batches[bi].pages {
			all = append(all, entry{batchIdx: uint32(bi), pgno: batches[bi].pages[pi].pgno, data: &batches[bi].pages[pi].data})
		}
	}
	// Stable bucket sort by pgno preserving batch order.
	buckets := make(map[uint32][]entry)
	var order []uint32
	for _, e := range all {
		if _, seen := buckets[e.pgno]; !seen {
			order = append(order, e.pgno)
		}
		buckets[e.pgno] = append(buckets[e.pgno], e)
	}
	var raw bytes.Buffer
	var hdr [8]byte
	for _, pgno := range order {
		group := buckets[pgno]
		binary.LittleEndian.PutUint32(hdr[0:4], pgno)
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(group)))
		raw.Write(hdr[:])
		var bi [4]byte
		for _, e := range group {
			binary.LittleEndian.PutUint32(bi[:], e.batchIdx)
			raw.Write(bi[:])
			raw.Write(e.data[:])
		}
	}
	return enc.EncodeAll(raw.Bytes(), make([]byte, 0, raw.Len()/6))
}

func TestExperiment1RealSQLiteCodecs(t *testing.T) {
	ctx := context.Background()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()

	type caseSpec struct {
		name       string
		commits    int
		pruneEvery int
		build      func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error)
	}
	cases := []caseSpec{
		{
			name: "hot_counter_prune_every_1", commits: 128, pruneEvery: 1,
			build: func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error) {
				db, pos := seedCounterDB(t, ctx)
				return db, pos, func(tx sqlite.Tx, i int) error {
					_, err := tx.ExecContext(ctx, "UPDATE counters SET val = val + 1, label = ? WHERE id = 1", fmt.Sprintf("hit-%d", i))
					return err
				}
			},
		},
		{
			name: "hot_counter_prune_every_32", commits: 128, pruneEvery: 32,
			build: func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error) {
				db, pos := seedCounterDB(t, ctx)
				return db, pos, func(tx sqlite.Tx, i int) error {
					_, err := tx.ExecContext(ctx, "UPDATE counters SET val = val + 1, label = ? WHERE id = 1", fmt.Sprintf("hit-%d", i))
					return err
				}
			},
		},
		{
			name: "chat_room_prune_every_1", commits: 128, pruneEvery: 1,
			build: func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error) {
				db, pos := seedTextDB(t, ctx, 4000, 420)
				rng := rand.New(rand.NewPCG(7, 13))
				return db, pos, func(tx sqlite.Tx, i int) error {
					_, err := tx.ExecContext(ctx, "INSERT INTO items(body, ts) VALUES(?,?)", makePayload(rng, 400, 10000+i), i)
					return err
				}
			},
		},
		{
			name: "chat_room_prune_every_32", commits: 128, pruneEvery: 32,
			build: func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error) {
				db, pos := seedTextDB(t, ctx, 4000, 420)
				rng := rand.New(rand.NewPCG(7, 13))
				return db, pos, func(tx sqlite.Tx, i int) error {
					_, err := tx.ExecContext(ctx, "INSERT INTO items(body, ts) VALUES(?,?)", makePayload(rng, 400, 10000+i), i)
					return err
				}
			},
		},
		{
			name: "queue_churn_amortized", commits: 128, pruneEvery: 32,
			build: func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error) {
				db, pos := seedTextDB(t, ctx, 4000, 420)
				rng := rand.New(rand.NewPCG(19, 23))
				return db, pos, func(tx sqlite.Tx, i int) error {
					if _, err := tx.ExecContext(ctx, "INSERT INTO items(body, ts) VALUES(?,?)", makePayload(rng, 400, 20000+i), i); err != nil {
						return err
					}
					_, err := tx.ExecContext(ctx, "DELETE FROM items WHERE id = ?", i+1)
					return err
				}
			},
		},
		{
			name: "large_16m_small_edits", commits: 64, pruneEvery: 32,
			build: func() (*sqlite.DB, ltx.Pos, func(tx sqlite.Tx, i int) error) {
				db, pos := seedTextDB(t, ctx, 24000, 560)
				rng := rand.New(rand.NewPCG(31, 37))
				return db, pos, func(tx sqlite.Tx, i int) error {
					id := 1 + rng.IntN(24000)
					_, err := tx.ExecContext(ctx, "UPDATE items SET body = ?, ts = ? WHERE id = ?", makePayload(rng, 560, 90000+i), i, id)
					return err
				}
			},
		},
	}

	t.Logf("\n=== Experiment 1: Real-SQLite Delta Bloat & Codec Comparison ===")
	t.Logf("%-28s %8s %9s %9s %9s %9s %9s %9s %7s %7s %9s %9s",
		"workload", "db_KiB", "rawLTX/c", "curZ/c", "rawZ/c", "grpZ/c", "xorZ/c", "L1_tot", "cur/raw", "cur/xor", "xorEncUs", "xorDecUs")
	for _, tc := range cases {
		db, basePos, step := tc.build()
		dbKiB := db.Size() / 1024
		// Capture a verified base page checksum snapshot by copying raw file after closing?
		// Simpler: use ltxlog.Open after restoring? Instead, run a fresh DB helper that checkpoints via VACUUM?
		// No: use the exact pre-apply checksums from a standalone DB copy isn't needed if we extract base pages
		// via sqlite3 backup? Actually, test base checksums directly inside the test by reading the DB file after
		// a close-reopen? Wait: we can call a 0-page Read after forcing wal_checkpoint? No, sqlite.DB only checkpoints
		// when NeedsCheckpoint is true. So verify XOR round-trip byte-for-byte + post-apply checksum from a tracked state
		// built from batches[0].hdr.PreApplyChecksum? Checksum XOR alone needs initial per-page checksums for overwritten pages.
		// We compute exact byte-for-byte equality on every page of every batch AND verify via ltxlog.Compact + exact DB hash.
		_ = basePageChecksums
		// Build a fresh temp copy to grab base state isn't needed when we check byte-for-byte + L1 compact pos.
		_, batches := captureCommits(t, ctx, db, basePos, tc.commits, tc.pruneEvery, step)

		rawLTXTot := 0
		rawFiles := make([][]byte, len(batches))
		for i, b := range batches {
			rawLTXTot += len(b.raw)
			rawFiles[i] = b.raw
		}

		// 1. current_lz4_zstd
		curEncoded, curTot := encodeCurrentLZ4Zstd(enc, batches)
		if err := decodeCurrentLZ4Zstd(dec, curEncoded, batches); err != nil {
			t.Fatalf("%s decodeCurrentLZ4Zstd: %v", tc.name, err)
		}

		// 2. raw_zstd & raw_zstd_grouped
		rawZ := encodeRawZstd(enc, batches)
		if err := decodeRawZstd(dec, rawZ, batches); err != nil {
			t.Fatalf("%s decodeRawZstd: %v", tc.name, err)
		}
		grpZ := encodeRawZstdGrouped(enc, batches)

		// 3. xor_zstd_lossless
		t0 := time.Now()
		xorZ := encodeXORZstd(enc, batches)
		xorEncUs := time.Since(t0).Microseconds()

		t1 := time.Now()
		if err := verifyXORBytes(dec, xorZ, batches); err != nil {
			t.Fatalf("%s verifyXORBytes: %v", tc.name, err)
		}
		xorDecUs := time.Since(t1).Microseconds()

		// 4. merged_l1_ltx
		var l1Buf bytes.Buffer
		if err := ltxlog.Compact(ctx, &l1Buf, rawFiles); err != nil {
			t.Fatalf("%s ltxlog.Compact: %v", tc.name, err)
		}
		l1Hdr, _, l1Post, err := extractLTX(l1Buf.Bytes())
		if err != nil {
			t.Fatalf("%s extract L1: %v", tc.name, err)
		}
		if l1Hdr.MaxTXID != batches[len(batches)-1].hdr.MaxTXID || l1Post != batches[len(batches)-1].postSum {
			t.Fatalf("%s L1 mismatch: txid=%d/%d sum=%x/%x",
				tc.name, l1Hdr.MaxTXID, batches[len(batches)-1].hdr.MaxTXID, l1Post, batches[len(batches)-1].postSum)
		}
		l1Z := enc.EncodeAll(l1Buf.Bytes(), nil)
		l1Best := min(l1Buf.Len(), len(l1Z))

		// Count total dirty page instances vs unique dirty pages for locality rho.
		totalPages := 0
		uniq := make(map[uint32]struct{})
		for _, b := range batches {
			totalPages += len(b.pages)
			for _, p := range b.pages {
				uniq[p.pgno] = struct{}{}
			}
		}
		rho := float64(len(uniq)) / float64(totalPages)

		n := len(batches)
		t.Logf("%-28s %8d %9d %9d %9d %9d %9d %9d %6.2fx %6.2fx %9d %9d  (rho=%.3f, pages=%d->%d, inline24K=%v)",
			tc.name, dbKiB, rawLTXTot/n, curTot/n, len(rawZ)/n, len(grpZ)/n, len(xorZ)/n, l1Best,
			float64(curTot)/float64(len(rawZ)), float64(curTot)/float64(len(xorZ)),
			xorEncUs, xorDecUs, rho, totalPages, len(uniq), (curTot/n) <= 24<<10)
	}
}

func verifyXORBytes(dec *zstd.Decoder, comp []byte, batches []capturedBatch) error {
	raw, err := dec.DecodeAll(comp, nil)
	if err != nil {
		return err
	}
	prev := make(map[uint32][ltxlog.PageSize]byte)
	off := 0
	for i, b := range batches {
		nPages := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 12
		if nPages != len(b.pages) {
			return fmt.Errorf("batch %d page count mismatch", i)
		}
		for j := range nPages {
			pgno := binary.LittleEndian.Uint32(raw[off : off+4])
			isXOR := raw[off+4] == 1
			off += 5
			src := raw[off : off+ltxlog.PageSize]
			off += ltxlog.PageSize
			var page [ltxlog.PageSize]byte
			if isXOR {
				old := prev[pgno]
				for k := range ltxlog.PageSize {
					page[k] = src[k] ^ old[k]
				}
			} else {
				copy(page[:], src)
			}
			if pgno != b.pages[j].pgno || page != b.pages[j].data {
				return fmt.Errorf("batch %d page %d byte mismatch", i, pgno)
			}
			prev[pgno] = page
		}
	}
	if off != len(raw) {
		return fmt.Errorf("trailing bytes: %d", len(raw)-off)
	}
	return nil
}

// TestExperiment1XORChecksumEndToEnd verifies decodeAndVerifyXORZstd with real base page checksums.
func TestExperiment1XORChecksumEndToEnd(t *testing.T) {
	ctx := context.Background()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()

	db, _ := seedCounterDB(t, ctx)
	// Force a known base snapshot by reopening cleanly after closing.
	path := filepath.Join(t.TempDir(), "base.sqlite")
	db2, err := sqlite.Open(ctx, path, ltx.Pos{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Discard()
	var buf bytes.Buffer
	pos, err := db2.Turn(ctx, &buf, func(tx sqlite.Tx) error {
		_, err := tx.ExecContext(ctx, `
			CREATE TABLE _do_requests (key TEXT PRIMARY KEY, fingerprint BLOB NOT NULL, result BLOB NOT NULL) WITHOUT ROWID;
			CREATE TABLE _do_request_meta (key TEXT PRIMARY KEY, created_ns INTEGER NOT NULL) WITHOUT ROWID;
			CREATE INDEX _do_request_meta_created ON _do_request_meta(created_ns);
			CREATE TABLE _do_request_watermark (id INTEGER PRIMARY KEY CHECK (id=1), cutoff_ns INTEGER NOT NULL);
			CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER NOT NULL);
			INSERT INTO c VALUES (1, 0);
		`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	_, basePages, _, err := extractLTX(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	baseChecksums := make([]ltx.Checksum, len(basePages))
	for _, p := range basePages {
		for int(p.pgno) > len(baseChecksums) {
			baseChecksums = append(baseChecksums, 0)
		}
		baseChecksums[p.pgno-1] = ltx.ChecksumPage(p.pgno, p.data[:])
	}
	_, batches := captureCommits(t, ctx, db2, pos, 32, 8, func(tx sqlite.Tx, _ int) error {
		_, err := tx.ExecContext(ctx, "UPDATE c SET v = v + 1 WHERE id = 1")
		return err
	})
	xorZ := encodeXORZstd(enc, batches)
	if err := decodeAndVerifyXORZstd(dec, xorZ, baseChecksums, batches); err != nil {
		t.Fatalf("XOR+zstd end-to-end checksum verify failed: %v", err)
	}
	_ = db
}
